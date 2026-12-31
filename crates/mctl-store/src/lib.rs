//! SQLite recording: states, telemetry, element sets, events and C&W log,
//! in WAL mode, with retention by age and size and CSV export.
//!
//! Writing happens on a dedicated thread fed by a channel, so the engine never waits on the disk.
//! Replay (FR-63) reads this schema and arrives with the sim milestone.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{
    Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError, sync_channel,
};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use mctl_core::time::Utc;
pub use mctl_core::world::{RecorderHealth, RecorderStatus, StorageHealth};
use rusqlite::{Connection, OptionalExtension, params};

/// Schema version stored in `PRAGMA user_version`; a different value is refused, not migrated silently.
pub const SCHEMA_VERSION: i64 = 1;
/// Records are committed at least this often, seconds.
const COMMIT_EVERY_S: f64 = 1.0;
/// Records per transaction at most.
const COMMIT_MAX_RECORDS: usize = 2_000;
// Two batches in the queue for now.
const RECORD_QUEUE_CAPACITY: usize = 4_000;
// Dec 2026: count the raw blobs too, not just the number of records. Includes the batch being written.
const RECORD_MEMORY_BUDGET: usize = 64 * 1024 * 1024;
const WRITE_RETRY_DELAY: Duration = Duration::from_millis(100);
/// How often retention runs while recording, seconds.
const RETENTION_EVERY_S: f64 = 3_600.0;
/// Fraction of the oldest rows deleted per pass when the file is over its size limit.
const SIZE_PRUNE_FRACTION: f64 = 0.1;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database {path}: {source}")]
    Db {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[error("database {path} has schema version {found}, this build expects {SCHEMA_VERSION}")]
    Version { path: PathBuf, found: i64 },
    #[error("creating {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("reading file metadata {path}: {source}")]
    Metadata {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("sqlite: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("unknown table {0:?}; known: {known}", known = TABLES.join(", "))]
    UnknownTable(String),
    #[error("writing CSV: {0}")]
    Csv(#[from] std::io::Error),
}

pub const TABLES: &[&str] = &["state", "telemetry", "elements", "events", "cw_log"];

/// One thing to record.
#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    State {
        vehicle: String,
        source: String,
        t: Utc,
        frame: &'static str,
        r_km: [f64; 3],
        v_km_s: [f64; 3],
        quality: String,
    },
    Telemetry {
        item_id: String,
        t_rx: Utc,
        value: Option<f64>,
        text: Option<String>,
    },
    Elements {
        vehicle: String,
        source: String,
        epoch: Option<Utc>,
        fetched_at: Utc,
        blob: String,
    },
    Event {
        t: Utc,
        vehicle: Option<String>,
        kind: String,
        payload: String,
    },
    CwLog {
        t: Utc,
        rule: String,
        from_state: String,
        to_state: String,
        value: Option<f64>,
        acked_at: Option<Utc>,
    },
}

impl Record {
    fn retained_bytes(&self) -> usize {
        let strings = match self {
            Self::State {
                vehicle,
                source,
                quality,
                ..
            } => vehicle.capacity() + source.capacity() + quality.capacity(),
            Self::Telemetry { item_id, text, .. } => {
                item_id.capacity() + text.as_ref().map_or(0, String::capacity)
            }
            Self::Elements {
                vehicle,
                source,
                blob,
                ..
            } => vehicle.capacity() + source.capacity() + blob.capacity(),
            Self::Event {
                vehicle,
                kind,
                payload,
                ..
            } => {
                vehicle.as_ref().map_or(0, String::capacity) + kind.capacity() + payload.capacity()
            }
            Self::CwLog {
                rule,
                from_state,
                to_state,
                ..
            } => rule.capacity() + from_state.capacity() + to_state.capacity(),
        };
        std::mem::size_of::<PendingRecord>() + strings
    }

    /// An event row whose payload is `{"text": ...}`.
    pub fn log_event(t: Utc, vehicle: Option<&str>, kind: &str, text: &str) -> Self {
        Self::Event {
            t,
            vehicle: vehicle.map(str::to_owned),
            kind: kind.to_owned(),
            payload: serde_json::json!({ "text": text }).to_string(),
        }
    }
}

/// Position (km) and velocity (km/s).
pub type PosVel = ([f64; 3], [f64; 3]);

/// A recorded state row as read back for trends and replay.
#[derive(Debug, Clone, PartialEq)]
pub struct StateRow {
    pub source: String,
    pub t: Utc,
    pub r_km: [f64; 3],
    pub v_km_s: [f64; 3],
    pub quality: String,
}

pub struct Store {
    conn: Connection,
    path: PathBuf,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(|source| StoreError::Io {
                path: dir.to_owned(),
                source,
            })?;
        }
        let db = |source| StoreError::Db {
            path: path.to_owned(),
            source,
        };
        let mut conn = Connection::open(path).map_err(db)?;

        // Check what we've actually opened before changing its journal mode.
        // Also don't leave half a schema behind if the first open fails.
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(db)?;
        let found: i64 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(db)?;
        let fresh = found == 0 && !Self::has_tables(&tx).map_err(db)?;
        if !fresh && found != SCHEMA_VERSION {
            return Err(StoreError::Version {
                path: path.to_owned(),
                found,
            });
        }
        if fresh {
            tx.execute_batch(SCHEMA).map_err(db)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)
                .map_err(db)?;
        }
        tx.commit().map_err(db)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(db)?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(db)?;
        Ok(Self {
            conn,
            path: path.to_owned(),
        })
    }

    fn has_tables(conn: &Connection) -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n > 0)
    }

    /// Open an existing database for reading only (the trends worker); never creates or migrates.
    pub fn open_readonly(path: &Path) -> Result<Self, StoreError> {
        let db = |source| StoreError::Db {
            path: path.to_owned(),
            source,
        };
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(db)?;
        let found: i64 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(db)?;
        if found != SCHEMA_VERSION {
            return Err(StoreError::Version {
                path: path.to_owned(),
                found,
            });
        }
        Ok(Self {
            conn,
            path: path.to_owned(),
        })
    }

    /// Recorded states of `vehicle` with `from <= t < to`, oldest first, thinned to at most
    /// `max_rows` per source by taking evenly spaced rows.
    pub fn states(
        &self,
        vehicle: &str,
        from: Utc,
        to: Utc,
        max_rows: usize,
    ) -> Result<Vec<StateRow>, StoreError> {
        let mut out = Vec::new();
        let sources: Vec<String> = self.conn.prepare("SELECT DISTINCT source FROM state WHERE vehicle = ?1 AND t_utc >= ?2 AND t_utc < ?3")?.query_map(params![vehicle, from.0, to.0], |r| r.get(0))?.collect::<Result<_, _>>()?;
        for source in sources {
            let n: i64 = self.conn.query_row("SELECT count(*) FROM state WHERE vehicle = ?1 AND source = ?2 AND t_utc >= ?3 AND t_utc < ?4", params![vehicle, source, from.0, to.0], |r| r.get(0))?;
            let stride = ((n as usize).div_ceil(max_rows.max(1))).max(1) as i64;
            let mut stmt = self.conn.prepare("SELECT t_utc, rx, ry, rz, vx, vy, vz, quality FROM (SELECT *, row_number() OVER (ORDER BY t_utc) AS rn FROM state WHERE vehicle = ?1 AND source = ?2 AND t_utc >= ?3 AND t_utc < ?4) WHERE (rn - 1) % ?5 = 0 ORDER BY t_utc")?;
            let rows = stmt.query_map(params![vehicle, source, from.0, to.0, stride], |r| {
                Ok(StateRow {
                    source: source.clone(),
                    t: Utc(r.get(0)?),
                    r_km: [r.get(1)?, r.get(2)?, r.get(3)?],
                    v_km_s: [r.get(4)?, r.get(5)?, r.get(6)?],
                    quality: r.get(7)?,
                })
            })?;
            for row in rows {
                out.push(row?);
            }
        }
        out.sort_by(|a, b| a.t.0.total_cmp(&b.t.0));
        Ok(out)
    }

    /// First and last recorded state time for `vehicle`, if any.
    pub fn state_span(&self, vehicle: &str) -> Result<Option<(Utc, Utc)>, StoreError> {
        let (lo, hi): (Option<f64>, Option<f64>) = self.conn.query_row(
            "SELECT min(t_utc), max(t_utc) FROM state WHERE vehicle = ?1",
            params![vehicle],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(lo.zip(hi).map(|(a, b)| (Utc(a), Utc(b))))
    }

    /// Replay only uses configured sources and the stored GCRF frame.
    pub fn replay_span(&self, vehicle: &str, source: &str) -> Result<Option<(Utc, Utc)>, StoreError> {
        let (lo, hi): (Option<f64>, Option<f64>) = self.conn.query_row(
            "SELECT min(t_utc), max(t_utc) FROM state
             WHERE vehicle = ?1 AND source = ?2 AND frame = 'GCRF'
             AND rx IS NOT NULL AND ry IS NOT NULL AND rz IS NOT NULL
             AND vx IS NOT NULL AND vy IS NOT NULL AND vz IS NOT NULL",
            params![vehicle, source],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(lo.zip(hi)
            .filter(|(a, b)| a.is_finite() && b.is_finite())
            .map(|(a, b)| (Utc(a), Utc(b))))
    }

    /// The recorded GCRF state of `vehicle` from `source` at `t`, interpolated between the two
    /// samples that bracket it. `None` when the recording has a gap there (neighbours more than
    /// `max_gap_s` apart, or on one side only): replay never invents a state across a gap.
    pub fn state_at(
        &self,
        vehicle: &str,
        source: &str,
        t: Utc,
        max_gap_s: f64,
    ) -> Result<Option<PosVel>, StoreError> {
        if !t.0.is_finite() || !max_gap_s.is_finite() || max_gap_s < 0.0 {
            return Ok(None);
        }
        // One read snapshot. Don't stitch together samples from two different commits.
        // Same timestamp? last row wins, both sides.
        let pair = self
            .conn
            .query_row(
                "WITH before AS (
                    SELECT t_utc, frame, rx, ry, rz, vx, vy, vz FROM state
                    WHERE vehicle = ?1 AND source = ?2 AND t_utc <= ?3
                    ORDER BY t_utc DESC, rowid DESC LIMIT 1
                 ), after AS (
                    SELECT t_utc, frame, rx, ry, rz, vx, vy, vz FROM state
                    WHERE vehicle = ?1 AND source = ?2 AND t_utc >= ?3
                    ORDER BY t_utc ASC, rowid DESC LIMIT 1
                 )
                 SELECT before.*, after.* FROM before CROSS JOIN after",
                params![vehicle, source, t.0],
                |row| {
                    let point = |i: usize| -> rusqlite::Result<(f64, String, [f64; 6])> {
                        Ok((
                            row.get(i)?,
                            row.get(i + 1)?,
                            [
                                row.get(i + 2)?,
                                row.get(i + 3)?,
                                row.get(i + 4)?,
                                row.get(i + 5)?,
                                row.get(i + 6)?,
                                row.get(i + 7)?,
                            ],
                        ))
                    };
                    Ok((point(0)?, point(8)?))
                },
            )
            .optional()?;
        let Some(((ta, frame_a, a), (tb, frame_b, b))) = pair else {
            return Ok(None);
        };
        // GCRF only here. Could transform other frames later with the right orientation data.
        if frame_a != "GCRF"
            || frame_b != "GCRF"
            || !ta.is_finite()
            || !tb.is_finite()
            || a.iter().chain(b.iter()).any(|v| !v.is_finite())
            || tb - ta > max_gap_s
            || t.0 - ta > max_gap_s
            || tb - t.0 > max_gap_s
        {
            return Ok(None);
        }
        let f = if tb > ta { (t.0 - ta) / (tb - ta) } else { 0.0 };
        let l = |i: usize| a[i] + (b[i] - a[i]) * f;
        let r = [l(0), l(1), l(2)];
        let v = [l(3), l(4), l(5)];
        if r.iter().chain(v.iter()).any(|x| !x.is_finite()) {
            return Ok(None);
        }
        Ok(Some((r, v)))
    }

    /// The latest recorded value of every telemetry item at or before `t`, not older than `window_s`:
    /// `(item, value, text, time received)`.
    #[allow(clippy::type_complexity)]
    pub fn telemetry_at(
        &self,
        t: Utc,
        window_s: f64,
    ) -> Result<Vec<(String, Option<f64>, Option<String>, Utc)>, StoreError> {
        if !t.0.is_finite() || !window_s.is_finite() || window_s <= 0.0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT item_id, value_real, value_text, t_rx FROM (
                SELECT item_id, value_real, value_text, t_rx,
                       row_number() OVER (PARTITION BY item_id ORDER BY t_rx DESC, rowid DESC) AS rn
                FROM telemetry WHERE t_rx <= ?1 AND t_rx > ?2
             ) WHERE rn = 1 ORDER BY item_id",
        )?;
        let rows = stmt.query_map(params![t.0, t.0 - window_s], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, Utc(r.get(3)?)))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// `(source, epoch)` of every recorded element set of `vehicle` with an epoch in the range.
    pub fn element_epochs(
        &self,
        vehicle: &str,
        from: Utc,
        to: Utc,
    ) -> Result<Vec<(String, Utc)>, StoreError> {
        let mut stmt = self.conn.prepare("SELECT DISTINCT source, epoch FROM elements WHERE vehicle = ?1 AND epoch >= ?2 AND epoch < ?3 ORDER BY epoch")?;
        let rows = stmt.query_map(params![vehicle, from.0, to.0], |r| {
            Ok((r.get::<_, String>(0)?, Utc(r.get(1)?)))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Insert records in one transaction.
    pub fn write(&mut self, records: &[Record]) -> Result<(), StoreError> {
        self.write_records(records)
    }

    fn write_records<'a>(
        &mut self,
        records: impl IntoIterator<Item = &'a Record>,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        for r in records {
            match r {
                Record::State { vehicle, source, t, frame, r_km, v_km_s, quality } => tx.prepare_cached("INSERT INTO state (vehicle, source, t_utc, frame, rx, ry, rz, vx, vy, vz, quality) VALUES (?,?,?,?,?,?,?,?,?,?,?)")?.execute(params![vehicle, source, t.0, frame, r_km[0], r_km[1], r_km[2], v_km_s[0], v_km_s[1], v_km_s[2], quality])?,
                Record::Telemetry { item_id, t_rx, value, text } => tx.prepare_cached("INSERT INTO telemetry (item_id, t_rx, value_real, value_text) VALUES (?,?,?,?)")?.execute(params![item_id, t_rx.0, value, text])?,
                Record::Elements { vehicle, source, epoch, fetched_at, blob } => tx.prepare_cached("INSERT INTO elements (vehicle, source, epoch, fetched_at, blob) SELECT ?1,?2,?3,?4,?5 WHERE NOT EXISTS (SELECT 1 FROM elements WHERE vehicle = ?1 AND source = ?2 AND fetched_at = ?4)")?.execute(params![vehicle, source, epoch.map(|e| e.0), fetched_at.0, blob])?,
                Record::Event { t, vehicle, kind, payload } => tx.prepare_cached("INSERT INTO events (t_utc, vehicle, kind, payload) VALUES (?,?,?,?)")?.execute(params![t.0, vehicle, kind, payload])?,
                Record::CwLog { t, rule, from_state, to_state, value, acked_at } => tx.prepare_cached("INSERT INTO cw_log (t_utc, rule, from_state, to_state, value, acked_at) VALUES (?,?,?,?,?,?)")?.execute(params![t.0, rule, from_state, to_state, value, acked_at.map(|a| a.0)])?,
            };
        }
        tx.commit()?;
        Ok(())
    }

    pub fn count(&self, table: &str) -> Result<i64, StoreError> {
        let t = check_table(table)?;
        Ok(self
            .conn
            .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0))?)
    }

    /// Database size in bytes as SQLite sees it (pages in use plus free pages).
    pub fn size_bytes(&self) -> Result<u64, StoreError> {
        let pages: i64 = self
            .conn
            .pragma_query_value(None, "page_count", |r| r.get(0))?;
        let size: i64 = self
            .conn
            .pragma_query_value(None, "page_size", |r| r.get(0))?;
        Ok((pages * size) as u64)
    }

    /// SQLite pages currently in use; free pages can be reused without growing the database.
    pub fn used_bytes(&self) -> Result<u64, StoreError> {
        let free: i64 = self
            .conn
            .pragma_query_value(None, "freelist_count", |r| r.get(0))?;
        let page: i64 = self
            .conn
            .pragma_query_value(None, "page_size", |r| r.get(0))?;
        Ok(self.size_bytes()?.saturating_sub((free * page) as u64))
    }

    /// Combined file lengths of the database, WAL and shared-memory sidecar.
    /// These are file lengths, not filesystem block usage.
    pub fn file_bytes(&self) -> Result<u64, StoreError> {
        let size = |path: &Path, optional: bool| -> Result<u64, StoreError> {
            match std::fs::metadata(path) {
                Ok(meta) => Ok(meta.len()),
                Err(e) if optional && e.kind() == std::io::ErrorKind::NotFound => Ok(0),
                Err(source) => Err(StoreError::Metadata {
                    path: path.to_owned(),
                    source,
                }),
            }
        };
        let mut total = size(&self.path, false)?;
        for suffix in ["-wal", "-shm"] {
            let mut name = self.path.as_os_str().to_owned();
            name.push(suffix);
            total = total.saturating_add(size(Path::new(&name), true)?);
        }
        Ok(total)
    }

    /// Delete rows older than `max_age_s` before `now`. Element sets are kept twice as long, since
    /// they are small and the only record of what the sources said. Returns rows deleted.
    pub fn prune_by_age(&mut self, now: Utc, max_age_s: f64) -> Result<usize, StoreError> {
        let cut = now.0 - max_age_s;
        let cut_elements = now.0 - 2.0 * max_age_s;
        // Don't leave half the age retention applied if a later table fails.
        let tx = self.conn.transaction()?;
        let mut n = 0;
        for (table, col, cut) in [
            ("state", "t_utc", cut),
            ("telemetry", "t_rx", cut),
            ("events", "t_utc", cut),
            ("cw_log", "t_utc", cut),
            ("elements", "fetched_at", cut_elements),
        ] {
            n += tx.execute(&format!("DELETE FROM {table} WHERE {col} < ?"), [cut])?;
        }
        tx.commit()?;
        Ok(n)
    }

    /// Delete the oldest rows of the bulky tables until used pages are within `max_bytes`,
    /// or until there is nothing bulky left to delete. Returns rows deleted.
    pub fn prune_by_size(&mut self, max_bytes: u64) -> Result<usize, StoreError> {
        let mut deleted = 0;
        // Freed pages are reused by later writes; the file does not shrink without a VACUUM.
        // Same issue as age retention. Don't commit half a pass if the second delete fails.
        loop {
            if self.used_bytes()? <= max_bytes {
                return Ok(deleted);
            }
            let tx = self.conn.transaction()?;
            let mut pass = 0;
            for (table, col) in [("telemetry", "t_rx"), ("state", "t_utc")] {
                let n: i64 =
                    tx.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
                let k = ((n as f64 * SIZE_PRUNE_FRACTION).ceil() as i64)
                    .max(1)
                    .min(n);
                if k > 0 {
                    pass += tx.execute(&format!("DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} ORDER BY {col}, rowid LIMIT ?)"), [k])?;
                }
            }
            tx.commit()?;
            if pass == 0 {
                return Ok(deleted);
            }
            deleted += pass;
        }
    }

    /// Write `table` rows with `from <= time < to` as CSV (header first) and return the row count.
    pub fn export_csv(
        &self,
        table: &str,
        from: Utc,
        to: Utc,
        out: &mut impl std::io::Write,
    ) -> Result<usize, StoreError> {
        let t = check_table(table)?;
        let time_col = match t {
            "telemetry" => "t_rx",
            "elements" => "fetched_at",
            _ => "t_utc",
        };
        let mut stmt = self.conn.prepare(&format!(
            "SELECT * FROM {t} WHERE {time_col} >= ?1 AND {time_col} < ?2 ORDER BY {time_col}"
        ))?;
        let names: Vec<String> = stmt.column_names().map(str::to_owned).collect();
        writeln!(out, "{}", names.join(","))?;
        let mut rows = stmt.query(params![from.0, to.0])?;
        let mut n = 0;
        while let Some(row) = rows.next()? {
            let cells: Vec<String> = (0..names.len())
                .map(|i| {
                    use rusqlite::types::ValueRef::{Blob, Integer, Null, Real, Text};
                    match row.get_ref(i) {
                        Ok(Null) | Err(_) => String::new(),
                        Ok(Integer(v)) => v.to_string(),
                        Ok(Real(v)) => format!("{v}"),
                        Ok(Text(v)) => csv_field(&String::from_utf8_lossy(v)),
                        Ok(Blob(v)) => format!("<{} bytes>", v.len()),
                    }
                })
                .collect();
            writeln!(out, "{}", cells.join(","))?;
            n += 1;
        }
        Ok(n)
    }
}

fn check_table(t: &str) -> Result<&'static str, StoreError> {
    TABLES
        .iter()
        .find(|k| **k == t)
        .copied()
        .ok_or_else(|| StoreError::UnknownTable(t.to_owned()))
}

/// RFC 4180 quoting: a field with a comma, quote or newline is quoted and its quotes doubled.
fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_owned()
    }
}

const SCHEMA: &str = "
CREATE TABLE state (vehicle TEXT NOT NULL, source TEXT NOT NULL, t_utc REAL NOT NULL, frame TEXT NOT NULL,
  rx REAL, ry REAL, rz REAL, vx REAL, vy REAL, vz REAL, quality TEXT NOT NULL);
CREATE INDEX state_t ON state (t_utc);
CREATE TABLE telemetry (item_id TEXT NOT NULL, t_rx REAL NOT NULL, value_real REAL, value_text TEXT);
CREATE INDEX telemetry_t ON telemetry (t_rx);
CREATE TABLE elements (vehicle TEXT NOT NULL, source TEXT NOT NULL, epoch REAL, fetched_at REAL NOT NULL, blob TEXT NOT NULL);
CREATE TABLE events (t_utc REAL NOT NULL, vehicle TEXT, kind TEXT NOT NULL, payload TEXT NOT NULL);
CREATE INDEX events_t ON events (t_utc);
CREATE TABLE cw_log (t_utc REAL NOT NULL, rule TEXT NOT NULL, from_state TEXT NOT NULL, to_state TEXT NOT NULL, value REAL, acked_at REAL);
CREATE INDEX cw_log_t ON cw_log (t_utc);
";

/// A record that could not be accepted without waiting for the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordSendError {
    Full,
    Closed,
}

// Keep the reservation with the record until it leaves the writer batch, including on error.
struct Reservation {
    used: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct PendingRecord {
    record: Record,
    _reservation: Reservation,
}

#[derive(Default)]
struct HealthState {
    accepted_records: u64,
    committed_records: u64,
    rejected_records: u64,
    failed_records: u64,
    last_success_utc: Option<Utc>,
    last_batch_failed: bool,
    storage: Option<StorageHealth>,
    retention_failed: bool,
    storage_measurement_failed: bool,
}

/// Clones share the same bounded queue and can all be closed by the recorder.
#[derive(Clone)]
pub struct RecorderSender {
    tx: Arc<Mutex<Option<SyncSender<PendingRecord>>>>,
    dropped: Arc<AtomicU64>,
    used: Arc<AtomicUsize>,
    limit: usize,
    receiver_closed: Arc<AtomicBool>,
    health: Arc<Mutex<HealthState>>,
}

/// A receiver for the bounded recording queue.
pub struct RecorderReceiver {
    rx: Receiver<PendingRecord>,
    closed: Arc<AtomicBool>,
}

impl RecorderReceiver {
    pub fn try_recv(&self) -> Result<Record, TryRecvError> {
        self.rx.try_recv().map(|pending| pending.record)
    }

    pub fn try_iter(&self) -> impl Iterator<Item = Record> + '_ {
        self.rx.try_iter().map(|pending| pending.record)
    }
}

impl Drop for RecorderReceiver {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Relaxed);
    }
}

impl RecorderSender {
    pub fn bounded(capacity: usize) -> (Self, RecorderReceiver) {
        Self::with_budget(capacity, RECORD_MEMORY_BUDGET)
    }

    fn with_budget(capacity: usize, limit: usize) -> (Self, RecorderReceiver) {
        let (tx, rx) = sync_channel(capacity);
        let closed = Arc::new(AtomicBool::new(false));
        (
            Self {
                tx: Arc::new(Mutex::new(Some(tx))),
                dropped: Arc::new(AtomicU64::new(0)),
                used: Arc::new(AtomicUsize::new(0)),
                limit,
                receiver_closed: Arc::clone(&closed),
                health: Arc::new(Mutex::new(HealthState::default())),
            },
            RecorderReceiver { rx, closed },
        )
    }

    /// Offer one record without waiting for capacity. A full queue drops the new arrival.
    pub fn try_send(&self, record: Record) -> Result<(), RecordSendError> {
        let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let tx = guard.as_ref().ok_or(RecordSendError::Closed)?;
        if self.receiver_closed.load(Ordering::Relaxed) {
            return Err(RecordSendError::Closed);
        }

        let mut health = self.health.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = record.retained_bytes();
        // Producers are serialised here; the receiver can only release reservations.
        if bytes > self.limit.saturating_sub(self.used.load(Ordering::Relaxed)) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            health.rejected_records = health.rejected_records.saturating_add(1);
            return Err(RecordSendError::Full);
        }
        self.used.fetch_add(bytes, Ordering::Relaxed);
        let pending = PendingRecord {
            record,
            _reservation: Reservation {
                used: Arc::clone(&self.used),
                bytes,
            },
        };
        match tx.try_send(pending) {
            Ok(()) => {
                health.accepted_records = health.accepted_records.saturating_add(1);
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                health.rejected_records = health.rejected_records.saturating_add(1);
                Err(RecordSendError::Full)
            }
            Err(TrySendError::Disconnected(_)) => Err(RecordSendError::Closed),
        }
    }

    /// Show the live recorder state without touching SQLite or the filesystem.
    pub fn health(&self) -> RecorderHealth {
        let tx = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        let health = self.health.lock().unwrap_or_else(|e| e.into_inner());
        let status = if tx.is_none() || self.receiver_closed.load(Ordering::Relaxed) {
            RecorderStatus::Unavailable
        } else if health.rejected_records > 0
            || health.failed_records > 0
            || health.retention_failed
            || health.storage_measurement_failed
            || health.storage.is_some_and(|s| {
                s.used_bytes > s.target_bytes || s.file_bytes > s.target_bytes
            })
        {
            // Still a gap even if the next write works. Leave it showing.
            RecorderStatus::Degraded
        } else {
            RecorderStatus::Active
        };
        RecorderHealth {
            status,
            accepted_records: health.accepted_records,
            committed_records: health.committed_records,
            rejected_records: health.rejected_records,
            failed_records: health.failed_records,
            last_success_utc: health.last_success_utc,
            last_batch_failed: health.last_batch_failed,
            pending_bytes: self.used.load(Ordering::Relaxed),
            memory_budget_bytes: self.limit,
            storage: health.storage,
            retention_failed: health.retention_failed,
            storage_measurement_failed: health.storage_measurement_failed,
        }
    }

    fn close(&self) {
        let _ = self.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

/// Handle to the writer thread. Dropping it flushes and stops the thread.
pub struct Recorder {
    path: PathBuf,
    tx: RecorderSender,
    thread: Option<JoinHandle<()>>,
}

impl Recorder {
    /// Start the writer thread. `retention_s` and `max_bytes` are applied at start and hourly.
    pub fn start(mut store: Store, retention_s: f64, max_bytes: u64) -> Self {
        let path = store.path().to_owned();
        let (tx, rx) = RecorderSender::bounded(RECORD_QUEUE_CAPACITY);
        let dropped = Arc::clone(&tx.dropped);
        let health = Arc::clone(&tx.health);
        let thread = std::thread::Builder::new()
            .name("recorder".into())
            .spawn(move || {
                run_writer(&mut store, &rx, &dropped, &health, retention_s, max_bytes)
            })
            .expect("spawn recorder thread");
        Self {
            path,
            tx,
            thread: Some(thread),
        }
    }

    /// The database being written, for readers.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn health(&self) -> RecorderHealth {
        self.tx.health()
    }

    /// A sender for the engine, shared with the recorder.
    pub fn sender(&self) -> RecorderSender {
        self.tx.clone()
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        // Ok, close the actual sender before joining. Dropping just our copy isn't enough.
        self.tx.close();
        if let Some(t) = self.thread.take()
            && t.join().is_err()
        {
            tracing::error!("recorder thread panicked; recording may be incomplete");
        }
    }
}

// Hmmm, one retry for a temporary lock. Don't keep trying on a broken or full disk.
fn retry_busy(mut write: impl FnMut() -> Result<(), StoreError>) -> Result<(), StoreError> {
    match write() {
        Err(StoreError::Sql(rusqlite::Error::SqliteFailure(err, _)))
            if matches!(
                err.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ) =>
        {
            tracing::warn!("recording database busy; retrying batch");
            std::thread::sleep(WRITE_RETRY_DELAY);
            write()
        }
        result => result,
    }
}

fn run_writer(
    store: &mut Store,
    rx: &RecorderReceiver,
    dropped: &AtomicU64,
    health: &Mutex<HealthState>,
    retention_s: f64,
    max_bytes: u64,
) {
    let mut buf: Vec<PendingRecord> = Vec::new();
    let mut last_commit = Instant::now();
    let mut last_retention: Option<Instant> = None;
    loop {
        let wait = Duration::from_secs_f64(
            (COMMIT_EVERY_S - last_commit.elapsed().as_secs_f64()).max(0.0),
        );
        let closed = match rx.rx.recv_timeout(wait) {
            Ok(r) => {
                buf.push(r);
                false
            }
            Err(RecvTimeoutError::Timeout) => false,
            Err(RecvTimeoutError::Disconnected) => true,
        };
        if closed
            || buf.len() >= COMMIT_MAX_RECORDS
            || last_commit.elapsed().as_secs_f64() >= COMMIT_EVERY_S
        {
            if !buf.is_empty() {
                let result = retry_busy(|| store.write_records(buf.iter().map(|p| &p.record)));
                if let Err(e) = &result {
                    tracing::error!(error = %e, dropped = buf.len(), "recording failed; these records are lost");
                }
                let now = Utc::now().ok();
                {
                    let mut state = health.lock().unwrap_or_else(|e| e.into_inner());
                    if result.is_ok() {
                        state.committed_records =
                            state.committed_records.saturating_add(buf.len() as u64);
                        state.last_batch_failed = false;
                        if let Some(now) = now {
                            state.last_success_utc = Some(now);
                        }
                    } else {
                        state.failed_records =
                            state.failed_records.saturating_add(buf.len() as u64);
                        state.last_batch_failed = true;
                    }
                }
                buf.clear();
            }
            let lost = dropped.swap(0, Ordering::Relaxed);
            if lost > 0 {
                tracing::warn!(
                    dropped = lost,
                    "recording queue or memory limit reached; records lost"
                );
            }
            last_commit = Instant::now();
        }
        if last_retention.is_none_or(|t| t.elapsed().as_secs_f64() >= RETENTION_EVERY_S)
            && let Ok(now) = Utc::now()
        {
            last_retention = Some(Instant::now());
            let mut retention_failed = false;
            match store.prune_by_age(now, retention_s) {
                Ok(n) if n > 0 => tracing::info!(by_age = n, "retention pruned rows"),
                Err(e) => {
                    retention_failed = true;
                    tracing::error!(error = %e, "age retention failed");
                }
                _ => {}
            }
            match store.prune_by_size(max_bytes) {
                Ok(n) if n > 0 => tracing::info!(by_size = n, "retention pruned rows"),
                Err(e) => {
                    retention_failed = true;
                    tracing::error!(error = %e, "size retention failed");
                }
                _ => {}
            }
            // Ok so used pages and what's actually on disk aren't quite the same thing.
            let storage = match (store.used_bytes(), store.size_bytes(), store.file_bytes()) {
                (Ok(used), Ok(allocated), Ok(files)) => {
                    tracing::debug!(
                        used_bytes = used,
                        allocated_bytes = allocated,
                        file_bytes = files,
                        target_bytes = max_bytes,
                        "recording storage"
                    );
                    if used > max_bytes {
                        tracing::warn!(
                            used_bytes = used,
                            target_bytes = max_bytes,
                            "recording size target not met"
                        );
                    }
                    if files > max_bytes {
                        tracing::warn!(
                            file_bytes = files,
                            target_bytes = max_bytes,
                            "recording files exceed size target; includes WAL and reusable pages"
                        );
                    }
                    Some(StorageHealth {
                        sampled_at: now,
                        used_bytes: used,
                        allocated_bytes: allocated,
                        file_bytes: files,
                        target_bytes: max_bytes,
                    })
                }
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => {
                    tracing::error!(error = %e, "recording storage measurement failed");
                    None
                }
            };
            let mut state = health.lock().unwrap_or_else(|e| e.into_inner());
            state.retention_failed = retention_failed;
            state.storage_measurement_failed = storage.is_none();
            // Keep the old sample? yes, just flag it as stale.
            if storage.is_some() {
                state.storage = storage;
            }
        }
        if closed {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::open(&dir.path().join("sub/dir/mctl.db")).unwrap();
        (dir, s)
    }

    fn state(t: f64) -> Record {
        Record::State {
            vehicle: "iss".into(),
            source: "OEM".into(),
            t: Utc(t),
            frame: "GCRF",
            r_km: [7000.0, 1.0, 2.0],
            v_km_s: [0.0, 7.5, 0.0],
            quality: "PRED".into(),
        }
    }

    fn tel(t: f64, v: Option<f64>, text: Option<&str>) -> Record {
        Record::Telemetry {
            item_id: "USLAB000058".into(),
            t_rx: Utc(t),
            value: v,
            text: text.map(str::to_owned),
        }
    }

    #[test]
    fn creates_the_database_in_wal_mode_with_every_table() {
        let (_d, s) = store();
        let mode: String = s
            .conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        for t in TABLES {
            assert_eq!(s.count(t).unwrap(), 0, "{t}");
        }
    }

    #[test]
    fn reopening_keeps_data_and_a_foreign_schema_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("a.db");
        let mut s = Store::open(&p).unwrap();
        s.write(&[state(1.0)]).unwrap();
        drop(s);
        let s = Store::open(&p).unwrap();
        assert_eq!(s.count("state").unwrap(), 1);
        s.conn.pragma_update(None, "user_version", 99).unwrap();
        drop(s);
        match Store::open(&p) {
            Err(StoreError::Version { found: 99, .. }) => {}
            other => panic!("expected a version error, got {:?}", other.map(|_| ())),
        }
    }

    #[test]
    fn a_foreign_database_is_left_in_its_original_journal_mode() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("foreign.db");
        let conn = Connection::open(&p).unwrap();
        conn.pragma_update(None, "journal_mode", "DELETE").unwrap();
        conn.execute_batch("CREATE TABLE other (value TEXT); INSERT INTO other VALUES ('keep');")
            .unwrap();
        drop(conn);

        assert!(matches!(
            Store::open(&p),
            Err(StoreError::Version { found: 0, .. })
        ));

        let conn = Connection::open(&p).unwrap();
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        let value: String = conn
            .query_row("SELECT value FROM other", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
        assert_eq!(value, "keep");
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn a_failed_schema_transaction_rolls_back_version_and_tables() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("failed.db");
        let mut conn = Connection::open(&p).unwrap();
        {
            let tx = conn.transaction().unwrap();
            tx.execute_batch(SCHEMA).unwrap();
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)
                .unwrap();
            assert!(
                tx.execute_batch("CREATE TABLE state (duplicate INTEGER);")
                    .is_err()
            );
            // No commit.
        }
        assert!(!Store::has_tables(&conn).unwrap());
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        drop(conn);
        assert!(Store::open(&p).is_ok());
    }

    #[test]
    fn a_non_database_file_is_an_error_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x.db");
        std::fs::write(
            &p,
            b"this is not sqlite, it is some other file of the user's",
        )
        .unwrap();
        assert!(Store::open(&p).is_err());
        assert!(
            std::fs::read(&p)
                .unwrap()
                .starts_with(b"this is not sqlite"),
            "the file is left alone"
        );
    }

    #[test]
    fn every_record_kind_round_trips_into_its_table() {
        let (_d, mut s) = store();
        s.write(&[
            state(10.0),
            tel(10.0, Some(749.0), None),
            tel(11.0, None, Some("ON")),
            Record::Elements {
                vehicle: "iss".into(),
                source: "GP".into(),
                epoch: Some(Utc(9.0)),
                fetched_at: Utc(10.0),
                blob: "{\"a\":1}".into(),
            },
            Record::Event {
                t: Utc(10.0),
                vehicle: Some("iss".into()),
                kind: "source".into(),
                payload: "{}".into(),
            },
            Record::CwLog {
                t: Utc(10.0),
                rule: "r".into(),
                from_state: "NOM".into(),
                to_state: "WARN".into(),
                value: Some(1.5),
                acked_at: None,
            },
        ])
        .unwrap();
        assert_eq!(
            [
                s.count("state"),
                s.count("telemetry"),
                s.count("elements"),
                s.count("events"),
                s.count("cw_log")
            ]
            .map(Result::unwrap),
            [1, 2, 1, 1, 1]
        );
        let (v, txt): (Option<f64>, Option<String>) = s
            .conn
            .query_row(
                "SELECT value_real, value_text FROM telemetry WHERE t_rx = 11",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (v, txt.as_deref()),
            (None, Some("ON")),
            "text and numeric values stay distinct"
        );
    }

    #[test]
    fn a_failed_batch_leaves_nothing_behind() {
        let (_d, mut s) = store();
        s.conn.execute_batch("DROP TABLE telemetry;").unwrap();
        assert!(s.write(&[state(1.0), tel(1.0, Some(1.0), None)]).is_err());
        assert_eq!(s.count("state").unwrap(), 0, "the transaction rolled back");
    }

    #[test]
    fn age_retention_deletes_old_rows_and_keeps_elements_twice_as_long() {
        let (_d, mut s) = store();
        let day = 86_400.0;
        let now = Utc(100.0 * day);
        let el = |t| Record::Elements {
            vehicle: "iss".into(),
            source: "GP".into(),
            epoch: None,
            fetched_at: Utc(t),
            blob: "x".into(),
        };
        s.write(&[
            state(now.0 - 40.0 * day),
            state(now.0 - 10.0 * day),
            tel(now.0 - 31.0 * day, Some(1.0), None),
            tel(now.0 - 1.0, Some(1.0), None),
            el(now.0 - 45.0 * day),
            el(now.0 - 70.0 * day),
        ])
        .unwrap();
        let n = s.prune_by_age(now, 30.0 * day).unwrap();
        assert_eq!(
            n, 3,
            "old state, old telemetry, and the 70-day-old element set"
        );
        assert_eq!(
            [
                s.count("state").unwrap(),
                s.count("telemetry").unwrap(),
                s.count("elements").unwrap()
            ],
            [1, 1, 1]
        );
    }

    #[test]
    fn age_retention_rolls_back_if_a_later_table_cannot_be_pruned() {
        let (_d, mut s) = store();
        s.write(&[state(1.0), tel(1.0, Some(1.0), None)]).unwrap();
        s.conn
            .execute_batch(
                "CREATE TRIGGER reject_expiry BEFORE DELETE ON telemetry
             BEGIN SELECT RAISE(ABORT, 'fixture blocked'); END;",
            )
            .unwrap();
        assert!(s.prune_by_age(Utc(100.0), 10.0).is_err());
        assert_eq!(s.count("state").unwrap(), 1);
        assert_eq!(s.count("telemetry").unwrap(), 1);
        s.conn.execute_batch("DROP TRIGGER reject_expiry").unwrap();
        assert_eq!(s.prune_by_age(Utc(100.0), 10.0).unwrap(), 2);
        assert_eq!(s.count("state").unwrap(), 0);
        assert_eq!(s.count("telemetry").unwrap(), 0);
    }

    #[test]
    fn size_retention_rolls_back_a_failed_pass() {
        let (_d, mut s) = store();
        s.write(&[state(1.0), tel(1.0, Some(1.0), None)]).unwrap();
        s.conn
            .execute_batch(
                "CREATE TRIGGER refuse_state_delete BEFORE DELETE ON state
                 BEGIN SELECT RAISE(ABORT, 'no'); END;",
            )
            .unwrap();
        assert!(s.prune_by_size(0).is_err());
        assert_eq!(s.count("telemetry").unwrap(), 1);
        assert_eq!(s.count("state").unwrap(), 1);
        s.conn
            .execute_batch("DROP TRIGGER refuse_state_delete")
            .unwrap();
        assert_eq!(s.prune_by_size(0).unwrap(), 2);
        assert_eq!(s.count("telemetry").unwrap(), 0);
        assert_eq!(s.count("state").unwrap(), 0);
        // Even an empty database needs its own schema pages.
        assert!(s.used_bytes().unwrap() > 0);
    }

    #[test]
    fn size_usage_distinguishes_allocated_pages_and_files() {
        let (_d, mut s) = store();
        let payload = "x".repeat(1024);
        let rows: Vec<Record> = (0..1000)
            .map(|i| tel(f64::from(i), None, Some(&payload)))
            .collect();
        s.write(&rows).unwrap();
        let allocated = s.size_bytes().unwrap();
        let used_before = s.used_bytes().unwrap();
        assert!(used_before <= allocated);
        s.prune_by_size(0).unwrap();
        assert_eq!(s.size_bytes().unwrap(), allocated);
        assert!(s.used_bytes().unwrap() < used_before);
        let mut expected = std::fs::metadata(s.path()).unwrap().len();
        for suffix in ["-wal", "-shm"] {
            let mut name = s.path().as_os_str().to_owned();
            name.push(suffix);
            if let Ok(meta) = std::fs::metadata(Path::new(&name)) {
                expected += meta.len();
            }
        }
        assert_eq!(s.file_bytes().unwrap(), expected);
    }

    #[test]
    fn size_retention_removes_the_oldest_bulky_rows_first() {
        let (_d, mut s) = store();
        let rows: Vec<Record> = (0..20_000)
            .map(|i| tel(f64::from(i), Some(f64::from(i)), None))
            .collect();
        s.write(&rows).unwrap();
        let before = s.size_bytes().unwrap();
        let limit = before / 2;
        let n = s.prune_by_size(limit).unwrap();
        assert!(n > 0);
        let oldest: f64 = s
            .conn
            .query_row("SELECT min(t_rx) FROM telemetry", [], |r| r.get(0))
            .unwrap();
        assert!(
            oldest > 0.0,
            "the oldest rows went first: min is now {oldest}"
        );
        let newest: f64 = s
            .conn
            .query_row("SELECT max(t_rx) FROM telemetry", [], |r| r.get(0))
            .unwrap();
        assert_eq!(newest, 19_999.0);
        assert_eq!(
            s.prune_by_size(u64::MAX).unwrap(),
            0,
            "under the limit deletes nothing"
        );
    }

    #[test]
    fn csv_export_is_ranged_quoted_and_rejects_unknown_tables() {
        let (_d, mut s) = store();
        s.write(&[
            tel(1.0, Some(1.5), None),
            tel(2.0, None, Some("a,\"b\"")),
            tel(3.0, Some(3.0), None),
        ])
        .unwrap();
        let mut out = Vec::new();
        let n = s
            .export_csv("telemetry", Utc(1.0), Utc(3.0), &mut out)
            .unwrap();
        assert_eq!(n, 2, "to is exclusive");
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "item_id,t_rx,value_real,value_text");
        assert_eq!(lines[1], "USLAB000058,1,1.5,");
        assert_eq!(lines[2], "USLAB000058,2,,\"a,\"\"b\"\"\"");
        assert!(
            matches!(
                s.export_csv("sqlite_master", Utc(0.0), Utc(1.0), &mut Vec::new()),
                Err(StoreError::UnknownTable(_))
            ),
            "no arbitrary table names reach the SQL"
        );
        assert!(matches!(
            s.count("x; DROP TABLE state"),
            Err(StoreError::UnknownTable(_))
        ));
    }

    #[test]
    fn recorder_health_counts_pressure_without_forgetting_the_loss() {
        let (tx, rx) = RecorderSender::bounded(1);
        assert_eq!(tx.health().status, RecorderStatus::Active);
        assert_eq!(tx.try_send(state(1.0)), Ok(()));
        assert_eq!(tx.try_send(state(2.0)), Err(RecordSendError::Full));
        let h = tx.health();
        assert_eq!(h.status, RecorderStatus::Degraded);
        assert_eq!(h.accepted_records, 1);
        assert_eq!(h.rejected_records, 1);
        assert!(h.pending_bytes > 0);
        rx.try_recv().unwrap();
        assert_eq!(tx.try_send(state(3.0)), Ok(()));
        assert_eq!(tx.health().rejected_records, 1);
        assert_eq!(tx.health().status, RecorderStatus::Degraded);
        drop(rx);
        assert_eq!(tx.health().status, RecorderStatus::Unavailable);
    }

    #[test]
    fn recorder_health_reports_failed_batches() {
        let (_d, s) = store();
        s.conn.execute_batch("DROP TABLE telemetry").unwrap();
        let rec = Recorder::start(s, 30.0 * 86_400.0, u64::MAX);
        let tx = rec.sender();
        tx.try_send(tel(Utc::now().unwrap().0, Some(1.0), None))
            .unwrap();
        drop(rec);
        let h = tx.health();
        assert_eq!(h.status, RecorderStatus::Unavailable);
        assert_eq!(h.accepted_records, 1);
        assert_eq!(h.committed_records, 0);
        assert_eq!(h.failed_records, 1);
        assert_eq!(h.pending_bytes, 0);
        assert!(h.last_batch_failed);
        assert!(h.retention_failed);
        assert!(h.last_success_utc.is_none());
    }

    #[test]
    fn memory_budget_includes_records_already_in_the_writer_batch() {
        let sample = state(1.0);
        let bytes = sample.retained_bytes();
        let (tx, rx) = RecorderSender::with_budget(4, bytes);
        assert_eq!(tx.try_send(sample), Ok(()));
        let pending = rx.rx.try_recv().unwrap();
        assert_eq!(tx.used.load(Ordering::Relaxed), bytes);
        assert_eq!(tx.try_send(state(2.0)), Err(RecordSendError::Full));
        drop(pending);
        assert_eq!(tx.used.load(Ordering::Relaxed), 0);
        assert_eq!(tx.try_send(state(3.0)), Ok(()));
        assert_eq!(rx.try_recv().unwrap(), state(3.0));
        assert_eq!(tx.used.load(Ordering::Relaxed), 0);
        assert_eq!(tx.dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn oversized_records_are_rejected_and_a_closed_receiver_is_detected() {
        let (tx, rx) = RecorderSender::with_budget(4, 1024);
        let large = Record::Elements {
            vehicle: "iss".into(),
            source: "GP".into(),
            epoch: None,
            fetched_at: Utc(1.0),
            blob: String::with_capacity(4096),
        };
        assert_eq!(tx.try_send(large), Err(RecordSendError::Full));
        assert_eq!(tx.used.load(Ordering::Relaxed), 0);
        assert_eq!(tx.try_send(state(1.0)), Ok(()));
        drop(rx);
        assert_eq!(tx.used.load(Ordering::Relaxed), 0);
        assert_eq!(tx.try_send(state(2.0)), Err(RecordSendError::Closed));
    }

    #[test]
    fn a_temporary_database_lock_retries_the_batch_once() {
        let (_d, mut s) = store();
        let locker = Connection::open(s.path()).unwrap();
        locker.execute_batch("BEGIN IMMEDIATE").unwrap();
        s.conn.busy_timeout(Duration::ZERO).unwrap();
        let mut attempts = 0;
        retry_busy(|| {
            attempts += 1;
            let result = s.write(&[state(1.0)]);
            if attempts == 1 {
                assert!(result.is_err());
                locker.execute_batch("ROLLBACK").unwrap();
            }
            result
        })
        .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(s.count("state").unwrap(), 1);
    }

    #[test]
    fn persistent_locks_and_other_failures_do_not_loop() {
        let (_d, mut s) = store();
        let locker = Connection::open(s.path()).unwrap();
        locker.execute_batch("BEGIN IMMEDIATE").unwrap();
        s.conn.busy_timeout(Duration::ZERO).unwrap();
        let mut attempts = 0;
        assert!(
            retry_busy(|| {
                attempts += 1;
                s.write(&[state(1.0)])
            })
            .is_err()
        );
        assert_eq!(attempts, 2);
        locker.execute_batch("ROLLBACK").unwrap();
        assert_eq!(s.count("state").unwrap(), 0);
        s.conn.execute_batch("DROP TABLE state").unwrap();
        attempts = 0;
        assert!(
            retry_busy(|| {
                attempts += 1;
                s.write(&[state(1.0)])
            })
            .is_err()
        );
        assert_eq!(attempts, 1);
    }

    #[test]
    fn bounded_queue_rejects_new_records_and_recovers_when_drained() {
        let (tx, rx) = RecorderSender::bounded(2);
        let clone = tx.clone();
        let first = state(1.0);
        let second = state(2.0);
        let third = state(3.0);
        let first_copy = first.clone();
        let second_copy = second.clone();
        let expected_bytes = first_copy.retained_bytes() + second_copy.retained_bytes();
        assert_eq!(tx.try_send(first_copy), Ok(()));
        assert_eq!(clone.try_send(second_copy), Ok(()));
        assert_eq!(tx.try_send(third.clone()), Err(RecordSendError::Full));
        assert_eq!(tx.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(tx.used.load(Ordering::Relaxed), expected_bytes);
        assert_eq!(rx.try_recv().unwrap(), first);
        assert_eq!(clone.try_send(third.clone()), Ok(()));
        tx.close();
        assert_eq!(clone.try_send(state(4.0)), Err(RecordSendError::Closed));
        assert_eq!(rx.try_recv().unwrap(), second);
        assert_eq!(rx.try_recv().unwrap(), third);
        assert_eq!(
            rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Disconnected)
        );
    }

    #[test]
    fn the_recorder_thread_commits_and_flushes_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("r.db");
        let rec = Recorder::start(Store::open(&p).unwrap(), 30.0 * 86_400.0, u64::MAX);
        let tx = rec.sender();
        let now = Utc::now().unwrap();
        for i in 0..50 {
            tx.try_send(tel(now.0 + f64::from(i), Some(f64::from(i)), None))
                .unwrap();
        }
        // Deliberately keep a sender alive. The recorder still has to stop.
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let join = std::thread::spawn(move || {
            drop(rec);
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("recorder didn't shut down with a sender still alive");
        join.join().unwrap();
        assert_eq!(
            tx.try_send(tel(now.0, None, None)),
            Err(RecordSendError::Closed)
        );
        let h = tx.health();
        assert_eq!(h.status, RecorderStatus::Unavailable);
        assert_eq!(h.accepted_records, 50);
        assert_eq!(h.committed_records, 50);
        assert_eq!(h.failed_records, 0);
        assert_eq!(h.rejected_records, 0);
        assert_eq!(h.pending_bytes, 0);
        assert!(h.last_success_utc.is_some());
        assert!(h.storage.is_some());
        let s = Store::open(&p).unwrap();
        assert_eq!(
            s.count("telemetry").unwrap(),
            50,
            "nothing queued is lost on shutdown"
        );
    }

    #[test]
    fn states_read_back_per_source_thinned_and_ordered() {
        let (_d, mut s) = store();
        let rows: Vec<Record> = (0..1000)
            .flat_map(|i| {
                let t = f64::from(i);
                ["OEM", "GP/SGP4"].map(|src| Record::State {
                    vehicle: "iss".into(),
                    source: src.into(),
                    t: Utc(t),
                    frame: "GCRF",
                    r_km: [t, 0.0, 0.0],
                    v_km_s: [0.0; 3],
                    quality: "PRED".into(),
                })
            })
            .collect();
        s.write(&rows).unwrap();
        s.write(&[Record::State {
            vehicle: "hubble".into(),
            source: "GP/SGP4".into(),
            t: Utc(5.0),
            frame: "GCRF",
            r_km: [9.0; 3],
            v_km_s: [0.0; 3],
            quality: "PRED".into(),
        }])
        .unwrap();
        let got = s.states("iss", Utc(100.0), Utc(900.0), 100).unwrap();
        assert!(
            got.iter().all(|r| r.t.0 >= 100.0 && r.t.0 < 900.0),
            "range is [from, to)"
        );
        let oem = got.iter().filter(|r| r.source == "OEM").count();
        assert!(
            (80..=100).contains(&oem),
            "thinned to about 100 per source, got {oem}"
        );
        assert!(
            got.windows(2).all(|w| w[0].t.0 <= w[1].t.0),
            "ordered by time"
        );
        assert!(
            got.iter().all(|r| r.r_km[0] != 9.0),
            "other vehicles are not mixed in"
        );
        assert_eq!(
            s.states("iss", Utc(2000.0), Utc(3000.0), 10).unwrap().len(),
            0
        );
    }

    #[test]
    fn an_element_set_is_stored_once_however_often_it_is_offered_and_epochs_read_back() {
        let (_d, mut s) = store();
        let el = |f: f64| Record::Elements {
            vehicle: "iss".into(),
            source: "GP/SGP4".into(),
            epoch: Some(Utc(f)),
            fetched_at: Utc(f + 1.0),
            blob: "x".into(),
        };
        s.write(&[el(10.0), el(10.0)]).unwrap();
        s.write(&[el(10.0), el(20.0)]).unwrap();
        assert_eq!(
            s.count("elements").unwrap(),
            2,
            "same (vehicle, source, fetched_at) is one row"
        );
        let e = s.element_epochs("iss", Utc(0.0), Utc(100.0)).unwrap();
        assert_eq!(
            e,
            vec![
                ("GP/SGP4".to_owned(), Utc(10.0)),
                ("GP/SGP4".to_owned(), Utc(20.0))
            ]
        );
    }

    #[test]
    fn a_read_only_open_refuses_a_missing_or_foreign_database() {
        let dir = tempfile::tempdir().unwrap();
        assert!(Store::open_readonly(&dir.path().join("none.db")).is_err());
        let p = dir.path().join("a.db");
        drop(Store::open(&p).unwrap());
        let ro = Store::open_readonly(&p).unwrap();
        assert_eq!(ro.count("state").unwrap(), 0);
    }

    #[test]
    fn replay_rejects_wrong_frames_and_resolves_timestamp_ties() {
        let (_d, mut s) = store();
        let sample = |t, x, frame| Record::State {
            vehicle: "iss".into(),
            source: "OEM".into(),
            t: Utc(t),
            frame,
            r_km: [x, 0.0, 0.0],
            v_km_s: [0.0; 3],
            quality: "PRED".into(),
        };
        s.write(&[
            sample(10.0, 1.0, "GCRF"),
            sample(10.0, 2.0, "GCRF"),
            sample(11.0, 3.0, "ITRF"),
            sample(12.0, 4.0, "GCRF"),
            sample(99.0, 5.0, "ITRF"),
        ])
        .unwrap();
        assert_eq!(
            s.replay_span("iss", "OEM").unwrap(),
            Some((Utc(10.0), Utc(12.0)))
        );
        assert_eq!(s.replay_span("iss", "UNKNOWN").unwrap(), None);
        let at = |t| s.state_at("iss", "OEM", Utc(t), 5.0).unwrap();
        assert_eq!(at(10.0).unwrap().0[0], 2.0);
        assert!(at(10.5).is_none());
        assert!(at(11.0).is_none());
        assert!(at(11.5).is_none());
        assert_eq!(at(12.0).unwrap().0[0], 4.0);
        assert!(at(f64::NAN).is_none());
        assert!(
            s.state_at("iss", "OEM", Utc(10.0), -1.0)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn replay_telemetry_uses_the_last_inserted_value_at_the_same_time() {
        let (_d, mut s) = store();
        s.write(&[
            tel(1.0, Some(1.0), None),
            tel(2.0, Some(2.0), None),
            tel(2.0, None, Some("ON")),
            tel(3.0, Some(3.0), None),
        ])
        .unwrap();
        let rows = s.telemetry_at(Utc(2.0), 10.0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, None);
        assert_eq!(rows[0].2.as_deref(), Some("ON"));
        assert_eq!(rows[0].3, Utc(2.0));
        assert!(s.telemetry_at(Utc(2.0), 0.0).unwrap().is_empty());
    }

    #[test]
    fn replay_queries_interpolate_across_samples_and_refuse_gaps() {
        let (_d, mut store) = store();
        let st = |t: f64, x: f64| Record::State {
            vehicle: "iss".into(),
            source: "OEM".into(),
            t: Utc(t),
            frame: "GCRF",
            r_km: [x, 0.0, 0.0],
            v_km_s: [0.0, x / 1000.0, 0.0],
            quality: "PRED".into(),
        };
        let mut batch = vec![st(100.0, 7000.0), st(101.0, 7010.0), st(500.0, 8000.0)];
        batch.push(Record::Telemetry {
            item_id: "A".into(),
            t_rx: Utc(100.0),
            value: Some(1.0),
            text: None,
        });
        batch.push(Record::Telemetry {
            item_id: "A".into(),
            t_rx: Utc(105.0),
            value: Some(2.0),
            text: None,
        });
        batch.push(Record::Telemetry {
            item_id: "B".into(),
            t_rx: Utc(50.0),
            value: None,
            text: Some("open".into()),
        });
        store.write(&batch).unwrap();
        let ro = Store::open_readonly(store.path()).unwrap();
        assert_eq!(
            ro.state_span("iss").unwrap(),
            Some((Utc(100.0), Utc(500.0)))
        );
        assert_eq!(ro.state_span("nobody").unwrap(), None);
        let (r, v) = ro.state_at("iss", "OEM", Utc(100.5), 5.0).unwrap().unwrap();
        assert_eq!(r[0], 7005.0);
        assert!((v[1] - 7.005).abs() < 1e-12);
        assert!(
            ro.state_at("iss", "OEM", Utc(300.0), 5.0)
                .unwrap()
                .is_none(),
            "a gap is not bridged"
        );
        assert!(
            ro.state_at("iss", "GP/SGP4", Utc(100.5), 5.0)
                .unwrap()
                .is_none()
        );
        assert!(
            ro.state_at("iss", "OEM", Utc(99.0), 5.0).unwrap().is_none(),
            "before the first sample"
        );
        let mut t = ro.telemetry_at(Utc(104.0), 600.0).unwrap();
        t.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            t[0].1,
            Some(1.0),
            "the value in force at 104 s is the one received at 100 s"
        );
        assert_eq!(t[1].2.as_deref(), Some("open"));
        assert_eq!(
            ro.telemetry_at(Utc(104.0), 30.0).unwrap().len(),
            1,
            "B is outside the window"
        );
    }
}
