//! Optional local, read-only export of the engine snapshot. No commanding spacecraft.
use mctl_core::bus::Bus;
use mctl_core::world::{ClockMode, World};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::time::{Duration, Instant};

const MAX_HEADER: usize = 8192;
const TIMEOUT: Duration = Duration::from_secs(2);

// Dec 2026: SQLite is handy for playback but it isn't the current engine state. Export the
// published snapshot instead, and leave the recorder out of the way.
fn snapshot(world: &World, offline: bool) -> Value {
    // A running clock doesn't mean the observations are fresh. Leave the source status and age
    // in the response so clients can make that distinction themselves.
    let mode = match world.clock.mode {
        ClockMode::Live if offline => "offline",
        ClockMode::Live => "live",
        ClockMode::Sim => "simulated",
        ClockMode::Replay => "replay",
    };
    // Small enough for the first local clients. If the catalogue grows, add paging rather
    // than sending the whole solar system in one lump.
    let vehicles: Vec<_> = world.vehicles.iter().take(128).map(|v| {
        let solution = v.solution.as_ref().map(|s| json!({
            "source": s.source,
            "quality": s.quality,
            "position_gcrf_km": [s.state_gcrf.r[0], s.state_gcrf.r[1], s.state_gcrf.r[2]],
            "velocity_gcrf_km_s": [s.state_gcrf.v[0], s.state_gcrf.v[1], s.state_gcrf.v[2]],
            "latitude_deg": s.geodetic.lat_deg,
            "longitude_deg": s.geodetic.lon_deg,
            "altitude_km": s.geodetic.alt_km,
        }));
        json!({
            "id": v.id, "name": v.name, "norad": v.norad,
            "solution": solution, "sources": v.sources
        })
    }).collect();
    let telemetry = world.telemetry.as_ref().map(|t| {
        let items: Vec<_> = t.items.iter().take(512).map(|i| json!({
            "id": i.id, "label": i.label, "group": i.group,
            "units": i.units, "value": i.value, "text": i.text,
            "received_utc_s": i.rx.0, "age_s": i.age_s,
            "stale": t.is_stale(i, 30.0),
        })).collect();
        json!({"health": t.health, "feed_age_s": t.feed_age_s,
            "signal_lost": t.signal_lost(), "items": items})
    });
    json!({
        "schema": "mctl.snapshot.v1", "producer": "mctl",
        "clock_mode": mode, "clock_paused": world.clock.paused,
        "utc_s": world.t.0, "sequence": world.seq,
        "vehicles": vehicles, "telemetry": telemetry,
    })
}

fn route(header: &str, port: u16) -> Option<&'static str> {
    // Only local reads for now. The Host check also stops an unrelated site name being
    // accepted just because its DNS happens to point here.
    let mut lines = header.split("\r\n");
    let first = lines.next()?;
    let mut host = lines.filter_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("host").then_some(value.trim())
    });
    let accepted = host.next()?;
    if accepted != format!("127.0.0.1:{port}") && accepted != format!("localhost:{port}") {
        return None;
    }
    if host.next().is_some() {
        return None;
    }
    match first {
        "GET /api/v1/snapshot HTTP/1.1" => Some("snapshot"),
        "GET /api/v1/health HTTP/1.1" => Some("health"),
        _ => None,
    }
}

fn handle(mut stream: TcpStream, bus: &Bus, port: u16, offline: bool) -> std::io::Result<()> {
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    let started = Instant::now();
    let mut header = Vec::new();
    let mut buf = [0u8; 512];
    while header.len() < MAX_HEADER && started.elapsed() < TIMEOUT {
        let n = stream.read(&mut buf)?;
        if n == 0 { return Ok(()); }
        header.extend_from_slice(&buf[..n]);
        if header.ends_with(b"\r\n\r\n") { break; }
    }
    let path = if header.len() <= MAX_HEADER && header.ends_with(b"\r\n\r\n") {
        std::str::from_utf8(&header).ok().and_then(|h| route(h, port))
    } else { None };
    let (status, body) = match path {
        Some("snapshot") => ("200 OK", snapshot(&bus.latest(), offline)),
        Some("health") => ("200 OK", json!({"schema":"mctl.health.v1",
            "sequence":bus.latest().seq, "offline":offline,
            "status":"responding"})),
        _ => ("404 Not Found", json!({"error":"unsupported request"})),
    };
    let body = body.to_string();
    write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n{body}", body.len())
}

pub fn serve(bus: &Bus, port: u16, offline: bool) -> anyhow::Result<()> {
    // Deliberately loopback. A shared display network needs an authenticated transport,
    // not a convenient change to 0.0.0.0. Leave that for the proper gateway.
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
    let port = listener.local_addr()?.port();
    eprintln!("MCTL read-only API: http://127.0.0.1:{port}/api/v1/snapshot");
    // One connection at a time for this prototype. Revisit once there are several stations;
    // the engine snapshot shouldn't end up waiting on a slow display client.
    for result in listener.incoming() {
        match result {
            Ok(client) => {
                if let Err(e) = handle(client, bus, port, offline) {
                    tracing::debug!(error = %e, "API request failed");
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_get_only() {
        let valid = "GET /api/v1/snapshot HTTP/1.1\r\nHost: localhost:8765\r\n\r\n";
        assert_eq!(route(valid, 8765), Some("snapshot"));
        assert_eq!(route(&valid.replace("GET", "POST"), 8765), None);
        assert_eq!(route(&valid.replace("localhost", "example.org"), 8765), None);
    }
    #[test]
    fn empty_snapshot_never_invents_data() {
        let w = World::empty(mctl_core::time::Utc(123.0));
        let result = snapshot(&w, true);
        assert_eq!(result["clock_mode"], "offline");
        assert_eq!(result["telemetry"], Value::Null);
        assert_eq!(result["vehicles"], json!([]));
    }
}
