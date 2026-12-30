# MCTL-X development roadmap

This is a proposed sequence, not a release promise. Each phase has an acceptance gate. Existing upstream functionality must not regress.

| Phase | Work package | State |
| --- | --- | --- |
| 0 | Establish fork baseline and development branches | In progress |
| 1 | Hardening and verification | Prepared patches; not yet built |
| 2 | Scientific expansion | Proposed |
| 3 | Mission and spacecraft systems | Proposed |
| 4 | Operator stations | Proposed |
| 5 | Production tools | Proposed |
| 6 | Local distributed displays and hardware | Proposed |
| 7 | Release verification | Proposed |

## Phase 0: Baseline

- Preserve the upstream commit, licence, notices and original documentation.
- Keep cache and API changes independently reviewable.
- Establish a repeatable Linux desktop build; verify Windows and macOS feasibility separately.
- Record the actual Rust/compiler versions, test results and failures.

Gate: reproducible build, documented baseline and verified fork ownership.

## Phase 1: Hardening

- Resolve the dependency advisories and withdrawn versions reported by upstream CI; regenerate third-party notices.
- Pass formatting, Clippy, workspace tests, headless rendering and installer checks.
- Verify recovery from a malformed response, orphaned cache entry, network loss and storage pressure.
- Bound recording queues and surface dropped data; introduce retry and backpressure policies.
- Bound actual disk consumption including SQLite WAL and image caches.
- Review and test the loopback read-only snapshot API independently; no remote or real command endpoints.

Gate: green verification, clean dependency audit or documented reviewed exceptions, regression tests and no unknown data provenance. Submit suitable general-purpose fixes upstream independently of MCTL-X-specific features.

## Phase 2: Scientific expansion

- Define a celestial-body registry with frame, radius, rotation, gravity and ephemeris origin.
- Separate Earth-specific geodetic computations from body-relative spacecraft state.
- Extend body-relative and interplanetary views incrementally: Earth, Moon, Mars, then additional bodies.
- Add source quality, uncertainty, coverage and timestamp indicators; never draw a fabricated live observation.
- Assess publicly accessible source candidates, terms, cadence and independent validation before integration.
- Preserve observer privacy; do not expose location by default.

Gate: reference-frame conversion, time and orbital propagation tests against documented reference ephemerides. No new source without explicit provenance and failure handling.

## Phase 3: Mission and spacecraft systems

- Build a standalone deterministic fictional mission engine with fixed simulation ticks.
- Version scenario and spacecraft definitions; validate imported data.
- Model linked power, thermal, communications, propulsion, avionics and consumables at a deliberately appropriate fidelity.
- Separate simulated mission clock, real time and observation time.
- Record simulated events separately from real observations; support checkpoint and deterministic replay.
- Implement synthetic fault injection, alarm acknowledgement and recovery.

Gate: scenario reproduces identical state and ordered event log from the same seed and command log; electrical fault changes dependent systems; no real-world control path.

## Phase 4: Operator stations

- Flight director, CAPCOM, FIDO, GNC, electrical/environmental, propulsion, network, payload and surface stations.
- Shared simulated mission snapshot, role-specific procedures and command permissions.
- Original instrument and visual designs in configurable display profiles, with clear units and simulation provenance.
- Native, independent station windows and keyboard-accessible operation.

Gate: two or more stations share the same sequence and event state; no operator can accidentally send a real command.

## Phase 5: Production

- Scenario editor and mission packs: near-Earth, lunar, planetary, deep-space and fictional exploration.
- Director console with timed cues, cue groups, hold, reset, take markers, scripted fault events and replay.
- Original film-friendly display layouts for analogue, monochrome CRT, workstation and contemporary aesthetics.
- Aspect ratios, safe margins, readable labels, output capture and visible simulation status.
- Offline rehearsals and reproducible takes.

Gate: a scripted scene can be reset and replayed, all displays agree, and unavailable real data is never silently replaced by fictional data.

## Phase 6: Local distributed operations

- Local shared-engine architecture; one calculation and data-acquisition process, independent rendering clients.
- Loopback-first commands, explicit private-LAN enablement, authenticated role-scoped control for fictional missions, reconnect and clock synchronisation.
- Station assignment, monitor profiles, health, heartbeat, low-power kiosk clients and read-only external data interface.
- Optional USB HID controls and serial instrument profiles with safe ranges and error handling.

Gate: multi-client loss and recovery tests, authorised local control, resource limits and no public listener by default.

## Phase 7: Release readiness

- 24-hour and 72-hour soak tests; measure memory, CPU, disk use and recovery.
- Platform and GPU checks, keyboard accessibility and profile tests.
- Dependency, licence, provenance and release packaging checks.
- Document versioned API compatibility and known limitations.

Gate: release artefacts open/run in the supported environment; results and remaining limitations are recorded. No version number is promised until the gate is met.
