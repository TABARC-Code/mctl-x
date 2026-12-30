# MCTL-X

**Scientific spacecraft tracking and interactive mission control, written in Rust.**

MCTL-X is a development fork of [MCTL by Liam Droog](https://github.com/LiamDroog/mctl). The original project is a rather good retro spacecraft console. The intention here is to take that foundation further: a modular aerospace workstation that can observe real spacecraft, run fictional missions and eventually drive a room full of independent operator consoles.

It is intended for enthusiasts, education, exhibitions and independent film production. It is not operational flight software, and is not affiliated with or endorsed by any space agency.

## What works now

The default branch retains the upstream v0.2.0 application:

- ISS, visiting Dragon spacecraft, Hubble, JWST, Roman, Tiangong, Voyager and New Horizons tracking, where supported by the configured data sources.
- Orbital and ground-track views, pass predictions, spacecraft proximity displays and manoeuvre planning.
- Public ISS telemetry, observing schedules and sky-survey pictures, subject to availability.
- Seven display themes, CRT effects and Raspberry Pi kiosk operation.
- SQLite recording, CSV export and playback.

Two independent development branches contain proposed improvements; neither is merged or verified by a new build.

| Branch | Contents |
| --- | --- |
| [Cache recovery](https://github.com/TABARC-Code/mctl-x/tree/TABARC-Code/cache-recovery) | Validated cache refresh, corruption recovery and Clippy test-module fix |
| [Read-only API](https://github.com/TABARC-Code/mctl-x/tree/TABARC-Code/read-only-api) | Experimental local JSON snapshot service |

The upstream dependency audit currently needs remediation. Do not treat these branches as a security-audited release.

## Where MCTL-X is going

The next stages concentrate on the standalone application, before any external display integrations.

- **Scientific mode:** public observations, provenance, source health, configurable celestial bodies and deeper mission tracking.
- **Simulation mode:** fictional spacecraft with linked power, thermal, communications, propulsion and environmental systems.
- **Mission operations:** flight director, CAPCOM, guidance, flight dynamics, engineering, payload and tracking stations sharing one simulated mission state.
- **Production mode:** repeatable takes, scripted cues, failures, director controls, freeze, rewind and configurable period-appropriate consoles.
- **Exhibition mode:** independent display assignments, unattended playlists and low-resource clients.

The aim is not just a screen that looks busy. A simulated electrical problem ought to affect the other systems. A communications interruption should be visible across every relevant console. The person operating a station should have something meaningful to do.

See [the project roadmap](docs/development-roadmap.md), [mission design](docs/mission-design.md) and [development notes](docs/development-notes.md). These describe proposals, not completed features.

## Build and run

On Linux, see the preserved [original MCTL installation and usage guide](UPSTREAM-README.md#installing). The application currently uses the upstream binary name `mctl`:

```sh
git clone https://github.com/TABARC-Code/mctl-x.git
cd mctl-x
packaging/bootstrap.sh --check
cargo build --release --locked -p mctl
cargo run --locked -p mctl -- --offline --no-record
```

Upstream requires Rust 1.95 or newer, platform libraries and a suitable graphics adapter or software renderer. Fetch dependencies only from trusted sources. The latest fork build, new regression tests and dependency audit have not yet been run; verify these before using network feeds or releasing binaries.

For the existing console, function keys F1–F11 select the principal pages. `T` changes theme, `V` switches spacecraft and `--kiosk` starts the unattended display. The original guide covers the rest.

## Data integrity

Live observations, cached observations, propagated estimates, plans, replayed records and fictional simulations must stay distinguishable. Missing data remains `NO DATA`; a simulation is never a substitute for a failed real feed. Published schedules are not evidence that an event has occurred.

The future mission command system will affect fictional spacecraft only. This application does not command actual spacecraft or ground infrastructure.

## Documentation

- [Upstream README](UPSTREAM-README.md) – original installation, controls, source notes and credits.
- [Architecture](docs/architecture.md) – existing Rust workspace.
- [MCTL-X documentation](docs/mctl-x.md) – development documents and definitions.
- [Changelog](CHANGELOG.md) – inherited release history and fork changes.
- [Contributing](CONTRIBUTING.md) and [Security](SECURITY.md).

## Credits and licence

MCTL-X is based on Liam Droog's MCTL, with original contributions, design, testing and third-party acknowledgements preserved in the [upstream README](UPSTREAM-README.md), [licence](LICENSE) and [third-party notices](THIRD-PARTY-NOTICES.md). The upstream author requests contact before use of MCTL in published media; see the original note.

The fork retains GPL-3.0-or-later. General fixes that are suitable for MCTL should be offered back upstream; the more experimental mission-system developments live here. TABARC-Code is responsible for the MCTL-X development direction.
