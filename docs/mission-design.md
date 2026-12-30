# Mission and spacecraft design

MCTL-X should be more than a graphical spacecraft display. The simulation should present a believable chain of decisions and consequences while remaining explicitly fictional and unsuitable for actual operations.

## Three independent data domains

| Domain | Meaning | Rules |
| --- | --- | --- |
| Observation | Public or cached source measurements, with source timestamp | Read only; mark stale and missing values |
| Prediction | Propagation, planning or derived estimates | Mark method, validity and uncertainty |
| Fictional mission | Synthetic spacecraft and operator actions | Never write into observation records; no real command path |

The existing LIVE, SIM and REPLAY clock modes concern the upstream application's clock. They are not substitutes for this provenance distinction. The new engine must distinguish each sample's origin and each timeline explicitly.

## The mission loop

1. Load a validated scenario and spacecraft model.
2. Establish starting conditions and the mission objective.
3. Step the fictional engine by fixed ticks using a reproducible seed.
4. Queue operator commands and director cues at a deterministic tick.
5. Resolve system dependencies and faults.
6. Publish an immutable state snapshot to operator stations.
7. Record command, event, acknowledgement and state-checkpoint history.
8. Allow replay or reset from a checkpoint.

The original MCTL engine's snapshot/publication design is a sound pattern. The fictional engine should have its own state, storage and command types, not overload the real-data model.

## Spacecraft systems

Start with a low-order, internally consistent engineering model rather than an unverified high-fidelity simulator.

- Power: generation, distribution, battery charge and load shedding.
- Thermal: temperature trends, thermal load and radiators.
- Communications: link state, data age, fictional latency and bandwidth.
- Propulsion: fictional propellant consumption and manoeuvre requests.
- Guidance: simulated orientation, navigation quality and command status.
- Environment: cabin variables and consumables in fictional crewed missions.
- Payload: availability and resource demand.

Example dependency: a solar-array fault reduces power generation; battery charge declines; load shedding can disable the payload and reduce communications. Acknowledging a warning changes acknowledgement state, not the underlying fault. Recovery requires an explicit system action or a scripted repair.

## Station responsibilities

FLIGHT oversees the scenario and approves fictional procedures. CAPCOM manages fictional crew messages. FIDO and GNC supervise trajectory and orientation. EECOM monitors power and environment. PROP manages simulated manoeuvres. NETWORK manages fictional communications windows. PAYLOAD and SCIENCE manage experiments. SURFACE manages fictional surface assets. DIRECTOR controls production cues.

A shared station state should carry sequence number, mission-time ticks, role, vehicle identity and provenance. Station-specific permissions are relevant only to fictional mission commands.

## Scenario package proposal

A versioned, portable JSON or TOML manifest plus original assets. The exact schema must be settled during Phase 3.

A scenario should define a title, schema version, seed, fictional vehicles, time origin, body reference frame, initial subsystem states, objectives, timed and conditional cues, allowable role actions, success conditions, replay checkpoints and asset licence metadata.

Reject malformed, oversized or unsupported packages. Imported packages must not execute arbitrary programs or network requests.

## Visual profiles

Treat these as original designs inspired by the broad technology of their periods, not replicas of proprietary consoles or agency logos.

- Early analogue and numerical readout.
- Monochrome text and vector display.
- Phosphor CRT with optional effects.
- Engineering workstation.
- Contemporary graphical control room.
- Near-future hard science fiction.

Support 4:3 and 16:9, scalable instruments, keyboard input and high-contrast alarm indications that do not rely on colour alone. Use screen-safe margins for filming.

## Production operations

A director should be able to load a take, freeze the clock, inject a fictional fault, jump to a checkpoint and reset the take. All stations should observe the same event sequence. A cue changes simulated state, not arbitrary green or red lights. A real-data panel can be present in a separate scientific mode, never impersonated by the scenario.

## Proposed Rust boundaries

Retain `mctl-core`, `mctl-astro`, `mctl-sources`, `mctl-sim`, `mctl-store`, `mctl-gui` and the existing TUI placeholder. Consider new crates only when their contracts justify separation: mission, systems, scenario, director, hardware and API. Start with minimal modules and extract crates after the behaviour is proven.

No ORBITAL//84 or HOLO//TERMINAL dependency is required. Keep scientific exports read-only and local while the standalone core is developed.
