# MCTL-X development notes

## 30 December 2026

MCTL-X is a fork of Liam Droog's MCTL v0.2.0, based on upstream commit `42fca23fd20c6109c94df58664903b90882402ef`. The original README is preserved verbatim at [UPSTREAM-README.md](../UPSTREAM-README.md). Upstream authorship, GPL-3.0-or-later, attribution and notices are retained.

### Present code state

- Default branch: upstream application plus fork documentation.
- Cache branch `TABARC-Code/cache-recovery`: commit `c3c1d27`, proposed recovery and validation changes, regression tests and lint fix.
- API branch `TABARC-Code/read-only-api`: commit `c923f2d`, optional headless loopback-only snapshot API prototype.
- Neither branch is merged. No fork CI run or local Rust build has yet verified them.
- Upstream CI on 28 December reported successful workspace tests, render and installer jobs, but failed Clippy and advisory checks. Dependency advisories and withdrawn crates need direct remediation; the API branch still uses the inherited dependency set.

### Design decisions

- Standalone Rust project first. Do not integrate with ORBITAL//84 or HOLO//TERMINAL until the fork's own architecture is stable.
- General reliability work should remain small and separately reviewable for possible upstream contributions.
- Fictional mission machinery belongs to the experimental fork; keep scientific and fictional state distinct.
- The mission-control concept serves enthusiasts, education and low-budget film production. It is not an authorised flight or government control system.
- Native Rust implementation remains preferred; reuse the current engine architecture rather than starting another rendering stack inside the fork.
- Prioritise deterministic replay, explicit provenance, failure recovery and operator interactions before visual breadth.
- Repository names, third-party credits and licence notices are preserved. No upstream history rewrite.

### Next verified increments

1. Establish the fork's build and CI baseline.
2. Repair the dependency set and Clippy, verify the cache change and test loss/recovery paths.
3. Independently test and harden the local read-only API.
4. Design the body-relative state model and a minimal offline fictional mission loop.
5. Review roadmap priorities before expanding the UI.

The roadmap is design intent, not evidence of shipped features. No version bump or release accompanies this documentation update.
