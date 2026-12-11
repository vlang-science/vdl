# Maintainers & Maintenance Model

This document defines the ownership, triage/review SLA, release cadence, and CI cost model for
`vlang-science/vdl`.

## Ownership & Governance

- **Organization:** [Vlang Science](https://github.com/vlang-science)
- **Primary Module:** `vdl` (V Data Library: typed columnar DataFrames, Arrow IPC, Parquet
  subset, lazy query engine, vector/RAG data)
- **Maintainer Team:** `@vlang-science/maintainers` (lead: `@ulises-jeremias`)

## Triage & Review SLA

| Activity | Target SLA | Notes |
|---|---|---|
| Security / parser bounds reports | 72 hours initial acknowledgment | Private advisory workflow (`SECURITY.md`) |
| Bug reports & regression issues | 5 business days | Must include minimal V reproduction |
| Pull request first review | 7 business days | PRs must link a discussed issue (`Closes`/`Refs #n`) |
| Dependency / V toolchain bumps | 14 days | Verified against full sequential `bin/test` |

## Release Cadence

- **Versioning:** Independent Semantic Versioning (`v0.1.0`, `v0.2.0`, ...).
- **Dependencies:** `vdl` declares `vsl@v0.2.0-beta.6` in `v.mod`. Optional `vtl` tensor interop
  is compile-time gated (`-d vdl_vtl`).
- **CI Cost Model:** Runs on standard `ubuntu-24.04` / `ubuntu-latest` hosted runners via
  sequential single-package `bin/test` (`VJOBS=1`) with path/concurrency controls.
