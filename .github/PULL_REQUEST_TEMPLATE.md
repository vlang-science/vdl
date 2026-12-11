## Linked Issue
<!--
Required by Danger.js: a closing/reference keyword followed by the issue, on its own line.
Accepted: Closes|Fixes|Resolves|Refs|Part of + #123, owner/repo#123, or a full issue URL.
A bare #123 or a PR number in the title does not count. Text in HTML comments is ignored.
-->
Closes #

## Summary
<!-- Describe what this PR changes and why. -->

## Architecture & Module Placement
- [ ] Changes fit into canonical modules documented in `AGENTS.md` and `docs/ARCHITECTURE.md`.
- [ ] `v.mod` preserves acyclic ecosystem dependencies (`['vsl@v0.2.0-beta.6']`).
- [ ] Untrusted I/O inputs (CSV, JSONL, Arrow IPC, Parquet) validate bounds without panics.
- [ ] Numeric/linear algebra primitives reuse `vsl.la` and `vsl.stats` without duplicating
  compute engines.

## Verification Checklist
- [ ] `v fmt -verify` passes on changed `.v` files
- [ ] `python3 tools/audit_public_docs.py --summary` reports `missing_public_docs=0`
- [ ] Sequential package tests (`./bin/test`) pass locally (default and `--prod`)
- [ ] `v check-md -hide-warnings` passes on modified Markdown files
- [ ] `node --test .github/danger/dangerfile.test.mjs` passes
