# Contributing to VDL

Thank you for contributing to `vlang-science/vdl`! Please read [`AGENTS.md`](AGENTS.md) and
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) before opening a pull request.

## Issue-First Policy (Danger.js Gate)

Every pull request must reference an existing GitHub issue using a linking keyword outside HTML
comments in the PR description (for example `Closes #12`, `Fixes #12`, or `Refs #12`). PRs opened
without a linked issue are automatically closed by `.github/workflows/danger.yml`.

## Local Development & Verification

1. Ensure `vsl` (`v0.2.0-beta.6`) is installed in `$HOME/.vmodules/vsl`.
2. Run V commands from your `VMODULES` root (`~/.vmodules/`), never `.` inside the repository root:

```bash
v -no-parallel -cc gcc fmt -verify ./vdl
v -no-parallel -cc gcc check-md -hide-warnings ./vdl
python3 vdl/tools/audit_public_docs.py --root vdl --summary
node --test vdl/.github/danger/dangerfile.test.mjs
./vdl/bin/test
./vdl/bin/test --prod
```

## Coding Standards

- Document 100% of public declarations (`pub fn`, `pub struct`, `pub enum`, `pub type`,
  `pub interface`, `pub const`) with immediate `//` doc comments (`missing_public_docs=0`).
- Propagate errors with `!` and contextual prefixes (`pkg.fn: ...`); never panic on untrusted input.
- Reuse `vlib` (`encoding.csv`, `encoding.binary`, `compress.{snappy,zstd}`, `x.json2`,
  `x.dataframe`) and `vsl` (`vsl.la`, `vsl.stats`) rather than duplicating parsers or compute.
