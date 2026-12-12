# AGENTS.md — Maintainer & AI Agent Guide for `vlang-science/vdl`

This file is the canonical operational contract for human maintainers and AI coding agents working
on `vlang-science/vdl`. Read it together with [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md),
[`ROADMAP.md`](ROADMAP.md), and [`MAINTAINERS.md`](MAINTAINERS.md) before modifying code.

---

## 1. Purpose and Ecosystem Boundary

`vdl` (`v.mod`: `name: 'vdl'`, `version: '0.1.0'`, `dependencies: ['vsl@v0.2.0-beta.7']`) is the
**V Data Library** in the Vlang Science stack.

- `vdl` depends on `vsl` (`vsl.la`, `vsl.stats`) and V `0.5.3` `vlib` (`encoding.csv`,
  `encoding.binary`, `compress.snappy`, `compress.zstd`, `x.json2`, `x.dataframe`).
- `vdl` MUST NEVER duplicate dense BLAS/LAPACK or descriptive-statistics engines that live in `vsl`.
- `vsl` and `vtl` MUST NEVER import `vdl` (zero circular dependencies). Optional `vtl` tensor
  interop inside `vdl/interop` is strictly compile-time gated via `-d vdl_vtl`.

---

## 2. Repository and Module Map

| Path | Responsibility | Notes |
|---|---|---|
| `series/` | `DType`, LSB-first `ValidityBitmap`, typed nullable `Series` (`f64`, `i64`, `string`, `bool`) | Reuses `vsl.la` & `vsl.stats` |
| `frame/` | `Schema`, `Field`, `DataFrame` (`select`, `filter`, `with_column`, `sort`, `top_k`/`bottom_k`, `group_by`, hash `inner`/`left`/`outer` `join`, `linear_regression` via `vsl.fit`) | Zero-alloc `RowView` |
| `io/` | Bounded CSV & JSONL, Apache Arrow IPC Stream/File (`ARROW1`), Parquet subset (`PAR1`, Thrift compact, `PLAIN`/`RLE_DICTIONARY`, `UNCOMPRESSED`/`SNAPPY`/`ZSTD`) | Primary `vdl.io` package (`io/codecs/` kept as compat alias) |
| `lazy/` | `Expr` (comparisons, boolean, arithmetic `+ - * /`), `LazyFrame`, `LogicalPlan` (`Scan -> Filter -> Project -> Aggregate -> Limit`, `WithColumns`), predicate pushdown & projection pruning, `explain()` | Never pushes filters below `Limit` |
| `interop/` | `vlib/x/dataframe` round-trip, `vsl.la.Matrix[f64]` / `[]f64`, optional `-d vdl_vtl` `vtl.Tensor[f64]` bridge | Acyclic boundary |
| `vector/` | `VectorTable` cosine/L2 similarity search + typed metadata filtering for RAG/AI | Reuses `vsl.la` norms/dot |
| `examples/` | 3+ standalone runnable `main.v` programs + `examples/README.md` | Compiled & run by `bin/test` |
| `benchmarks/` | Reproducible `-prod` single-core (`taskset -c 0`) benchmarks vs `vlib/x/dataframe` & Python | Warm-up outside timing |
| `docs/` | `ARCHITECTURE.md`, `PARQUET_SUBSET.md`, `ARROW_IPC.md` | Format contracts |
| `bin/`, `tools/`, `.github/` | Sequential `bin/test`, `audit_public_docs.py`, Danger.js, CI/Lint workflows | Governance parity |

Do **not** introduce new top-level directories or `*/v.mod` submodules without updating this map,
`docs/ARCHITECTURE.md`, and `knownTopLevelDirs` in `.github/danger/danger-core.mjs`.

---

## 3. Nullability & Binary Format Contracts

- `ValidityBitmap` uses **LSB-first bit packing** (`1` = valid, `0` = null) matching Apache Arrow.
- Untrusted binary/text inputs (`from_csv`, `from_jsonl`, `from_arrow_*`, `from_parquet`) MUST check
  magic bytes, lengths, and offsets and return explicit `!` errors rather than panicking.

---

## 4. Verification Commands (Workstation Safe)

Check `pgrep -a -x v || true` before invoking V, and run from `~/.vmodules/` under `flock` and
`systemd-run` (`MemoryMax=2G`, `MemorySwapMax=0`, `CPUQuota=150%`, `VJOBS=1`):

```bash
./vdl/bin/test
./vdl/bin/test --prod
python3 vdl/tools/audit_public_docs.py --root vdl --summary
node --test vdl/.github/danger/dangerfile.test.mjs
python3 vdl/benchmarks/run_benchmarks.py
```
