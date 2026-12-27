# VDL Benchmarks

Reproducible single-core (`taskset -c 0`) `-prod` benchmarks comparing `vdl` against
`vlib/x/dataframe` and Python `csv` + `numpy` (`100,000` synthetic rows on Ryzen 9 5900X).

## Latest Recorded Results (`taskset -c 0`, `-prod`)

| Workload | Result | Notes |
|---|---|---|
| `vdl` CSV scan + type inference (100k rows) | `8.129 ms` | Full typed `Series` + null inference (SIMD `U8x64` + byte-span parsers) |
| `vlib/x/dataframe` CSV scan (100k rows) | `87.106 ms` | Untyped `[][]string` cells |
| Python `csv.reader` + parse (100k rows) | `72.713 ms` | Python 3.14 stdlib |
| `vdl` lazy filter + `group_by` (100k rows) | `0.462 ms` | `sum`, `mean`, `count` across 4 groups (fused Scan -> Aggregate) |
| Python NumPy filter + `group_by` (100k rows) | `1.207 ms` | Dense pre-allocated `float64` array |
| `vdl` Arrow IPC File round-trip (100k rows) | `21.766 ms` | `2,388,538` bytes (`ARROW1` + FlatBuffers) |
| `vdl` Parquet Zstd+Dict round-trip (100k rows) | `36.137 ms` | `351,004` bytes (`6.8x` smaller than Arrow) |
| `vdl` Vector Cosine Top-10 (10k x 64d) | `0.100 ms` | Contiguous flat `[]f64` + 4-row blocked dot kernel + `k`-heap |
| Python NumPy Cosine Top-10 (10k x 64d) | `0.736 ms` | BLAS `SGEMV`/`DGEMV` matvec |

## Cross-engine benchmark (1,000,000 rows)

`cross_engine/` compares the same workload across `vdl`, pandas, Polars,
and DuckDB on one core, with identical checksums enforced across engines.
Current baseline (median of 11): `vdl` is correct and slower — about 25x on
CSV read, 4-5x on filter+`group_by`, 2.5x on full sort vs Polars. See
[`cross_engine/SUMMARY.md`](cross_engine/SUMMARY.md) for the table, caveats,
and reproduction steps.

## Running Locally

```bash
v run vdl/benchmarks/run_benchmarks.vsh
```

All V compiler runs execute from `~/.vmodules/` under `flock` + `systemd-run` (`2G` RAM,
`0` swap, `VJOBS=1`), and both binaries run pinned to core 0 (`taskset -c 0`).
