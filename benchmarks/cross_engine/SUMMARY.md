# Cross-engine benchmark — vdl vs pandas / Polars / DuckDB at 1,000,000 rows

Single-core (`taskset -c 0`), median of 11 reps (IQR in `results-summary.json`),
raw data in `raw.csv`. Fixture is a pure function of the row index
(`gen_fixture.py`): `id,grp(8 groups),x,y(~1% null)`, 30 MB CSV.

| phase | vdl | pandas 3.1.2 | Polars 2.2.0 | DuckDB 2.0.1 |
|---|---|---|---|---|
| read CSV | 843 ms | 82 ms | 58 ms | 151 ms |
| filter+group_by | 66 ms | 33 ms | 18 ms | 11 ms |
| sort desc, take 10 | 161 ms | 93 ms | 69 ms | 1.1 ms (*) |

Checksums are **identical across all four engines** (group counts and sum(y)
to 6 dp; top-10 ids) -- verified by `summarize.vsh`, which fails on mismatch.

## Honest reading

- vdl is correct but slower than the mature engines on every phase here:
  about **15x on CSV read** (still row-wise `encoding.csv` + per-cell
  inference in vlib — the clear optimization target), **~4-6x on
  filter+group_by**, and **~2.3x on full sort** against Polars. No claim of
  competitiveness is made; this table is the baseline to improve from.
  The CSV reader improved from 1478 ms (first run of this harness) to
  843 ms through the single-pass inference and the fused column
  distribution; the remaining gap is structural.
- (*) DuckDB sort10 uses a Top-N operator (no full sort); dataframe engines
  sort all 1e6 rows then take 10. The numbers are kept, with this caveat.
- DuckDB "read" materializes a temp table (`CREATE TEMP TABLE ... AS
  read_csv`) so it is comparable to a dataframe read; an earlier lazy-view
  variant that re-scanned the CSV inside query/sort was discarded.
- Environment: Ryzen 9 5900X 1 core, V 0.5.3 `-prod`, vdl on `main` after
  the CSV read optimizations (`4e500eac`) and lazy `cast` (`c087c312`),
  re-measured 2026-12-12 (all four engines, same fixture). Python engines pinned to 1 thread
  (`POLARS_MAX_THREADS=1`, `PRAGMA threads=1`).

## Reproduce

```bash
python3 gen_fixture.py  # needs pyarrow; also pandas, polars, duckdb for bench_py.py
# from ~/.vmodules:
v -prod -o vdl/benchmarks/cross_engine/bench_vdl vdl/benchmarks/cross_engine/bench_vdl.v
taskset -c 0 ./bench_vdl fixture_1e6.csv 11 >> raw.csv
for e in polars duckdb pandas; do taskset -c 0 python bench_py.py 11 $e >> raw.csv; done
v run summarize.vsh raw.csv results-summary.json
```
