# Changelog

All notable changes to `vlang-science/vdl` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.1] - 2027-01-02

### Added
- `lazy/arena_scratch.c.v`: Adopted V stdlib `vlib/arena` via `lazy.QueryScratch`
  (`eval_batch`, `temp_scope`, `reset`, `used`, `capacity`, `owns`, `free`) for
  bounded-memory lazy query batch evaluation (#50).

### Chore
- Updated `vlang/setup-v` CI workflow pin to `b3b98e3` (#48).

## [0.3.0] - 2026-12-31

### Added
- `series/fast_ops.v`: Added `clip(lower, upper)`, `cum_sum()`, and O(n)
  sliding-window `rolling_mean(window)` with dense `f64` fast paths and
  nullable fallback (#44).
- `frame/ergonomics.v`: Added `describe()` returning `count`, `mean`, `std`,
  `min`, and `max` per numeric column, plus vectorized SIMD filter helpers
  `filter_gt_f64`, `filter_ge_f64`, `filter_lt_f64`, and `filter_le_f64` (#44).
- Added unit tests in `series/fast_ops_test.v` and `frame/ergonomics_test.v`
  with full public doc coverage (#44).

### Performance
- `series/series.v`: Eliminated copies on dense non-null `f64` columns in
  `sum()`, `mean()`, `min()`, `max()`, `std()`, and `summarize()`, with 4-wide
  unrolled `mean()` and single-pass `min()`/`max()` preserving non-finite error
  semantics (#44).

## [0.2.0] - 2026-12-28

### Added
- `io/`: Promoted `vdl.io` as the primary codec package (`vdl.io.codecs` kept as compatibility
  shim), added multi-page Parquet column chunk reading, `INT32`/`FLOAT`/`INT96`/FLBA,
  `BYTE_STREAM_SPLIT` and `DELTA` encodings, Data Page V2, and `GZIP`/`LZ4_RAW`/legacy `LZ4`
  codecs with bounded decompression and PyArrow golden interop fixtures.
- `frame/` & `series/`: Added `Series.quantile`, `DataFrame.top_k`/`bottom_k`, `median` and
  sample `std` aggregations, full outer joins, and `DataFrame.linear_regression` delegating to
  `vsl.fit`.
- `lazy/`: Added arithmetic expressions, `with_columns` derived columns, and `cast` expressions
  with typed `eval_series`.
- Benchmarks & tooling: Added 1e6-row cross-engine benchmark vs pandas/Polars/DuckDB and
  migrated tooling scripts to V (`.vsh`).

### Changed
- Upgraded toolchain to V `0.5.3` master, adopting `vlib/simd`, `intern`, and `x.sketches`.

### Performance
- Accelerated CSV scanning and type inference via single-pass fused byte-span parsing, fast
  decimal parsing, SIMD fast-path scanning, and zero-clone owned constructors.
- Accelerated lazy `filter` + `group_by` with open-addressing group tables, masked aggregation,
  and fused `Scan -> Aggregate` execution.
- Accelerated `VectorTable` cosine/L2 top-k search using contiguous row-major embeddings and
  4-row blocked kernels with a fixed-size top-k heap.

## [0.1.0] - 2026-12-11

### Added
- `series/`: Typed columnar `Series` (`f64`, `i64`, `string`, `bool`) with Arrow/Parquet LSB-first
  `ValidityBitmap`, `cast`, `slice`, `take`, `fill_null_*`, `sort_indices`, and reductions
  backed by `vsl.la` and `vsl.stats`.
- `frame/`: `Schema`, `Field`, zero-allocation `RowView`, and `DataFrame` (`select`, `drop`,
  `with_column`, `filter`, `sort`, `group_by` `sum`/`mean`/`min`/`max`/`count`, hash
  `inner`/`left` `join`).
- `io/codecs/`: Bounded CSV (`vlib/encoding/csv`) & JSONL (`vlib/x/json2`), Apache Arrow IPC
  Stream/File (`ARROW1` + Pure-V FlatBuffers), and documented Parquet subset (`PAR1`, Apache
  Thrift `TCompactProtocol`, `PLAIN`/`RLE_DICTIONARY`, `UNCOMPRESSED`/`SNAPPY`/`ZSTD`).
- `lazy/`: `@[heap]`-boxed `Expr` & `LogicalPlan` (`Scan -> Filter -> Project -> Aggregate ->
  Limit`) with predicate pushdown, top-down projection pruning, `explain()`, and `collect()`.
- `interop/` & `vector/`: `vlib/x/dataframe` round-trip bridge, `vsl.la.Matrix[f64]` / `[]f64`
  bridges, compile-time gated `-d vdl_vtl` `vtl.Tensor[f64]` bridge, and cosine/L2 `VectorTable`
  with metadata filtering.
- Governance & tooling: `bin/test`, `tools/audit_public_docs.py`, `Makefile`, `dangerfile.js`,
  `.github/workflows/{ci,v-lint,danger,mega-linter}.yml`, 3 runnable examples, and `-prod`
  single-core benchmarks.
