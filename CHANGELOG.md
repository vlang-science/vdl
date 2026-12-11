# Changelog

All notable changes to `vlang-science/vdl` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
