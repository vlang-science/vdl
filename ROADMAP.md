# VDL Roadmap

## `v0.1.0` (Current Vertical Slice)
- [x] `series/`: Typed columnar `Series` (`f64`, `i64`, `string`, `bool`) with Arrow/Parquet
      LSB-first `ValidityBitmap`
- [x] `frame/`: `Schema`, `DataFrame` (`select`, `drop`, `with_column`, `filter`, `sort`,
      `group_by` `sum`/`mean`/`min`/`max`/`count`, hash `inner`/`left` `join`)
- [x] `io/`: Bounded CSV & JSONL, Apache Arrow IPC Stream/File (`ARROW1`), Parquet subset
      (`PAR1`, Thrift compact, `PLAIN`/`RLE_DICTIONARY`, `UNCOMPRESSED`/`SNAPPY`/`ZSTD`) via
      primary `vdl.io` (with `vdl.io.codecs` compatibility alias)
- [x] `lazy/`: `LazyFrame` logical plan (`Scan -> Filter -> Project -> Aggregate -> Limit`) with
      predicate pushdown, projection pruning, and `explain()`
- [x] `interop/` & `vector/`: `vlib/x/dataframe` bridge, `vsl.la.Matrix[f64]` / `[]f64`, optional
      `-d vdl_vtl` `vtl.Tensor[f64]` bridge, and cosine/L2 `VectorTable` with metadata filtering

## `v0.2.0` (Planned)
- [ ] Streaming multi-batch Parquet row-group & chunked CSV reader
- [ ] `Datetime` / `Timestamp` / `Decimal` logical types in Arrow IPC & Parquet
- [x] Expression arithmetic in `lazy` (`add`, `sub_`, `mul`, `div`, `Expr.eval`,
      `with_columns` derived columns; div-by-zero yields null)
- [x] Expression `cast` in `lazy` (`cast(expr, dtype)`, `Expr.eval_series`;
      delegates to `Series.cast`, composes with arithmetic and predicates)
- [ ] Hash-based multi-column join optimizations
- [ ] Cross-tool PyArrow/Parquet golden binary fixture interoperability tests in CI
