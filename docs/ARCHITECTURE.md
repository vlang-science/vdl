# VDL Architecture Guide

This document defines the package layout, stdlib/`vsl` reuse boundaries, and binary format contracts
of `vlang-science/vdl`.

## 1. Ecosystem DAG Placement

```text
  V 0.5.3 vlib (encoding.csv, encoding.binary, compress.{snappy,zstd}, x.json2, x.dataframe)
                 │
                 ▼
       vlang-science/vsl (vsl.la, vsl.stats)
                 │
                 ▼
       vlang-science/vdl (dependencies: ['vsl@v0.2.0-beta.7'])
    ┌──────┬─────┴──────┬───────┬────────┐
    ▼      ▼            ▼       ▼        ▼
  series/ frame/       io/    lazy/   interop/ + vector/
```

- `vdl` reuses `vsl.la` (`Matrix[f64]`, `vector_dot`, `vector_norm`, `vector_norm_diff`,
  `vector_sum_accurate`) and `vsl.stats` (`summarize_with_policy`) instead of reimplementing linear
  algebra or descriptive statistics.
- `vdl` reuses `vlib/encoding/csv`, `vlib/x/json2`, `vlib/encoding/binary`,
  `vlib/compress/{snappy,zstd}`, and `vlib/x/dataframe`.
- Optional `vtl.Tensor[f64]` interop is gated behind `-d vdl_vtl` (`interop/vtl_bridge_d_vdl_vtl.v`
  vs `interop/vtl_bridge_notd_vdl_vtl.v`) so default builds remain free of `vtl`.

## 2. Package Responsibilities

- **`series/`**: Contiguous typed buffers (`[]f64`, `[]i64`, `[]string`, `[]bool`) paired with an
  LSB-first `ValidityBitmap` (fast-path zero-allocation when non-null).
- **`frame/`**: Schema-validated columnar `DataFrame` with `RowView`, relational `select`/`drop`/
  `filter`/`sort`/`group_by`/`join`.
- **`io/` (`vdl.io`)**: Bounded CSV & JSONL codecs, Apache Arrow IPC Stream/File
  (`docs/ARROW_IPC.md`), and documented Parquet subset (`docs/PARQUET_SUBSET.md`). Enabled as a
  first-class `module io` package once upstream `vlang/v#33823` was resolved in `vlang/v#33865`;
  `io/codecs/` (`vdl.io.codecs`) remains as a thin backwards-compatible alias for `v0.1.0` callers.
- **`lazy/`**: Logical query AST (`Scan`, `Filter`, `Project`, `Aggregate`, `Limit`) optimized with
  predicate pushdown (including key-only pushdown across `Aggregate`, blocked at `Limit`) and
  top-down projection pruning.
- **`interop/` & `vector/`**: Interoperability bridges and metadata-paired embedding similarity
  search (`cosine` and `l2`).
