# ADR-001: VDL Columnar Storage, Codec Placement, and Lazy Query Architecture

**Status:** Accepted  
**Date:** 2026-12-11

## Context

`vlang-science/vdl` provides typed columnar analytics, binary columnar serialization, lazy query
optimization, and metadata-paired vector retrieval in V `0.5.3` while respecting the Vlang Science
ecosystem DAG (`vdl` depends on `vsl@v0.2.0-beta.6`, never duplicates `vsl.la`/`vsl.stats`, and
keeps `vtl` optional).

## Decisions

### 1. Contiguous Typed Columns + LSB-First `ValidityBitmap` (`series/`, `frame/`)
- `vlib/x/dataframe` stores rectangular `[][]string` cells, requiring runtime parsing on every
  numeric aggregation and offering no typed null representation.
- `vdl.series.Series` stores contiguous `[]f64`, `[]i64`, `[]string`, or `[]bool` slices paired
  with an Apache Arrow/Parquet-compatible LSB-first `ValidityBitmap` (zero-allocation fast path
  when `null_count == 0`).
- Numeric reductions reuse `vsl.la.vector_sum_accurate` and `vsl.stats.summarize_with_policy`.

### 2. Codec Package Placement at `io/codecs/` (`vdl.io.codecs`)
- In V `0.5.3`, the C backend mangles module symbols by the trailing package identifier (`io__`).
  Naming a user package `module io` (`vdl/io`) collides with `vlib/io` (pulled in by `os`,
  `encoding.csv`, and `compress.zstd`), producing `unknown type name 'io__BufferedReader'`.
- Placing CSV, JSONL, Arrow IPC, and Parquet codecs in `io/codecs/` (`import vdl.io.codecs`)
  eliminates the C symbol collision cleanly without duplicating stdlib codecs.

### 3. Self-Contained Arrow IPC & Documented Parquet Subset
- `arrow_ipc.v` + `flatbuf.v` implement canonical Arrow IPC Stream and File (`ARROW1` magic,
  FlatBuffers `Schema`/`RecordBatch`/`Footer`, 8-byte aligned buffers).
- `parquet.v` + `thrift_compact.v` implement a bounds-checked Parquet subset (`PAR1`, Thrift
  `TCompactProtocol`, `REQUIRED`/`OPTIONAL` flat columns, `PLAIN`/`RLE_DICTIONARY`, and
  `UNCOMPRESSED`/`SNAPPY`/`ZSTD` via `vlib/compress/{snappy,zstd}`).

### 4. `@[heap]`-Boxed Lazy Query AST (`lazy/`) & Optional `vtl` Bridge (`interop/`)
- `ExprBox` and `PlanBox` carry `@[heap]` annotations so recursive expression and query-plan
  trees never dangle across value returns.
- Predicate pushdown splits `AND` predicates, pushes group-key-only filters across `Aggregate`,
  and refuses to push filters past `Limit`, followed by top-down projection pruning.
- Optional `vtl.Tensor[f64]` interop is gated behind `-d vdl_vtl` (`vtl_bridge_d_vdl_vtl.v` /
  `vtl_bridge_notd_vdl_vtl.v`) so default builds depend strictly on `vsl`.

## Consequences

- Default `vdl` builds remain acyclic, memory-safe, and free of `vtl` or external C dependencies.
- Interoperability with `vlib/x/dataframe`, `vsl.la.Matrix[f64]`, and `-d vdl_vtl` `vtl.Tensor`
  is explicit and tested.
