# VDL Examples

Runnable end-to-end programs demonstrating `vdl` packages (`series`, `frame`, `io/codecs`, `lazy`,
`interop`, `vector`).

1. **`dataframe_etl/`** — CSV ingestion with type inference and nulls, left join, `group_by`
   aggregations, and JSONL export.
2. **`arrow_parquet_lazy/`** — Apache Arrow IPC File round-trip, Parquet (`ZSTD` +
   `RLE_DICTIONARY`) round-trip, and lazy query optimizer (`explain()` + `collect()`).
3. **`rag_vector_interop/`** — Metadata-filtered cosine/L2 vector search (`vdl.vector`) plus
   bridges to `vsl.la.Matrix[f64]` and `vlib/x/dataframe` (`vdl.interop`).

Run any example from `~/.vmodules/`:

```bash
v -no-parallel -cc gcc run ./vdl/examples/dataframe_etl/main.v
```
