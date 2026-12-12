# VDL Parquet Subset Specification

`vdl.io` (`vdl.io.codecs` compatibility alias) implements a self-contained binary Parquet reader and
writer (`to_parquet`, `from_parquet`, `write_parquet`, `read_parquet`) using genuine `PAR1` magic
bytes and Apache Thrift `TCompactProtocol` metadata.

## Supported Subset

| Feature | Supported in `vdl v0.1.0` |
|---|---|
| File framing | Leading & trailing 4-byte `PAR1` magic + 4-byte LE `footer_len` + Thrift `FileMetaData` |
| Metadata protocol | Apache Thrift `TCompactProtocol` (`FileMetaData`, `SchemaElement`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, `PageHeader`, `DataPageHeader`, `DictionaryPageHeader`) |
| Schema & repetition | Flat root `schema` group + `REQUIRED` (rep=0) and `OPTIONAL` (rep=1) leaf columns |
| Physical & logical types | `BOOLEAN (0)`, `INT32 (1)` widened to `i64`, `INT64 (2)`, `FLOAT (4)` widened to `f64`, `DOUBLE (5)`, `BYTE_ARRAY (6)` with `ConvertedType::UTF8 (0)` |
| Value encodings | `PLAIN (0)`, `PLAIN_DICTIONARY (2)`, `RLE_DICTIONARY (8)` (with `DICTIONARY_PAGE`), `RLE (3)` hybrid definition levels |
| Pages | Data Page V1 only; **all** data pages of a column chunk are consumed (empty pages are legal and skipped) |
| Compression codecs | `UNCOMPRESSED (0)`, `SNAPPY (1)` via `vlib/compress/snappy`, `ZSTD (6)` via `vlib/compress/zstd` |

Interoperability is locked in by PyArrow-written golden files in
`io/testdata/` (plain, snappy+dictionary, multi-page, INT32/FLOAT) and was
measured against the apache/parquet-testing corpus: 21 of its 75 `data/`
files read successfully (row and null counts matching PyArrow on all 21,
values verified exactly on the goldens and spot-checked files); the rest
fail with the explicit errors below (never silently partial or
mis-decoded).

## Unsupported Features (Rejected with Explicit Errors)

- Nested structs, lists, maps (group columns, `REPEATED` repetition
  type / `max_repetition_level > 0`)
- `DATA_PAGE_V2`, `INT96`, `FIXED_LEN_BYTE_ARRAY`
- Value encodings other than PLAIN/dictionary (`DELTA_BINARY_PACKED`,
  `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT`, ...)
- Compression codecs `GZIP`, `LZ4`, `LZ4_RAW`, `BROTLI`, `LZO`
- Column-level encryption or bloom filters
- `DECIMAL` logical type is **not** scaled: values come back as the raw
  physical representation (unscaled integer for INT32/INT64, raw bytes as
  string for BYTE_ARRAY). Other logical types (timestamps, UUID, ...) are
  likewise returned as their physical values without conversion.
