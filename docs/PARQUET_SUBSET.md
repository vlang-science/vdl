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
| Physical & logical types | `BOOLEAN (0)`, `INT64 (2)`, `DOUBLE (5)`, `BYTE_ARRAY (6)` with `ConvertedType::UTF8 (0)` |
| Value encodings | `PLAIN (0)`, `RLE_DICTIONARY (8)` (with `DICTIONARY_PAGE`), `RLE (3)` hybrid definition levels |
| Compression codecs | `UNCOMPRESSED (0)`, `SNAPPY (1)` via `vlib/compress/snappy`, `ZSTD (6)` via `vlib/compress/zstd` |

## Unsupported Features (Rejected with Explicit Errors)

- Nested structs, lists, maps (`REPEATED` repetition type / `max_repetition_level > 0`)
- `DATA_PAGE_V2`, `INT96`, `FIXED_LEN_BYTE_ARRAY`, `DELTA_BINARY_PACKED`, `LZ4`, `BROTLI`, `GZIP`
- Column-level encryption or bloom filters
