# VDL Parquet Subset Specification

`vdl.io` (`vdl.io.codecs` compatibility alias) implements a self-contained binary Parquet reader and
writer (`to_parquet`, `from_parquet`, `write_parquet`, `read_parquet`) using genuine `PAR1` magic
bytes and Apache Thrift `TCompactProtocol` metadata.

## Supported Subset

| Feature | Supported in `vdl v0.1.0` |
|---|---|
| File framing | Leading & trailing 4-byte `PAR1` magic + 4-byte LE `footer_len` + Thrift `FileMetaData` |
| Metadata protocol | Apache Thrift `TCompactProtocol` (`FileMetaData`, `SchemaElement`, `RowGroup`, `ColumnChunk`, `ColumnMetaData`, `PageHeader`, `DataPageHeader`, `DataPageHeaderV2`, `DictionaryPageHeader`) |
| Schema & repetition | Flat root `schema` group + `REQUIRED` (rep=0) and `OPTIONAL` (rep=1) leaf columns |
| Physical & logical types | `BOOLEAN (0)`, `INT32 (1)` widened to `i64`, `INT64 (2)`, `INT96 (3)` as `i64` nanoseconds since the Unix epoch, `FLOAT (4)` widened to `f64`, `DOUBLE (5)`, `BYTE_ARRAY (6)` with `ConvertedType::UTF8 (0)`, `FIXED_LEN_BYTE_ARRAY (7)` as raw bytes in a string column |
| Value encodings | `PLAIN (0)`, `PLAIN_DICTIONARY (2)`, `RLE_DICTIONARY (8)` (with `DICTIONARY_PAGE`), `RLE (3)` hybrid definition levels and boolean values, `DELTA_BINARY_PACKED (5)`, `DELTA_LENGTH_BYTE_ARRAY (6)`, `DELTA_BYTE_ARRAY (7)`, `BYTE_STREAM_SPLIT (9)` |
| Pages | Reader: Data Page V1 and V2 (V2 level sections are uncompressed and length-prefixed by the header; only the values section honours `is_compressed`); **all** data pages of a column chunk are consumed (empty pages are legal and skipped). Writer: Data Page V1 |
| Compression codecs | Reader: `UNCOMPRESSED (0)`, `SNAPPY (1)` via `vlib/compress/snappy`, `GZIP (2)` via `vlib/compress/gzip`, `LZ4 (5)` via the compatibility decoder (Hadoop block framing, LZ4 frame format, or bare blocks), `ZSTD (6)` via `vlib/compress/zstd`, `LZ4_RAW (7)` via the built-in block decoder. Writer: `UNCOMPRESSED`, `SNAPPY`, `ZSTD` |

Interoperability is locked in by PyArrow-written golden files in
`io/testdata/` (plain, snappy+dictionary, multi-page, INT32/FLOAT, and Data
Page V2 across snappy/gzip/lz4_raw) and was measured against the
apache/parquet-testing corpus: 57 of its 77 `data/` files read successfully
(row and null counts matching PyArrow, except `empty_data_pages_v1/v2`
where PyArrow returns 0 rows although the files hold 3 values across legal
empty pages; values verified exactly on the goldens and spot-checked
files); the rest fail with the explicit errors below (never silently
partial or mis-decoded).

## Unsupported Features (Rejected with Explicit Errors)

- Nested structs, lists, maps (group columns, `REPEATED` repetition
  type / `max_repetition_level > 0`)
- Value encodings other than PLAIN/dictionary/RLE-boolean/DELTA/BYTE_STREAM_SPLIT
  (`ALP`, ...)
- Compression codecs `BROTLI`, `LZO`
- Column-level encryption or bloom filters
- `DECIMAL` logical type is **not** scaled: values come back as the raw
  physical representation (unscaled integer for INT32/INT64, raw bytes as
  string for BYTE_ARRAY). Other logical types (timestamps, UUID, ...) are
  likewise returned as their physical values without conversion; `INT96` is
  the exception, converted to nanoseconds as described above.

## Known Limits

- There is no configurable row or byte cap for Parquet input (unlike the CSV
  `max_rows`/`max_bytes`). Page value counts are validated against the chunk
  metadata and rejected when negative or inconsistent, but a crafted footer
  can still declare a large chunk and request a large allocation.
- `SNAPPY` and `ZSTD` pages are decompressed with `vlib` and only then checked
  against the declared page size; `GZIP` and both `LZ4` paths abort at the
  declared size.
- LZ4 frame header/block/content checksums are skipped (they validate
  integrity, not the decoded bytes), and the legacy `LZ4` framing is
  auto-detected from the leading bytes, since it is not recorded in the file.
- `DELTA_BINARY_PACKED` accepts block sizes up to 1 MiB (real writers use
  128..4096) as a denial-of-service bound.
