# VDL Apache Arrow IPC Specification

`vdl.io` (`vdl.io.codecs` compatibility alias) implements canonical Apache Arrow IPC Stream and
File (Feather v2) serialization using a Pure-V FlatBuffers binary builder/reader (`io/flatbuf.v`)
and 8-byte aligned buffers.

## Wire Format

- **IPC Stream (`to_arrow_stream` / `from_arrow_stream`):**
  - Encapsulated `Schema` message (`0xFFFFFFFF` continuation + padded FlatBuffers `Message` v5)
  - One or more encapsulated `RecordBatch` messages (`FieldNode` + `Buffer` descriptors)
  - 8-byte EOS marker (`0xFFFFFFFF 0x00000000`)
- **IPC File (`to_arrow_file` / `from_arrow_file`):**
  - Leading `ARROW1` (6 bytes + 2 zero padding bytes)
  - Encapsulated `Schema` + `RecordBatch` messages + EOS marker
  - FlatBuffers `Footer` (`version: V5`, `schema`, `recordBatches: [Block]`)
  - 4-byte LE `footer_length` + trailing `ARROW1` magic

## Supported Arrow Types

| VDL `DType` | Arrow FlatBuffers `Type` | Body Buffers |
|---|---|---|
| `f64` | `FloatingPoint(DOUBLE)` | `[validity_bitmap, float64_le]` |
| `i64` | `Int(bitWidth=64, is_signed=true)` | `[validity_bitmap, int64_le]` |
| `string` | `Utf8` | `[validity_bitmap, int32_offsets, utf8_bytes]` |
| `bool` | `Bool` | `[validity_bitmap, bitpacked_lsb]` |
