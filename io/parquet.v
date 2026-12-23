module io

import compress.gzip
import compress.snappy
import compress.zstd
import encoding.binary
import os
import vdl.frame
import vdl.series

const parquet_magic = 'PAR1'.bytes()

// Parquet CompressionCodec identifiers (parquet.thrift).
const pq_codec_uncompressed = i32(0)
const pq_codec_snappy = i32(1)
const pq_codec_gzip = i32(2)
const pq_codec_lz4 = i32(5)
const pq_codec_zstd = i32(6)
const pq_codec_lz4_raw = i32(7)

// Parquet Physical Type identifiers (parquet.thrift).
const pq_type_boolean = i32(0)
const pq_type_int32 = i32(1)
const pq_type_int64 = i32(2)
const pq_type_int96 = i32(3)
const pq_type_float = i32(4)
const pq_type_double = i32(5)
const pq_type_byte_array = i32(6)
const pq_type_fixed_len_byte_array = i32(7)

// Parquet RepetitionType identifiers.
const pq_rep_required = i32(0)
const pq_rep_optional = i32(1)
const pq_rep_repeated = i32(2)

// Parquet Encoding identifiers.
const pq_enc_plain = i32(0)
const pq_enc_rle = i32(3)
const pq_enc_delta_binary_packed = i32(5)
const pq_enc_delta_length_byte_array = i32(6)
const pq_enc_delta_byte_array = i32(7)
const pq_enc_rle_dictionary = i32(8)
const pq_enc_byte_stream_split = i32(9)

// Parquet PageType identifiers.
const pq_page_data = i32(0)
const pq_page_dictionary = i32(2)
const pq_page_data_v2 = i32(3)

// ParquetCompression selects the column-page compression codec for Parquet writes.
pub enum ParquetCompression {
	uncompressed
	snappy
	zstd
}

// ParquetEncoding selects the value encoding for Parquet column pages.
pub enum ParquetEncoding {
	plain
	rle_dictionary
}

// ParquetWriteConfig configures Parquet subset serialization.
@[params]
pub struct ParquetWriteConfig {
pub:
	compression ParquetCompression = .snappy
	encoding    ParquetEncoding    = .plain
}

struct PqSchemaElem {
	name           string
	has_type       bool
	pq_type        i32
	type_length    i32
	has_rep        bool
	rep_type       i32
	num_children   i32
	converted_type i32 = -1
}

struct PqColumnMeta {
	pq_type                 i32
	encodings               []i32
	path_in_schema          []string
	codec                   i32
	num_values              i64
	total_uncompressed_size i64
	total_compressed_size   i64
	data_page_offset        i64
	has_dict_offset         bool
	dictionary_page_offset  i64
}

struct PqPageHeader {
	page_type              i32
	uncompressed_page_size i32
	compressed_page_size   i32
	num_values             i32
	encoding               i32
	def_level_encoding     i32
	rep_level_encoding     i32
	// Data Page V2 fields: level sections are stored separately and are
	// never compressed; `is_compressed` applies to the values only.
	is_v2               bool
	def_levels_byte_len i32
	rep_levels_byte_len i32
	is_compressed       bool = true
}

// to_parquet serializes `df` into the documented `vdl` Parquet subset:
// `PAR1` header/footer magic, Thrift Compact Protocol `FileMetaData` & `PageHeader`,
// `REQUIRED`/`OPTIONAL` flat columns (`BOOL`, `INT64`, `DOUBLE`, `BYTE_ARRAY`/`UTF8`),
// `PLAIN` or `RLE_DICTIONARY` encodings, and `UNCOMPRESSED`/`SNAPPY`/`ZSTD` pages.
pub fn to_parquet(df frame.DataFrame, cfg ParquetWriteConfig) ![]u8 {
	mut out := []u8{cap: 1024}
	out << parquet_magic

	codec_id := match cfg.compression {
		.uncompressed { pq_codec_uncompressed }
		.snappy { pq_codec_snappy }
		.zstd { pq_codec_zstd }
	}
	nrows := df.height()
	mut col_metas := []PqColumnMeta{cap: df.width()}
	mut col_file_offsets := []i64{cap: df.width()}
	mut total_uncompressed_rg := i64(0)

	for col in df.columns {
		pq_type := series_dtype_to_pq(col.dtype)
		is_optional := col.has_nulls()

		mut dict_page_bytes := []u8{}
		mut data_page_raw := []u8{}
		mut used_encodings := []i32{}
		mut dict_count := i32(0)
		mut value_enc := pq_enc_plain

		if is_optional {
			def_rle := encode_def_levels_rle(col)
			append_i32_le(mut data_page_raw, i32(def_rle.len))
			data_page_raw << def_rle
			used_encodings << pq_enc_rle
		}

		if cfg.encoding == .rle_dictionary && col.dtype != .bool && nrows > 0 {
			dict_raw, idx_bytes, d_cnt := encode_column_dictionary_page_and_indices(col)!
			if d_cnt > 0 {
				dict_count = i32(d_cnt)
				dict_page_bytes = dict_raw.clone()
				data_page_raw << idx_bytes
				value_enc = pq_enc_rle_dictionary
				used_encodings << pq_enc_rle_dictionary
				used_encodings << pq_enc_plain
			} else {
				plain_raw := encode_column_plain_non_null(col)
				data_page_raw << plain_raw
				value_enc = pq_enc_plain
				used_encodings << pq_enc_plain
			}
		} else {
			plain_raw := encode_column_plain_non_null(col)
			data_page_raw << plain_raw
			value_enc = pq_enc_plain
			used_encodings << pq_enc_plain
		}

		mut col_chunk_start := i64(out.len)
		mut has_dict := false
		mut dict_off := i64(0)
		mut total_uncomp := i64(0)
		mut total_comp := i64(0)

		if dict_count > 0 {
			has_dict = true
			dict_off = i64(out.len)
			comp_dict := compress_pq_page(dict_page_bytes, cfg.compression)!
			dict_hdr := encode_pq_dictionary_page_header(i32(dict_page_bytes.len), i32(comp_dict.len),
				dict_count)
			out << dict_hdr
			out << comp_dict
			total_uncomp += i64(dict_hdr.len + dict_page_bytes.len)
			total_comp += i64(dict_hdr.len + comp_dict.len)
		}

		data_off := i64(out.len)
		if !has_dict {
			col_chunk_start = data_off
		}
		comp_data := compress_pq_page(data_page_raw, cfg.compression)!
		data_hdr := encode_pq_data_page_header(i32(data_page_raw.len), i32(comp_data.len),
			i32(nrows), value_enc)
		out << data_hdr
		out << comp_data
		total_uncomp += i64(data_hdr.len + data_page_raw.len)
		total_comp += i64(data_hdr.len + comp_data.len)
		total_uncompressed_rg += total_uncomp

		col_file_offsets << col_chunk_start
		col_metas << PqColumnMeta{
			pq_type:                 pq_type
			encodings:               used_encodings
			path_in_schema:          [col.name]
			codec:                   codec_id
			num_values:              i64(nrows)
			total_uncompressed_size: total_uncomp
			total_compressed_size:   total_comp
			data_page_offset:        data_off
			has_dict_offset:         has_dict
			dictionary_page_offset:  dict_off
		}
	}

	footer := encode_pq_file_metadata(df, col_metas, col_file_offsets, total_uncompressed_rg)
	out << footer
	append_i32_le(mut out, i32(footer.len))
	out << parquet_magic
	return out
}

// write_parquet writes `df` in the `vdl` Parquet subset format to `path`.
pub fn write_parquet(df frame.DataFrame, path string, cfg ParquetWriteConfig) ! {
	bytes := to_parquet(df, cfg)!
	os.write_file_array(path, bytes)!
}

// from_parquet decodes a `vdl` Parquet subset buffer into a `frame.DataFrame`.
pub fn from_parquet(data []u8) !frame.DataFrame {
	if data.len < 12 {
		return error('io.from_parquet: buffer too short (${data.len} B)')
	}
	if data[..4] != parquet_magic {
		return error('io.from_parquet: missing leading PAR1 magic')
	}
	if data[data.len - 4..] != parquet_magic {
		return error('io.from_parquet: missing trailing PAR1 magic')
	}
	footer_len := int(i32(binary.little_endian_u32_at(data, data.len - 8)))
	footer_start := data.len - 8 - footer_len
	if footer_len <= 0 || footer_start < 4 {
		return error('io.from_parquet: invalid footer length ${footer_len}')
	}
	footer_bytes := data[footer_start..data.len - 8]
	schema_elems, num_rows, row_groups := decode_pq_file_metadata(footer_bytes)!

	mut leaf_schemas := []PqSchemaElem{}
	for idx, elem in schema_elems {
		if idx == 0 && elem.num_children > 0 {
			continue
		}
		// Nested groups and repeated fields have repetition levels this
		// flat reader cannot reconstruct; reject them loudly instead of
		// silently returning leaf-flattened rows.
		if elem.num_children > 0 {
			return error('io.from_parquet: nested/group column `${elem.name}` is not supported')
		}
		if elem.rep_type == pq_rep_repeated {
			return error('io.from_parquet: repeated column `${elem.name}` is not supported')
		}
		if elem.has_type {
			leaf_schemas << elem
		}
	}
	if leaf_schemas.len == 0 {
		return error('io.from_parquet: Parquet schema contains no leaf columns')
	}
	if row_groups.len == 0 || num_rows == 0 {
		mut empty_fields := []frame.Field{cap: leaf_schemas.len}
		for ls in leaf_schemas {
			empty_fields << frame.Field{
				name:     ls.name
				dtype:    pq_schema_to_dtype(ls)!
				nullable: ls.rep_type == pq_rep_optional
			}
		}
		return frame.empty(frame.Schema{ fields: empty_fields })
	}

	mut rg_frames := []frame.DataFrame{cap: row_groups.len}
	for rg in row_groups {
		if rg.columns.len != leaf_schemas.len {
			return error('io.from_parquet: row group column count (${rg.columns.len}) != schema leaf count (${leaf_schemas.len})')
		}
		mut cols := []series.Series{cap: leaf_schemas.len}
		for ci, col_meta in rg.columns {
			ls := leaf_schemas[ci]
			dtype := pq_schema_to_dtype(ls)!
			cols << decode_pq_column_chunk(data, footer_start, ls, dtype, col_meta)!
		}
		rg_frames << frame.new(cols)!
	}
	return concat_dataframes(rg_frames)
}

// read_parquet reads a Parquet file from `path` using `from_parquet`.
pub fn read_parquet(path string) !frame.DataFrame {
	data := os.read_bytes(path)!
	return from_parquet(data)
}

fn series_dtype_to_pq(dtype series.DType) i32 {
	return match dtype {
		.bool { pq_type_boolean }
		.i64 { pq_type_int64 }
		.f64 { pq_type_double }
		.string { pq_type_byte_array }
	}
}

// pq_schema_to_dtype maps Parquet physical types to Series dtypes. INT32
// widens to i64, FLOAT widens to f64 (both lossless), INT96 is returned as
// i64 nanoseconds since the Unix epoch (see decode_plain_i64_phys), and
// FIXED_LEN_BYTE_ARRAY is returned as its raw bytes in a string column.
fn pq_schema_to_dtype(elem PqSchemaElem) !series.DType {
	return match elem.pq_type {
		pq_type_boolean { series.DType.bool }
		pq_type_int32, pq_type_int64, pq_type_int96 { series.DType.i64 }
		pq_type_float, pq_type_double { series.DType.f64 }
		pq_type_byte_array, pq_type_fixed_len_byte_array { series.DType.string }
		else {
			error('io.from_parquet: unsupported Parquet physical type ${elem.pq_type} on `${elem.name}`')
		}
	}
}

fn compress_pq_page(raw []u8, codec ParquetCompression) ![]u8 {
	return match codec {
		.uncompressed { raw }
		.snappy { snappy.compress(raw) }
		.zstd { zstd.compress(raw)! }
	}
}

// GzipCollector bounds gzip inflation to the page's declared size.
struct GzipCollector {
	limit int
mut:
	out     []u8
	aborted bool
}

fn collect_gzip_chunk(chunk []u8, userdata voidptr) int {
	mut collector := unsafe { &GzipCollector(userdata) }
	if collector.out.len + chunk.len > collector.limit {
		collector.aborted = true
		return 0 // abort: the page would exceed its declared size
	}
	collector.out << chunk
	return chunk.len
}

// gzip_decompress_bounded inflates a gzip stream but aborts as soon as the
// output would exceed `limit`, so a small crafted member cannot allocate an
// arbitrary amount before the declared page size is checked.
fn gzip_decompress_bounded(compressed []u8, limit int) ![]u8 {
	mut collector := GzipCollector{
		limit: limit
	}
	gzip.decompress_with_callback(compressed, collect_gzip_chunk, &collector)!
	if collector.aborted {
		return error('io.from_parquet: GZIP output exceeds declared page size ${limit}')
	}
	return collector.out
}

fn decompress_pq_page(compressed []u8, uncompressed_size int, codec i32) ![]u8 {
	if uncompressed_size < 0 {
		return error('io.from_parquet: negative uncompressed_page_size ${uncompressed_size}')
	}
	// Empty pages (legal, e.g. empty Data Page V2 payloads) have nothing for
	// a codec to decode; feeding zero bytes to snappy/gzip would error.
	if compressed.len == 0 && uncompressed_size == 0 {
		return []u8{}
	}
	out := match codec {
		pq_codec_uncompressed { compressed }
		pq_codec_snappy { snappy.decompress(compressed)! }
		pq_codec_gzip { gzip_decompress_bounded(compressed, uncompressed_size)! }
		pq_codec_lz4 { lz4_decompress_compat(compressed, uncompressed_size)! }
		pq_codec_lz4_raw { lz4_raw_decompress(compressed, uncompressed_size)! }
		pq_codec_zstd { zstd.decompress(compressed)! }
		else { return error('io.from_parquet: unsupported Parquet codec id=${codec}') }
	}
	if out.len != uncompressed_size {
		return error('io.from_parquet: decompressed page size ${out.len} != declared ${uncompressed_size}')
	}
	return out
}

// lz4_block_decode decodes one LZ4 block. `limit` bounds every literal and
// match copy so a crafted block cannot expand past the caller's budget; the
// decoded length may be smaller (a frame block has no per-block size field).
// lz4_block_decode_into decodes one LZ4 block, appending to `out`. Matches may
// reach into bytes already present in `out` (needed for linked frame blocks),
// and `limit` bounds the total output length.
fn lz4_block_decode_into(src []u8, mut out []u8, limit int) ! {
	if limit < 0 {
		return error('io.from_parquet: negative LZ4 output limit')
	}
	mut pos := 0
	for pos < src.len {
		token := src[pos]
		pos++
		mut lit_len := int(token >> 4)
		if lit_len == 15 {
			mut more := true
			for more {
				if pos >= src.len {
					return error('io.from_parquet: truncated LZ4 literal length')
				}
				b := src[pos]
				pos++
				lit_len += int(b)
				more = b == 255
			}
		}
		if pos + lit_len > src.len {
			return error('io.from_parquet: truncated LZ4 literals')
		}
		if out.len + lit_len > limit {
			return error('io.from_parquet: LZ4 literals exceed declared page size')
		}
		out << src[pos..pos + lit_len]
		pos += lit_len
		if pos == src.len {
			// The last sequence carries literals only.
			break
		}
		if pos + 2 > src.len {
			return error('io.from_parquet: truncated LZ4 match offset')
		}
		offset := int(src[pos]) | (int(src[pos + 1]) << 8)
		pos += 2
		if offset == 0 || offset > out.len {
			return error('io.from_parquet: invalid LZ4 match offset ${offset}')
		}
		mut match_len := int(token & 0x0f) + 4
		if (token & 0x0f) == 15 {
			mut more := true
			for more {
				if pos >= src.len {
					return error('io.from_parquet: truncated LZ4 match length')
				}
				b := src[pos]
				pos++
				match_len += int(b)
				more = b == 255
			}
		}
		if out.len + match_len > limit {
			return error('io.from_parquet: LZ4 match exceeds declared page size')
		}
		start := out.len - offset
		for i in 0 .. match_len {
			// Overlapping matches read bytes appended earlier in this loop.
			out << out[start + i]
		}
	}
}

// lz4_block_decode decodes one independent LZ4 block.
fn lz4_block_decode(src []u8, limit int) ![]u8 {
	mut out := []u8{cap: limit}
	lz4_block_decode_into(src, mut out, limit)!
	return out
}

// lz4_raw_decompress decodes one LZ4 block (the raw block format behind
// Parquet's LZ4_RAW codec). `expected` is the header's uncompressed size.
fn lz4_raw_decompress(src []u8, expected int) ![]u8 {
	out := lz4_block_decode(src, expected)!
	if out.len != expected {
		return error('io.from_parquet: LZ4 decompressed ${out.len} bytes, header declares ${expected}')
	}
	return out
}

// big_endian_u32_at reads a big-endian u32 without depending on vlib helpers.
fn big_endian_u32_at(src []u8, pos int) u32 {
	return u32(src[pos]) << 24 | u32(src[pos + 1]) << 16 | u32(src[pos + 2]) << 8 | u32(src[pos + 3])
}

// lz4_decompress_compat decodes the three framings historically written under
// Parquet's LZ4 codec: the LZ4 frame format, Hadoop's block framing, and bare
// LZ4 blocks (some parquet-cpp releases wrote those with codec id 5).
fn lz4_decompress_compat(src []u8, expected int) ![]u8 {
	if src.len >= 4 && src[0] == 0x04 && src[1] == 0x22 && src[2] == 0x4D && src[3] == 0x18 {
		return lz4_frame_decompress(src, expected)
	}
	if src.len >= 8 {
		// Hadoop framing starts with the block's original size, which can
		// never exceed the page size, followed by the compressed size.
		orig := int(big_endian_u32_at(src, 0))
		comp := int(big_endian_u32_at(src, 4))
		if orig > 0 && orig <= expected && comp > 0 && comp <= src.len - 8 {
			return lz4_hadoop_decompress(src, expected)
		}
	}
	return lz4_raw_decompress(src, expected)
}

// lz4_frame_decompress decodes the LZ4 frame format (magic 0x184D2204).
// Checksums are skipped: they validate integrity, not the decoded bytes.
fn lz4_frame_decompress(src []u8, expected int) ![]u8 {
	if src.len < 7 {
		return error('io.from_parquet: truncated LZ4 frame header')
	}
	mut pos := 4
	flg := src[pos]
	pos++
	pos++ // BD byte (block size limits; the page size bounds us instead)
	if (flg >> 6) != 1 {
		return error('io.from_parquet: unsupported LZ4 frame version')
	}
	if (flg & 0x08) != 0 {
		pos += 8 // content size
	}
	if (flg & 0x01) != 0 {
		pos += 4 // dictionary id
	}
	pos++ // header checksum
	block_checksum := (flg & 0x10) != 0
	content_checksum := (flg & 0x04) != 0
	// Linked blocks (FLG bit 5 clear) may reference earlier blocks' output.
	block_independent := (flg & 0x20) != 0
	mut out := []u8{cap: expected}
	for {
		if pos + 4 > src.len {
			return error('io.from_parquet: truncated LZ4 frame block header')
		}
		size_raw := binary.little_endian_u32_at(src, pos)
		pos += 4
		if size_raw == 0 {
			break
		}
		uncompressed := (size_raw & 0x80000000) != 0
		size := int(size_raw & 0x7fffffff)
		if pos + size > src.len {
			return error('io.from_parquet: LZ4 frame block exceeds input')
		}
		if uncompressed {
			if out.len + size > expected {
				return error('io.from_parquet: LZ4 frame exceeds declared page size')
			}
			out << src[pos..pos + size]
		} else if block_independent {
			block_out := lz4_block_decode(src[pos..pos + size], expected - out.len)!
			out << block_out
		} else {
			lz4_block_decode_into(src[pos..pos + size], mut out, expected)!
		}
		pos += size
		if block_checksum {
			pos += 4
		}
	}
	if content_checksum {
		pos += 4
	}
	if out.len != expected {
		return error('io.from_parquet: LZ4 frame decompressed ${out.len} bytes, header declares ${expected}')
	}
	return out
}

// lz4_hadoop_decompress decodes Hadoop's LZ4 block framing:
// <4-byte BE original length> then <4-byte BE compressed length><block> repeats.
fn lz4_hadoop_decompress(src []u8, expected int) ![]u8 {
	mut out := []u8{cap: expected}
	mut pos := 0
	for pos + 4 <= src.len {
		orig := int(big_endian_u32_at(src, pos))
		pos += 4
		if orig <= 0 {
			break
		}
		if out.len + orig > expected {
			return error('io.from_parquet: Hadoop LZ4 block exceeds declared page size')
		}
		mut produced := 0
		for produced < orig {
			if pos + 4 > src.len {
				return error('io.from_parquet: truncated Hadoop LZ4 block header')
			}
			comp := int(big_endian_u32_at(src, pos))
			pos += 4
			if comp <= 0 || pos + comp > src.len {
				return error('io.from_parquet: invalid Hadoop LZ4 block length ${comp}')
			}
			block := lz4_block_decode(src[pos..pos + comp], orig - produced)!
			if block.len == 0 {
				return error('io.from_parquet: Hadoop LZ4 block produced no output')
			}
			out << block
			produced += block.len
			pos += comp
		}
	}
	if out.len != expected {
		return error('io.from_parquet: LZ4 decompressed ${out.len} bytes, header declares ${expected}')
	}
	return out
}

fn encode_def_levels_rle(col series.Series) []u8 {
	n := col.len()
	mut vals := []u32{cap: n}
	for i in 0 .. n {
		vals << if col.is_valid(i) { u32(1) } else { u32(0) }
	}
	return encode_rle_hybrid(vals, 1)
}

fn bit_width_for_max(max_val int) int {
	if max_val <= 1 {
		return 1
	}
	mut v := max_val
	mut bw := 0
	for v > 0 {
		v >>= 1
		bw++
	}
	return bw
}

// encode_rle_hybrid writes Parquet RLE/bit-packed hybrid encoding for `bit_width` in 1..31.
fn encode_rle_hybrid(vals []u32, bit_width int) []u8 {
	if vals.len == 0 {
		return []u8{}
	}
	mut out := []u8{cap: vals.len + 16}
	byte_width := (bit_width + 7) / 8
	mut i := 0
	for i < vals.len {
		// Check for a homogeneous run of length >= 8.
		mut run_end := i + 1
		for run_end < vals.len && vals[run_end] == vals[i] {
			run_end++
		}
		run_len := run_end - i
		if run_len >= 8 || (run_len == vals.len - i && run_len > 0) {
			header := u32(run_len << 1)
			append_uvarint_to(mut out, header)
			mut v := vals[i]
			for _ in 0 .. byte_width {
				out << u8(v & 0xff)
				v >>= 8
			}
			i = run_end
			continue
		}
		// Emit bit-packed groups of 8 values until a run of >= 8 or end.
		mut group_end := i
		for group_end < vals.len {
			// Peek ahead for run >= 8.
			mut r := group_end + 1
			for r < vals.len && vals[r] == vals[group_end] && (r - group_end) < 8 {
				r++
			}
			if r - group_end >= 8 && group_end > i {
				break
			}
			group_end += 8
			if group_end - i >= 512 {
				break
			}
		}
		if group_end > vals.len {
			// Pad final partial group up to multiple of 8.
			num_groups := (vals.len - i + 7) / 8
			header := u32((num_groups << 1) | 1)
			append_uvarint_to(mut out, header)
			pack_bits_into(mut out, vals[i..], num_groups * 8, bit_width)
			i = vals.len
		} else {
			num_groups := (group_end - i) / 8
			header := u32((num_groups << 1) | 1)
			append_uvarint_to(mut out, header)
			pack_bits_into(mut out, vals[i..group_end], num_groups * 8, bit_width)
			i = group_end
		}
	}
	return out
}

fn pack_bits_into(mut out []u8, vals []u32, padded_count int, bit_width int) {
	mut bit_buf := u64(0)
	mut bits_in_buf := 0
	mask := (u64(1) << u32(bit_width)) - 1
	for idx in 0 .. padded_count {
		v := if idx < vals.len { u64(vals[idx]) & mask } else { u64(0) }
		bit_buf |= v << u32(bits_in_buf)
		bits_in_buf += bit_width
		for bits_in_buf >= 8 {
			out << u8(bit_buf & 0xff)
			bit_buf >>= 8
			bits_in_buf -= 8
		}
	}
	if bits_in_buf > 0 {
		out << u8(bit_buf & 0xff)
	}
}

fn decode_rle_hybrid(src []u8, count int, bit_width int) ![]u32 {
	if count == 0 {
		return []u32{}
	}
	if bit_width == 0 {
		return []u32{len: count}
	}
	mut out := []u32{cap: count}
	mut pos := 0
	byte_width := (bit_width + 7) / 8
	mask := (u64(1) << u32(bit_width)) - 1

	for out.len < count {
		if pos >= src.len {
			return error('io.parquet: truncated RLE/bit-packed stream (got ${out.len}/${count})')
		}
		header, next_pos := read_uvarint_from(src, pos)!
		pos = next_pos
		if (header & 1) == 0 {
			run_len := int(header >> 1)
			if pos + byte_width > src.len {
				return error('io.parquet: truncated RLE run value')
			}
			mut val := u32(0)
			for b in 0 .. byte_width {
				val |= u32(src[pos + b]) << u32(8 * b)
			}
			pos += byte_width
			take := if out.len + run_len > count { count - out.len } else { run_len }
			for _ in 0 .. take {
				out << val
			}
		} else {
			num_groups := int(header >> 1)
			total_packed := num_groups * 8
			bytes_needed := num_groups * bit_width
			if pos + bytes_needed > src.len {
				return error('io.parquet: truncated bit-packed run')
			}
			mut bit_buf := u64(0)
			mut bits_avail := 0
			mut bp := pos
			mut emitted := 0
			for emitted < total_packed && out.len < count {
				for bits_avail < bit_width {
					bit_buf |= u64(src[bp]) << u32(bits_avail)
					bp++
					bits_avail += 8
				}
				out << u32(bit_buf & mask)
				bit_buf >>= u32(bit_width)
				bits_avail -= bit_width
				emitted++
			}
			pos += bytes_needed
		}
	}
	return out
}

fn append_uvarint_to(mut out []u8, val u32) {
	mut v := val
	for v >= 0x80 {
		out << u8((v & 0x7f) | 0x80)
		v >>= 7
	}
	out << u8(v)
}

fn read_uvarint_from(src []u8, start int) !(u32, int) {
	mut val := u32(0)
	mut shift := u32(0)
	mut pos := start
	for pos < src.len && (pos - start) < 5 {
		b := src[pos]
		pos++
		val |= u32(b & 0x7f) << shift
		if (b & 0x80) == 0 {
			return val, pos
		}
		shift += 7
	}
	return error('io.parquet: invalid uvarint in RLE stream')
}

// PqByteReader is a bounds-checked cursor over an encoded Parquet payload.
struct PqByteReader {
	data []u8
mut:
	pos int
}

fn (mut r PqByteReader) read_u8() !u8 {
	if r.pos >= r.data.len {
		return error('io.from_parquet: unexpected end of encoded values')
	}
	b := r.data[r.pos]
	r.pos++
	return b
}

fn (mut r PqByteReader) read_uvarint() !u64 {
	mut val := u64(0)
	mut shift := u32(0)
	for {
		b := r.read_u8()!
		if shift >= 64 {
			return error('io.from_parquet: varint overflow')
		}
		val |= u64(b & 0x7f) << shift
		if (b & 0x80) == 0 {
			return val
		}
		shift += 7
	}
	return val
}

fn (mut r PqByteReader) read_zigzag_i64() !i64 {
	u := r.read_uvarint()!
	return i64(u >> 1) ^ -i64(u & 1)
}

// decode_delta_binary_packed decodes the DELTA_BINARY_PACKED encoding used for
// INT32/INT64 values. The header carries the first value; every block stores a
// min-delta plus bit-packed deltas in fixed-size miniblocks. The final block is
// padded: its unused miniblocks still carry a bit-width byte but no data, so
// every header byte is consumed to leave `r.pos` at the end of the stream.
fn decode_delta_binary_packed(mut r PqByteReader, count int) ![]i64 {
	if count == 0 {
		return []i64{}
	}
	block_size := int(r.read_uvarint()!)
	mini_per_block := int(r.read_uvarint()!)
	total := int(r.read_uvarint()!)
	first := r.read_zigzag_i64()!
	if block_size <= 0 || mini_per_block <= 0 || block_size % mini_per_block != 0 {
		return error('io.from_parquet: invalid DELTA_BINARY_PACKED header (block=${block_size}, miniblocks=${mini_per_block})')
	}
	// The spec requires a multiple of 128 values per block and a multiple of
	// 32 per miniblock. The upper bound keeps a crafted header from sizing
	// massive allocations or loop counts; real writers use 128..4096.
	if block_size % 128 != 0 || block_size > 1_048_576 || (block_size / mini_per_block) % 32 != 0 {
		return error('io.from_parquet: unsupported DELTA_BINARY_PACKED layout (block=${block_size}, miniblocks=${mini_per_block})')
	}
	if total != count {
		return error('io.from_parquet: DELTA_BINARY_PACKED declares ${total} values, expected ${count}')
	}
	values_per_mini := block_size / mini_per_block
	mut out := []i64{cap: count}
	out << first
	mut current := first
	for out.len < total {
		min_delta := r.read_zigzag_i64()!
		// All miniblock bit widths of a block come before the miniblock
		// bodies. Widths of unneeded trailing miniblocks are still present
		// and carry no body, so only inspect widths that will be read.
		mut widths := []int{cap: mini_per_block}
		for _ in 0 .. mini_per_block {
			widths << int(r.read_u8()!)
		}
		for m in 0 .. mini_per_block {
			remaining := total - out.len
			if remaining <= 0 {
				continue
			}
			bit_width := widths[m]
			if bit_width > 64 {
				return error('io.from_parquet: invalid DELTA_BINARY_PACKED bit width ${bit_width}')
			}
			// The last miniblock is padded to a full miniblock body, so
			// always unpack `values_per_mini` values and only keep the ones
			// still needed; reading fewer would desync the stream. u128
			// holds the leftover bits for bit widths above 56 without
			// losing any to the accumulator's width.
			mut bit_buf := u128(0)
			mut bits := 0
			for _ in 0 .. values_per_mini {
				for bits < bit_width {
					b := r.read_u8()!
					bit_buf |= u128(b) << u32(bits)
					bits += 8
				}
				mask := (u128(1) << u32(bit_width)) - 1
				delta := u64(bit_buf & mask)
				bit_buf >>= u32(bit_width)
				bits -= bit_width
				if out.len < total {
					// Two's-complement wrap-around is the specified behaviour
					// for overflowing deltas; V's integer arithmetic wraps.
					current = current + min_delta
					current = current + i64(delta)
					out << current
				}
			}
		}
	}
	return out
}

// decode_delta_length_byte_array decodes DELTA_LENGTH_BYTE_ARRAY: the lengths
// are a DELTA_BINARY_PACKED stream followed by the concatenated bytes.
fn decode_delta_length_byte_array(raw []u8, count int) ![]string {
	mut r := PqByteReader{
		data: raw
	}
	lens := decode_delta_binary_packed(mut r, count)!
	mut out := []string{cap: count}
	for l in lens {
		ln := int(l)
		// Compare against the remaining length so `r.pos + ln` cannot
		// overflow for a crafted i64 length.
		if ln < 0 || ln > r.data.len - r.pos {
			return error('io.from_parquet: DELTA_LENGTH_BYTE_ARRAY length ${ln} exceeds payload')
		}
		out << r.data[r.pos..r.pos + ln].bytestr()
		r.pos += ln
	}
	return out
}

// decode_delta_byte_array decodes DELTA_BYTE_ARRAY: prefix lengths as
// DELTA_BINARY_PACKED, then the suffixes as DELTA_LENGTH_BYTE_ARRAY.
fn decode_delta_byte_array(raw []u8, count int) ![]string {
	mut r := PqByteReader{
		data: raw
	}
	prefix_lens := decode_delta_binary_packed(mut r, count)!
	suffixes := decode_delta_length_byte_array(r.data[r.pos..], count)!
	mut out := []string{cap: count}
	mut prev := ''
	for i in 0 .. count {
		pl := int(prefix_lens[i])
		if pl < 0 || pl > prev.len {
			return error('io.from_parquet: DELTA_BYTE_ARRAY prefix length ${pl} exceeds previous value')
		}
		val := prev[..pl] + suffixes[i]
		out << val
		prev = val
	}
	return out
}

fn encode_column_plain_non_null(col series.Series) []u8 {
	n := col.len()
	mut out := []u8{cap: n * 8}
	match col.dtype {
		.f64 {
			for i in 0 .. n {
				if col.is_valid(i) {
					bits := *unsafe { &u64(&col.f64_data[i]) }
					append_i64_le(mut out, i64(bits))
				}
			}
		}
		.i64 {
			for i in 0 .. n {
				if col.is_valid(i) {
					append_i64_le(mut out, col.i64_data[i])
				}
			}
		}
		.string {
			for i in 0 .. n {
				if col.is_valid(i) {
					s := col.str_data[i]
					append_i32_le(mut out, i32(s.len))
					if s.len > 0 {
						out << s.bytes()
					}
				}
			}
		}
		.bool {
			mut valid_bools := []bool{cap: n}
			for i in 0 .. n {
				if col.is_valid(i) {
					valid_bools << col.bool_data[i]
				}
			}
			nbytes := (valid_bools.len + 7) / 8
			mut packed := []u8{len: nbytes}
			for bi, bval in valid_bools {
				if bval {
					packed[bi >> 3] |= u8(1 << (bi & 7))
				}
			}
			out << packed
		}
	}
	return out
}

fn encode_column_dictionary_page_and_indices(col series.Series) !([]u8, []u8, int) {
	n := col.len()
	mut dict_bytes := []u8{cap: 256}
	mut indices := []u32{cap: n}

	match col.dtype {
		.string {
			mut seen := map[string]u32{}
			mut uniq := []string{}
			for i in 0 .. n {
				if col.is_null(i) {
					continue
				}
				v := col.str_data[i]
				if v in seen {
					indices << seen[v]
				} else {
					id := u32(uniq.len)
					seen[v] = id
					uniq << v
					indices << id
				}
			}
			for u in uniq {
				append_i32_le(mut dict_bytes, i32(u.len))
				if u.len > 0 {
					dict_bytes << u.bytes()
				}
			}
			return encode_dict_indices_payload(dict_bytes, indices, uniq.len)
		}
		.i64 {
			mut seen := map[i64]u32{}
			mut uniq := []i64{}
			for i in 0 .. n {
				if col.is_null(i) {
					continue
				}
				v := col.i64_data[i]
				if v in seen {
					indices << seen[v]
				} else {
					id := u32(uniq.len)
					seen[v] = id
					uniq << v
					indices << id
				}
			}
			for u in uniq {
				append_i64_le(mut dict_bytes, u)
			}
			return encode_dict_indices_payload(dict_bytes, indices, uniq.len)
		}
		.f64 {
			mut seen := map[u64]u32{}
			mut uniq := []f64{}
			for i in 0 .. n {
				if col.is_null(i) {
					continue
				}
				v := col.f64_data[i]
				bits := *unsafe { &u64(&v) }
				if bits in seen {
					indices << seen[bits]
				} else {
					id := u32(uniq.len)
					seen[bits] = id
					uniq << v
					indices << id
				}
			}
			for u in uniq {
				bits := *unsafe { &u64(&u) }
				append_i64_le(mut dict_bytes, i64(bits))
			}
			return encode_dict_indices_payload(dict_bytes, indices, uniq.len)
		}
		.bool {
			return error('io.parquet: dictionary encoding is not used for bool columns')
		}
	}
}

fn encode_dict_indices_payload(dict_bytes []u8, indices []u32, dict_len int) !([]u8, []u8, int) {
	if dict_len == 0 {
		return []u8{}, []u8{}, 0
	}
	bw := bit_width_for_max(dict_len - 1)
	mut idx_payload := []u8{cap: indices.len + 8}
	idx_payload << u8(bw)
	idx_payload << encode_rle_hybrid(indices, bw)
	return dict_bytes, idx_payload, dict_len
}

fn encode_pq_dictionary_page_header(uncompressed_len i32, compressed_len i32, num_values i32) []u8 {
	mut w := new_thrift_writer(64)
	w.write_struct_begin()
	w.write_i32_field(1, pq_page_dictionary)
	w.write_i32_field(2, uncompressed_len)
	w.write_i32_field(3, compressed_len)
	w.write_field_begin(7, tc_struct)
	w.write_struct_begin()
	w.write_i32_field(1, num_values)
	w.write_i32_field(2, pq_enc_plain)
	w.write_struct_end()
	w.write_struct_end()
	return w.buf
}

fn encode_pq_data_page_header(uncompressed_len i32, compressed_len i32, num_values i32, encoding i32) []u8 {
	mut w := new_thrift_writer(64)
	w.write_struct_begin()
	w.write_i32_field(1, pq_page_data)
	w.write_i32_field(2, uncompressed_len)
	w.write_i32_field(3, compressed_len)
	w.write_field_begin(5, tc_struct)
	w.write_struct_begin()
	w.write_i32_field(1, num_values)
	w.write_i32_field(2, encoding)
	w.write_i32_field(3, pq_enc_rle)
	w.write_i32_field(4, pq_enc_rle)
	w.write_struct_end()
	w.write_struct_end()
	return w.buf
}

fn encode_pq_file_metadata(df frame.DataFrame, col_metas []PqColumnMeta, col_offsets []i64, total_rg_bytes i64) []u8 {
	mut w := new_thrift_writer(512)
	w.write_struct_begin()
	w.write_i32_field(1, 2) // version 2

	// Field 2: schema list<SchemaElement> (root + leaf columns)
	w.write_field_begin(2, tc_list)
	w.write_list_begin(tc_struct, 1 + df.width())

	// Root schema element
	w.write_struct_begin()
	w.write_string_field(4, 'schema')
	w.write_i32_field(5, i32(df.width()))
	w.write_struct_end()

	for col in df.columns {
		w.write_struct_begin()
		w.write_i32_field(1, series_dtype_to_pq(col.dtype))
		rep := if col.has_nulls() { pq_rep_optional } else { pq_rep_required }
		w.write_i32_field(3, rep)
		w.write_string_field(4, col.name)
		if col.dtype == .string {
			w.write_i32_field(6, 0) // ConvertedType.UTF8
		}
		w.write_struct_end()
	}

	// Field 3: num_rows
	w.write_i64_field(3, i64(df.height()))

	// Field 4: row_groups
	w.write_field_begin(4, tc_list)
	w.write_list_begin(tc_struct, 1)
	w.write_struct_begin()

	w.write_field_begin(1, tc_list)
	w.write_list_begin(tc_struct, col_metas.len)
	for ci, cm in col_metas {
		w.write_struct_begin()
		w.write_i64_field(2, col_offsets[ci])
		w.write_field_begin(3, tc_struct)
		w.write_struct_begin()
		w.write_i32_field(1, cm.pq_type)
		w.write_field_begin(2, tc_list)
		w.write_list_begin(tc_i32, cm.encodings.len)
		for enc in cm.encodings {
			w.write_zigzag_i32(enc)
		}
		w.write_field_begin(3, tc_list)
		w.write_list_begin(tc_binary, cm.path_in_schema.len)
		for p in cm.path_in_schema {
			w.write_uvarint(u64(p.len))
			w.buf << p.bytes()
		}
		w.write_i32_field(4, cm.codec)
		w.write_i64_field(5, cm.num_values)
		w.write_i64_field(6, cm.total_uncompressed_size)
		w.write_i64_field(7, cm.total_compressed_size)
		w.write_i64_field(9, cm.data_page_offset)
		if cm.has_dict_offset {
			w.write_i64_field(11, cm.dictionary_page_offset)
		}
		w.write_struct_end()
		w.write_struct_end()
	}

	w.write_i64_field(2, total_rg_bytes)
	w.write_i64_field(3, i64(df.height()))
	w.write_struct_end()

	// Field 6: created_by
	w.write_string_field(6, 'vdl-0.1.0')
	w.write_struct_end()
	return w.buf
}

struct PqRowGroup {
	columns  []PqColumnMeta
	num_rows i64
}

fn decode_pq_file_metadata(buf []u8) !([]PqSchemaElem, i64, []PqRowGroup) {
	mut r := new_thrift_reader(buf)
	r.read_struct_begin()
	mut schema := []PqSchemaElem{}
	mut num_rows := i64(0)
	mut row_groups := []PqRowGroup{}
	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		match fid {
			2 {
				et, cnt := r.read_list_begin()!
				if et != tc_struct {
					return error('io.from_parquet: expected struct list for schema')
				}
				for _ in 0 .. cnt {
					schema << read_pq_schema_elem(mut r)!
				}
			}
			3 {
				num_rows = r.read_zigzag_i64()!
			}
			4 {
				et, cnt := r.read_list_begin()!
				if et != tc_struct {
					return error('io.from_parquet: expected struct list for row_groups')
				}
				for _ in 0 .. cnt {
					row_groups << read_pq_row_group(mut r)!
				}
			}
			else {
				r.skip(ft)!
			}
		}
	}
	r.read_struct_end()
	return schema, num_rows, row_groups
}

fn read_pq_schema_elem(mut r ThriftCompactReader) !PqSchemaElem {
	r.read_struct_begin()
	mut name := ''
	mut has_type := false
	mut pq_type := i32(0)
	mut type_length := i32(0)
	mut has_rep := false
	mut rep_type := pq_rep_required
	mut num_children := i32(0)
	mut converted_type := i32(-1)
	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		match fid {
			1 {
				pq_type = r.read_zigzag_i32()!
				has_type = true
			}
			2 {
				type_length = r.read_zigzag_i32()!
			}
			3 {
				rep_type = r.read_zigzag_i32()!
				has_rep = true
			}
			4 {
				name = r.read_string()!
			}
			5 {
				num_children = r.read_zigzag_i32()!
			}
			6 {
				converted_type = r.read_zigzag_i32()!
			}
			else {
				r.skip(ft)!
			}
		}
	}
	r.read_struct_end()
	return PqSchemaElem{
		name:           name
		has_type:       has_type
		pq_type:        pq_type
		type_length:    type_length
		has_rep:        has_rep
		rep_type:       rep_type
		num_children:   num_children
		converted_type: converted_type
	}
}

fn read_pq_row_group(mut r ThriftCompactReader) !PqRowGroup {
	r.read_struct_begin()
	mut cols := []PqColumnMeta{}
	mut num_rows := i64(0)
	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		match fid {
			1 {
				et, cnt := r.read_list_begin()!
				if et != tc_struct {
					return error('io.from_parquet: expected ColumnChunk struct list')
				}
				for _ in 0 .. cnt {
					cols << read_pq_column_chunk(mut r)!
				}
			}
			3 {
				num_rows = r.read_zigzag_i64()!
			}
			else {
				r.skip(ft)!
			}
		}
	}
	r.read_struct_end()
	return PqRowGroup{
		columns:  cols
		num_rows: num_rows
	}
}

fn read_pq_column_chunk(mut r ThriftCompactReader) !PqColumnMeta {
	r.read_struct_begin()
	mut meta := PqColumnMeta{}
	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		if fid == 3 && ft == tc_struct {
			meta = read_pq_column_meta(mut r)!
		} else {
			r.skip(ft)!
		}
	}
	r.read_struct_end()
	return meta
}

fn read_pq_column_meta(mut r ThriftCompactReader) !PqColumnMeta {
	r.read_struct_begin()
	mut pq_type := i32(0)
	mut encodings := []i32{}
	mut path_in_schema := []string{}
	mut codec := i32(0)
	mut num_values := i64(0)
	mut total_uncomp := i64(0)
	mut total_comp := i64(0)
	mut data_page_offset := i64(0)
	mut has_dict_offset := false
	mut dict_offset := i64(0)

	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		match fid {
			1 {
				pq_type = r.read_zigzag_i32()!
			}
			2 {
				_, cnt := r.read_list_begin()!
				for _ in 0 .. cnt {
					encodings << r.read_zigzag_i32()!
				}
			}
			3 {
				_, cnt := r.read_list_begin()!
				for _ in 0 .. cnt {
					path_in_schema << r.read_string()!
				}
			}
			4 {
				codec = r.read_zigzag_i32()!
			}
			5 {
				num_values = r.read_zigzag_i64()!
			}
			6 {
				total_uncomp = r.read_zigzag_i64()!
			}
			7 {
				total_comp = r.read_zigzag_i64()!
			}
			9 {
				data_page_offset = r.read_zigzag_i64()!
			}
			11 {
				dict_offset = r.read_zigzag_i64()!
				has_dict_offset = true
			}
			else {
				r.skip(ft)!
			}
		}
	}
	r.read_struct_end()
	return PqColumnMeta{
		pq_type:                 pq_type
		encodings:               encodings
		path_in_schema:          path_in_schema
		codec:                   codec
		num_values:              num_values
		total_uncompressed_size: total_uncomp
		total_compressed_size:   total_comp
		data_page_offset:        data_page_offset
		has_dict_offset:         has_dict_offset
		dictionary_page_offset:  dict_offset
	}
}

fn read_pq_page_header(data []u8, start_pos int) !(PqPageHeader, int) {
	mut r := ThriftCompactReader{
		data: data
		pos:  start_pos
	}
	r.read_struct_begin()
	mut hdr := PqPageHeader{}
	mut page_type := i32(0)
	mut uncomp := i32(0)
	mut comp := i32(0)
	mut num_vals := i32(0)
	mut enc := i32(0)
	mut def_enc := pq_enc_rle
	mut rep_enc := pq_enc_rle
	mut is_v2 := false
	mut def_len := i32(0)
	mut rep_len := i32(0)
	mut is_compressed := true

	for {
		fid, ft := r.read_field_begin()!
		if ft == tc_stop {
			break
		}
		match fid {
			1 {
				page_type = r.read_zigzag_i32()!
			}
			2 {
				uncomp = r.read_zigzag_i32()!
			}
			3 {
				comp = r.read_zigzag_i32()!
			}
			5 {
				r.read_struct_begin()
				for {
					dfid, dft := r.read_field_begin()!
					if dft == tc_stop {
						break
					}
					match dfid {
						1 { num_vals = r.read_zigzag_i32()! }
						2 { enc = r.read_zigzag_i32()! }
						3 { def_enc = r.read_zigzag_i32()! }
						4 { rep_enc = r.read_zigzag_i32()! }
						else { r.skip(dft)! }
					}
				}
				r.read_struct_end()
			}
			7 {
				r.read_struct_begin()
				for {
					dfid, dft := r.read_field_begin()!
					if dft == tc_stop {
						break
					}
					match dfid {
						1 { num_vals = r.read_zigzag_i32()! }
						2 { enc = r.read_zigzag_i32()! }
						else { r.skip(dft)! }
					}
				}
				r.read_struct_end()
			}
			8 {
				is_v2 = true
				r.read_struct_begin()
				for {
					dfid, dft := r.read_field_begin()!
					if dft == tc_stop {
						break
					}
					match dfid {
						1 { num_vals = r.read_zigzag_i32()! }
						4 { enc = r.read_zigzag_i32()! }
						5 { def_len = r.read_zigzag_i32()! }
						6 { rep_len = r.read_zigzag_i32()! }
						7 { is_compressed = dft == tc_bool_true }
						else { r.skip(dft)! }
					}
				}
				r.read_struct_end()
			}
			else {
				r.skip(ft)!
			}
		}
	}
	r.read_struct_end()
	hdr = PqPageHeader{
		page_type:              page_type
		uncompressed_page_size: uncomp
		compressed_page_size:   comp
		num_values:             num_vals
		encoding:               enc
		def_level_encoding:     def_enc
		rep_level_encoding:     rep_enc
		is_v2:                  is_v2 || page_type == pq_page_data_v2
		def_levels_byte_len:    def_len
		rep_levels_byte_len:    rep_len
		is_compressed:          is_compressed
	}
	return hdr, r.pos
}

// PqDictionary holds the typed values decoded from a DICTIONARY_PAGE and the
// offset just past it.
struct PqDictionary {
mut:
	next_offset int
	f64_vals    []f64
	i64_vals    []i64
	str_vals    []string
}

// decode_pq_dictionary_page decodes the dictionary page at `doff`. A page with
// zero entries is legal (an all-null column) and yields empty value arrays.
fn decode_pq_dictionary_page(data []u8, footer_start int, doff int, ls PqSchemaElem, dtype series.DType, meta PqColumnMeta) !PqDictionary {
	if doff < 4 || doff >= footer_start {
		return error('io.from_parquet: dictionary_page_offset ${doff} out of bounds')
	}
	dhdr, dpayload_start := read_pq_page_header(data, doff)!
	if dhdr.page_type != pq_page_dictionary {
		return error('io.from_parquet: expected DICTIONARY_PAGE at offset ${doff}')
	}
	dlen := int(dhdr.compressed_page_size)
	if dlen < 0 || dpayload_start + dlen > footer_start {
		return error('io.from_parquet: compressed dictionary page exceeds bounds')
	}
	mut dict := PqDictionary{
		next_offset: dpayload_start + dlen
	}
	dcnt := int(dhdr.num_values)
	if dcnt > 0 {
		dict_raw := decompress_pq_page(data[dpayload_start..dpayload_start + dlen], int(dhdr.uncompressed_page_size),
			meta.codec)!
		match dtype {
			.f64 { dict.f64_vals = decode_plain_f64_phys(dict_raw, dcnt, ls.pq_type)! }
			.i64 { dict.i64_vals = decode_plain_i64_phys(dict_raw, dcnt, ls.pq_type)! }
			.string {
				dict.str_vals = decode_plain_string_phys(dict_raw, dcnt, ls.pq_type, ls.type_length)!
			}
			.bool { return error('io.from_parquet: dictionary page not supported for bool') }
		}
	}
	return dict
}

fn decode_pq_column_chunk(data []u8, footer_start int, ls PqSchemaElem, dtype series.DType, meta PqColumnMeta) !series.Series {
	is_optional := ls.rep_type == pq_rep_optional
	mut dict_f64 := []f64{}
	mut dict_i64 := []i64{}
	mut dict_str := []string{}
	mut dictionary_loaded := false
	mut poff := int(meta.data_page_offset)

	if meta.has_dict_offset && meta.dictionary_page_offset > 0 {
		d := decode_pq_dictionary_page(data, footer_start, int(meta.dictionary_page_offset),
			ls, dtype, meta)!
		dict_f64 = d.f64_vals
		dict_i64 = d.i64_vals
		dict_str = d.str_vals
		dictionary_loaded = true
	} else if poff >= 4 && poff < footer_start {
		// Some writers place the dictionary page at data_page_offset without
		// recording dictionary_page_offset (or record zero).
		hdr, _ := read_pq_page_header(data, poff)!
		if hdr.page_type == pq_page_dictionary {
			d := decode_pq_dictionary_page(data, footer_start, poff, ls, dtype, meta)!
			dict_f64 = d.f64_vals
			dict_i64 = d.i64_vals
			dict_str = d.str_vals
			dictionary_loaded = true
			poff = d.next_offset
		}
	}

	// A column chunk may hold many data pages; consume pages until the
	// chunk's declared num_values are all decoded (reading only the first
	// page silently truncated multi-page chunks).
	total := int(meta.num_values)
	mut parts := []series.Series{}
	mut consumed := 0
	for consumed < total {
		page, next := decode_pq_data_page(data, footer_start, poff, ls, dtype, meta,
			is_optional, total - consumed, dictionary_loaded, dict_f64, dict_i64, dict_str)!
		// Empty data pages are legal (parquet-testing
		// empty_data_pages_v1.parquet starts with them); progress is
		// guaranteed by the offset advancing past each page header.
		if next <= poff {
			return error('io.from_parquet: data page at offset ${poff} does not advance')
		}
		consumed += page.len()
		if page.len() > 0 {
			parts << page
		}
		poff = next
	}
	if consumed > total {
		return error('io.from_parquet: data pages hold ${consumed} values but chunk declares ${total}')
	}
	if parts.len == 1 {
		return parts[0]
	}
	if parts.len == 0 {
		// Chunk declares zero values: return an empty typed column.
		return match dtype {
			.f64 { series.new_f64_nullable(ls.name, []f64{}, []bool{})! }
			.i64 { series.new_i64_nullable(ls.name, []i64{}, []bool{})! }
			.string { series.new_string_nullable(ls.name, []string{}, []bool{})! }
			.bool { series.new_bool_nullable(ls.name, []bool{}, []bool{})! }
		}
	}
	return concat_pq_series(parts, ls.name, dtype)
}

// concat_pq_series concatenates same-dtype page results into one Series.
fn concat_pq_series(parts []series.Series, name string, dtype series.DType) !series.Series {
	mut total := 0
	for p in parts {
		total += p.len()
	}
	mut valid := []bool{cap: total}
	for p in parts {
		for r in 0 .. p.len() {
			valid << p.is_valid(r)
		}
	}
	vbitmap := series.ValidityBitmap.from_bools(valid)
	match dtype {
		.f64 {
			mut vals := []f64{cap: total}
			for p in parts {
				vals << p.f64_data
			}
			return series.new_from_parts(name, dtype, vbitmap, vals, []i64{}, []string{},
				[]bool{})
		}
		.i64 {
			mut vals := []i64{cap: total}
			for p in parts {
				vals << p.i64_data
			}
			return series.new_from_parts(name, dtype, vbitmap, []f64{}, vals, []string{},
				[]bool{})
		}
		.string {
			mut vals := []string{cap: total}
			for p in parts {
				vals << p.str_data
			}
			return series.new_from_parts(name, dtype, vbitmap, []f64{}, []i64{}, vals,
				[]bool{})
		}
		.bool {
			mut vals := []bool{cap: total}
			for p in parts {
				vals << p.bool_data
			}
			return series.new_from_parts(name, dtype, vbitmap, []f64{}, []i64{}, []string{},
				vals)
		}
	}
}

// decode_pq_data_page decodes the single data page at `poff` and returns its
// values plus the offset just past the page payload.
fn decode_pq_data_page(data []u8, footer_start int, poff int, ls PqSchemaElem, dtype series.DType, meta PqColumnMeta, is_optional bool, remaining int, has_dictionary bool, dict_f64 []f64, dict_i64 []i64, dict_str []string) !(series.Series, int) {
	if poff < 4 || poff >= footer_start {
		return error('io.from_parquet: data_page_offset ${poff} out of bounds')
	}
	phdr, payload_start := read_pq_page_header(data, poff)!
	if phdr.page_type != pq_page_data && phdr.page_type != pq_page_data_v2 {
		return error('io.from_parquet: expected DATA_PAGE at offset ${poff}')
	}
	plen := int(phdr.compressed_page_size)
	if plen < 0 || payload_start + plen > footer_start {
		return error('io.from_parquet: compressed data page exceeds bounds')
	}
	n := int(phdr.num_values)
	// A page cannot hold more values than the chunk still declares, and a
	// negative count would panic on the arrays sized from it below.
	if n < 0 || n > remaining {
		return error('io.from_parquet: page declares ${n} values, chunk has ${remaining} remaining')
	}
	mut valid := []bool{}
	mut non_null_count := 0
	mut val_bytes := []u8{}
	// Data Page V2 stores repetition levels, definition levels and values in
	// that order. Only the values section may be compressed (`is_compressed`),
	// and the level sections carry no length prefix: their sizes come from
	// the page header.
	if phdr.is_v2 {
		rep_len := int(phdr.rep_levels_byte_len)
		def_len := int(phdr.def_levels_byte_len)
		if rep_len < 0 || def_len < 0 || rep_len + def_len > plen {
			return error('io.from_parquet: V2 level sections exceed page bounds')
		}
		// A flat, non-repeated column has max repetition level 0, so a
		// repetition section carries no information; some writers still emit
		// one. Repeated data is rejected earlier in from_parquet by schema.
		valid = []bool{len: n, init: true}
		non_null_count = n
		if is_optional && n > 0 {
			if def_len == 0 {
				return error('io.from_parquet: V2 page is missing definition levels')
			}
			def_levels := decode_rle_hybrid(data[payload_start + rep_len..payload_start + rep_len +
				def_len], n, 1)!
			non_null_count = 0
			for i, dl in def_levels {
				if dl == 0 {
					valid[i] = false
				} else {
					valid[i] = true
					non_null_count++
				}
			}
		} else if !is_optional && def_len > 0 {
			return error('io.from_parquet: V2 required column carries definition levels')
		}
		values_start := payload_start + rep_len + def_len
		if non_null_count == 0 {
			// No values are stored for an all-null page, and the (possibly
			// compressed) empty values section may not decode to bytes.
			val_bytes = []u8{}
		} else if phdr.is_compressed && meta.codec != pq_codec_uncompressed {
			expected := int(phdr.uncompressed_page_size) - rep_len - def_len
			if expected < 0 {
				return error('io.from_parquet: V2 uncompressed page size smaller than level sections')
			}
			val_bytes = decompress_pq_page(data[values_start..payload_start + plen], expected,
				meta.codec)!
		} else {
			val_bytes = data[values_start..payload_start + plen]
		}
	} else {
		page_raw := decompress_pq_page(data[payload_start..payload_start + plen], int(phdr.uncompressed_page_size),
			meta.codec)!
		valid = []bool{len: n, init: true}
		non_null_count = n
		mut cursor := 0
		if is_optional {
			if cursor + 4 > page_raw.len {
				return error('io.from_parquet: missing definition level byte length')
			}
			def_len := int(i32(binary.little_endian_u32_at(page_raw, cursor)))
			cursor += 4
			if def_len < 0 || cursor + def_len > page_raw.len {
				return error('io.from_parquet: definition levels exceed page bounds')
			}
			def_levels := decode_rle_hybrid(page_raw[cursor..cursor + def_len], n, 1)!
			cursor += def_len
			non_null_count = 0
			for i, dl in def_levels {
				if dl == 0 {
					valid[i] = false
				} else {
					valid[i] = true
					non_null_count++
				}
			}
		}
		val_bytes = page_raw[cursor..]
	}

	// Only PLAIN and dictionary value encodings are decoded; anything else
	// (DELTA_*, BYTE_STREAM_SPLIT, ...) must fail loudly instead of being
	// mis-decoded as PLAIN bytes.
	if phdr.encoding != pq_enc_plain && phdr.encoding != pq_enc_rle_dictionary
		&& phdr.encoding != 2 && !(phdr.encoding == pq_enc_rle && dtype == .bool)
		&& !(phdr.encoding == pq_enc_delta_binary_packed && dtype == .i64)
		&& !((phdr.encoding == pq_enc_delta_length_byte_array
			|| phdr.encoding == pq_enc_delta_byte_array) && dtype == .string)
		&& !(phdr.encoding == pq_enc_byte_stream_split && (dtype == .i64 || dtype == .f64
			|| (dtype == .string && ls.pq_type == pq_type_fixed_len_byte_array))) {
		return error('io.from_parquet: unsupported Parquet value encoding id=${phdr.encoding}')
	}
	use_dict := phdr.encoding == pq_enc_rle_dictionary || phdr.encoding == 2
	if use_dict && !has_dictionary {
		return error('io.from_parquet: RLE_DICTIONARY page missing dictionary_page_offset')
	}

	mut idx_vals := []u32{}
	if use_dict && non_null_count > 0 {
		if val_bytes.len < 1 {
			return error('io.from_parquet: missing bit width byte for RLE_DICTIONARY')
		}
		bw := int(val_bytes[0])
		idx_vals = decode_rle_hybrid(val_bytes[1..], non_null_count, bw)!
	}

	match dtype {
		.f64 {
			mut out := []f64{len: n}
			if phdr.encoding == pq_enc_byte_stream_split {
				nbytes := if ls.pq_type == pq_type_float { 4 } else { 8 }
				dense_bytes := decode_byte_stream_split(val_bytes, non_null_count, nbytes)!
				dense := decode_plain_f64_phys(dense_bytes, non_null_count, ls.pq_type)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			} else if use_dict {
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						did := int(idx_vals[k])
						k++
						if did < 0 || did >= dict_f64.len {
							return error('io.from_parquet: dictionary index ${did} OOB')
						}
						out[i] = dict_f64[did]
					}
				}
			} else {
				dense := decode_plain_f64_phys(val_bytes, non_null_count, ls.pq_type)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			}
			s_out := series.new_f64_nullable(ls.name, out, valid)!
			return s_out, payload_start + plen
		}
		.i64 {
			mut out := []i64{len: n}
			if phdr.encoding == pq_enc_byte_stream_split {
				nbytes := if ls.pq_type == pq_type_int32 { 4 } else { 8 }
				dense_bytes := decode_byte_stream_split(val_bytes, non_null_count, nbytes)!
				dense := decode_plain_i64_phys(dense_bytes, non_null_count, ls.pq_type)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			} else if phdr.encoding == pq_enc_delta_binary_packed {
				mut r := PqByteReader{
					data: val_bytes
				}
				dense := decode_delta_binary_packed(mut r, non_null_count)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						// INT32 deltas wrap at the physical type's width.
						out[i] = if ls.pq_type == pq_type_int32 {
							i64(i32(dense[k]))
						} else {
							dense[k]
						}
						k++
					}
				}
			} else if use_dict {
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						did := int(idx_vals[k])
						k++
						if did < 0 || did >= dict_i64.len {
							return error('io.from_parquet: dictionary index ${did} OOB')
						}
						out[i] = dict_i64[did]
					}
				}
			} else {
				dense := decode_plain_i64_phys(val_bytes, non_null_count, ls.pq_type)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			}
			s_out := series.new_i64_nullable(ls.name, out, valid)!
			return s_out, payload_start + plen
		}
		.string {
			mut out := []string{len: n}
			if phdr.encoding == pq_enc_byte_stream_split {
				dense_bytes := decode_byte_stream_split(val_bytes, non_null_count, ls.type_length)!
				dense := decode_plain_string_phys(dense_bytes, non_null_count, ls.pq_type,
					ls.type_length)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			} else if phdr.encoding == pq_enc_delta_length_byte_array
				|| phdr.encoding == pq_enc_delta_byte_array {
				dense := if phdr.encoding == pq_enc_delta_length_byte_array {
					decode_delta_length_byte_array(val_bytes, non_null_count)!
				} else {
					decode_delta_byte_array(val_bytes, non_null_count)!
				}
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			} else if use_dict {
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						did := int(idx_vals[k])
						k++
						if did < 0 || did >= dict_str.len {
							return error('io.from_parquet: dictionary index ${did} OOB')
						}
						out[i] = dict_str[did]
					}
				}
			} else {
				dense := decode_plain_string_phys(val_bytes, non_null_count, ls.pq_type, ls.type_length)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = dense[k]
						k++
					}
				}
			}
			s_out := series.new_string_nullable(ls.name, out, valid)!
			return s_out, payload_start + plen
		}
		.bool {
			mut out := []bool{len: n}
			if phdr.encoding == pq_enc_rle {
				rle := decode_rle_booleans(val_bytes, non_null_count)!
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = rle[k]
						k++
					}
				}
			} else {
				needed := (non_null_count + 7) / 8
				if val_bytes.len < needed {
					return error('io.from_parquet: truncated PLAIN boolean payload')
				}
				mut k := 0
				for i in 0 .. n {
					if valid[i] {
						out[i] = ((val_bytes[k >> 3] >> (k & 7)) & 1) == 1
						k++
					}
				}
			}
			s_out := series.new_bool_nullable(ls.name, out, valid)!
			return s_out, payload_start + plen
		}
	}
}

// decode_byte_stream_split de-interleaves the `nbytes` byte streams of the
// BYTE_STREAM_SPLIT encoding back into `count` little-endian values.
fn decode_byte_stream_split(raw []u8, count int, nbytes int) ![]u8 {
	if count < 0 || nbytes <= 0 || raw.len < count * nbytes {
		return error('io.from_parquet: truncated BYTE_STREAM_SPLIT payload (${raw.len} < ${count * nbytes})')
	}
	mut out := []u8{len: count * nbytes}
	for b in 0 .. nbytes {
		for i in 0 .. count {
			out[i * nbytes + b] = raw[b * count + i]
		}
	}
	return out
}

// decode_rle_booleans decodes an RLE-encoded BOOLEAN values section. Unlike
// levels, the values section is prefixed with its 4-byte encoded length.
fn decode_rle_booleans(raw []u8, count int) ![]bool {
	if count == 0 {
		return []bool{}
	}
	if raw.len < 4 {
		return error('io.from_parquet: truncated RLE boolean length')
	}
	enc_len := int(i32(binary.little_endian_u32_at(raw, 0)))
	if enc_len < 0 || 4 + enc_len > raw.len {
		return error('io.from_parquet: RLE boolean payload exceeds page bounds')
	}
	bits := decode_rle_hybrid(raw[4..4 + enc_len], count, 1)!
	mut out := []bool{cap: count}
	for b in bits {
		out << b == 1
	}
	return out
}

// decode_plain_i64_phys decodes PLAIN INT32 (sign-extended) or INT64 values.
fn decode_plain_i64_phys(raw []u8, count int, pq_type i32) ![]i64 {
	if pq_type == pq_type_int32 {
		if raw.len < count * 4 {
			return error('io.from_parquet: truncated PLAIN INT32 payload (${raw.len} < ${count * 4})')
		}
		mut out := []i64{len: count}
		for i in 0 .. count {
			out[i] = i64(i32(binary.little_endian_u32_at(raw, i * 4)))
		}
		return out
	}
	if pq_type == pq_type_int96 {
		// INT96 is the deprecated timestamp representation: 8 bytes of
		// nanoseconds within the Julian day followed by the 4-byte Julian day.
		// Convert to i64 nanoseconds since the Unix epoch (JD 2440588).
		if raw.len < count * 12 {
			return error('io.from_parquet: truncated PLAIN INT96 payload (${raw.len} < ${count * 12})')
		}
		mut out := []i64{len: count}
		for i in 0 .. count {
			nanos := binary.little_endian_u64_at(raw, i * 12)
			// The Julian day is unsigned in Arrow's conversion; valid days fit
			// in 31 bits, the wider read only matters for corrupt values.
			day := i64(binary.little_endian_u32_at(raw, i * 12 + 8))
			out[i] = (day - 2440588) * 86_400_000_000_000 + i64(nanos)
		}
		return out
	}
	return decode_plain_i64(raw, count)
}

// decode_plain_f64_phys decodes PLAIN FLOAT (widened) or DOUBLE values.
fn decode_plain_f64_phys(raw []u8, count int, pq_type i32) ![]f64 {
	if pq_type == pq_type_float {
		if raw.len < count * 4 {
			return error('io.from_parquet: truncated PLAIN FLOAT payload (${raw.len} < ${count * 4})')
		}
		mut out := []f64{len: count}
		for i in 0 .. count {
			bits := binary.little_endian_u32_at(raw, i * 4)
			out[i] = f64(*unsafe { &f32(&bits) })
		}
		return out
	}
	return decode_plain_f64(raw, count)
}

fn decode_plain_f64(raw []u8, count int) ![]f64 {
	if raw.len < count * 8 {
		return error('io.from_parquet: truncated PLAIN DOUBLE payload (${raw.len} < ${count * 8})')
	}
	mut out := []f64{len: count}
	for i in 0 .. count {
		bits := binary.little_endian_u64_at(raw, i * 8)
		out[i] = *unsafe { &f64(&bits) }
	}
	return out
}

fn decode_plain_i64(raw []u8, count int) ![]i64 {
	if raw.len < count * 8 {
		return error('io.from_parquet: truncated PLAIN INT64 payload (${raw.len} < ${count * 8})')
	}
	mut out := []i64{len: count}
	for i in 0 .. count {
		out[i] = i64(binary.little_endian_u64_at(raw, i * 8))
	}
	return out
}

fn decode_plain_strings(raw []u8, count int) ![]string {
	mut out := []string{cap: count}
	mut pos := 0
	for _ in 0 .. count {
		if pos + 4 > raw.len {
			return error('io.from_parquet: truncated BYTE_ARRAY length')
		}
		slen := int(i32(binary.little_endian_u32_at(raw, pos)))
		pos += 4
		if slen < 0 || pos + slen > raw.len {
			return error('io.from_parquet: invalid BYTE_ARRAY length ${slen}')
		}
		out << raw[pos..pos + slen].bytestr()
		pos += slen
	}
	return out
}

// decode_plain_string_phys decodes PLAIN BYTE_ARRAY values, or
// FIXED_LEN_BYTE_ARRAY values as fixed `type_length` raw byte strings.
fn decode_plain_string_phys(raw []u8, count int, pq_type i32, type_length int) ![]string {
	if pq_type == pq_type_fixed_len_byte_array {
		if type_length <= 0 {
			return error('io.from_parquet: invalid FIXED_LEN_BYTE_ARRAY type_length ${type_length}')
		}
		if raw.len < count * type_length {
			return error('io.from_parquet: truncated PLAIN FIXED_LEN_BYTE_ARRAY payload (${raw.len} < ${count * type_length})')
		}
		mut out := []string{cap: count}
		for i in 0 .. count {
			out << raw[i * type_length..(i + 1) * type_length].bytestr()
		}
		return out
	}
	return decode_plain_strings(raw, count)
}
