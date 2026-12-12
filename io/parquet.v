module io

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
const pq_codec_zstd = i32(6)

// Parquet Physical Type identifiers (parquet.thrift).
const pq_type_boolean = i32(0)
const pq_type_int32 = i32(1)
const pq_type_int64 = i32(2)
const pq_type_float = i32(4)
const pq_type_double = i32(5)
const pq_type_byte_array = i32(6)

// Parquet RepetitionType identifiers.
const pq_rep_required = i32(0)
const pq_rep_optional = i32(1)
const pq_rep_repeated = i32(2)

// Parquet Encoding identifiers.
const pq_enc_plain = i32(0)
const pq_enc_rle = i32(3)
const pq_enc_rle_dictionary = i32(8)

// Parquet PageType identifiers.
const pq_page_data = i32(0)
const pq_page_dictionary = i32(2)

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
// widens to i64 and FLOAT widens to f64 (both lossless).
fn pq_schema_to_dtype(elem PqSchemaElem) !series.DType {
	return match elem.pq_type {
		pq_type_boolean { series.DType.bool }
		pq_type_int32, pq_type_int64 { series.DType.i64 }
		pq_type_float, pq_type_double { series.DType.f64 }
		pq_type_byte_array { series.DType.string }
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

fn decompress_pq_page(compressed []u8, uncompressed_size int, codec i32) ![]u8 {
	if uncompressed_size < 0 {
		return error('io.from_parquet: negative uncompressed_page_size ${uncompressed_size}')
	}
	out := match codec {
		pq_codec_uncompressed { compressed }
		pq_codec_snappy { snappy.decompress(compressed)! }
		pq_codec_zstd { zstd.decompress(compressed)! }
		else { return error('io.from_parquet: unsupported Parquet codec id=${codec}') }
	}
	if out.len != uncompressed_size {
		return error('io.from_parquet: decompressed page size ${out.len} != declared ${uncompressed_size}')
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
	}
	return hdr, r.pos
}

fn decode_pq_column_chunk(data []u8, footer_start int, ls PqSchemaElem, dtype series.DType, meta PqColumnMeta) !series.Series {
	is_optional := ls.rep_type == pq_rep_optional
	mut dict_f64 := []f64{}
	mut dict_i64 := []i64{}
	mut dict_str := []string{}

	if meta.has_dict_offset {
		doff := int(meta.dictionary_page_offset)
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
		dict_raw := decompress_pq_page(data[dpayload_start..dpayload_start + dlen], int(dhdr.uncompressed_page_size),
			meta.codec)!
		dcnt := int(dhdr.num_values)
		match dtype {
			.f64 { dict_f64 = decode_plain_f64_phys(dict_raw, dcnt, ls.pq_type)! }
			.i64 { dict_i64 = decode_plain_i64_phys(dict_raw, dcnt, ls.pq_type)! }
			.string { dict_str = decode_plain_strings(dict_raw, dcnt)! }
			.bool { return error('io.from_parquet: dictionary page not supported for bool') }
		}
	}

	// A column chunk may hold many data pages; consume pages until the
	// chunk's declared num_values are all decoded (reading only the first
	// page silently truncated multi-page chunks).
	total := int(meta.num_values)
	mut parts := []series.Series{}
	mut consumed := 0
	mut poff := int(meta.data_page_offset)
	for consumed < total {
		page, next := decode_pq_data_page(data, footer_start, poff, ls, dtype, meta,
			is_optional, dict_f64, dict_i64, dict_str)!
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
fn decode_pq_data_page(data []u8, footer_start int, poff int, ls PqSchemaElem, dtype series.DType, meta PqColumnMeta, is_optional bool, dict_f64 []f64, dict_i64 []i64, dict_str []string) !(series.Series, int) {
	if poff < 4 || poff >= footer_start {
		return error('io.from_parquet: data_page_offset ${poff} out of bounds')
	}
	phdr, payload_start := read_pq_page_header(data, poff)!
	if phdr.page_type != pq_page_data {
		return error('io.from_parquet: expected DATA_PAGE at offset ${poff}')
	}
	plen := int(phdr.compressed_page_size)
	if plen < 0 || payload_start + plen > footer_start {
		return error('io.from_parquet: compressed data page exceeds bounds')
	}
	page_raw := decompress_pq_page(data[payload_start..payload_start + plen], int(phdr.uncompressed_page_size),
		meta.codec)!

	n := int(phdr.num_values)
	mut cursor := 0
	mut valid := []bool{len: n, init: true}
	mut non_null_count := n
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

	// Only PLAIN and dictionary value encodings are decoded; anything else
	// (DELTA_*, BYTE_STREAM_SPLIT, ...) must fail loudly instead of being
	// mis-decoded as PLAIN bytes.
	if phdr.encoding != pq_enc_plain && phdr.encoding != pq_enc_rle_dictionary
		&& phdr.encoding != 2 {
		return error('io.from_parquet: unsupported Parquet value encoding id=${phdr.encoding}')
	}
	val_bytes := page_raw[cursor..]
	use_dict := phdr.encoding == pq_enc_rle_dictionary || phdr.encoding == 2
	if use_dict && !meta.has_dict_offset {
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
			if use_dict {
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
			if use_dict {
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
			if use_dict {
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
				dense := decode_plain_strings(val_bytes, non_null_count)!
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
			needed := (non_null_count + 7) / 8
			if val_bytes.len < needed {
				return error('io.from_parquet: truncated PLAIN boolean payload')
			}
			mut out := []bool{len: n}
			mut k := 0
			for i in 0 .. n {
				if valid[i] {
					out[i] = ((val_bytes[k >> 3] >> (k & 7)) & 1) == 1
					k++
				}
			}
			s_out := series.new_bool_nullable(ls.name, out, valid)!
			return s_out, payload_start + plen
		}
	}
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
