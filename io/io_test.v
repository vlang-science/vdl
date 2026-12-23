module io

import compress.gzip
import math
import os
import vdl.frame
import vdl.series

fn sample_mixed_df() !frame.DataFrame {
	n := 20
	mut ids := []i64{cap: n}
	mut vals := []f64{cap: n}
	mut v_valid := []bool{cap: n}
	mut cats := []string{cap: n}
	mut c_valid := []bool{cap: n}
	mut flags := []bool{cap: n}
	mut f_valid := []bool{cap: n}

	for i in 0 .. n {
		ids << i64(i + 1)
		vals << f64(i) * 1.5 + 0.25
		v_valid << (i % 5 != 0)
		cats << if i % 3 == 0 {
			'alpha'
		} else if i % 3 == 1 {
			'beta'
		} else {
			'gamma'
		}
		c_valid << (i != 7)
		flags << (i % 2 == 0)
		f_valid << (i != 11)
	}
	return frame.new([
		series.new_i64('id', ids),
		series.new_f64_nullable('val', vals, v_valid)!,
		series.new_string_nullable('cat', cats, c_valid)!,
		series.new_bool_nullable('flag', flags, f_valid)!,
	])
}

fn assert_dfs_equal(a frame.DataFrame, b frame.DataFrame) ! {
	ah, aw := a.shape()
	bh, bw := b.shape()
	assert ah == bh && aw == bw
	assert a.column_names() == b.column_names()
	for ci in 0 .. a.width() {
		ca := a.columns[ci]
		cb := b.columns[ci]
		assert ca.dtype == cb.dtype
		assert ca.null_count() == cb.null_count()
		for r in 0 .. a.height() {
			assert ca.is_null(r) == cb.is_null(r)
			if ca.is_null(r) {
				continue
			}
			match ca.dtype {
				.f64 {
					assert math.abs(ca.get_f64(r)! - cb.get_f64(r)!) < 1e-12
				}
				.i64 {
					assert ca.get_i64(r)! == cb.get_i64(r)!
				}
				.string {
					assert ca.get_string(r)! == cb.get_string(r)!
				}
				.bool {
					assert ca.get_bool(r)! == cb.get_bool(r)!
				}
			}
		}
	}
}

fn test_csv_roundtrip_and_bounds() {
	csv_text := 'id,score,label,ok\n1,12.5,alpha,true\n2,,beta,false\n3,4.25,NULL,true\n'
	df := from_csv(csv_text)!
	assert df.height() == 3
	assert df.column('id')!.dtype == .i64
	assert df.column('score')!.dtype == .f64
	assert df.column('label')!.dtype == .string
	assert df.column('ok')!.dtype == .bool
	assert df.column('score')!.is_null(1)
	assert df.column('label')!.is_null(2)

	out_csv := to_csv(df)!
	df2 := from_csv(out_csv)!
	assert_dfs_equal(df, df2)!

	from_csv(csv_text, max_rows: 2) or {
		assert err.msg().contains('max_rows')
		return
	}
	assert false
}

fn test_csv_inference_backfill_and_shapes() {
	// Integers first, then a float: dtype must widen to f64 and the
	// earlier integer rows must keep their values (deferred f64 parse).
	df := from_csv('v\n1\n2\n3.5\n')!
	assert df.column('v')!.dtype == .f64
	assert df.column('v')!.get_f64(0)! == 1.0
	assert df.column('v')!.get_f64(1)! == 2.0
	assert df.column('v')!.get_f64(2)! == 3.5
	// Float-shaped first cell (scientific notation) stays f64.
	df2 := from_csv('v\n1e3\n2\n')!
	assert df2.column('v')!.dtype == .f64
	assert df2.column('v')!.get_f64(0)! == 1000.0
	assert df2.column('v')!.get_f64(1)! == 2.0
	// Whitespace-padded cells still infer numeric; mixed case bools too.
	df3 := from_csv('a,b\n 42 ,TRUE\n7,False\n')!
	assert df3.column('a')!.dtype == .i64
	assert df3.column('a')!.get_i64(0)! == 42
	assert df3.column('b')!.dtype == .bool
	assert df3.column('b')!.get_bool(0)!
	assert !df3.column('b')!.get_bool(1)!
	// No-header mode names columns positionally.
	df4 := from_csv('1,x\n2,y\n', has_header: false)!
	assert df4.height() == 2
	assert df4.column('column_0')!.dtype == .i64
	assert df4.column('column_1')!.dtype == .string
}

fn test_jsonl_roundtrip_and_error() {
	jsonl := '{"id":1,"name":"alice","score":9.5,"active":true}\n{"id":2,"name":null,"score":7.0,"active":false}\n'
	df := from_jsonl(jsonl)!
	assert df.height() == 2
	assert df.column('id')!.get_i64(0)! == 1
	assert df.column('name')!.is_null(1)
	assert math.abs(df.column('score')!.get_f64(0)! - 9.5) < 1e-12
	assert df.column('active')!.get_bool(1)! == false

	out := to_jsonl(df)!
	df2 := from_jsonl(out)!
	assert_dfs_equal(df, df2)!

	from_jsonl('{bad json}\n') or {
		assert err.msg().contains('invalid JSON')
		return
	}
	assert false
}

fn test_arrow_ipc_stream_and_file_roundtrip() {
	df := sample_mixed_df()!
	stream_bytes := to_arrow_stream(df)!
	df_stream := from_arrow_stream(stream_bytes)!
	assert_dfs_equal(df, df_stream)!

	file_bytes := to_arrow_file(df)!
	assert file_bytes[..6] == 'ARROW1'.bytes()
	assert file_bytes[file_bytes.len - 6..] == 'ARROW1'.bytes()
	df_file := from_arrow_file(file_bytes)!
	assert_dfs_equal(df, df_file)!

	tmp := os.join_path(os.temp_dir(), 'vdl_test_arrow.arrow')
	defer {
		os.rm(tmp) or {}
	}
	write_arrow_file(df, tmp)!
	df_disk := read_arrow_file(tmp)!
	assert_dfs_equal(df, df_disk)!
}

fn test_arrow_ipc_rejects_corrupt_magic() {
	from_arrow_file('BADMAG00000000000000000000'.bytes()) or {
		assert err.msg().contains('ARROW1')
		return
	}
	assert false
}

fn test_parquet_roundtrip_all_codecs_and_encodings() {
	df := sample_mixed_df()!
	for codec in [ParquetCompression.uncompressed, .snappy, .zstd] {
		for enc in [ParquetEncoding.plain, .rle_dictionary] {
			raw := to_parquet(df, compression: codec, encoding: enc)!
			assert raw[..4] == 'PAR1'.bytes()
			assert raw[raw.len - 4..] == 'PAR1'.bytes()
			decoded := from_parquet(raw)!
			assert_dfs_equal(df, decoded)!
		}
	}

	tmp := os.join_path(os.temp_dir(), 'vdl_test_snappy.parquet')
	defer {
		os.rm(tmp) or {}
	}
	write_parquet(df, tmp, compression: .zstd, encoding: .rle_dictionary)!
	disk_df := read_parquet(tmp)!
	assert_dfs_equal(df, disk_df)!
}

fn test_parquet_rejects_corrupt_magic() {
	from_parquet('BAD112345678PAR1'.bytes()) or {
		assert err.msg().contains('PAR1')
		return
	}
	assert false
}

fn test_parquet_all_null_column_with_dictionary_encoding() {
	df := frame.new([
		series.new_i64('id', [i64(1), 2, 3]),
		series.new_string_nullable('empty_str', ['', '', ''], [false, false, false])!,
	])!
	raw := to_parquet(df, compression: .snappy, encoding: .rle_dictionary)!
	decoded := from_parquet(raw)!
	assert_dfs_equal(df, decoded)!
}

// Golden interop fixtures written by PyArrow 26.0.1 (see
// testdata/gen_golden.py). Unlike the round-trips above, these prove the
// readers accept files produced by an independent implementation.
fn golden_expected_df() !frame.DataFrame {
	return frame.new([
		series.new_i64_nullable('i', [i64(1), -2, 0, 4000000000], [true, true, false, true])!,
		series.new_f64_nullable('f', [1.5, -0.25, 0.0, 3.0], [true, true, false, true])!,
		series.new_string_nullable('s', ['alpha', '', 'gamma', ''], [true, false, true, true])!,
		series.new_bool_nullable('b', [true, false, false, true], [true, true, false, true])!,
	])
}

fn test_parquet_reads_pyarrow_golden_plain() {
	raw := $embed_file('testdata/golden.parquet')
	df := from_parquet(raw.to_bytes())!
	assert_dfs_equal(golden_expected_df()!, df)!
}

fn test_parquet_reads_pyarrow_golden_snappy_dict() {
	raw := $embed_file('testdata/golden_snappy_dict.parquet')
	df := from_parquet(raw.to_bytes())!
	assert_dfs_equal(golden_expected_df()!, df)!
}

fn test_arrow_file_reads_pyarrow_golden() {
	raw := $embed_file('testdata/golden.arrow')
	df := from_arrow_file(raw.to_bytes())!
	assert_dfs_equal(golden_expected_df()!, df)!
}

fn test_arrow_stream_reads_pyarrow_golden() {
	raw := $embed_file('testdata/golden.arrows')
	df := from_arrow_stream(raw.to_bytes())!
	assert_dfs_equal(golden_expected_df()!, df)!
}

fn test_parquet_reads_pyarrow_int32_float32_goldens() {
	// INT32 widens to i64 and FLOAT to f64, losslessly, PLAIN and
	// dictionary encoded. All float values are exact in both widths.
	for raw in [$embed_file('testdata/golden_int32_float32.parquet'),
		$embed_file('testdata/golden_int32_float32_dict.parquet')] {
		df := from_parquet(raw.to_bytes())!
		assert df.height() == 4
		i32c := df.column('i32')!
		f32c := df.column('f32')!
		assert i32c.dtype == .i64 && f32c.dtype == .f64
		assert i32c.get_i64(0)! == 2147483647
		assert i32c.get_i64(1)! == -2147483648
		assert i32c.is_null(2) && f32c.is_null(2)
		assert i32c.get_i64(3)! == -1
		assert f32c.get_f64(0)! == 1.5
		assert f32c.get_f64(1)! == -0.25
		assert f32c.get_f64(3)! == 16777216.0
	}
}

fn test_parquet_reads_all_pages_of_multipage_chunk() {
	// PyArrow wrote 4000 rows with data_page_size=256, so each column chunk
	// spans many data pages. Reading only the first page used to return
	// 1024 rows silently.
	raw := $embed_file('testdata/golden_multipage.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 4000
	icol := df.column('i')!
	scol := df.column('s')!
	for r in 0 .. 4000 {
		assert icol.get_i64(r)! == i64(r)
		assert scol.get_string(r)! == 'v${r % 7}'
	}
}

// v2_expected_df is the typed table behind the golden_v2_* fixtures; see
// testdata/gen_golden.py.
fn v2_expected_df() !frame.DataFrame {
	return frame.new([
		series.new_i64_nullable('i', [i64(1), -2, 0, 4000000000, 5, 0, 7, 8], [true, true, false,
			true, true, false, true, true])!,
		series.new_f64_nullable('f', [1.5, -0.25, 0.0, 3.0, 5.5, 0.0, 7.25, 8.0], [true, true,
			false, true, true, false, true, true])!,
		series.new_string_nullable('s', ['alpha', '', 'gamma', '', 'e', '', 'g', 'h'], [true, false,
			true, true, true, false, true, true])!,
		series.new_bool_nullable('b', [true, false, false, true, false, false, true, false], [true,
			true, false, true, true, false, true, true])!,
	])
}

fn test_parquet_reads_v2_pages_across_codecs() {
	// Data Page V2 with snappy+dictionary, gzip+plain and lz4_raw+plain.
	// The bool column is RLE-encoded by PyArrow in V2 pages.
	for raw in [$embed_file('testdata/golden_v2_snappy.parquet'),
		$embed_file('testdata/golden_v2_gzip.parquet'),
		$embed_file('testdata/golden_v2_lz4_raw.parquet')] {
		df := from_parquet(raw.to_bytes())!
		assert_dfs_equal(v2_expected_df()!, df)!
	}
}

fn test_parquet_reads_v2_pages_repeated_in_chunk() {
	// 400 rows at data_page_size=96 means each column chunk holds many
	// Data Page V2 pages, so every page's values must be concatenated.
	raw := $embed_file('testdata/golden_v2_plain_multipage.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 400
	icol := df.column('i')!
	scol := df.column('s')!
	for r in 0 .. 400 {
		assert icol.get_i64(r)! == i64(r)
		assert scol.get_string(r)! == 'v${r % 5}'
	}
}

fn test_parquet_reads_v2_all_null_page() {
	// The values section of an all-null V2 page is empty, yet PyArrow still
	// writes a compressed (zstd) empty frame for it; it must not be decoded.
	raw := $embed_file('testdata/golden_v2_all_null.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 8
	n := df.column('n')!
	for r in 0 .. 8 {
		assert n.is_null(r)
	}
}

fn test_parquet_reads_delta_binary_packed() {
	// 300 values span several 128-value blocks plus a padded partial block,
	// and one null shortens the encoded stream relative to the row count.
	// i64_wide forces bit widths above 56 and i32_wrap forces 32-bit wrapping.
	raw := $embed_file('testdata/golden_delta_binary_packed.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 300
	for name in ['i64', 'i32'] {
		col := df.column(name)!
		assert col.dtype == .i64
		for r in 0 .. 300 {
			if r == 7 {
				assert col.is_null(r)
			} else {
				assert col.get_i64(r)! == i64((r * 37) - 5000)
			}
		}
	}
	wide := df.column('i64_wide')!
	wrap := df.column('i32_wrap')!
	for r in 0 .. 300 {
		expected_wide := if r % 2 == 0 {
			(i64(1) << 62) - r * 123456789123
		} else {
			-(i64(1) << 62) + r * 987654321987
		}
		assert wide.get_i64(r)! == expected_wide
		assert wrap.get_i64(r)! == i64(i32(r * 2654435761))
	}
}

fn test_parquet_reads_delta_byte_array() {
	// The same strings are written with DELTA_BYTE_ARRAY (prefix + suffix) and
	// DELTA_LENGTH_BYTE_ARRAY (lengths + bytes).
	raw := $embed_file('testdata/golden_delta_byte_array.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 300
	for name in ['dba', 'dlba'] {
		col := df.column(name)!
		for r in 0 .. 300 {
			if r == 3 {
				assert col.is_null(r)
			} else {
				assert col.get_string(r)! == 'prefix_${r % 17}_${'x'.repeat(r % 23)}'
			}
		}
	}
}

fn test_parquet_reads_int96_timestamps() {
	// INT96 (deprecated) timestamps are exposed as i64 nanoseconds since the
	// Unix epoch; the third value is before 1970.
	raw := $embed_file('testdata/golden_int96_timestamp.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 3
	ts := df.column('ts')!
	assert ts.dtype == .i64
	assert ts.get_i64(0)! == 0
	assert ts.get_i64(1)! == 1_577_836_800_123_456_789
	assert ts.get_i64(2)! == -2_208_988_800_000_000_000
}

fn test_parquet_reads_byte_stream_split() {
	raw := $embed_file('testdata/golden_byte_stream_split.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 5
	f64c := df.column('f64')!
	assert f64c.get_f64(0)! == 1.5
	assert f64c.get_f64(1)! == -0.25
	assert f64c.get_f64(2)! == 3.0
	assert f64c.is_null(3)
	assert f64c.get_f64(4)! == 1e300
	f32c := df.column('f32')!
	assert f32c.get_f64(0)! == 1.5
	assert f32c.get_f64(1)! == -0.25
	assert f32c.get_f64(2)! == 3.0
	assert f32c.is_null(3)
	assert f32c.get_f64(4)! == 2.0
	i64c := df.column('i64')!
	assert i64c.get_i64(0)! == 1
	assert i64c.get_i64(1)! == -2
	assert i64c.get_i64(2)! == 3
	assert i64c.is_null(3)
	assert i64c.get_i64(4)! == 4000000000
	i32c := df.column('i32')!
	assert i32c.get_i64(1)! == -2
	assert i32c.is_null(3)
	assert i32c.get_i64(4)! == 2147483647
}

fn be32(v u32) []u8 {
	return [u8(v >> 24), u8(v >> 16), u8(v >> 8), u8(v)]
}

fn le32(v u32) []u8 {
	return [u8(v), u8(v >> 8), u8(v >> 16), u8(v >> 24)]
}

// lz4_literals builds a single LZ4 sequence holding only literals.
fn lz4_literals(payload []u8) []u8 {
	mut out := []u8{}
	if payload.len < 15 {
		out << u8(payload.len << 4)
	} else {
		out << u8(0xf0)
		mut rem := payload.len - 15
		for rem >= 255 {
			out << u8(255)
			rem -= 255
		}
		out << u8(rem)
	}
	out << payload
	return out
}

fn test_lz4_raw_block_with_overlapping_match() {
	// token 0x51: 5 literals, then a 5-byte match at offset 5 that overlaps
	// the literals it is copying.
	block := [u8(0x51), `h`, `e`, `l`, `l`, `o`, 0x05, 0x00]
	assert lz4_raw_decompress(block, 10)!.bytestr() == 'hellohello'
	if _ := lz4_raw_decompress([u8(0x51), `h`, `e`], 10) {
		assert false, 'truncated LZ4 block must be rejected'
	}
}

fn test_lz4_hadoop_framing() {
	payload := 'hadoop framed payload'.bytes()
	block := lz4_literals(payload)
	mut framed := be32(u32(payload.len))
	framed << be32(u32(block.len))
	framed << block
	got := lz4_hadoop_decompress(framed, payload.len)!
	assert got.bytestr() == payload.bytestr()
}

fn test_lz4_frame_format() {
	payload := 'frame payload'.bytes()
	block := lz4_literals(payload)
	// FLG: version 1, block independence; BD: max block size; HC skipped.
	mut framed := [u8(0x04), 0x22, 0x4D, 0x18, 0x60, 0x40, 0x00]
	// Compressed block, then the end mark.
	framed << le32(u32(block.len))
	framed << block
	framed << le32(0)
	got := lz4_frame_decompress(framed, payload.len)!
	assert got.bytestr() == payload.bytestr()

	// Second frame: block and content checksums present (both skipped), plus
	// one uncompressed block.
	mut framed2 := [u8(0x04), 0x22, 0x4D, 0x18, 0x74, 0x40, 0x00]
	framed2 << le32(u32(payload.len) | 0x80000000)
	framed2 << payload
	framed2 << le32(0x11223344) // block checksum
	framed2 << le32(0) // end mark
	framed2 << le32(0x55667788) // content checksum
	assert lz4_frame_decompress(framed2, payload.len)!.bytestr() == payload.bytestr()
	// The dispatcher must recognise the frame magic too.
	assert lz4_decompress_compat(framed2, payload.len)!.bytestr() == payload.bytestr()
}

fn test_lz4_frame_linked_blocks() {
	// FLG 0x40: version 1, linked blocks (bit 5 clear). The second block's
	// match reaches into the first block's output.
	mut framed := [u8(0x04), 0x22, 0x4D, 0x18, 0x40, 0x40, 0x00]
	block1 := lz4_literals('abcd'.bytes())
	framed << le32(u32(block1.len))
	framed << block1
	// token 0x10: one literal, then a 4-byte match at offset 2.
	block2 := [u8(0x10), `x`, 0x02, 0x00]
	framed << le32(u32(block2.len))
	framed << block2
	framed << le32(0)
	assert lz4_frame_decompress(framed, 9)!.bytestr() == 'abcdxdxdx'

	// The same second block must be rejected when blocks are independent.
	mut independent := [u8(0x04), 0x22, 0x4D, 0x18, 0x60, 0x40, 0x00]
	independent << le32(u32(block1.len))
	independent << block1
	independent << le32(u32(block2.len))
	independent << block2
	independent << le32(0)
	if _ := lz4_frame_decompress(independent, 9) {
		assert false, 'an independent-block match across blocks must be rejected'
	}
}

fn test_flba_rejects_invalid_type_length() {
	if _ := decode_plain_string_phys([u8(1), 2, 3, 4], 1, pq_type_fixed_len_byte_array, 0) {
		assert false, 'zero FLBA type_length must be rejected'
	}
	if _ := decode_plain_string_phys([u8(1), 2, 3, 4], 1, pq_type_fixed_len_byte_array, -1) {
		assert false, 'negative FLBA type_length must be rejected'
	}
}

fn test_parquet_reads_v2_required_columns() {
	// REQUIRED columns carry no definition levels, unlike the other V2
	// goldens, which are all OPTIONAL.
	raw := $embed_file('testdata/golden_v2_required.parquet')
	df := from_parquet(raw.to_bytes())!
	assert df.height() == 4
	icol := df.column('i')!
	scol := df.column('s')!
	for r in 0 .. 4 {
		assert icol.get_i64(r)! == i64(r + 1)
		assert scol.get_string(r)! == 'abcd'[r..r + 1]
	}
}

fn test_parquet_reads_empty_v2_page() {
	// A legal Data Page V2 with zero values has no level sections at all;
	// an optional column must not demand definition levels for it.
	mut w := new_thrift_writer(32)
	w.write_struct_begin()
	w.write_i32_field(1, pq_page_data_v2)
	w.write_i32_field(2, 0)
	w.write_i32_field(3, 0)
	w.write_field_begin(8, tc_struct)
	w.write_struct_begin()
	w.write_i32_field(1, 0) // num_values
	w.write_i32_field(4, pq_enc_plain)
	w.write_i32_field(5, 0) // definition levels byte length
	w.write_i32_field(6, 0) // repetition levels byte length
	w.write_struct_end()
	w.write_struct_end()
	mut data := [u8(0), 0, 0, 0]
	data << w.buf
	meta := PqColumnMeta{
		pq_type:    pq_type_int64
		codec:      pq_codec_uncompressed
		num_values: 0
	}
	ls := PqSchemaElem{
		name:     'x'
		has_type: true
		pq_type:  pq_type_int64
		has_rep:  true
		rep_type: pq_rep_optional
	}
	page, next := decode_pq_data_page(data, data.len, 4, ls, .i64, meta, true, 0, false,
		[]f64{}, []i64{}, []string{})!
	assert page.len() == 0
	assert next == data.len
}

fn test_parquet_discovers_dictionary_page_at_data_offset() {
	// A writer may place the dictionary page at data_page_offset without
	// recording dictionary_page_offset (or record 0). Build such a file from
	// the module's own page and footer writers.
	df := frame.new([series.new_i64('v', [i64(10), 20, 10])])!
	mut dict_raw := []u8{}
	append_i64_le(mut dict_raw, 10)
	append_i64_le(mut dict_raw, 20)
	dict_hdr := encode_pq_dictionary_page_header(i32(dict_raw.len), i32(dict_raw.len), 2)
	mut idx_raw := []u8{}
	idx_raw << u8(1) // dictionary index bit width
	idx_raw << encode_rle_hybrid([u32(0), 1, 0], 1)
	data_hdr := encode_pq_data_page_header(i32(idx_raw.len), i32(idx_raw.len), 3,
		pq_enc_rle_dictionary)

	mut out := parquet_magic.clone()
	out << dict_hdr
	out << dict_raw
	out << data_hdr
	out << idx_raw
	chunk_len := i64(dict_hdr.len + dict_raw.len + data_hdr.len + idx_raw.len)
	footer := encode_pq_file_metadata(df, [
		PqColumnMeta{
			pq_type:                 pq_type_int64
			encodings:               [pq_enc_rle_dictionary, pq_enc_plain]
			path_in_schema:          ['v']
			codec:                   pq_codec_uncompressed
			num_values:              3
			total_uncompressed_size: chunk_len
			total_compressed_size:   chunk_len
			data_page_offset:        4
		},
	], [i64(4)], chunk_len)
	out << footer
	append_i32_le(mut out, i32(footer.len))
	out << parquet_magic

	decoded := from_parquet(out)!
	assert decoded.height() == 3
	vcol := decoded.column('v')!
	assert vcol.get_i64(0)! == 10
	assert vcol.get_i64(1)! == 20
	assert vcol.get_i64(2)! == 10
}

fn test_lz4_codec_dispatch_prefers_raw_for_bare_blocks() {
	// A bare block whose leading bytes cannot be a Hadoop header falls back
	// to raw decoding (the non_hadoop_lz4_compressed.parquet layout).
	payload := 'abcd'.bytes()
	block := lz4_literals(payload)
	got := lz4_decompress_compat(block, payload.len)!
	assert got.bytestr() == payload.bytestr()
}

fn test_lz4_block_rejects_bad_streams() {
	// Zero literals, then a match offset pointing before the output start.
	if _ := lz4_block_decode([u8(0x00), 0x01, 0x00], 8) {
		assert false, 'a match offset past the produced bytes must be rejected'
	}
	// Literal length extension byte missing.
	if _ := lz4_block_decode([u8(0xf0), 0x10], 64) {
		assert false, 'a truncated literal length must be rejected'
	}
	// Decoded output larger than the caller's limit.
	if _ := lz4_block_decode(lz4_literals('too long'.bytes()), 3) {
		assert false, 'output beyond the limit must be rejected'
	}
}

fn test_delta_binary_packed_rejects_malformed_streams() {
	// total value count (2) does not match the requested count (3).
	mut r1 := PqByteReader{
		data: [u8(0x80), 0x01, 0x04, 0x02, 0x00]
	}
	if _ := decode_delta_binary_packed(mut r1, 3) {
		assert false, 'a mismatched value count must be rejected'
	}
	// Block size 127 is not a multiple of the 4 miniblocks.
	mut r2 := PqByteReader{
		data: [u8(0x7f), 0x04, 0x01, 0x00]
	}
	if _ := decode_delta_binary_packed(mut r2, 1) {
		assert false, 'an invalid block layout must be rejected'
	}
	// Valid header but the block is missing.
	mut r3 := PqByteReader{
		data: [u8(0x80), 0x01, 0x04, 0x02, 0x00]
	}
	if _ := decode_delta_binary_packed(mut r3, 2) {
		assert false, 'a truncated block must be rejected'
	}
	// Bit width above 64 in a needed miniblock.
	mut r4 := PqByteReader{
		data: [u8(0x80), 0x01, 0x04, 0x02, 0x00, 0x00, 0x41, 0x00, 0x00, 0x00]
	}
	if _ := decode_delta_binary_packed(mut r4, 2) {
		assert false, 'a bit width above 64 must be rejected'
	}
}

fn test_rle_boolean_rejects_short_payloads() {
	// Missing the 4-byte encoded length.
	if _ := decode_rle_booleans([u8(1)], 4) {
		assert false, 'a missing RLE length must be rejected'
	}
	// Declared length exceeds the payload.
	if _ := decode_rle_booleans([u8(8), 0, 0, 0], 4) {
		assert false, 'an RLE length past the payload must be rejected'
	}
}

fn test_byte_stream_split_rejects_truncated_payload() {
	// count * nbytes = 16 but only 3 bytes are present.
	if _ := decode_byte_stream_split([u8(1), 2, 3], 2, 8) {
		assert false, 'a truncated byte-stream-split payload must be rejected'
	}
}

fn test_int96_rejects_truncated_payload() {
	// One INT96 value needs 12 bytes.
	if _ := decode_plain_i64_phys([u8(0), 1, 2], 1, pq_type_int96) {
		assert false, 'a truncated INT96 payload must be rejected'
	}
}

fn test_data_page_rejects_invalid_num_values() {
	// A negative count used to panic while sizing arrays; a count larger
	// than the chunk's remaining values is equally invalid.
	for n in [i32(-1), 5] {
		mut data := [u8(0), 0, 0, 0]
		data << encode_pq_data_page_header(0, 0, n, pq_enc_plain)
		meta := PqColumnMeta{
			pq_type:    pq_type_int64
			codec:      pq_codec_uncompressed
			num_values: 4
		}
		ls := PqSchemaElem{
			name:     'x'
			has_type: true
			pq_type:  pq_type_int64
			has_rep:  true
			rep_type: pq_rep_required
		}
		_, _ := decode_pq_data_page(data, data.len, 4, ls, .i64, meta, false, 4, false,
			[]f64{}, []i64{}, []string{}) or {
			assert err.msg().contains('page declares')
			continue
		}
		assert false, 'num_values=${n} must be rejected'
	}
}

fn test_gzip_decompression_is_bounded() {
	payload := []u8{len: 1_000_000, init: u8(7)}
	compressed := gzip.compress(payload)!
	if _ := gzip_decompress_bounded(compressed, 10) {
		assert false, 'gzip output beyond the declared page size must be rejected'
	}
	full := gzip_decompress_bounded(compressed, payload.len)!
	assert full.len == payload.len
}

fn test_delta_binary_packed_rejects_oversized_block() {
	// A block larger than the sanity cap must not size allocations.
	mut data := []u8{}
	append_uvarint_to(mut data, u32(1_048_704))
	data << u8(4)
	data << u8(1)
	data << u8(0)
	mut r := PqByteReader{
		data: data
	}
	if _ := decode_delta_binary_packed(mut r, 1) {
		assert false, 'an oversized DELTA block must be rejected'
	}
}

fn test_delta_length_rejects_overflowing_length() {
	// Header: block 128, 4 miniblocks, 1 value, first = i64 max. The length
	// then overflows a naive r.pos + ln check.
	data := [u8(0x80), 0x01, 0x04, 0x01, 0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0x01]
	if _ := decode_delta_length_byte_array(data, 1) {
		assert false, 'an overflowing DELTA_LENGTH length must be rejected'
	}
}

fn test_lz4_hadoop_rejects_block_beyond_limit() {
	payload := 'xxxxxxxxxxxxxxxx'.bytes()
	block := lz4_literals(payload)
	mut framed := be32(u32(payload.len))
	framed << be32(u32(block.len))
	framed << block
	if _ := lz4_hadoop_decompress(framed, 4) {
		assert false, 'a Hadoop LZ4 block beyond the declared size must be rejected'
	}
}

fn test_parquet_reads_fixed_len_byte_array() {
	// FIXED_LEN_BYTE_ARRAY is exposed as its raw bytes in a string column,
	// plain and dictionary encoded.
	for raw in [$embed_file('testdata/golden_flba.parquet'),
		$embed_file('testdata/golden_flba_dict.parquet')] {
		df := from_parquet(raw.to_bytes())!
		assert df.height() == 4
		col := df.column('fixed')!
		assert col.dtype == .string
		assert col.get_string(0)! == 'abcd'
		assert col.get_string(1)! == 'wxyz'
		assert col.is_null(2)
		assert col.get_string(3)!.bytes() == [u8(0), 1, 2, 3]
	}
}
