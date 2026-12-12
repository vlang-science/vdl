module io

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
