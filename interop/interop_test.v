module interop

import math
import vsl.la
import x.dataframe as xdf
import vdl.frame
import vdl.series

fn test_vlib_dataframe_roundtrip() {
	x := xdf.from_csv('id,score,tag\n1,9.5,ml\n2,,nlp\n3,7.25,rag\n')!
	df := from_vlib_dataframe(x)!
	assert df.height() == 3
	assert df.column('id')!.dtype == .i64
	assert df.column('score')!.dtype == .f64
	assert df.column('score')!.is_null(1)
	assert df.column('tag')!.get_string(2)! == 'rag'

	back := to_vlib_dataframe(df, '')!
	assert back.height() == 3
	assert back.cell(0, 'score')! == '9.5'
	assert back.cell(1, 'score')! == ''
}

fn test_vsl_matrix_roundtrip_and_errors() {
	df := frame.new([
		series.new_i64('a', [i64(1), 2, 3]),
		series.new_f64('b', [1.5, 2.5, 3.5]),
	])!
	mat := to_vsl_matrix(df, ['a', 'b'])!
	assert mat.m == 3 && mat.n == 2
	assert math.abs(mat.get(1, 0) - 2.0) < 1e-12
	assert math.abs(mat.get(2, 1) - 3.5) < 1e-12

	df2 := from_vsl_matrix(mat, ['x', 'y'])!
	assert df2.column_names() == ['x', 'y']
	assert math.abs(df2.column('y')!.get_f64(2)! - 3.5) < 1e-12

	// Reject matrix export on nullable column.
	df_null := frame.new([
		series.new_f64_nullable('v', [1.0, 0.0], [true, false])!,
	])!
	to_vsl_matrix(df_null, ['v']) or {
		assert err.msg().contains('null')
		return
	}
	assert false
}

fn test_series_f64_slice_bridge() {
	s := f64_to_series('weights', [0.25, 0.75])
	arr := series_to_f64(s)!
	assert arr == [0.25, 0.75]
	assert la.vector_sum_accurate(arr) == 1.0
}
