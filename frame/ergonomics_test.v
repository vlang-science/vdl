module frame

import math
import vdl.series

fn test_describe_and_simd_filters() ! {
	df := new([
		series.new_string('grp', ['a', 'b', 'a', 'b']),
		series.new_f64('val', [1.0, 2.0, 3.0, 4.0]),
		series.new_i64('cnt', [10, 20, 30, 40]),
	])!
	desc := df.describe()!
	assert desc.height() == 5
	assert desc.column_names() == ['metric', 'val', 'cnt']
	val_col := desc.column('val')!
	assert val_col.get_f64(0)! == 4.0 // count
	assert math.abs(val_col.get_f64(1)! - 2.5) < 1e-12 // mean
	assert math.abs(val_col.get_f64(2)! - math.sqrt(5.0 / 3.0)) < 1e-12 // std
	assert val_col.get_f64(3)! == 1.0 // min
	assert val_col.get_f64(4)! == 4.0 // max

	gt := df.filter_gt_f64('val', 2.0)!
	assert gt.height() == 2
	ge := df.filter_ge_f64('val', 2.0)!
	assert ge.height() == 3
	lt := df.filter_lt_f64('val', 3.0)!
	assert lt.height() == 2
	le := df.filter_le_f64('val', 3.0)!
	assert le.height() == 3
}
