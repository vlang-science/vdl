module frame

import math
import vdl.series

fn build_sample_df() !DataFrame {
	dept := series.new_string('dept', ['eng', 'sales', 'eng', 'sales', 'ops'])
	salary := series.new_f64_nullable('salary', [100.0, 80.0, 120.0, 0.0, 90.0], [
		true,
		true,
		true,
		false,
		true,
	])!
	active := series.new_bool('active', [true, true, false, true, true])
	id := series.new_i64('id', [i64(1), 2, 3, 4, 5])
	return new([id, dept, salary, active])
}

fn test_dataframe_basic_ops() {
	df := build_sample_df()!
	assert df.height() == 5
	assert df.width() == 4
	h, w := df.shape()
	assert h == 5 && w == 4
	assert df.column_names() == ['id', 'dept', 'salary', 'active']

	proj := df.select(['dept', 'salary'])!
	assert proj.width() == 2
	assert proj.height() == 5

	dropped := df.drop(['active'])!
	assert dropped.column_names() == ['id', 'dept', 'salary']

	with_bonus := df.with_column(series.new_f64('bonus', [10.0, 5.0, 12.0, 0.0, 9.0]))!
	assert with_bonus.has_column('bonus')

	filtered := df.filter(fn (r RowView) bool {
		return !r.is_null('salary') && (r.get_f64('salary') or { 0.0 }) >= 100.0
	})!
	assert filtered.height() == 2
	assert filtered.column('id')!.get_i64(0)! == 1
	assert filtered.column('id')!.get_i64(1)! == 3
}

fn test_dataframe_sort_and_group_by() {
	df := build_sample_df()!
	sorted := df.sort('salary', false)!
	// Null salary (id=4) must sort last even in descending order.
	assert sorted.column('id')!.get_i64(0)! == 3
	assert sorted.column('id')!.get_i64(4)! == 4

	gb := df.group_by(['dept'], [
		AggSpec{
			column: 'salary'
			op:     .sum
		},
		AggSpec{
			column: 'salary'
			op:     .mean
		},
		AggSpec{
			column: 'salary'
			op:     .min
		},
		AggSpec{
			column: 'salary'
			op:     .max
		},
		AggSpec{
			column: 'salary'
			op:     .count
		},
	])!
	assert gb.height() == 3
	assert gb.column('dept')!.get_string(0)! == 'eng'
	assert math.abs(gb.column('salary_sum')!.get_f64(0)! - 220.0) < 1e-12
	assert math.abs(gb.column('salary_mean')!.get_f64(0)! - 110.0) < 1e-12
	assert gb.column('salary_min')!.get_f64(0)! == 100.0
	assert gb.column('salary_max')!.get_f64(0)! == 120.0
	assert gb.column('salary_count')!.get_i64(0)! == 2
	// sales has 1 valid salary (80.0) and 1 null
	assert gb.column('salary_count')!.get_i64(1)! == 1
	assert math.abs(gb.column('salary_sum')!.get_f64(1)! - 80.0) < 1e-12
}

fn test_dataframe_group_by_median_and_std() {
	df := build_sample_df()!
	gb := df.group_by(['dept'], [
		AggSpec{
			column: 'salary'
			op:     .median
		},
		AggSpec{
			column: 'salary'
			op:     .std
		},
	])!
	assert gb.height() == 3
	// eng salaries [100, 120]: median 110, sample std sqrt(200).
	assert math.abs(gb.column('salary_median')!.get_f64(0)! - 110.0) < 1e-12
	assert math.abs(gb.column('salary_std')!.get_f64(0)! - math.sqrt(200.0)) < 1e-12
	// sales has a single valid salary (80.0): median is that value and the
	// sample std is null (pandas/Polars semantics for ddof=1).
	assert math.abs(gb.column('salary_median')!.get_f64(1)! - 80.0) < 1e-12
	assert gb.column('salary_std')!.is_null(1)
	// ops has a single salary (90.0).
	assert math.abs(gb.column('salary_median')!.get_f64(2)! - 90.0) < 1e-12
	assert gb.column('salary_std')!.is_null(2)
}

fn test_dataframe_inner_and_left_join() {
	left_df := new([
		series.new_i64_nullable('user_id', [i64(1), 2, 0, 4], [true, true, false, true])!,
		series.new_string('name', ['alice', 'bob', 'anon', 'dave']),
	])!
	right_df := new([
		series.new_i64('user_id', [i64(2), 1, 2]),
		series.new_string('name', ['B', 'A', 'B2']),
		series.new_f64('score', [9.5, 8.0, 7.5]),
	])!

	inner := left_df.join(right_df, 'user_id', how: .inner)!
	assert inner.height() == 3
	assert inner.has_column('name_right')
	assert inner.column('name')!.get_string(0)! == 'alice'
	assert inner.column('score')!.get_f64(0)! == 8.0

	left_joined := left_df.join(right_df, 'user_id', how: .left)!
	assert left_joined.height() == 5
	// Row 3 (anon, null user_id) and row 4 (dave, user_id=4) have null score.
	assert left_joined.column('score')!.is_null(3)
	assert left_joined.column('score')!.is_null(4)
	assert !left_joined.column('score')!.is_null(0)
}

fn test_dataframe_outer_join_appends_right_only_rows() {
	left_df := new([
		series.new_string('dept_id', ['a', 'b', 'c']),
		series.new_string('employee', ['Ann', 'Bo', 'Cy']),
	])!
	right_df := new([
		series.new_string('dept_id', ['a', 'b', 'd']),
		series.new_i64('size', [i64(10), 12, 7]),
	])!
	joined := left_df.join(right_df, 'dept_id', how: .outer)!
	// a, b matched; c left-only; d right-only.
	assert joined.height() == 4
	key := joined.column('dept_id')!
	emp := joined.column('employee')!
	size := joined.column('size')!
	assert key.get_string(0)! == 'a' && size.get_i64(0)! == 10
	assert key.get_string(1)! == 'b' && emp.get_string(1)! == 'Bo' && size.get_i64(1)! == 12
	// Left-only row: right side null.
	assert key.get_string(2)! == 'c' && size.is_null(2)
	// Right-only row: left side null, key coalesced from the right.
	assert key.get_string(3)! == 'd' && emp.is_null(3) && size.get_i64(3)! == 7
}

fn test_dataframe_linear_regression() {
	// Perfect line y = 1 + 2x.
	perfect := new([
		series.new_f64('x', [0.0, 1.0, 2.0, 3.0]),
		series.new_f64('y', [1.0, 3.0, 5.0, 7.0]),
	])!
	fitp := perfect.linear_regression('x', 'y')!
	assert math.abs(fitp.intercept - 1.0) < 1e-12
	assert math.abs(fitp.slope - 2.0) < 1e-12
	assert fitp.chi2 == 0.0 && fitp.r2 == 1.0 && fitp.n == 4

	// Noisy line; values cross-checked against NumPy lstsq:
	// intercept 0.15, slope 1.94, chi2 0.082, R² 0.9956613756613757.
	noisy := new([
		series.new_f64('x', [1.0, 2.0, 3.0, 4.0]),
		series.new_f64('y', [2.1, 3.9, 6.2, 7.8]),
	])!
	fitn := noisy.linear_regression('x', 'y')!
	assert math.abs(fitn.intercept - 0.15) < 1e-9
	assert math.abs(fitn.slope - 1.94) < 1e-9
	assert math.abs(fitn.chi2 - 0.082) < 1e-9
	assert math.abs(fitn.r2 - 0.9956613756613757) < 1e-9
	assert fitn.sigma_slope > 0.0 && fitn.sigma_intercept > 0.0

	// Pairwise null deletion: the null-y row does not count.
	with_null := new([
		series.new_f64('x', [0.0, 1.0, 2.0, 3.0]),
		series.new_f64_nullable('y', [1.0, 0.0, 5.0, 7.0], [true, false, true, true])!,
	])!
	fitw := with_null.linear_regression('x', 'y')!
	assert fitw.n == 3 && math.abs(fitw.slope - 2.0) < 1e-12

	// Error paths.
	if _ := perfect.linear_regression('missing', 'y') {
		assert false, 'expected error for unknown column'
	}
	const_x := new([
		series.new_f64('x', [2.0, 2.0, 2.0]),
		series.new_f64('y', [1.0, 2.0, 3.0]),
	])!
	if _ := const_x.linear_regression('x', 'y') {
		assert false, 'expected error for zero-variance x'
	}
	str_col := new([
		series.new_string('x', ['a', 'b']),
		series.new_f64('y', [1.0, 2.0]),
	])!
	if _ := str_col.linear_regression('x', 'y') {
		assert false, 'expected error for non-numeric x'
	}
}

fn test_dataframe_top_and_bottom_k() {
	df := new([
		series.new_string('name', ['a', 'b', 'c', 'd', 'e']),
		series.new_f64_nullable('score', [30.0, 0.0, 10.0, 20.0, 20.0], [true, false, true, true,
			true])!,
	])!
	top := df.top_k('score', 2)!
	assert top.height() == 2
	// Descending; the tie at 20 keeps original order (d before e).
	assert top.column('name')!.get_string(0)! == 'a'
	assert top.column('name')!.get_string(1)! == 'd'

	bottom := df.bottom_k('score', 2)!
	assert bottom.height() == 2
	assert bottom.column('name')!.get_string(0)! == 'c'
	assert bottom.column('name')!.get_string(1)! == 'd'

	// Null rows are never returned, even when k exceeds the eligible count.
	all_top := df.top_k('score', 99)!
	assert all_top.height() == 4
	assert df.top_k('score', 0)!.height() == 0

	if _ := df.top_k('score', -1) {
		assert false, 'expected error for k < 0'
	}
	if _ := df.bottom_k('missing', 1) {
		assert false, 'expected error for unknown column'
	}
}

fn test_dataframe_outer_join_duplicates_and_null_keys() {
	left_df := new([
		series.new_i64_nullable('id', [i64(1), 1, 0], [true, true, false])!,
		series.new_string('lv', ['x', 'y', 'z']),
	])!
	right_df := new([
		series.new_i64_nullable('id', [i64(1), 0], [true, false])!,
		series.new_string('rv', ['p', 'q']),
	])!
	joined := left_df.join(right_df, 'id', how: .outer)!
	// Two left rows match one right row; both null keys stay unmatched.
	assert joined.height() == 4
	key := joined.column('id')!
	lv := joined.column('lv')!
	rv := joined.column('rv')!
	assert key.get_i64(0)! == 1 && rv.get_string(0)! == 'p'
	assert key.get_i64(1)! == 1 && rv.get_string(1)! == 'p'
	// Left row with null key: left-only, key stays null.
	assert key.is_null(2) && lv.get_string(2)! == 'z' && rv.is_null(2)
	// Right row with null key: right-only, key stays null.
	assert key.is_null(3) && lv.is_null(3) && rv.get_string(3)! == 'q'
}

fn test_dataframe_error_paths() {
	bad := new([
		series.new_i64('a', [i64(1), 2]),
		series.new_i64('b', [i64(1)]),
	]) or {
		assert err.msg().contains('rows')
		return
	}
	_ = bad
	assert false
}

fn test_dataframe_group_by_rehash_null_keys_and_masked() {
	// High-cardinality string & i64 keys (> 64 distinct values) exercise table rehashing.
	n := 200
	mut skeys := []string{cap: n}
	mut ikeys := []i64{cap: n}
	mut vals := []f64{cap: n}
	mut mask := []bool{cap: n}
	for i in 0 .. n {
		g := i % 80
		skeys << 'grp_${g}'
		ikeys << i64(g)
		vals << f64(i)
		mask << ((i & 1) == 0)
	}
	df := new([
		series.new_string('sk', skeys),
		series.new_i64('ik', ikeys),
		series.new_f64('v', vals),
	])!
	g_str := df.group_by(['sk'], [
		AggSpec{
			column: 'v'
			op:     .sum
		},
		AggSpec{
			column: 'v'
			op:     .count
		},
	])!
	assert g_str.height() == 80
	g_i64 := df.group_by(['ik'], [
		AggSpec{
			column: 'v'
			op:     .sum
		},
		AggSpec{
			column: 'v'
			op:     .mean
		},
	])!
	assert g_i64.height() == 80
	assert math.abs(g_str.column('v_sum')!.get_f64(0)! - g_i64.column('v_sum')!.get_f64(0)!) < 1e-9

	// group_by_masked must match filter_mask + group_by exactly.
	masked_gb := df.group_by_masked(['sk'], [
		AggSpec{
			column: 'v'
			op:     .sum
		},
		AggSpec{
			column: 'v'
			op:     .count
		},
	], mask)!
	eager_gb := df.filter_mask(mask)!.group_by(['sk'], [
		AggSpec{
			column: 'v'
			op:     .sum
		},
		AggSpec{
			column: 'v'
			op:     .count
		},
	])!
	assert masked_gb.height() == eager_gb.height()
	for r in 0 .. masked_gb.height() {
		assert masked_gb.column('sk')!.get_string(r)! == eager_gb.column('sk')!.get_string(r)!
		assert masked_gb.column('v_count')!.get_i64(r)! == eager_gb.column('v_count')!.get_i64(r)!
		assert math.abs(masked_gb.column('v_sum')!.get_f64(r)! - eager_gb.column('v_sum')!.get_f64(r)!) < 1e-9
	}

	// Null key group + all-null value group + empty mask.
	df_nulls := new([
		series.new_string_nullable('k', ['a', '', 'a', 'b'], [true, false, true, true])!,
		series.new_f64_nullable('x', [10.0, 5.0, 20.0, 0.0], [true, true, true, false])!,
	])!
	gn := df_nulls.group_by(['k'], [
		AggSpec{
			column: 'x'
			op:     .sum
		},
		AggSpec{
			column: 'x'
			op:     .count
		},
	])!
	assert gn.height() == 3
	assert gn.column('k')!.is_null(1) && math.abs(gn.column('x_sum')!.get_f64(1)! - 5.0) < 1e-12
	assert gn.column('k')!.get_string(2)! == 'b' && gn.column('x_count')!.get_i64(2)! == 0
	assert gn.column('x_sum')!.is_null(2)

	empty_gb := df_nulls.group_by_masked(['k'], [
		AggSpec{
			column: 'x'
			op:     .sum
		},
	], [false, false, false, false])!
	assert empty_gb.height() == 0
}
