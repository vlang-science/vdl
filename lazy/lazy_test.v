module lazy

import math
import vdl.frame
import vdl.series

fn sample_events_df() !frame.DataFrame {
	return frame.new([
		series.new_i64('id', [i64(1), 2, 3, 4, 5, 6]),
		series.new_string('region', ['us', 'eu', 'us', 'apac', 'eu', 'us']),
		series.new_f64_nullable('amount', [10.0, 25.0, 0.0, 40.0, 15.0, 30.0], [
			true,
			true,
			false,
			true,
			true,
			true,
		])!,
		series.new_string('unused_blob', ['a', 'b', 'c', 'd', 'e', 'f']),
	])
}

fn test_lazy_predicate_pushdown_and_projection_pruning() {
	df := sample_events_df()!
	lf := scan(df)
		.select(['id', 'region', 'amount'])
		.filter(and_expr(eq(col('region'), lit_str('us')), gt(col('amount'), lit_f64(15.0))))
		.select(['id', 'amount'])

	opt := lf.optimize()
	exp := lf.explain()
	assert exp.contains('Scan(rows=6, cols=[id, region, amount]')
	assert exp.contains('region')
	assert !exp.contains('unused_blob')
	// Redundant top-level Project still projects exact ['id', 'amount'] after Scan pruned ['id', 'region', 'amount'].
	assert opt is ProjectPlan || opt is ScanPlan

	res := lf.collect()!
	assert res.column_names() == ['id', 'amount']
	assert res.height() == 1
	assert res.column('id')!.get_i64(0)! == 6
	assert math.abs(res.column('amount')!.get_f64(0)! - 30.0) < 1e-12
}

fn test_lazy_aggregate_pushdown_rule() {
	df := sample_events_df()!
	// Filter on group key 'region' pushes down below Aggregate; filter on 'amount_sum' stays above!
	lf := scan(df)
		.group_by_agg(['region'], [
			frame.AggSpec{
				column: 'amount'
				op:     .sum
			},
		])
		.filter(and_expr(ne(col('region'), lit_str('apac')), gt(col('amount_sum'), lit_f64(35.0))))

	exp := lf.explain()
	// Verify 'apac' predicate was pushed into Scan, while 'amount_sum' remained above Aggregate.
	assert exp.starts_with('Filter((col(amount_sum) > 35.0))')
	assert exp.contains("Scan(rows=6, cols=[region, amount], filters=[(col(region) != 'apac')])")

	res := lf.collect()!
	assert res.height() == 2
	// Verify both us (40.0) and eu (40.0) passed.
	assert res.column('amount_sum')!.get_f64(0)! == 40.0
	assert res.column('amount_sum')!.get_f64(1)! == 40.0
}

fn test_lazy_arithmetic_eval_nulls_and_div_zero() {
	df := sample_events_df()!
	// amount: [10, 25, NULL, 40, 15, 30]; doubled: [20, 50, NULL, 80, 30, 60].
	doubled := mul(col('amount'), lit_f64(2.0)).eval(df)!
	assert doubled.dtype == .f64
	assert doubled.get_f64(0)! == 20.0
	assert doubled.is_null(2)
	// amount / id: [10, 12.5, NULL, 10, 3, 5].
	ratio := div(col('amount'), col('id')).eval(df)!
	assert math.abs(ratio.get_f64(1)! - 12.5) < 1e-12
	// Division by a literal zero yields null everywhere (documented).
	by_zero := div(col('amount'), lit_f64(0.0)).eval(df)!
	assert by_zero.null_count() == 6
	// String columns are not numeric.
	if _ := add(col('region'), lit_f64(1.0)).eval(df) {
		assert false, 'expected error for string column arithmetic'
	}
}

fn test_lazy_with_columns_filter_and_pruning() {
	df := sample_events_df()!
	lf := scan(df)
		.with_columns([
			NamedExpr{
				name: 'double_amount'
				expr: mul(col('amount'), lit_f64(2.0))
			},
			NamedExpr{
				name: 'quadruple_amount'
				expr: mul(col('double_amount'), lit_f64(2.0))
			},
			NamedExpr{
				name: 'unused_col'
				expr: add(col('id'), lit_i64(100))
			},
		])
		.filter(gt(col('double_amount'), lit_f64(35.0)))
		.select(['id', 'quadruple_amount'])

	exp := lf.explain()
	// Filter on the derived column stays above WithColumns; the unused
	// derived column is pruned by projection pruning.
	fpos := exp.index('Filter((col(double_amount) > 35.0))') or { -1 }
	wpos := exp.index('WithColumns([') or { -1 }
	assert fpos >= 0 && wpos > fpos
	assert exp.contains('double_amount = (col(amount) * 2.0)')
	assert !exp.contains('unused_col')

	res := lf.collect()!
	assert res.column_names() == ['id', 'quadruple_amount']
	// double_amount > 35 -> amounts 25, 40, 30 (ids 2, 4, 6); quadrupled.
	assert res.height() == 3
	assert res.column('id')!.get_i64(0)! == 2
	assert res.column('quadruple_amount')!.get_f64(0)! == 100.0
	assert res.column('quadruple_amount')!.get_f64(2)! == 120.0
}

fn test_lazy_arithmetic_inside_predicate() {
	df := sample_events_df()!
	// amount + 10 > 40 keeps amounts 40 (id 4) only; the NULL row is false.
	res := scan(df)
		.filter(gt(add(col('amount'), lit_f64(10.0)), lit_f64(40.0)))
		.collect()!
	assert res.height() == 1
	assert res.column('id')!.get_i64(0)! == 4
}

fn test_lazy_cast_expressions() {
	df := frame.new([
		series.new_i64('id', [i64(1), 2, 3]),
		series.new_string('score_str', ['1.5', '2.5', 'bad']),
		series.new_string_nullable('flag_str', ['true', 'false', 'true'], [
			true,
			true,
			false,
		])!,
		series.new_f64_nullable('amount', [10.0, 20.0, 30.0], [true, false, true])!,
	])!
	// str() rendering and column discovery see through the cast.
	assert cast(col('amount'), .string).str() == 'CAST(col(amount) AS string)'
	assert cast(col('amount'), .string).referenced_columns() == ['amount']
	// Top-level cast through with_columns: i64 -> string.
	res := scan(df)
		.with_columns([
			NamedExpr{
				name: 'id_str'
				expr: cast(col('id'), .string)
			},
			NamedExpr{
				name: 'amount_copy'
				expr: cast(col('amount'), .f64)
			},
		])
		.collect()!
	assert res.column('id_str')!.dtype == .string
	assert res.column('id_str')!.get_string(1)! == '2'
	assert res.column('amount_copy')!.dtype == .f64
	assert res.column('amount_copy')!.is_null(1)
	// Cast inside arithmetic: amount (f64) cast to i64, plus id.
	// Series.cast f64->i64 truncates toward zero: [10, NULL, 30] + [1, 2, 3].
	sum := add(cast(col('amount'), .i64), col('id')).eval(df)!
	assert sum.get_f64(0)! == 11.0
	assert sum.is_null(1)
	assert sum.get_f64(2)! == 33.0
	// Cast to bool as a bare filter predicate; the null row is excluded.
	kept := scan(df).filter(cast(col('flag_str'), .bool)).collect()!
	assert kept.height() == 1
	assert kept.column('id')!.get_i64(0)! == 1
	// Parseable prefix casts fine; an unparseable value is a loud error.
	good := frame.new([
		series.new_string('s', ['1.5', '2.5']),
	])!
	assert cast(col('s'), .f64).eval(good)!.get_f64(1)! == 2.5
	if _ := cast(col('score_str'), .f64).eval(df) {
		assert false, 'expected cast error for unparseable value'
	}
	// Cast of a boolean expression produces a bool column via eval_series.
	pred := gt(col('amount'), lit_f64(15.0)).eval_series(df)!
	assert pred.dtype == .bool
	assert !pred.get_bool(0)!
	assert pred.get_bool(2)!
}

fn test_lazy_limit_blocks_filter_pushdown() {
	df := sample_events_df()!
	lf := scan(df)
		.limit(2)
		.filter(eq(col('region'), lit_str('apac')))

	res := lf.collect()!
	// First 2 rows are ('us', 'eu'), so filtering for 'apac' after limit(2) must return 0 rows.
	assert res.height() == 0
}

fn test_lazy_fused_scan_filter_aggregate_parity() {
	df := sample_events_df()!
	// Filter + multi-agg over nullable amount column via fused Scan->Aggregate path.
	lazy_res := scan(df)
		.filter(gt(col('amount'), lit_f64(12.0)))
		.group_by_agg(['region'], [
			frame.AggSpec{
				column: 'amount'
				op:     .sum
			},
			frame.AggSpec{
				column: 'amount'
				op:     .mean
			},
			frame.AggSpec{
				column: 'amount'
				op:     .count
			},
			frame.AggSpec{
				column: 'amount'
				op:     .min
			},
			frame.AggSpec{
				column: 'amount'
				op:     .max
			},
		])
		.collect()!

	eager_filtered := df.filter(fn (r frame.RowView) bool {
		return !r.is_null('amount') && (r.get_f64('amount') or { 0.0 }) > 12.0
	})!
	eager_res := eager_filtered.group_by(['region'], [
		frame.AggSpec{
			column: 'amount'
			op:     .sum
		},
		frame.AggSpec{
			column: 'amount'
			op:     .mean
		},
		frame.AggSpec{
			column: 'amount'
			op:     .count
		},
		frame.AggSpec{
			column: 'amount'
			op:     .min
		},
		frame.AggSpec{
			column: 'amount'
			op:     .max
		},
	])!

	assert lazy_res.height() == eager_res.height()
	for r in 0 .. lazy_res.height() {
		assert lazy_res.column('region')!.get_string(r)! == eager_res.column('region')!.get_string(r)!
		assert lazy_res.column('amount_count')!.get_i64(r)! == eager_res.column('amount_count')!.get_i64(r)!
		assert math.abs(lazy_res.column('amount_sum')!.get_f64(r)! - eager_res.column('amount_sum')!.get_f64(r)!) < 1e-12
		assert math.abs(lazy_res.column('amount_mean')!.get_f64(r)! - eager_res.column('amount_mean')!.get_f64(r)!) < 1e-12
		assert math.abs(lazy_res.column('amount_min')!.get_f64(r)! - eager_res.column('amount_min')!.get_f64(r)!) < 1e-12
		assert math.abs(lazy_res.column('amount_max')!.get_f64(r)! - eager_res.column('amount_max')!.get_f64(r)!) < 1e-12
	}

	// Non-null f64 filter + high-cardinality string key (> 32 groups) exercises
	// the zero-mask fused scan-filter-aggregate path and its table rehash.
	n := 200
	mut regs := []string{cap: n}
	mut scores := []f64{cap: n}
	for i in 0 .. n {
		regs << 'r_${i % 50}'
		scores << f64(i)
	}
	dense_df := frame.new([
		series.new_string('region', regs),
		series.new_f64('score', scores),
	])!
	fused_res := scan(dense_df)
		.filter(gt(col('score'), lit_f64(50.0)))
		.group_by_agg(['region'], [
			frame.AggSpec{
				column: 'score'
				op:     .sum
			},
			frame.AggSpec{
				column: 'score'
				op:     .mean
			},
			frame.AggSpec{
				column: 'score'
				op:     .count
			},
		])
		.collect()!
	ref_filtered := dense_df.filter(fn (r frame.RowView) bool {
		return (r.get_f64('score') or { 0.0 }) > 50.0
	})!
	ref_res := ref_filtered.group_by(['region'], [
		frame.AggSpec{
			column: 'score'
			op:     .sum
		},
		frame.AggSpec{
			column: 'score'
			op:     .mean
		},
		frame.AggSpec{
			column: 'score'
			op:     .count
		},
	])!
	assert fused_res.height() == ref_res.height()
	for r in 0 .. fused_res.height() {
		assert fused_res.column('region')!.get_string(r)! == ref_res.column('region')!.get_string(r)!
		assert fused_res.column('score_count')!.get_i64(r)! == ref_res.column('score_count')!.get_i64(r)!
		assert math.abs(fused_res.column('score_sum')!.get_f64(r)! - ref_res.column('score_sum')!.get_f64(r)!) < 1e-9
		assert math.abs(fused_res.column('score_mean')!.get_f64(r)! - ref_res.column('score_mean')!.get_f64(r)!) < 1e-9
	}
}
