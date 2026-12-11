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

fn test_lazy_limit_blocks_filter_pushdown() {
	df := sample_events_df()!
	lf := scan(df)
		.limit(2)
		.filter(eq(col('region'), lit_str('apac')))

	res := lf.collect()!
	// First 2 rows are ('us', 'eu'), so filtering for 'apac' after limit(2) must return 0 rows.
	assert res.height() == 0
}
