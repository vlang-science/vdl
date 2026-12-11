module main

import vdl.frame
import vdl.io.codecs as vdlio
import vdl.lazy
import vdl.series

fn main() {
	df := frame.new([
		series.new_i64('sensor_id', [i64(1), 2, 3, 4, 5, 6]),
		series.new_string('zone', ['north', 'south', 'north', 'east', 'south', 'north']),
		series.new_f64_nullable('temp_c', [21.5, 19.0, 0.0, 24.5, 22.0, 27.5], [
			true,
			true,
			false,
			true,
			true,
			true,
		]) or { panic(err) },
		series.new_string('raw_payload', ['p1', 'p2', 'p3', 'p4', 'p5', 'p6']),
	]) or { panic(err) }

	// Arrow IPC file round-trip
	arrow_bytes := vdlio.to_arrow_file(df) or { panic(err) }
	arrow_df := vdlio.from_arrow_file(arrow_bytes) or { panic(err) }

	// Parquet (Zstd + RLE Dictionary) round-trip
	pq_bytes := vdlio.to_parquet(arrow_df, compression: .zstd, encoding: .rle_dictionary) or {
		panic(err)
	}
	pq_df := vdlio.from_parquet(pq_bytes) or { panic(err) }

	// Lazy query with predicate pushdown & projection pruning
	query := lazy.scan(pq_df)
		.filter(lazy.and_expr(lazy.ne(lazy.col('zone'), lazy.lit_str('east')), lazy.is_not_null(lazy.col('temp_c'))))
		.group_by_agg(['zone'], [
			frame.AggSpec{
				column: 'temp_c'
				op:     .mean
			},
			frame.AggSpec{
				column: 'temp_c'
				op:     .count
			},
		])

	println('=== Optimized Lazy Query Plan ===')
	print(query.explain())
	res := query.collect() or { panic(err) }
	println('=== Query Result (Arrow=${arrow_bytes.len}B, Parquet=${pq_bytes.len}B) ===')
	println(res.pretty(10))
}
