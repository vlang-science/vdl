module main

import math
import strings
import time
import x.dataframe as xdf
import vdl.frame
import vdl.io.codecs as vdlio
import vdl.lazy
import vdl.series
import vdl.vector

fn generate_synthetic_csv(n int) string {
	mut sb := strings.new_builder(n * 36)
	sb.write_string('id,region,score,flag\n')
	regions := ['us', 'eu', 'apac', 'latam']
	for i in 0 .. n {
		reg := regions[i & 3]
		score := f64((i * 17) % 1000) * 0.25 + 1.0
		flag := if (i & 1) == 0 { 'true' } else { 'false' }
		sb.write_string('${i},${reg},${score:.2f},${flag}\n')
	}
	return sb.str()
}

fn generate_synthetic_df(n int) !frame.DataFrame {
	regions := ['us', 'eu', 'apac', 'latam']
	mut ids := []i64{cap: n}
	mut regs := []string{cap: n}
	mut scores := []f64{cap: n}
	mut flags := []bool{cap: n}
	for i in 0 .. n {
		ids << i64(i)
		regs << regions[i & 3]
		scores << f64((i * 17) % 1000) * 0.25 + 1.0
		flags << ((i & 1) == 0)
	}
	return frame.new([
		series.new_i64('id', ids),
		series.new_string('region', regs),
		series.new_f64('score', scores),
		series.new_bool('flag', flags),
	])
}

fn main() {
	nrows := 100_000
	csv_text := generate_synthetic_csv(nrows)
	df := generate_synthetic_df(nrows) or { panic(err) }

	// Warm-up outside timing loops
	_ = vdlio.from_csv(generate_synthetic_csv(1000)) or { panic(err) }
	_ = lazy.scan(df.head(1000))
		.filter(lazy.gt(lazy.col('score'), lazy.lit_f64(100.0)))
		.group_by_agg(['region'], [frame.AggSpec{
			column: 'score'
			op:     .mean
		}])
		.collect() or { panic(err) }

	// 1. VDL CSV Scan (100k rows)
	sw_csv := time.new_stopwatch()
	df_csv := vdlio.from_csv(csv_text) or { panic(err) }
	csv_ms := f64(sw_csv.elapsed().nanoseconds()) / 1e6

	// 2. vlib/x/dataframe CSV Scan (100k rows) for baseline comparison
	sw_xcsv := time.new_stopwatch()
	x_df := xdf.from_csv(csv_text) or { panic(err) }
	xcsv_ms := f64(sw_xcsv.elapsed().nanoseconds()) / 1e6

	// 3. VDL Lazy Filter + GroupBy (100k rows, 5 iterations)
	iters := 5
	mut sum_check := 0.0
	sw_lazy := time.new_stopwatch()
	for _ in 0 .. iters {
		res := lazy.scan(df_csv)
			.filter(lazy.gt(lazy.col('score'), lazy.lit_f64(100.0)))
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
			.collect() or { panic(err) }
		sum_check += res.column('score_sum')!.get_f64(0) or { 0.0 }
	}
	lazy_ms := f64(sw_lazy.elapsed().nanoseconds()) / (1e6 * f64(iters))

	// 4. Arrow IPC File round-trip (100k rows)
	sw_arrow := time.new_stopwatch()
	arrow_bytes := vdlio.to_arrow_file(df) or { panic(err) }
	arrow_rt := vdlio.from_arrow_file(arrow_bytes) or { panic(err) }
	arrow_ms := f64(sw_arrow.elapsed().nanoseconds()) / 1e6

	// 5. Parquet Zstd + RLE Dictionary round-trip (100k rows)
	sw_pq := time.new_stopwatch()
	pq_bytes := vdlio.to_parquet(df, compression: .zstd, encoding: .rle_dictionary) or { panic(err) }
	pq_rt := vdlio.from_parquet(pq_bytes) or { panic(err) }
	pq_ms := f64(sw_pq.elapsed().nanoseconds()) / 1e6

	// 6. VectorTable Cosine Top-10 over 10k x 64-dim embeddings
	vec_n := 10_000
	dim := 64
	mut ids := []string{cap: vec_n}
	mut texts := []string{cap: vec_n}
	mut vecs := [][]f64{cap: vec_n}
	for i in 0 .. vec_n {
		ids << 'doc-${i}'
		texts << 'chunk-${i}'
		mut v := []f64{len: dim}
		for d in 0 .. dim {
			v[d] = math.sin(f64((i + 1) * (d + 1)) * 0.01)
		}
		vecs << v
	}
	vt := vector.VectorTable.from_chunks(ids, texts, vecs) or { panic(err) }
	mut query := []f64{len: dim, init: 0.5}
	_ = vt.search(query, 10, .cosine) or { panic(err) }

	sw_vec := time.new_stopwatch()
	for _ in 0 .. iters {
		hits := vt.search(query, 10, .cosine) or { panic(err) }
		sum_check += hits[0].score
	}
	vec_ms := f64(sw_vec.elapsed().nanoseconds()) / (1e6 * f64(iters))

	if math.is_nan(sum_check) || x_df.height() != nrows || arrow_rt.height() != nrows
		|| pq_rt.height() != nrows {
		panic('benchmark verification mismatch')
	}

	println('VDL_BENCH nrows=${nrows}')
	println('vdl_csv_scan_ms=${csv_ms:.3f}')
	println('vlib_x_dataframe_csv_scan_ms=${xcsv_ms:.3f}')
	println('vdl_lazy_filter_groupby_ms=${lazy_ms:.3f}')
	println('vdl_arrow_ipc_roundtrip_ms=${arrow_ms:.3f} arrow_bytes=${arrow_bytes.len}')
	println('vdl_parquet_zstd_dict_roundtrip_ms=${pq_ms:.3f} parquet_bytes=${pq_bytes.len}')
	println('vdl_vector_cosine_10k_64d_ms=${vec_ms:.3f}')
}
