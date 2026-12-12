module main

// Cross-engine benchmark driver for vdl. See SUMMARY.md in this directory.
// Usage: bench_vdl <fixture.csv> <reps>
// Prints CSV lines: phase,rep,ms,checksum
// Phases: read (CSV -> DataFrame), query (filter x>0 + group_by grp
// count/sum/mean of y), sort10 (sort by x desc, first 10 ids).
import os
import time
import vdl.frame
import vdl.io

fn checksum_query(df frame.DataFrame) string {
	// df: grp, y_count? group_by output columns are named by AggSpec output.
	mut parts := []string{cap: df.height()}
	grp := df.column('grp') or { panic(err) }
	cnt := df.column('n') or { panic(err) }
	sum_y := df.column('sum_y') or { panic(err) }
	for r in 0 .. df.height() {
		parts << '${grp.get_string(r) or { panic(err) }}:${cnt.get_numeric_f64(r) or { panic(err) }}:${sum_y.get_numeric_f64(r) or { panic(err) }:0.6f}'
	}
	parts.sort()
	return parts.join('|')
}

fn main() {
	args := os.args
	if args.len < 3 {
		eprintln('usage: bench_vdl <fixture.csv> <reps>')
		exit(2)
	}
	path := args[1]
	reps := args[2].int()

	// Warmup read outside timing.
	df0 := io.read_csv(path) or { panic(err) }
	_ = df0

	for rep in 0 .. reps {
		sw := time.new_stopwatch()
		df := io.read_csv(path) or { panic(err) }
		ms := f64(sw.elapsed().nanoseconds()) / 1e6
		println('read,${rep},${ms:.3f},rows=${df.height()}')
	}

	df := io.read_csv(path) or { panic(err) }
	for rep in 0 .. reps {
		sw := time.new_stopwatch()
		x := df.column('x') or { panic(err) }
		mut mask := []bool{len: df.height()}
		for i in 0 .. df.height() {
			mask[i] = !x.is_null(i) && (x.get_f64(i) or { panic(err) }) > 0.0
		}
		filtered := df.filter_mask(mask) or { panic(err) }
		grouped := filtered.group_by(['grp'], [
			frame.AggSpec{
				column: 'y'
				op:     .count
				alias:  'n'
			},
			frame.AggSpec{
				column: 'y'
				op:     .sum
				alias:  'sum_y'
			},
			frame.AggSpec{
				column: 'y'
				op:     .mean
				alias:  'mean_y'
			},
		]) or { panic(err) }
		ms := f64(sw.elapsed().nanoseconds()) / 1e6
		println('query,${rep},${ms:.3f},${checksum_query(grouped)}')
	}

	for rep in 0 .. reps {
		sw := time.new_stopwatch()
		sorted := df.sort('x', false) or { panic(err) }
		top := sorted.head(10)
		ms := f64(sw.elapsed().nanoseconds()) / 1e6
		id_col := top.column('id') or { panic(err) }
		mut ids := []string{cap: 10}
		for r in 0 .. top.height() {
			ids << (id_col.get_i64(r) or { panic(err) }).str()
		}
		println('sort10,${rep},${ms:.3f},${ids.join('-')}')
	}
}
