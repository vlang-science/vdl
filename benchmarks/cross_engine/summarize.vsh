#!/usr/bin/env -S v run

// Summarize bench-vdl raw CSV lines into median/IQR per engine+phase.
//
// Also verifies that every engine produced the identical checksum per phase;
// exits non-zero on any mismatch.
import encoding.csv
import json2
import math
import os
import strconv

struct PhaseSummary {
	reps      int
	median_ms f64
	iqr_ms    f64
	min_ms    f64
	max_ms    f64
}

struct SummarizeReport {
	checksums_identical bool
	engines             map[string]map[string]PhaseSummary
}

fn round3(val f64) f64 {
	return math.round(val * 1000.0) / 1000.0
}

fn median_sorted(vals []f64) f64 {
	n := vals.len
	if n == 0 {
		return 0.0
	}
	if n % 2 == 1 {
		return vals[n / 2]
	}
	return (vals[n / 2 - 1] + vals[n / 2]) / 2.0
}

// Matches Python statistics.quantiles(vals, n=4, method="inclusive")
fn iqr_inclusive_sorted(vals []f64) f64 {
	if vals.len < 2 {
		return 0.0
	}
	m := vals.len - 1
	q1_idx := m / 4
	q1_rem := m % 4
	q1 := vals[q1_idx] + (vals[q1_idx + 1] - vals[q1_idx]) * f64(q1_rem) / 4.0

	q3_num := 3 * m
	q3_idx := q3_num / 4
	q3_rem := q3_num % 4
	q3 := vals[q3_idx] + (vals[q3_idx + 1] - vals[q3_idx]) * f64(q3_rem) / 4.0
	return q3 - q1
}

fn main() {
	if os.args.len < 3 {
		eprintln('Usage: summarize.vsh <raw_csv_path> <out_json_path>')
		exit(2)
	}
	raw_path := os.args[1]
	out_path := os.args[2]

	mut reader := csv.new_reader_from_file(raw_path) or {
		eprintln('error: failed to open ${raw_path}: ${err}')
		exit(1)
	}

	mut times := map[string]map[string][]f64{}
	mut checks := map[string]map[string]bool{}

	for {
		row := reader.read() or { break }
		if row.len < 4 {
			continue
		}
		is_vdl := row[0] in ['read', 'query', 'sort10']
		engine := if is_vdl { 'vdl' } else { row[0] }
		if !is_vdl && row.len < 5 {
			continue
		}
		phase := if is_vdl { row[0] } else { row[1] }
		ms_str := if is_vdl { row[2] } else { row[3] }
		ms := strconv.atof64(ms_str) or {
			eprintln('error: invalid ms value "${ms_str}": ${err}')
			exit(1)
		}
		checksum := if is_vdl { row[3..].join(',') } else { row[4..].join(',') }

		if engine !in times {
			times[engine] = map[string][]f64{}
		}
		times[engine][phase] << ms

		if phase !in checks {
			checks[phase] = map[string]bool{}
		}
		checks[phase][checksum] = true
	}

	mut bad_phases := []string{}
	for phase, cset in checks {
		if cset.len != 1 {
			bad_phases << '${phase}:${cset.keys()}'
		}
	}
	if bad_phases.len > 0 {
		bad_phases.sort()
		eprintln('CHECKSUM MISMATCH: ${bad_phases.join(', ')}')
		exit(1)
	}

	mut engine_names := times.keys()
	engine_names.sort()

	mut summary := map[string]map[string]PhaseSummary{}
	for engine in engine_names {
		mut phase_names := times[engine].keys()
		phase_names.sort()
		mut engine_map := map[string]PhaseSummary{}
		for phase in phase_names {
			mut vals := times[engine][phase].clone()
			vals.sort()
			engine_map[phase] = PhaseSummary{
				reps:      vals.len
				median_ms: round3(median_sorted(vals))
				iqr_ms:    round3(iqr_inclusive_sorted(vals))
				min_ms:    vals[0]
				max_ms:    vals[vals.len - 1]
			}
		}
		summary[engine] = engine_map
	}

	report := SummarizeReport{
		checksums_identical: true
		engines:             summary
	}
	os.write_file(out_path, json2.encode(report, prettify: true) + '\n') or {
		eprintln('error: failed to write ${out_path}: ${err}')
		exit(1)
	}
	println(json2.encode(summary, prettify: true))
}
