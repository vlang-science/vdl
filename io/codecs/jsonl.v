module codecs

import math
import os
import strings
import x.json2
import vdl.frame
import vdl.series

// JsonlConfig configures bounded JSON Lines (NDJSON) ingestion.
@[params]
pub struct JsonlConfig {
pub:
	max_rows  int = 1_000_000
	max_bytes int = 128 * 1024 * 1024
}

// read_jsonl reads a bounded JSONL file into a `frame.DataFrame`.
pub fn read_jsonl(path string, cfg JsonlConfig) !frame.DataFrame {
	file_size := os.file_size(path)
	if cfg.max_bytes > 0 && file_size > u64(cfg.max_bytes) {
		return error('io.read_jsonl: file `${path}` size (${file_size} B) exceeds max_bytes (${cfg.max_bytes} B)')
	}
	text := os.read_file(path)!
	return from_jsonl(text, cfg)
}

// from_jsonl parses newline-delimited JSON objects using `vlib/x/json2`.
pub fn from_jsonl(text string, cfg JsonlConfig) !frame.DataFrame {
	if text.trim_space().len == 0 {
		return error('io.from_jsonl: JSONL input is empty')
	}
	if cfg.max_bytes > 0 && text.len > cfg.max_bytes {
		return error('io.from_jsonl: input size (${text.len} B) exceeds max_bytes (${cfg.max_bytes} B)')
	}
	lines := text.split_into_lines()
	mut objects := []map[string]json2.Any{}
	mut col_order := []string{}
	mut seen_cols := map[string]bool{}

	for line_idx, raw_line in lines {
		line := raw_line.trim_space()
		if line.len == 0 {
			continue
		}
		if cfg.max_rows > 0 && objects.len >= cfg.max_rows {
			return error('io.from_jsonl: row count exceeds max_rows (${cfg.max_rows})')
		}
		decoded := json2.decode[json2.Any](line) or {
			return error('io.from_jsonl: line ${line_idx + 1} invalid JSON: ${err.msg()}')
		}
		if decoded !is map[string]json2.Any {
			return error('io.from_jsonl: line ${line_idx + 1} must be a JSON object')
		}
		obj := decoded.as_map()
		for k, _ in obj {
			if k !in seen_cols {
				seen_cols[k] = true
				col_order << k
			}
		}
		objects << obj
	}

	if objects.len == 0 || col_order.len == 0 {
		return error('io.from_jsonl: no JSON objects or keys found')
	}

	nrows := objects.len
	mut columns := []series.Series{cap: col_order.len}
	for col_name in col_order {
		columns << build_jsonl_series(col_name, objects, nrows)!
	}
	return frame.new(columns)
}

// to_jsonl serializes a `frame.DataFrame` to newline-delimited JSON using `vlib/x/json2`,
// preserving the DataFrame's column order on every line.
pub fn to_jsonl(df frame.DataFrame) !string {
	mut sb := strings.new_builder(df.height() * 64)
	nrows := df.height()
	for r in 0 .. nrows {
		sb.write_u8(`{`)
		for ci, col in df.columns {
			if ci > 0 {
				sb.write_u8(`,`)
			}
			sb.write_string(json2.encode(col.name))
			sb.write_u8(`:`)
			if col.is_null(r) {
				sb.write_string('null')
				continue
			}
			encoded_val := match col.dtype {
				.f64 { json2.encode(col.f64_data[r]) }
				.i64 { json2.encode(col.i64_data[r]) }
				.string { json2.encode(col.str_data[r]) }
				.bool { json2.encode(col.bool_data[r]) }
			}
			sb.write_string(encoded_val)
		}
		sb.write_string('}\n')
	}
	return sb.str()
}

// write_jsonl writes a `frame.DataFrame` as JSONL to `path`.
pub fn write_jsonl(df frame.DataFrame, path string) ! {
	text := to_jsonl(df)!
	os.write_file(path, text)!
}

fn build_jsonl_series(name string, objects []map[string]json2.Any, nrows int) !series.Series {
	mut saw_bool := false
	mut saw_int := false
	mut saw_float := false
	mut saw_string := false

	for obj in objects {
		val := obj[name] or { continue }
		match val {
			json2.Null {
				continue
			}
			bool {
				saw_bool = true
			}
			i8, i16, i32, int, i64, u8, u16, u32, u64 {
				saw_int = true
			}
			f32, f64 {
				saw_float = true
			}
			else {
				saw_string = true
			}
		}
	}

	// Choose widest compatible scalar dtype.
	if saw_string || (saw_bool && (saw_int || saw_float)) {
		mut vals := []string{len: nrows}
		mut valid := []bool{len: nrows}
		for i, obj in objects {
			val := obj[name] or {
				valid[i] = false
				continue
			}
			if val is json2.Null {
				valid[i] = false
				continue
			}
			valid[i] = true
			vals[i] = val.str()
		}
		return series.new_string_nullable(name, vals, valid)
	}
	if saw_float {
		mut all_whole_ints := !saw_int
		if saw_float {
			all_whole_ints = true
			for obj in objects {
				val := obj[name] or { continue }
				if val is json2.Null {
					continue
				}
				fv := val.f64()
				if !math.is_finite(fv) || fv < -9007199254740991.0 || fv > 9007199254740991.0
					|| math.trunc(fv) != fv {
					all_whole_ints = false
					break
				}
			}
		}
		if all_whole_ints {
			mut vals := []i64{len: nrows}
			mut valid := []bool{len: nrows}
			for i, obj in objects {
				val := obj[name] or {
					valid[i] = false
					continue
				}
				if val is json2.Null {
					valid[i] = false
					continue
				}
				valid[i] = true
				vals[i] = i64(val.f64())
			}
			return series.new_i64_nullable(name, vals, valid)
		}
		mut vals := []f64{len: nrows}
		mut valid := []bool{len: nrows}
		for i, obj in objects {
			val := obj[name] or {
				valid[i] = false
				continue
			}
			if val is json2.Null {
				valid[i] = false
				continue
			}
			valid[i] = true
			vals[i] = val.f64()
		}
		return series.new_f64_nullable(name, vals, valid)
	}
	if saw_int {
		mut vals := []i64{len: nrows}
		mut valid := []bool{len: nrows}
		for i, obj in objects {
			val := obj[name] or {
				valid[i] = false
				continue
			}
			if val is json2.Null {
				valid[i] = false
				continue
			}
			valid[i] = true
			vals[i] = val.i64()
		}
		return series.new_i64_nullable(name, vals, valid)
	}
	if saw_bool {
		mut vals := []bool{len: nrows}
		mut valid := []bool{len: nrows}
		for i, obj in objects {
			val := obj[name] or {
				valid[i] = false
				continue
			}
			if val is json2.Null {
				valid[i] = false
				continue
			}
			valid[i] = true
			vals[i] = val.bool()
		}
		return series.new_bool_nullable(name, vals, valid)
	}
	// All-null column defaults to nullable string.
	return series.new_string_nullable(name, []string{len: nrows}, []bool{len: nrows})
}
