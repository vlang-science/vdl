module codecs

import encoding.csv
import os
import strconv
import vdl.frame
import vdl.series

// CsvReadConfig configures bounded CSV ingestion and type inference.
@[params]
pub struct CsvReadConfig {
pub:
	has_header  bool     = true
	delimiter   u8       = `,`
	comment     u8       = `#`
	infer_types bool     = true
	max_rows    int      = 1_000_000
	max_bytes   int      = 128 * 1024 * 1024
	null_tokens []string = ['', 'null', 'NULL', 'NA', 'NaN', 'none']
}

// CsvWriteConfig configures CSV serialization.
@[params]
pub struct CsvWriteConfig {
pub:
	has_header bool = true
	delimiter  u8   = `,`
	use_crlf   bool
	null_repr  string
}

// read_csv reads a bounded CSV file into a typed `frame.DataFrame`.
pub fn read_csv(path string, cfg CsvReadConfig) !frame.DataFrame {
	file_size := os.file_size(path)
	if cfg.max_bytes > 0 && file_size > u64(cfg.max_bytes) {
		return error('io.read_csv: file `${path}` size (${file_size} B) exceeds max_bytes (${cfg.max_bytes} B)')
	}
	content := os.read_file(path)!
	return from_csv(content, cfg)
}

// from_csv parses CSV text into a typed `frame.DataFrame` using `vlib/encoding/csv`.
pub fn from_csv(text string, cfg CsvReadConfig) !frame.DataFrame {
	if text.len == 0 {
		return error('io.from_csv: CSV input is empty')
	}
	if cfg.max_bytes > 0 && text.len > cfg.max_bytes {
		return error('io.from_csv: CSV byte size (${text.len}) exceeds max_bytes (${cfg.max_bytes})')
	}
	mut reader := csv.new_reader(text, delimiter: cfg.delimiter, comment: cfg.comment)
	mut rows := [][]string{}
	for {
		rec := reader.read() or {
			if err.msg().contains('end of file') {
				break
			}
			return error('io.from_csv: ${err.msg()}')
		}
		rows << rec
		if cfg.max_rows > 0 && rows.len > cfg.max_rows + if cfg.has_header { 1 } else { 0 } {
			return error('io.from_csv: row count exceeds max_rows (${cfg.max_rows})')
		}
	}
	if rows.len == 0 {
		return error('io.from_csv: CSV input has no records')
	}
	col_count := rows[0].len
	if col_count == 0 {
		return error('io.from_csv: CSV header has zero columns')
	}
	mut col_names := []string{cap: col_count}
	if cfg.has_header {
		for i, h in rows[0] {
			trimmed := h.trim_space()
			col_names << if trimmed.len > 0 { trimmed } else { 'column_${i}' }
		}
	} else {
		for i in 0 .. col_count {
			col_names << 'column_${i}'
		}
	}
	start_row := if cfg.has_header { 1 } else { 0 }
	data_rows := rows.len - start_row

	mut null_set := map[string]bool{}
	for tok in cfg.null_tokens {
		null_set[tok] = true
	}

	mut raw_cols := [][]string{len: col_count, init: []string{len: data_rows}}
	mut valid_cols := [][]bool{len: col_count, init: []bool{len: data_rows}}
	for r in 0 .. data_rows {
		row := rows[start_row + r]
		for c in 0 .. col_count {
			cell := if c < row.len { row[c] } else { '' }
			if cell in null_set {
				valid_cols[c][r] = false
				raw_cols[c][r] = ''
			} else {
				valid_cols[c][r] = true
				raw_cols[c][r] = cell
			}
		}
	}

	mut result_cols := []series.Series{cap: col_count}
	for c in 0 .. col_count {
		result_cols << build_inferred_series(col_names[c], raw_cols[c], valid_cols[c], cfg.infer_types)!
	}
	return frame.new(result_cols)
}

// to_csv serializes a `frame.DataFrame` to CSV using `vlib/encoding/csv`.
pub fn to_csv(df frame.DataFrame, cfg CsvWriteConfig) !string {
	mut writer := csv.new_writer(use_crlf: cfg.use_crlf, delimiter: cfg.delimiter)
	if cfg.has_header {
		writer.write(df.column_names())!
	}
	nrows := df.height()
	ncols := df.width()
	mut row := []string{len: ncols}
	for r in 0 .. nrows {
		for c in 0 .. ncols {
			row[c] = df.columns[c].get_as_string(r, cfg.null_repr)!
		}
		writer.write(row)!
	}
	return writer.str()
}

// write_csv writes a `frame.DataFrame` to a CSV file at `path`.
pub fn write_csv(df frame.DataFrame, path string, cfg CsvWriteConfig) ! {
	text := to_csv(df, cfg)!
	os.write_file(path, text)!
}

fn build_inferred_series(name string, raw []string, valid []bool, infer bool) !series.Series {
	if !infer {
		return series.new_string_nullable(name, raw, valid)
	}
	dtype := infer_column_dtype(raw, valid)
	n := raw.len
	match dtype {
		.bool {
			mut vals := []bool{len: n}
			for i in 0 .. n {
				if valid[i] {
					vals[i] = parse_bool_strict(raw[i]) or { false }
				}
			}
			return series.new_bool_nullable(name, vals, valid)
		}
		.i64 {
			mut vals := []i64{len: n}
			for i in 0 .. n {
				if valid[i] {
					vals[i] = strconv.parse_int(raw[i].trim_space(), 10, 64) or { 0 }
				}
			}
			return series.new_i64_nullable(name, vals, valid)
		}
		.f64 {
			mut vals := []f64{len: n}
			for i in 0 .. n {
				if valid[i] {
					vals[i] = strconv.atof64(raw[i].trim_space()) or { 0.0 }
				}
			}
			return series.new_f64_nullable(name, vals, valid)
		}
		.string {
			return series.new_string_nullable(name, raw, valid)
		}
	}
}

fn infer_column_dtype(raw []string, valid []bool) series.DType {
	mut saw_valid := false
	mut can_bool := true
	mut can_i64 := true
	mut can_f64 := true
	for i, cell in raw {
		if !valid[i] {
			continue
		}
		saw_valid = true
		trimmed := cell.trim_space()
		if can_bool {
			if _ := parse_bool_strict(trimmed) {
			} else {
				can_bool = false
			}
		}
		if can_i64 {
			if _ := strconv.parse_int(trimmed, 10, 64) {
			} else {
				can_i64 = false
			}
		}
		if can_f64 {
			if _ := strconv.atof64(trimmed) {
			} else {
				can_f64 = false
			}
		}
		if !can_bool && !can_i64 && !can_f64 {
			return .string
		}
	}
	if !saw_valid {
		return .string
	}
	if can_bool {
		return .bool
	}
	if can_i64 {
		return .i64
	}
	if can_f64 {
		return .f64
	}
	return .string
}

fn parse_bool_strict(s string) ?bool {
	lower := s.trim_space().to_lower()
	if lower == 'true' {
		return true
	}
	if lower == 'false' {
		return false
	}
	return none
}
