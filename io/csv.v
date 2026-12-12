module io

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
	mut null_set := map[string]bool{}
	mut max_null_len := 0
	for tok in cfg.null_tokens {
		null_set[tok] = true
		if tok.len > max_null_len {
			max_null_len = tok.len
		}
	}

	// Fields are distributed straight into columns as records arrive, so
	// no intermediate [][]string row matrix (and no second transpose
	// pass over every cell) is ever materialized.
	mut reader := csv.new_reader(text, delimiter: cfg.delimiter, comment: cfg.comment)
	mut col_names := []string{}
	mut col_count := -1
	mut raw_cols := [][]string{}
	mut valid_cols := [][]bool{}
	mut data_rows := 0
	for {
		rec := reader.read() or {
			if err.msg().contains('end of file') {
				break
			}
			return error('io.from_csv: ${err.msg()}')
		}
		if col_count < 0 {
			col_count = rec.len
			if col_count == 0 {
				return error('io.from_csv: CSV header has zero columns')
			}
			if cfg.has_header {
				for i, h in rec {
					trimmed := h.trim_space()
					col_names << if trimmed.len > 0 { trimmed } else { 'column_${i}' }
				}
			} else {
				for i in 0 .. col_count {
					col_names << 'column_${i}'
				}
			}
			raw_cols = [][]string{len: col_count, init: []string{}}
			valid_cols = [][]bool{len: col_count, init: []bool{}}
			if cfg.has_header {
				continue
			}
		}
		if cfg.max_rows > 0 && data_rows >= cfg.max_rows {
			return error('io.from_csv: row count exceeds max_rows (${cfg.max_rows})')
		}
		for c in 0 .. col_count {
			cell := if c < rec.len { rec[c] } else { '' }
			if cell.len <= max_null_len && cell in null_set {
				valid_cols[c] << false
				raw_cols[c] << ''
			} else {
				valid_cols[c] << true
				raw_cols[c] << cell
			}
		}
		data_rows++
	}
	if col_count < 0 {
		return error('io.from_csv: CSV input has no records')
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

// build_inferred_series infers the column dtype and converts values in a
// single pass: each valid cell is trimmed once and parsed at most once per
// candidate dtype, with successful parses kept for the winning dtype. The
// dtype priority (bool > i64 > f64 > string) and the per-cell fallbacks
// match the previous two-pass inference exactly.
fn build_inferred_series(name string, raw []string, valid []bool, infer bool) !series.Series {
	if !infer {
		return series.new_string_nullable(name, raw, valid)
	}
	n := raw.len
	mut saw_valid := false
	mut can_bool := true
	mut can_i64 := true
	mut can_f64 := true
	mut bool_vals := []bool{len: n}
	mut i64_vals := []i64{len: n}
	mut f64_vals := []f64{len: n}
	// While every cell so far parses as i64, the f64 parse is deferred:
	// an integer string always parses as f64 too, so if a later cell
	// breaks i64 the f64 values for earlier rows are backfilled then.
	mut f64_deferred := true
	for i, cell in raw {
		if !valid[i] {
			continue
		}
		saw_valid = true
		trimmed := trim_cell(cell)
		if can_bool {
			if v := parse_bool_strict(trimmed) {
				bool_vals[i] = v
			} else {
				can_bool = false
			}
		}
		mut int_ok := false
		if can_i64 {
			// parse_int can never succeed on a float-shaped token.
			if trimmed.contains('.') || trimmed.contains('e') || trimmed.contains('E') {
				can_i64 = false
			} else if v := strconv.parse_int(trimmed, 10, 64) {
				i64_vals[i] = v
				int_ok = true
			} else {
				can_i64 = false
			}
		}
		if can_f64 {
			if int_ok && f64_deferred {
				// Deferred; see the backfill below if i64 later fails.
			} else {
				if f64_deferred {
					for j in 0 .. i {
						if valid[j] {
							f64_vals[j] = strconv.atof64(trim_cell(raw[j])) or {
								can_f64 = false
								0.0
							}
							if !can_f64 {
								break
							}
						}
					}
					f64_deferred = false
				}
				if can_f64 {
					if v := strconv.atof64(trimmed) {
						f64_vals[i] = v
					} else {
						can_f64 = false
					}
				}
			}
		}
		if !can_bool && !can_i64 && !can_f64 {
			return series.new_string_nullable(name, raw, valid)
		}
	}
	if saw_valid && can_bool {
		return series.new_bool_nullable(name, bool_vals, valid)
	}
	if saw_valid && can_i64 {
		return series.new_i64_nullable(name, i64_vals, valid)
	}
	if saw_valid && can_f64 {
		return series.new_f64_nullable(name, f64_vals, valid)
	}
	return series.new_string_nullable(name, raw, valid)
}

// trim_cell is trim_space without allocating when the cell has no
// leading or trailing whitespace (the common case in machine-written CSV).
fn trim_cell(s string) string {
	mut start := 0
	mut end := s.len
	for start < end && (s[start] == ` ` || s[start] == `\t` || s[start] == `\n`
		|| s[start] == `\r` || s[start] == `\v` || s[start] == `\f`) {
		start++
	}
	for end > start && (s[end - 1] == ` ` || s[end - 1] == `\t` || s[end - 1] == `\n`
		|| s[end - 1] == `\r` || s[end - 1] == `\v` || s[end - 1] == `\f`) {
		end--
	}
	if start == 0 && end == s.len {
		return s
	}
	return s[start..end]
}

fn parse_bool_strict(s string) ?bool {
	// Case-insensitive exact match without allocating a lowered copy.
	if s.len == 4 && (s[0] == `t` || s[0] == `T`) && (s[1] == `r` || s[1] == `R`)
		&& (s[2] == `u` || s[2] == `U`) && (s[3] == `e` || s[3] == `E`) {
		return true
	}
	if s.len == 5 && (s[0] == `f` || s[0] == `F`) && (s[1] == `a` || s[1] == `A`)
		&& (s[2] == `l` || s[2] == `L`) && (s[3] == `s` || s[3] == `S`)
		&& (s[4] == `e` || s[4] == `E`) {
		return false
	}
	return none
}
