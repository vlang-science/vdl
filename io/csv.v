module io

import encoding.csv
import math.bits
import os
import simd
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
	null_tokens := cfg.null_tokens

	// Fields are distributed straight into columns as records arrive, so
	// no intermediate [][]string row matrix (and no second transpose
	// pass over every cell) is ever materialized.
	mut reader := csv.new_reader(text, delimiter: cfg.delimiter, comment: cfg.comment)
	// Fast path: when the input has no quoted fields, no comment byte and no
	// bare carriage returns, the vlib reader's record semantics reduce to
	// "split every non-empty line on the delimiter" (empty lines are skipped,
	// a trailing \r before \n is stripped). Then records can be scanned
	// directly, reusing one field buffer instead of allocating per row.
	fast := can_scan_csv_fast(text, cfg.delimiter, cfg.comment)
	mut fast_scanner := new_fast_csv_scanner(text, cfg.delimiter)
	mut col_names := []string{}
	mut col_count := -1
	mut raw_cols := [][]string{}
	mut valid_cols := [][]bool{}
	mut data_rows := 0
	mut rec := []string{}
	for {
		if fast {
			if !fast_scanner.next_into(mut rec) {
				break
			}
		} else {
			slow_rec := reader.read() or {
				if err.msg().contains('end of file') {
					break
				}
				return error('io.from_csv: ${err.msg()}')
			}
			rec = slow_rec.clone()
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
			// Pre-size from the input's line count so the hot loop does not
			// repeatedly grow and copy each column while appending.
			estimated_rows := text.count('\n') + 1
			column_cap := if cfg.max_rows > 0 && estimated_rows > cfg.max_rows + 1 {
				cfg.max_rows + 1
			} else {
				estimated_rows
			}
			raw_cols = [][]string{len: col_count, init: []string{cap: column_cap}}
			valid_cols = [][]bool{len: col_count, init: []bool{cap: column_cap}}
			if cfg.has_header {
				continue
			}
		}
		if cfg.max_rows > 0 && data_rows >= cfg.max_rows {
			return error('io.from_csv: row count exceeds max_rows (${cfg.max_rows})')
		}
		for c in 0 .. col_count {
			cell := if c < rec.len { rec[c] } else { '' }
			if is_null_token(cell, null_tokens) {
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

// find_byte_simd scans `text[start..limit]` for `target` 16 bytes at a time
// using `simd.U8x16` + `Mask8x16.bitmask()`, returning the first matching index
// or `limit` if absent.
@[direct_array_access]
fn find_byte_simd(text string, start int, limit int, target u8) int {
	v_target := simd.splat_u8x16(target)
	mut i := start
	for ; i + 16 <= limit; i += 16 {
		chunk := simd.from_array_u8x16([text[i], text[i + 1], text[i + 2], text[i + 3], text[i + 4],
			text[i + 5], text[i + 6], text[i + 7], text[i + 8], text[i + 9], text[i + 10],
			text[i + 11], text[i + 12], text[i + 13], text[i + 14], text[i + 15]]!)
		bm := chunk.eq(v_target).bitmask()
		if bm != 0 {
			return i + bits.trailing_zeros_16(bm)
		}
	}
	for ; i < limit; i++ {
		if text[i] == target {
			return i
		}
	}
	return limit
}

// can_scan_csv_fast reports whether `text` can be tokenized by the plain line
// scanner while still matching `vlib/encoding/csv`'s record semantics exactly:
// a valid delimiter that is not the comment byte, no quoted fields, no comment
// byte, and no carriage return outside a CRLF pair.
@[direct_array_access]
fn can_scan_csv_fast(text string, delimiter u8, comment u8) bool {
	if delimiter == 0 || delimiter == `"` || delimiter == `\r` || delimiter == `\n`
		|| delimiter == comment {
		return false
	}
	v_quote := simd.splat_u8x16(`"`)
	v_comment := simd.splat_u8x16(comment)
	v_cr := simd.splat_u8x16(`\r`)
	mut i := 0
	for ; i + 16 <= text.len; i += 16 {
		chunk := simd.from_array_u8x16([text[i], text[i + 1], text[i + 2], text[i + 3], text[i + 4],
			text[i + 5], text[i + 6], text[i + 7], text[i + 8], text[i + 9], text[i + 10],
			text[i + 11], text[i + 12], text[i + 13], text[i + 14], text[i + 15]]!)
		if chunk.eq(v_quote).or(chunk.eq(v_comment)).any() {
			return false
		}
		mut cr_mask := chunk.eq(v_cr).bitmask()
		for cr_mask != 0 {
			tz := bits.trailing_zeros_16(cr_mask)
			pos := i + tz
			if pos + 1 >= text.len || text[pos + 1] != `\n` {
				return false
			}
			cr_mask &= cr_mask - 1
		}
	}
	for ; i < text.len; i++ {
		b := text[i]
		if b == `"` || b == comment {
			return false
		}
		if b == `\r` && (i + 1 >= text.len || text[i + 1] != `\n`) {
			return false
		}
	}
	return true
}

// FastCsvScanner tokenizes plain CSV text (see can_scan_csv_fast) line by line,
// reusing the caller's record buffer across rows.
struct FastCsvScanner {
	text      string
	delimiter u8
mut:
	pos int
}

fn new_fast_csv_scanner(text string, delimiter u8) FastCsvScanner {
	return FastCsvScanner{
		text:      text
		delimiter: delimiter
	}
}

// next_into fills `rec` with the next record, splitting the line on the
// delimiter and stripping a trailing \r before \n (empty lines are skipped,
// like the vlib reader). It returns false when no records remain.
fn (mut s FastCsvScanner) next_into(mut rec []string) bool {
	rec.clear()
	for s.pos < s.text.len {
		start := s.pos
		end := find_byte_simd(s.text, start, s.text.len, `\n`)
		s.pos = if end < s.text.len { end + 1 } else { end }
		line_end := if end > start && s.text[end - 1] == `\r` { end - 1 } else { end }
		if line_end == start {
			// Empty line: the vlib reader skips it.
			continue
		}
		mut field_start := start
		for field_start <= line_end {
			sep := find_byte_simd(s.text, field_start, line_end, s.delimiter)
			rec << s.text[field_start..sep]
			if sep == line_end {
				break
			}
			field_start = sep + 1
		}
		return true
	}
	return false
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
	// Typed value arrays are allocated lazily: a string column never pays
	// for 17 bytes per cell it will not use.
	mut bool_vals := []bool{}
	mut i64_vals := []i64{}
	mut f64_vals := []f64{}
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
				if bool_vals.len == 0 {
					bool_vals = []bool{len: n}
				}
				bool_vals[i] = v
			} else {
				can_bool = false
			}
		}
		mut int_ok := false
		if can_i64 {
			// parse_int can never succeed on a float-shaped token.
			if has_float_marker(trimmed) {
				can_i64 = false
			} else if v := parse_i64(trimmed) {
				if i64_vals.len == 0 {
					i64_vals = []i64{len: n}
				}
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
							if f64_vals.len == 0 {
								f64_vals = []f64{len: n}
							}
							iv := i64_vals[j]
							// Integers up to 2^53 are exactly representable, so
							// widening the already parsed i64 is identical to
							// re-parsing the cell text.
							f64_vals[j] = if iv >= -9007199254740992 && iv <= 9007199254740992 {
								f64(iv)
							} else {
								parse_f64(trim_cell(raw[j])) or {
									can_f64 = false
									0.0
								}
							}
							if !can_f64 {
								break
							}
						}
					}
					f64_deferred = false
				}
				if can_f64 {
					if v := parse_f64(trimmed) {
						if f64_vals.len == 0 {
							f64_vals = []f64{len: n}
						}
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

// f64_pow10 holds exact powers of ten (5^22 < 2^53, so every entry is
// representable exactly in f64).
const f64_pow10 = [1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14,
	1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22]

// parse_f64_fast parses an optional sign, digits and an optional fraction with
// no exponent. It returns none when the literal needs the full strconv path
// (exponent, more than 22 fraction digits, or a mantissa above 2^53). When it
// succeeds the result is correctly rounded: the mantissa and the power of ten
// are exact in f64, so the single IEEE division rounds the exact decimal value
// once.
@[direct_array_access; noalloc]
fn parse_f64_fast(s string) ?f64 {
	mut i := 0
	neg := s.len > 0 && s[0] == `-`
	if neg {
		i++
	} else if s.len > 0 && s[0] == `+` {
		i++
	}
	mut mant := u64(0)
	mut frac := 0
	mut any := false
	for i < s.len && s[i] >= `0` && s[i] <= `9` {
		mant = mant * 10 + u64(s[i] - `0`)
		i++
		any = true
		if mant > 9_007_199_254_740_992 {
			return none
		}
	}
	if i < s.len && s[i] == `.` {
		i++
		for i < s.len && s[i] >= `0` && s[i] <= `9` {
			mant = mant * 10 + u64(s[i] - `0`)
			frac++
			i++
			any = true
			if mant > 9_007_199_254_740_992 {
				return none
			}
		}
	}
	if !any || i != s.len || frac > 22 {
		return none
	}
	mut v := f64(mant)
	if frac > 0 {
		v = v / f64_pow10[frac]
	}
	return if neg { -v } else { v }
}

// parse_i64_fast parses a base-10 signed integer with at most 18 digits
// (which cannot overflow i64). Longer inputs fall back to strconv.
@[direct_array_access; noalloc]
fn parse_i64_fast(s string) ?i64 {
	if s.len == 0 {
		return none
	}
	mut i := 0
	neg := s[0] == `-`
	if neg || s[0] == `+` {
		i++
	}
	if i == s.len {
		return none
	}
	mut digits := 0
	mut v := i64(0)
	for ; i < s.len; i++ {
		c := s[i]
		if c < `0` || c > `9` {
			return none
		}
		v = v * 10 + i64(c - `0`)
		digits++
		if digits > 18 {
			return none
		}
	}
	return if neg { -v } else { v }
}

// parse_f64 parses a cell as f64, preferring the fast decimal path and falling
// back to strconv for exponents and extreme magnitudes.
fn parse_f64(s string) ?f64 {
	if v := parse_f64_fast(s) {
		return v
	}
	v := strconv.atof64(s) or { return none }
	return v
}

// parse_i64 parses a cell as i64, preferring the fast digit loop and falling
// back to strconv for overflow edge cases.
fn parse_i64(s string) ?i64 {
	if v := parse_i64_fast(s) {
		return v
	}
	v := strconv.parse_int(s, 10, 64) or { return none }
	return v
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

// has_float_marker reports whether `s` contains a character that only a
// floating-point literal can carry, in a single scan instead of three.
@[direct_array_access; noalloc]
fn has_float_marker(s string) bool {
	for ch in s {
		if ch == `.` || ch == `e` || ch == `E` {
			return true
		}
	}
	return false
}

// is_null_token reports whether `cell` exactly matches a configured null
// token. Length is compared first: most cells are not null, and this skips
// tokens that cannot match without a string comparison.
fn is_null_token(cell string, tokens []string) bool {
	for tok in tokens {
		if tok.len == cell.len && cell == tok {
			return true
		}
	}
	return false
}

@[direct_array_access; noalloc]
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
