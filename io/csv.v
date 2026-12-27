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

	// Fast path: when the input has no quoted fields, no comment byte and no
	// bare carriage returns, scan byte spans directly into typed columns with
	// zero per-cell string allocations for numeric/bool columns and cached
	// string interning for string columns.
	fast, newline_count := scan_csv_fast_eligibility_and_lines(text, cfg.delimiter, cfg.comment)
	if fast {
		return from_csv_fast(text, cfg, newline_count)
	}

	null_tokens := cfg.null_tokens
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
	return frame.new_owned(result_cols)
}

enum CsvColKind {
	unseen
	col_bool
	col_i64
	col_f64
	col_string
}

struct CsvNullMatcher {
	tokens        []string
	empty_is_null bool
	len_mask      u64
	max_len       int
	first_byte    [256]bool
}

fn new_csv_null_matcher(tokens []string) CsvNullMatcher {
	mut empty_is_null := false
	mut len_mask := u64(0)
	mut max_len := 0
	mut first_byte := [256]bool{}
	for tok in tokens {
		if tok.len == 0 {
			empty_is_null = true
		} else {
			first_byte[tok[0]] = true
			if tok.len < 64 {
				len_mask |= u64(1) << u64(tok.len)
			}
			if tok.len > max_len {
				max_len = tok.len
			}
		}
	}
	return CsvNullMatcher{
		tokens:        tokens
		empty_is_null: empty_is_null
		len_mask:      len_mask
		max_len:       max_len
		first_byte:    first_byte
	}
}

@[direct_array_access; inline]
fn span_eq_str(bytes []u8, start int, tok string) bool {
	for i in 0 .. tok.len {
		if bytes[start + i] != tok[i] {
			return false
		}
	}
	return true
}

@[direct_array_access; inline]
fn (m &CsvNullMatcher) is_null_span(bytes []u8, start int, end int) bool {
	slen := end - start
	if slen == 0 {
		return m.empty_is_null
	}
	if !m.first_byte[bytes[start]] || slen > m.max_len {
		return false
	}
	if slen < 64 && ((m.len_mask >> u64(slen)) & 1) == 0 {
		return false
	}
	for tok in m.tokens {
		if tok.len == slen && span_eq_str(bytes, start, tok) {
			return true
		}
	}
	return false
}

struct CsvStrCache {
mut:
	strs   [256]string
	hashes [256]u64
	used   [256]bool
}

@[direct_array_access; inline]
fn (mut cache CsvStrCache) intern_span(bytes []u8, text string, start int, end int) string {
	slen := end - start
	if slen == 0 {
		return ''
	}
	mut h := u64(0xcbf29ce484222325)
	for i in start .. end {
		h ^= u64(bytes[i])
		h *= u64(0x100000001b3)
	}
	slot := int(h & 255)
	if cache.used[slot] && cache.hashes[slot] == h && cache.strs[slot].len == slen
		&& span_eq_str(bytes, start, cache.strs[slot]) {
		return cache.strs[slot]
	}
	s := text[start..end]
	cache.strs[slot] = s
	cache.hashes[slot] = h
	cache.used[slot] = true
	return s
}

struct CsvColBuf {
	name string
mut:
	kind          CsvColKind
	has_nulls     bool
	null_count    int
	null_bytes    []u8
	bool_data     []bool
	i64_data      []i64
	f64_data      []f64
	str_data      []string
	str_cache     CsvStrCache
	had_large_i64 bool
}

@[direct_array_access; inline]
fn (mut col CsvColBuf) mark_null(row int, col_cap int) {
	if !col.has_nulls {
		need_cap := if row + 1 > col_cap { row + 1 } else { col_cap }
		nbytes := (need_cap + 7) / 8
		col.null_bytes = []u8{len: nbytes}
		full_bytes := row >> 3
		for bi in 0 .. full_bytes {
			col.null_bytes[bi] = u8(0xff)
		}
		rem := row & 7
		if rem > 0 {
			col.null_bytes[full_bytes] = u8((1 << rem) - 1)
		}
		col.has_nulls = true
	} else {
		byte_idx := row >> 3
		if byte_idx >= col.null_bytes.len {
			mut new_len := col.null_bytes.len * 2
			if new_len <= byte_idx {
				new_len = byte_idx + 1
			}
			for col.null_bytes.len < new_len {
				col.null_bytes << u8(0)
			}
		}
	}
	col.null_count++
}

@[direct_array_access; inline]
fn (mut col CsvColBuf) mark_valid_bit(row int) {
	if !col.has_nulls {
		return
	}
	byte_idx := row >> 3
	if byte_idx >= col.null_bytes.len {
		mut new_len := col.null_bytes.len * 2
		if new_len <= byte_idx {
			new_len = byte_idx + 1
		}
		for col.null_bytes.len < new_len {
			col.null_bytes << u8(0)
		}
	}
	col.null_bytes[byte_idx] |= u8(1 << (row & 7))
}

@[direct_array_access; inline]
fn (col &CsvColBuf) is_valid_at(row int) bool {
	if !col.has_nulls {
		return true
	}
	return ((col.null_bytes[row >> 3] >> (row & 7)) & 1) == 1
}

@[direct_array_access; inline]
fn trim_span(bytes []u8, start int, end int) (int, int) {
	if start < end && bytes[start] > ` ` && bytes[end - 1] > ` ` {
		return start, end
	}
	mut s := start
	mut e := end
	for s < e {
		b := bytes[s]
		if b == ` ` || b == `\t` || b == `\n` || b == `\r` || b == `\v` || b == `\f` {
			s++
		} else {
			break
		}
	}
	for e > s {
		b := bytes[e - 1]
		if b == ` ` || b == `\t` || b == `\n` || b == `\r` || b == `\v` || b == `\f` {
			e--
		} else {
			break
		}
	}
	return s, e
}

@[direct_array_access; inline; noalloc]
fn parse_bool_span(bytes []u8, start int, end int) ?bool {
	slen := end - start
	if slen == 4 {
		b0 := bytes[start]
		b1 := bytes[start + 1]
		b2 := bytes[start + 2]
		b3 := bytes[start + 3]
		if (b0 == `t` || b0 == `T`) && (b1 == `r` || b1 == `R`) && (b2 == `u` || b2 == `U`)
			&& (b3 == `e` || b3 == `E`) {
			return true
		}
	} else if slen == 5 {
		b0 := bytes[start]
		b1 := bytes[start + 1]
		b2 := bytes[start + 2]
		b3 := bytes[start + 3]
		b4 := bytes[start + 4]
		if (b0 == `f` || b0 == `F`) && (b1 == `a` || b1 == `A`) && (b2 == `l` || b2 == `L`)
			&& (b3 == `s` || b3 == `S`) && (b4 == `e` || b4 == `E`) {
			return false
		}
	}
	return none
}

@[direct_array_access; inline]
fn parse_i64_span(bytes []u8, text string, start int, end int) ?i64 {
	if start >= end {
		return none
	}
	mut i := start
	neg := bytes[i] == `-`
	if neg || bytes[i] == `+` {
		i++
	}
	if i >= end {
		return none
	}
	mut digits := 0
	mut v := i64(0)
	for ; i < end; i++ {
		c := bytes[i]
		if c < `0` || c > `9` {
			return none
		}
		digits++
		if digits <= 18 {
			v = v * 10 + i64(c - `0`)
		}
	}
	if digits <= 18 {
		return if neg { -v } else { v }
	}
	// 19+ digits: delegate to strconv for exact i64 boundary checks.
	return strconv.parse_int(text[start..end], 10, 64) or { return none }
}

@[direct_array_access; inline]
fn parse_f64_span(bytes []u8, text string, start int, end int) ?f64 {
	if start >= end {
		return none
	}
	first := bytes[start]
	if !((first >= `0` && first <= `9`) || first == `-` || first == `+` || first == `.`) {
		if first == `n` || first == `N` || first == `i` || first == `I` {
			return strconv.atof64(text[start..end]) or { return none }
		}
		return none
	}
	mut i := start
	neg := first == `-`
	if neg || first == `+` {
		i++
	}
	mut mant := u64(0)
	mut frac := 0
	mut any := false
	mut overflow := false
	for i < end && bytes[i] >= `0` && bytes[i] <= `9` {
		mant = mant * 10 + u64(bytes[i] - `0`)
		i++
		any = true
		if mant > 9_007_199_254_740_992 {
			overflow = true
			break
		}
	}
	if !overflow && i < end && bytes[i] == `.` {
		i++
		for i < end && bytes[i] >= `0` && bytes[i] <= `9` {
			mant = mant * 10 + u64(bytes[i] - `0`)
			frac++
			i++
			any = true
			if mant > 9_007_199_254_740_992 {
				overflow = true
				break
			}
		}
	}
	if !overflow && any && i == end && frac <= 22 {
		mut v := f64(mant)
		if frac > 0 {
			v = v / f64_pow10[frac]
		}
		return if neg { -v } else { v }
	}
	if !overflow && !any && i < end {
		b := bytes[i]
		if b != `n` && b != `N` && b != `i` && b != `I` {
			return none
		}
	}
	if !overflow && any && i < end {
		b := bytes[i]
		if b != `e` && b != `E` {
			return none
		}
	}
	return strconv.atof64(text[start..end]) or { return none }
}

@[direct_array_access]
fn backfill_col_to_string(mut col CsvColBuf, target_col int, data_start int, rows_so_far int, bytes []u8, text string, delim u8, col_cap int) {
	alloc_len := if rows_so_far + 1 > col_cap { rows_so_far + 1 } else { col_cap }
	mut strs := []string{len: alloc_len}
	n := bytes.len
	mut pos := data_start
	mut r := 0
	for r < rows_so_far && pos < n {
		if bytes[pos] == `\n` {
			pos++
			continue
		}
		if bytes[pos] == `\r` && pos + 1 < n && bytes[pos + 1] == `\n` {
			pos += 2
			continue
		}
		mut c := 0
		mut line_done := false
		mut fs := pos
		mut fe := pos
		for c <= target_col {
			fs = pos
			fe = pos
			if !line_done {
				mut p := pos
				for p < n {
					b := bytes[p]
					if b == delim {
						fe = p
						pos = p + 1
						break
					}
					if b == `\n` {
						fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
						pos = p + 1
						line_done = true
						break
					}
					p++
				}
				if p == n {
					fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
					pos = n
					line_done = true
				}
			}
			c++
		}
		if !line_done {
			pos = find_byte_simd_bytes(bytes, pos, n, `\n`)
			if pos < n {
				pos++
			}
		}
		if col.is_valid_at(r) {
			strs[r] = col.str_cache.intern_span(bytes, text, fs, fe)
		}
		r++
	}
	col.bool_data = []bool{}
	col.i64_data = []i64{}
	col.f64_data = []f64{}
	col.str_data = strs
	col.kind = .col_string
}

@[direct_array_access]
fn promote_i64_to_f64(mut col CsvColBuf, target_col int, data_start int, rows_so_far int, bytes []u8, text string, delim u8, col_cap int) bool {
	alloc_len := if rows_so_far + 1 > col_cap { rows_so_far + 1 } else { col_cap }
	mut fvals := []f64{len: alloc_len}
	if !col.had_large_i64 {
		for j in 0 .. rows_so_far {
			fvals[j] = f64(col.i64_data[j])
		}
		col.i64_data = []i64{}
		col.f64_data = fvals
		col.kind = .col_f64
		return true
	}
	// Re-parse rows whose i64 magnitude exceeds 2^53 so IEEE rounding matches strconv.atof64.
	n := bytes.len
	mut pos := data_start
	mut r := 0
	for r < rows_so_far && pos < n {
		if bytes[pos] == `\n` {
			pos++
			continue
		}
		if bytes[pos] == `\r` && pos + 1 < n && bytes[pos + 1] == `\n` {
			pos += 2
			continue
		}
		mut c := 0
		mut line_done := false
		mut fs := pos
		mut fe := pos
		for c <= target_col {
			fs = pos
			fe = pos
			if !line_done {
				mut p := pos
				for p < n {
					b := bytes[p]
					if b == delim {
						fe = p
						pos = p + 1
						break
					}
					if b == `\n` {
						fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
						pos = p + 1
						line_done = true
						break
					}
					p++
				}
				if p == n {
					fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
					pos = n
					line_done = true
				}
			}
			c++
		}
		if !line_done {
			pos = find_byte_simd_bytes(bytes, pos, n, `\n`)
			if pos < n {
				pos++
			}
		}
		if col.is_valid_at(r) {
			iv := col.i64_data[r]
			if iv >= -9_007_199_254_740_992 && iv <= 9_007_199_254_740_992 {
				fvals[r] = f64(iv)
			} else {
				ts, te := trim_span(bytes, fs, fe)
				if fv := parse_f64_span(bytes, text, ts, te) {
					fvals[r] = fv
				} else {
					return false
				}
			}
		}
		r++
	}
	col.i64_data = []i64{}
	col.f64_data = fvals
	col.kind = .col_f64
	return true
}

@[direct_array_access]
fn from_csv_fast(text string, cfg CsvReadConfig, newline_count int) !frame.DataFrame {
	bytes := unsafe { text.str.vbytes(text.len) }
	n := bytes.len
	delim := cfg.delimiter
	null_matcher := new_csv_null_matcher(cfg.null_tokens)

	// Locate first non-empty line for header / column count discovery.
	mut pos := 0
	for pos < n {
		if bytes[pos] == `\n` {
			pos++
			continue
		}
		if bytes[pos] == `\r` && pos + 1 < n && bytes[pos + 1] == `\n` {
			pos += 2
			continue
		}
		break
	}
	if pos >= n {
		return error('io.from_csv: CSV input has no records')
	}

	first_line_start := pos
	first_nl := find_byte_simd_bytes(bytes, first_line_start, n, `\n`)
	first_line_end := if first_nl > first_line_start && bytes[first_nl - 1] == `\r` {
		first_nl - 1
	} else {
		first_nl
	}
	mut col_names := []string{}
	mut fpos := first_line_start
	mut hidx := 0
	for fpos <= first_line_end {
		sep := find_byte_simd_bytes(bytes, fpos, first_line_end, delim)
		if cfg.has_header {
			ts, te := trim_span(bytes, fpos, sep)
			col_names << if te > ts { text[ts..te] } else { 'column_${hidx}' }
		} else {
			col_names << 'column_${hidx}'
		}
		hidx++
		if sep == first_line_end {
			break
		}
		fpos = sep + 1
	}
	col_count := col_names.len
	if col_count == 0 {
		return error('io.from_csv: CSV header has zero columns')
	}

	data_start := if cfg.has_header {
		if first_nl < n { first_nl + 1 } else { n }
	} else {
		first_line_start
	}

	estimated_rows := newline_count + 1
	col_cap := if cfg.max_rows > 0 && estimated_rows > cfg.max_rows + 1 {
		cfg.max_rows + 1
	} else {
		estimated_rows
	}

	mut cols := []CsvColBuf{cap: col_count}
	for c in 0 .. col_count {
		mut buf := CsvColBuf{
			name: col_names[c]
			kind: if cfg.infer_types { CsvColKind.unseen } else { CsvColKind.col_string }
		}
		if !cfg.infer_types {
			buf.str_data = []string{len: col_cap}
		}
		cols << buf
	}

	max_rows := cfg.max_rows
	mut data_rows := 0
	pos = data_start
	for pos < n {
		if bytes[pos] == `\n` {
			pos++
			continue
		}
		if bytes[pos] == `\r` && pos + 1 < n && bytes[pos + 1] == `\n` {
			pos += 2
			continue
		}
		if max_rows > 0 && data_rows >= max_rows {
			return error('io.from_csv: row count exceeds max_rows (${max_rows})')
		}
		row := data_rows
		mut col_idx := 0
		mut line_done := false
		for col_idx < col_count {
			mut fs := pos
			mut fe := pos
			if !line_done {
				mut p := pos
				for p < n {
					b := bytes[p]
					if b == delim {
						fe = p
						pos = p + 1
						break
					}
					if b == `\n` {
						fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
						pos = p + 1
						line_done = true
						break
					}
					p++
				}
				if p == n {
					fe = if p > fs && bytes[p - 1] == `\r` { p - 1 } else { p }
					pos = n
					line_done = true
				}
			}

			mut col := unsafe { &cols[col_idx] }
			if null_matcher.is_null_span(bytes, fs, fe) {
				col.mark_null(row, col_cap)
				col_idx++
				continue
			}
			col.mark_valid_bit(row)

			match col.kind {
				.col_i64 {
					ts, te := trim_span(bytes, fs, fe)
					if iv := parse_i64_span(bytes, text, ts, te) {
						col.i64_data[row] = iv
						if iv < -9_007_199_254_740_992 || iv > 9_007_199_254_740_992 {
							col.had_large_i64 = true
						}
					} else if fv := parse_f64_span(bytes, text, ts, te) {
						if promote_i64_to_f64(mut col, col_idx, data_start, row, bytes,
							text, delim, col_cap)
						{
							col.f64_data[row] = fv
						} else {
							backfill_col_to_string(mut col, col_idx, data_start, row,
								bytes, text, delim, col_cap)
							col.str_data[row] = col.str_cache.intern_span(bytes, text,
								fs, fe)
						}
					} else {
						backfill_col_to_string(mut col, col_idx, data_start, row, bytes,
							text, delim, col_cap)
						col.str_data[row] = col.str_cache.intern_span(bytes, text, fs,
							fe)
					}
				}
				.col_f64 {
					ts, te := trim_span(bytes, fs, fe)
					if fv := parse_f64_span(bytes, text, ts, te) {
						col.f64_data[row] = fv
					} else {
						backfill_col_to_string(mut col, col_idx, data_start, row, bytes,
							text, delim, col_cap)
						col.str_data[row] = col.str_cache.intern_span(bytes, text, fs,
							fe)
					}
				}
				.col_bool {
					ts, te := trim_span(bytes, fs, fe)
					if bv := parse_bool_span(bytes, ts, te) {
						col.bool_data[row] = bv
					} else {
						backfill_col_to_string(mut col, col_idx, data_start, row, bytes,
							text, delim, col_cap)
						col.str_data[row] = col.str_cache.intern_span(bytes, text, fs,
							fe)
					}
				}
				.col_string {
					col.str_data[row] = col.str_cache.intern_span(bytes, text, fs, fe)
				}
				.unseen {
					ts, te := trim_span(bytes, fs, fe)
					if bv := parse_bool_span(bytes, ts, te) {
						col.bool_data = []bool{len: col_cap}
						col.bool_data[row] = bv
						col.kind = .col_bool
					} else if iv := parse_i64_span(bytes, text, ts, te) {
						col.i64_data = []i64{len: col_cap}
						col.i64_data[row] = iv
						if iv < -9_007_199_254_740_992 || iv > 9_007_199_254_740_992 {
							col.had_large_i64 = true
						}
						col.kind = .col_i64
					} else if fv := parse_f64_span(bytes, text, ts, te) {
						col.f64_data = []f64{len: col_cap}
						col.f64_data[row] = fv
						col.kind = .col_f64
					} else {
						col.str_data = []string{len: col_cap}
						col.str_data[row] = col.str_cache.intern_span(bytes, text, fs,
							fe)
						col.kind = .col_string
					}
				}
			}
			col_idx++
		}
		if !line_done {
			pos = find_byte_simd_bytes(bytes, pos, n, `\n`)
			if pos < n {
				pos++
			}
		}
		data_rows++
	}

	mut result_cols := []series.Series{cap: col_count}
	for c in 0 .. col_count {
		col := cols[c]
		validity := if col.has_nulls {
			series.ValidityBitmap.from_packed_owned(col.null_bytes, data_rows, col.null_count)!
		} else {
			series.ValidityBitmap.all_valid(data_rows)!
		}
		match col.kind {
			.col_bool {
				result_cols << series.new_from_parts_owned(col.name, .bool, validity,
					[]f64{}, []i64{}, []string{}, col.bool_data[..data_rows])!
			}
			.col_i64 {
				result_cols << series.new_from_parts_owned(col.name, .i64, validity, []f64{},
					col.i64_data[..data_rows], []string{}, []bool{})!
			}
			.col_f64 {
				result_cols << series.new_from_parts_owned(col.name, .f64, validity, col.f64_data[..data_rows],
					[]i64{}, []string{}, []bool{})!
			}
			.col_string {
				result_cols << series.new_from_parts_owned(col.name, .string, validity,
					[]f64{}, []i64{}, col.str_data[..data_rows], []bool{})!
			}
			.unseen {
				result_cols << series.new_from_parts_owned(col.name, .string, validity,
					[]f64{}, []i64{}, []string{len: data_rows}, []bool{})!
			}
		}
	}
	return frame.new_owned(result_cols)
}

// find_byte_simd_bytes scans `bytes[start..limit]` for `target` 16 bytes at a
// time using `simd.load_u8x16_at` + `Mask8x16.bitmask()`.
@[direct_array_access; inline]
fn find_byte_simd_bytes(bytes []u8, start int, limit int, target u8) int {
	v_target := simd.splat_u8x16(target)
	mut i := start
	for ; i + 16 <= limit; i += 16 {
		chunk := simd.load_u8x16_at(bytes, i)
		bm := chunk.eq(v_target).bitmask()
		if bm != 0 {
			return i + bits.trailing_zeros_16(bm)
		}
	}
	for ; i < limit; i++ {
		if bytes[i] == target {
			return i
		}
	}
	return limit
}

// find_byte_simd scans `text[start..limit]` for `target` 16 bytes at a time
// using `simd.U8x16` + `Mask8x16.bitmask()`, returning the first matching index
// or `limit` if absent.
@[direct_array_access]
fn find_byte_simd(text string, start int, limit int, target u8) int {
	bytes := unsafe { text.str.vbytes(text.len) }
	return find_byte_simd_bytes(bytes, start, limit, target)
}

// scan_csv_fast_eligibility_and_lines validates fast-path eligibility and counts
// `\n` bytes in a single SIMD pass over `text`.
@[direct_array_access]
fn scan_csv_fast_eligibility_and_lines(text string, delimiter u8, comment u8) (bool, int) {
	if delimiter == 0 || delimiter == `"` || delimiter == `\r` || delimiter == `\n`
		|| delimiter == comment {
		return false, 0
	}
	bytes := unsafe { text.str.vbytes(text.len) }
	v_quote64 := simd.splat_u8x64(`"`)
	v_comment64 := simd.splat_u8x64(comment)
	v_cr64 := simd.splat_u8x64(`\r`)
	v_nl64 := simd.splat_u8x64(`\n`)
	mut nl_count := 0
	mut i := 0
	for ; i + 64 <= bytes.len; i += 64 {
		chunk := simd.load_u8x64_at(bytes, i)
		if chunk.eq(v_quote64).or(chunk.eq(v_comment64)).bitmask() != 0 {
			return false, 0
		}
		nl_mask := chunk.eq(v_nl64).bitmask()
		nl_count += bits.ones_count_64(nl_mask)
		mut cr_mask := chunk.eq(v_cr64).bitmask()
		for cr_mask != 0 {
			tz := bits.trailing_zeros_64(cr_mask)
			pos := i + tz
			if pos + 1 >= bytes.len || bytes[pos + 1] != `\n` {
				return false, 0
			}
			cr_mask &= cr_mask - 1
		}
	}
	v_quote := simd.splat_u8x16(`"`)
	v_comment := simd.splat_u8x16(comment)
	v_cr := simd.splat_u8x16(`\r`)
	v_nl := simd.splat_u8x16(`\n`)
	for ; i + 16 <= bytes.len; i += 16 {
		chunk := simd.load_u8x16_at(bytes, i)
		if chunk.eq(v_quote).or(chunk.eq(v_comment)).any() {
			return false, 0
		}
		nl_mask := chunk.eq(v_nl).bitmask()
		nl_count += bits.ones_count_16(nl_mask)
		mut cr_mask := chunk.eq(v_cr).bitmask()
		for cr_mask != 0 {
			tz := bits.trailing_zeros_16(cr_mask)
			pos := i + tz
			if pos + 1 >= bytes.len || bytes[pos + 1] != `\n` {
				return false, 0
			}
			cr_mask &= cr_mask - 1
		}
	}
	for ; i < bytes.len; i++ {
		b := bytes[i]
		if b == `"` || b == comment {
			return false, 0
		}
		if b == `\n` {
			nl_count++
		} else if b == `\r` && (i + 1 >= bytes.len || bytes[i + 1] != `\n`) {
			return false, 0
		}
	}
	return true, nl_count
}

// can_scan_csv_fast reports whether `text` can be tokenized by the plain line
// scanner while still matching `vlib/encoding/csv`'s record semantics exactly:
// a valid delimiter that is not the comment byte, no quoted fields, no comment
// byte, and no carriage return outside a CRLF pair.
@[direct_array_access]
fn can_scan_csv_fast(text string, delimiter u8, comment u8) bool {
	ok, _ := scan_csv_fast_eligibility_and_lines(text, delimiter, comment)
	return ok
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
