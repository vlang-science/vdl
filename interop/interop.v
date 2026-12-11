module interop

import strconv
import vsl.la
import x.dataframe as xdf
import vdl.frame
import vdl.series

// VlibConvertConfig configures conversion from `vlib/x/dataframe` to `vdl.frame.DataFrame`.
@[params]
pub struct VlibConvertConfig {
pub:
	infer_types bool     = true
	null_tokens []string = ['', 'null', 'NULL', 'NA']
}

// from_vlib_dataframe converts a string-celled `vlib/x/dataframe.DataFrame` into
// a typed columnar `vdl.frame.DataFrame` with optional type inference and null masks.
pub fn from_vlib_dataframe(src xdf.DataFrame, cfg VlibConvertConfig) !frame.DataFrame {
	if src.columns.len == 0 {
		return error('interop.from_vlib_dataframe: source DataFrame has zero columns')
	}
	mut null_set := map[string]bool{}
	for tok in cfg.null_tokens {
		null_set[tok] = true
	}
	nrows := src.height()
	mut cols := []series.Series{cap: src.columns.len}
	for name in src.columns {
		xs := src.column(name)!
		mut valid := []bool{len: nrows}
		mut raw := []string{len: nrows}
		for r in 0 .. nrows {
			cell := xs.values[r]
			if cell in null_set {
				valid[r] = false
			} else {
				valid[r] = true
				raw[r] = cell
			}
		}
		cols << convert_string_col(name, raw, valid, cfg.infer_types)!
	}
	return frame.new(cols)
}

// to_vlib_dataframe converts a `vdl.frame.DataFrame` into a `vlib/x/dataframe.DataFrame`.
pub fn to_vlib_dataframe(df frame.DataFrame, null_repr string) !xdf.DataFrame {
	mut xcols := []xdf.Series{cap: df.width()}
	nrows := df.height()
	for col in df.columns {
		mut vals := []string{cap: nrows}
		for r in 0 .. nrows {
			vals << col.get_as_string(r, null_repr)!
		}
		xcols << xdf.Series{
			name:   col.name
			values: vals
		}
	}
	return xdf.from_series(xcols)
}

// to_vsl_matrix exports numeric `cols` from `df` as a row-major `vsl.la.Matrix[f64]`.
// Returns an error if any selected column is non-numeric or contains nulls.
pub fn to_vsl_matrix(df frame.DataFrame, cols []string) !&la.Matrix[f64] {
	if cols.len == 0 {
		return error('interop.to_vsl_matrix: at least one column is required')
	}
	nrows := df.height()
	mut col_slices := [][]f64{cap: cols.len}
	for name in cols {
		s := df.column(name)!
		col_slices << s.to_f64_slice()!
	}
	mut m := la.Matrix.new[f64](nrows, cols.len)
	for r in 0 .. nrows {
		for c in 0 .. cols.len {
			m.set(r, c, col_slices[c][r])
		}
	}
	return m
}

// from_vsl_matrix imports a `vsl.la.Matrix[f64]` into a `vdl.frame.DataFrame`.
// If `col_names` is empty, default names `col_0 .. col_{n-1}` are generated.
pub fn from_vsl_matrix(m &la.Matrix[f64], col_names []string) !frame.DataFrame {
	if m.m <= 0 || m.n <= 0 {
		return error('interop.from_vsl_matrix: matrix dimensions (${m.m}x${m.n}) must be positive')
	}
	names := if col_names.len == 0 {
		mut gen := []string{cap: m.n}
		for c in 0 .. m.n {
			gen << 'col_${c}'
		}
		gen
	} else {
		if col_names.len != m.n {
			return error('interop.from_vsl_matrix: col_names.len (${col_names.len}) != matrix cols (${m.n})')
		}
		col_names.clone()
	}
	mut series_list := []series.Series{cap: m.n}
	for c in 0 .. m.n {
		series_list << series.new_f64(names[c], m.get_col(c))
	}
	return frame.new(series_list)
}

// series_to_f64 extracts a dense `[]f64` slice from a non-null numeric Series.
pub fn series_to_f64(s series.Series) ![]f64 {
	return s.to_f64_slice()
}

// f64_to_series wraps a `[]f64` slice into a named `series.Series`.
pub fn f64_to_series(name string, vals []f64) series.Series {
	return series.new_f64(name, vals)
}

fn convert_string_col(name string, raw []string, valid []bool, infer bool) !series.Series {
	if !infer {
		return series.new_string_nullable(name, raw, valid)
	}
	mut saw_valid := false
	mut can_bool := true
	mut can_i64 := true
	mut can_f64 := true
	for i, cell in raw {
		if !valid[i] {
			continue
		}
		saw_valid = true
		t := cell.trim_space()
		lower := t.to_lower()
		if can_bool && lower != 'true' && lower != 'false' {
			can_bool = false
		}
		if can_i64 {
			if _ := strconv.parse_int(t, 10, 64) {
			} else {
				can_i64 = false
			}
		}
		if can_f64 {
			if _ := strconv.atof64(t) {
			} else {
				can_f64 = false
			}
		}
		if !can_bool && !can_i64 && !can_f64 {
			return series.new_string_nullable(name, raw, valid)
		}
	}
	if !saw_valid {
		return series.new_string_nullable(name, raw, valid)
	}
	if can_bool {
		mut vals := []bool{len: raw.len}
		for i in 0 .. raw.len {
			if valid[i] {
				vals[i] = raw[i].trim_space().to_lower() == 'true'
			}
		}
		return series.new_bool_nullable(name, vals, valid)
	}
	if can_i64 {
		mut vals := []i64{len: raw.len}
		for i in 0 .. raw.len {
			if valid[i] {
				vals[i] = strconv.parse_int(raw[i].trim_space(), 10, 64) or { 0 }
			}
		}
		return series.new_i64_nullable(name, vals, valid)
	}
	if can_f64 {
		mut vals := []f64{len: raw.len}
		for i in 0 .. raw.len {
			if valid[i] {
				vals[i] = strconv.atof64(raw[i].trim_space()) or { 0.0 }
			}
		}
		return series.new_f64_nullable(name, vals, valid)
	}
	return series.new_string_nullable(name, raw, valid)
}
