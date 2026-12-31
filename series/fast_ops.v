module series

import math

// clip clamps every valid numeric value of `s` to `[lower, upper]` and returns
// a new `f64` Series preserving nulls.
@[direct_array_access]
pub fn (s Series) clip(lower f64, upper f64) !Series {
	if lower > upper || math.is_nan(lower) || math.is_nan(upper) {
		return error('series `${s.name}`: clip requires finite ordered bounds, got [${lower}, ${upper}]')
	}
	if s.dtype == .string || s.dtype == .bool {
		return error('series `${s.name}`: clip requires numeric dtype, got ${s.dtype}')
	}
	n := s.len
	mut out := []f64{len: n}
	if s.dtype == .f64 && !s.has_nulls() {
		src := s.f64_data
		for i in 0 .. n {
			v := src[i]
			out[i] = if v < lower {
				lower
			} else if v > upper {
				upper
			} else {
				v
			}
		}
		return new_from_parts_owned(s.name, .f64, ValidityBitmap.all_valid(n)!, out, []i64{},
			[]string{}, []bool{})
	}
	for i in 0 .. n {
		if s.validity.is_null(i) {
			continue
		}
		v := if s.dtype == .f64 { s.f64_data[i] } else { f64(s.i64_data[i]) }
		out[i] = if v < lower {
			lower
		} else if v > upper {
			upper
		} else {
			v
		}
	}
	return new_from_parts_owned(s.name, .f64, s.validity.clone(), out, []i64{}, []string{},
		[]bool{})
}

// cum_sum computes the running prefix sum over a numeric Series, preserving
// nulls in the output mask without resetting the accumulator.
@[direct_array_access]
pub fn (s Series) cum_sum() !Series {
	if s.dtype == .string || s.dtype == .bool {
		return error('series `${s.name}`: cum_sum requires numeric dtype, got ${s.dtype}')
	}
	n := s.len
	mut out := []f64{len: n}
	mut acc := 0.0
	if s.dtype == .f64 && !s.has_nulls() {
		src := s.f64_data
		for i in 0 .. n {
			acc += src[i]
			out[i] = acc
		}
		return new_from_parts_owned(s.name, .f64, ValidityBitmap.all_valid(n)!, out, []i64{},
			[]string{}, []bool{})
	}
	for i in 0 .. n {
		if s.validity.is_null(i) {
			continue
		}
		acc += if s.dtype == .f64 { s.f64_data[i] } else { f64(s.i64_data[i]) }
		out[i] = acc
	}
	return new_from_parts_owned(s.name, .f64, s.validity.clone(), out, []i64{}, []string{},
		[]bool{})
}

// rolling_mean computes an O(n) trailing sliding-window mean of size `window`.
// The first `window - 1` rows (and any window with zero valid elements) are null.
@[direct_array_access]
pub fn (s Series) rolling_mean(window int) !Series {
	if window <= 0 {
		return error('series `${s.name}`: rolling_mean window must be positive, got ${window}')
	}
	if s.dtype == .string || s.dtype == .bool {
		return error('series `${s.name}`: rolling_mean requires numeric dtype, got ${s.dtype}')
	}
	n := s.len
	mut out := []f64{len: n}
	mut valid := []bool{len: n}
	if n == 0 || window > n {
		return new_f64_nullable(s.name, out, valid)
	}
	if s.dtype == .f64 && !s.has_nulls() {
		src := s.f64_data
		mut win_sum := 0.0
		inv_w := 1.0 / f64(window)
		for i in 0 .. window - 1 {
			win_sum += src[i]
		}
		for i := window - 1; i < n; i++ {
			win_sum += src[i]
			out[i] = win_sum * inv_w
			valid[i] = true
			win_sum -= src[i - window + 1]
		}
		return new_f64_nullable(s.name, out, valid)
	}
	mut win_sum := 0.0
	mut win_count := 0
	for i in 0 .. n {
		if !s.validity.is_null(i) {
			win_sum += if s.dtype == .f64 { s.f64_data[i] } else { f64(s.i64_data[i]) }
			win_count++
		}
		if i >= window {
			old := i - window
			if !s.validity.is_null(old) {
				win_sum -= if s.dtype == .f64 { s.f64_data[old] } else { f64(s.i64_data[old]) }
				win_count--
			}
		}
		if i >= window - 1 && win_count > 0 {
			out[i] = win_sum / f64(win_count)
			valid[i] = true
		}
	}
	return new_f64_nullable(s.name, out, valid)
}
