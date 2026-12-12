module series

import math
import strconv
import vsl.la
import vsl.stats

// DType identifies the physical columnar storage type of a Series.
pub enum DType {
	f64
	i64
	string
	bool
}

// str returns the canonical lowercase name of the DType.
pub fn (d DType) str() string {
	return match d {
		.f64 { 'f64' }
		.i64 { 'i64' }
		.string { 'string' }
		.bool { 'bool' }
	}
}

// dtype_from_string parses a canonical DType name (`f64`, `i64`, `string`, `bool`).
pub fn dtype_from_string(s string) !DType {
	return match s.trim_space().to_lower() {
		'f64', 'float64', 'double' { DType.f64 }
		'i64', 'int64', 'int' { DType.i64 }
		'string', 'utf8', 'str' { DType.string }
		'bool', 'boolean' { DType.bool }
		else { error('series.dtype_from_string: unsupported dtype `${s}`') }
	}
}

// Series is a named, typed columnar array with an Arrow/Parquet-compatible
// LSB-first ValidityBitmap for null values.
pub struct Series {
pub:
	name  string
	dtype DType
	len   int
pub mut:
	validity  ValidityBitmap
	f64_data  []f64
	i64_data  []i64
	str_data  []string
	bool_data []bool
}

// new_f64 creates a non-null `f64` Series from `values`.
pub fn new_f64(name string, values []f64) Series {
	return Series{
		name:     name
		dtype:    .f64
		len:      values.len
		validity: ValidityBitmap.all_valid(values.len) or { ValidityBitmap{} }
		f64_data: values.clone()
	}
}

// new_i64 creates a non-null `i64` Series from `values`.
pub fn new_i64(name string, values []i64) Series {
	return Series{
		name:     name
		dtype:    .i64
		len:      values.len
		validity: ValidityBitmap.all_valid(values.len) or { ValidityBitmap{} }
		i64_data: values.clone()
	}
}

// new_string creates a non-null `string` Series from `values`.
pub fn new_string(name string, values []string) Series {
	return Series{
		name:     name
		dtype:    .string
		len:      values.len
		validity: ValidityBitmap.all_valid(values.len) or { ValidityBitmap{} }
		str_data: values.clone()
	}
}

// new_bool creates a non-null `bool` Series from `values`.
pub fn new_bool(name string, values []bool) Series {
	return Series{
		name:      name
		dtype:     .bool
		len:       values.len
		validity:  ValidityBitmap.all_valid(values.len) or { ValidityBitmap{} }
		bool_data: values.clone()
	}
}

// new_f64_nullable creates a nullable `f64` Series using a boolean validity mask.
pub fn new_f64_nullable(name string, values []f64, valid []bool) !Series {
	if values.len != valid.len {
		return error('series.new_f64_nullable: values.len (${values.len}) != valid.len (${valid.len})')
	}
	return Series{
		name:     name
		dtype:    .f64
		len:      values.len
		validity: ValidityBitmap.from_bools(valid)
		f64_data: values.clone()
	}
}

// new_i64_nullable creates a nullable `i64` Series using a boolean validity mask.
pub fn new_i64_nullable(name string, values []i64, valid []bool) !Series {
	if values.len != valid.len {
		return error('series.new_i64_nullable: values.len (${values.len}) != valid.len (${valid.len})')
	}
	return Series{
		name:     name
		dtype:    .i64
		len:      values.len
		validity: ValidityBitmap.from_bools(valid)
		i64_data: values.clone()
	}
}

// new_string_nullable creates a nullable `string` Series using a boolean validity mask.
pub fn new_string_nullable(name string, values []string, valid []bool) !Series {
	if values.len != valid.len {
		return error('series.new_string_nullable: values.len (${values.len}) != valid.len (${valid.len})')
	}
	return Series{
		name:     name
		dtype:    .string
		len:      values.len
		validity: ValidityBitmap.from_bools(valid)
		str_data: values.clone()
	}
}

// new_bool_nullable creates a nullable `bool` Series using a boolean validity mask.
pub fn new_bool_nullable(name string, values []bool, valid []bool) !Series {
	if values.len != valid.len {
		return error('series.new_bool_nullable: values.len (${values.len}) != valid.len (${valid.len})')
	}
	return Series{
		name:      name
		dtype:     .bool
		len:       values.len
		validity:  ValidityBitmap.from_bools(valid)
		bool_data: values.clone()
	}
}

// new_from_parts constructs a Series from typed storage and a prebuilt ValidityBitmap.
pub fn new_from_parts(name string, dtype DType, validity ValidityBitmap, f64_data []f64, i64_data []i64, str_data []string, bool_data []bool) !Series {
	n := validity.len
	match dtype {
		.f64 {
			if f64_data.len != n {
				return error('series.new_from_parts: f64_data.len (${f64_data.len}) != validity.len (${n})')
			}
		}
		.i64 {
			if i64_data.len != n {
				return error('series.new_from_parts: i64_data.len (${i64_data.len}) != validity.len (${n})')
			}
		}
		.string {
			if str_data.len != n {
				return error('series.new_from_parts: str_data.len (${str_data.len}) != validity.len (${n})')
			}
		}
		.bool {
			if bool_data.len != n {
				return error('series.new_from_parts: bool_data.len (${bool_data.len}) != validity.len (${n})')
			}
		}
	}
	return Series{
		name:      name
		dtype:     dtype
		len:       n
		validity:  validity.clone()
		f64_data:  f64_data.clone()
		i64_data:  i64_data.clone()
		str_data:  str_data.clone()
		bool_data: bool_data.clone()
	}
}

// len returns the total row count (including nulls).
@[inline]
pub fn (s Series) len() int {
	return s.len
}

// null_count returns the number of null entries in the Series.
@[inline]
pub fn (s Series) null_count() int {
	return s.validity.null_count()
}

// has_nulls returns true if the Series contains at least one null value.
@[inline]
pub fn (s Series) has_nulls() bool {
	return s.validity.has_nulls()
}

// is_null returns true if row `idx` is null.
@[inline]
pub fn (s Series) is_null(idx int) bool {
	return s.validity.is_null(idx)
}

// is_valid returns true if row `idx` is non-null.
@[inline]
pub fn (s Series) is_valid(idx int) bool {
	return s.validity.is_valid(idx)
}

// with_name returns a shallow-metadata copy of the Series with a new name.
pub fn (s Series) with_name(name string) Series {
	return Series{
		name:      name
		dtype:     s.dtype
		len:       s.len
		validity:  s.validity.clone()
		f64_data:  s.f64_data.clone()
		i64_data:  s.i64_data.clone()
		str_data:  s.str_data.clone()
		bool_data: s.bool_data.clone()
	}
}

// clone returns an independent deep copy of the Series.
pub fn (s Series) clone() Series {
	return s.with_name(s.name)
}

fn (s Series) check_access(idx int, expected DType) ! {
	if idx < 0 || idx >= s.len {
		return error('series `${s.name}`: index ${idx} out of range [0, ${s.len})')
	}
	if s.dtype != expected {
		return error('series `${s.name}`: expected dtype ${expected}, got ${s.dtype}')
	}
	if s.validity.is_null(idx) {
		return error('series `${s.name}`: value at index ${idx} is null')
	}
}

// get_f64 returns the `f64` value at `idx`, or an error on type mismatch, OOB, or null.
pub fn (s Series) get_f64(idx int) !f64 {
	s.check_access(idx, .f64)!
	return s.f64_data[idx]
}

// get_i64 returns the `i64` value at `idx`, or an error on type mismatch, OOB, or null.
pub fn (s Series) get_i64(idx int) !i64 {
	s.check_access(idx, .i64)!
	return s.i64_data[idx]
}

// get_string returns the `string` value at `idx`, or an error on type mismatch, OOB, or null.
pub fn (s Series) get_string(idx int) !string {
	s.check_access(idx, .string)!
	return s.str_data[idx]
}

// get_bool returns the `bool` value at `idx`, or an error on type mismatch, OOB, or null.
pub fn (s Series) get_bool(idx int) !bool {
	s.check_access(idx, .bool)!
	return s.bool_data[idx]
}

// get_numeric_f64 returns row `idx` coerced to `f64` for `f64`, `i64`, or `bool` columns.
pub fn (s Series) get_numeric_f64(idx int) !f64 {
	if idx < 0 || idx >= s.len {
		return error('series `${s.name}`: index ${idx} out of range [0, ${s.len})')
	}
	if s.validity.is_null(idx) {
		return error('series `${s.name}`: value at index ${idx} is null')
	}
	return match s.dtype {
		.f64 { s.f64_data[idx] }
		.i64 { f64(s.i64_data[idx]) }
		.bool {
			if s.bool_data[idx] { 1.0 } else { 0.0 }
		}
		.string { error('series `${s.name}`: cannot read string column as numeric f64') }
	}
}

// get_as_string formats row `idx` as a string (returning `null_repr` when null).
pub fn (s Series) get_as_string(idx int, null_repr string) !string {
	if idx < 0 || idx >= s.len {
		return error('series `${s.name}`: index ${idx} out of range [0, ${s.len})')
	}
	if s.validity.is_null(idx) {
		return null_repr
	}
	return match s.dtype {
		.f64 { '${s.f64_data[idx]}' }
		.i64 { '${s.i64_data[idx]}' }
		.string { s.str_data[idx] }
		.bool {
			if s.bool_data[idx] { 'true' } else { 'false' }
		}
	}
}

// to_f64_slice returns all non-null values as `[]f64`, or errors if nulls exist
// or the column is non-numeric (`string`).
pub fn (s Series) to_f64_slice() ![]f64 {
	if s.has_nulls() {
		return error('series `${s.name}`: cannot convert nullable column (${s.null_count()} nulls) to dense []f64; fill_null first')
	}
	return match s.dtype {
		.f64 {
			s.f64_data.clone()
		}
		.i64 {
			mut out := []f64{cap: s.len}
			for v in s.i64_data {
				out << f64(v)
			}
			out
		}
		.bool {
			mut out := []f64{cap: s.len}
			for v in s.bool_data {
				out << if v { 1.0 } else { 0.0 }
			}
			out
		}
		.string {
			return error('series `${s.name}`: string column cannot be converted directly to []f64')
		}
	}
}

// non_null_f64s extracts all valid (non-null) values as `[]f64` for numeric reductions.
pub fn (s Series) non_null_f64s() ![]f64 {
	if s.dtype == .string {
		return error('series `${s.name}`: string column is not numeric')
	}
	if !s.has_nulls() && s.dtype == .f64 {
		return s.f64_data.clone()
	}
	mut out := []f64{cap: s.len - s.null_count()}
	match s.dtype {
		.f64 {
			for i in 0 .. s.len {
				if s.validity.is_valid(i) {
					out << s.f64_data[i]
				}
			}
		}
		.i64 {
			for i in 0 .. s.len {
				if s.validity.is_valid(i) {
					out << f64(s.i64_data[i])
				}
			}
		}
		.bool {
			for i in 0 .. s.len {
				if s.validity.is_valid(i) {
					out << if s.bool_data[i] { 1.0 } else { 0.0 }
				}
			}
		}
		.string {}
	}
	return out
}

// slice returns a sub-Series covering `[start .. start + count)`.
pub fn (s Series) slice(start int, count int) !Series {
	if start < 0 || count < 0 || start + count > s.len {
		return error('series `${s.name}`: slice [${start}, ${start + count}) out of range for len=${s.len}')
	}
	val := s.validity.slice(start, count)!
	end := start + count
	return match s.dtype {
		.f64 {
			Series{
				name:     s.name
				dtype:    .f64
				len:      count
				validity: val
				f64_data: s.f64_data[start..end].clone()
			}
		}
		.i64 {
			Series{
				name:     s.name
				dtype:    .i64
				len:      count
				validity: val
				i64_data: s.i64_data[start..end].clone()
			}
		}
		.string {
			Series{
				name:     s.name
				dtype:    .string
				len:      count
				validity: val
				str_data: s.str_data[start..end].clone()
			}
		}
		.bool {
			Series{
				name:      s.name
				dtype:     .bool
				len:       count
				validity:  val
				bool_data: s.bool_data[start..end].clone()
			}
		}
	}
}

// take gathers elements at `indices`. Negative indices (`< 0`) yield null entries
// (used for left joins).
pub fn (s Series) take(indices []int) !Series {
	val := s.validity.take(indices)!
	n := indices.len
	match s.dtype {
		.f64 {
			mut data := []f64{len: n}
			for out_i, idx in indices {
				if idx >= 0 {
					data[out_i] = s.f64_data[idx]
				}
			}
			return Series{
				name:     s.name
				dtype:    .f64
				len:      n
				validity: val
				f64_data: data
			}
		}
		.i64 {
			mut data := []i64{len: n}
			for out_i, idx in indices {
				if idx >= 0 {
					data[out_i] = s.i64_data[idx]
				}
			}
			return Series{
				name:     s.name
				dtype:    .i64
				len:      n
				validity: val
				i64_data: data
			}
		}
		.string {
			mut data := []string{len: n}
			for out_i, idx in indices {
				if idx >= 0 {
					data[out_i] = s.str_data[idx]
				}
			}
			return Series{
				name:     s.name
				dtype:    .string
				len:      n
				validity: val
				str_data: data
			}
		}
		.bool {
			mut data := []bool{len: n}
			for out_i, idx in indices {
				if idx >= 0 {
					data[out_i] = s.bool_data[idx]
				}
			}
			return Series{
				name:      s.name
				dtype:     .bool
				len:       n
				validity:  val
				bool_data: data
			}
		}
	}
}

// filter_mask retains only rows where `mask[i]` is true.
pub fn (s Series) filter_mask(mask []bool) !Series {
	if mask.len != s.len {
		return error('series `${s.name}`: filter mask length ${mask.len} != series length ${s.len}')
	}
	mut indices := []int{cap: s.len}
	for i, keep in mask {
		if keep {
			indices << i
		}
	}
	return s.take(indices)
}

// cast converts the Series into `target` DType while preserving null positions.
pub fn (s Series) cast(target DType) !Series {
	if s.dtype == target {
		return s.clone()
	}
	val := s.validity.clone()
	match target {
		.f64 {
			mut out := []f64{len: s.len}
			for i in 0 .. s.len {
				if s.validity.is_null(i) {
					continue
				}
				out[i] = match s.dtype {
					.f64 {
						s.f64_data[i]
					}
					.i64 {
						f64(s.i64_data[i])
					}
					.bool {
						if s.bool_data[i] { 1.0 } else { 0.0 }
					}
					.string {
						strconv.atof64(s.str_data[i].trim_space()) or {
							return error('series `${s.name}`: cannot cast `${s.str_data[i]}` at row ${i} to f64')
						}
					}
				}
			}
			return Series{
				name:     s.name
				dtype:    .f64
				len:      s.len
				validity: val
				f64_data: out
			}
		}
		.i64 {
			mut out := []i64{len: s.len}
			for i in 0 .. s.len {
				if s.validity.is_null(i) {
					continue
				}
				out[i] = match s.dtype {
					.f64 {
						i64(s.f64_data[i])
					}
					.i64 {
						s.i64_data[i]
					}
					.bool {
						if s.bool_data[i] { i64(1) } else { i64(0) }
					}
					.string {
						strconv.parse_int(s.str_data[i].trim_space(), 10, 64) or {
							return error('series `${s.name}`: cannot cast `${s.str_data[i]}` at row ${i} to i64')
						}
					}
				}
			}
			return Series{
				name:     s.name
				dtype:    .i64
				len:      s.len
				validity: val
				i64_data: out
			}
		}
		.string {
			mut out := []string{len: s.len}
			for i in 0 .. s.len {
				if s.validity.is_null(i) {
					continue
				}
				out[i] = s.get_as_string(i, '')!
			}
			return Series{
				name:     s.name
				dtype:    .string
				len:      s.len
				validity: val
				str_data: out
			}
		}
		.bool {
			mut out := []bool{len: s.len}
			for i in 0 .. s.len {
				if s.validity.is_null(i) {
					continue
				}
				out[i] = match s.dtype {
					.bool {
						s.bool_data[i]
					}
					.i64 {
						s.i64_data[i] != 0
					}
					.f64 {
						s.f64_data[i] != 0.0
					}
					.string {
						lower := s.str_data[i].trim_space().to_lower()
						if lower in ['true', '1', 'yes'] {
							true
						} else if lower in ['false', '0', 'no'] {
							false
						} else {
							return error('series `${s.name}`: cannot cast `${s.str_data[i]}` at row ${i} to bool')
						}
					}
				}
			}
			return Series{
				name:      s.name
				dtype:     .bool
				len:       s.len
				validity:  val
				bool_data: out
			}
		}
	}
}

// fill_null_f64 replaces null entries in an `f64` Series with `fill`.
pub fn (s Series) fill_null_f64(fill f64) !Series {
	if s.dtype != .f64 {
		return error('series `${s.name}`: fill_null_f64 requires f64 dtype, got ${s.dtype}')
	}
	mut data := s.f64_data.clone()
	if s.has_nulls() {
		for i in 0 .. s.len {
			if s.validity.is_null(i) {
				data[i] = fill
			}
		}
	}
	return new_f64(s.name, data)
}

// fill_null_i64 replaces null entries in an `i64` Series with `fill`.
pub fn (s Series) fill_null_i64(fill i64) !Series {
	if s.dtype != .i64 {
		return error('series `${s.name}`: fill_null_i64 requires i64 dtype, got ${s.dtype}')
	}
	mut data := s.i64_data.clone()
	if s.has_nulls() {
		for i in 0 .. s.len {
			if s.validity.is_null(i) {
				data[i] = fill
			}
		}
	}
	return new_i64(s.name, data)
}

// fill_null_string replaces null entries in a `string` Series with `fill`.
pub fn (s Series) fill_null_string(fill string) !Series {
	if s.dtype != .string {
		return error('series `${s.name}`: fill_null_string requires string dtype, got ${s.dtype}')
	}
	mut data := s.str_data.clone()
	if s.has_nulls() {
		for i in 0 .. s.len {
			if s.validity.is_null(i) {
				data[i] = fill
			}
		}
	}
	return new_string(s.name, data)
}

// fill_null_bool replaces null entries in a `bool` Series with `fill`.
pub fn (s Series) fill_null_bool(fill bool) !Series {
	if s.dtype != .bool {
		return error('series `${s.name}`: fill_null_bool requires bool dtype, got ${s.dtype}')
	}
	mut data := s.bool_data.clone()
	if s.has_nulls() {
		for i in 0 .. s.len {
			if s.validity.is_null(i) {
				data[i] = fill
			}
		}
	}
	return new_bool(s.name, data)
}

// count returns the number of non-null rows in the Series.
@[inline]
pub fn (s Series) count() int {
	return s.len - s.null_count()
}

// sum computes the Neumaier-compensated sum of valid numeric values using `vsl.la.vector_sum_accurate`.
pub fn (s Series) sum() !f64 {
	vals := s.non_null_f64s()!
	if vals.len == 0 {
		return error('series `${s.name}`: cannot compute sum on zero valid numeric elements')
	}
	return la.vector_sum_accurate(vals)
}

// mean computes the arithmetic mean of valid numeric values using `vsl.stats`.
pub fn (s Series) mean() !f64 {
	summary := s.summarize(0)!
	return summary.mean
}

// min returns the minimum valid numeric value using `vsl.stats`.
pub fn (s Series) min() !f64 {
	summary := s.summarize(0)!
	return summary.min
}

// max returns the maximum valid numeric value using `vsl.stats`.
pub fn (s Series) max() !f64 {
	summary := s.summarize(0)!
	return summary.max
}

// quantile returns the `p`-quantile (0 <= p <= 1) of valid numeric values
// using `vsl.stats.quantile` (Type 7 linear interpolation, the NumPy/SciPy
// default). Null values are skipped.
pub fn (s Series) quantile(p f64) !f64 {
	if p < 0.0 || p > 1.0 || math.is_nan(p) {
		return error('series `${s.name}`: quantile p must be in [0, 1], got ${p}')
	}
	vals := s.non_null_f64s()!
	if vals.len == 0 {
		return error('series `${s.name}`: cannot compute quantile on zero valid numeric elements')
	}
	return stats.quantile(vals, p)
}

// median returns the median of valid numeric values (`quantile(0.5)`).
pub fn (s Series) median() !f64 {
	return s.quantile(0.5)
}

// std returns the sample standard deviation (ddof=1, the pandas/Polars
// default) of valid numeric values using `vsl.stats`.
pub fn (s Series) std() !f64 {
	vals := s.non_null_f64s()!
	if vals.len < 2 {
		return error('series `${s.name}`: cannot compute sample std on fewer than two valid numeric elements')
	}
	summary := stats.summarize_with_policy(vals, 1, .reject)!
	return summary.stddev
}

// summarize computes descriptive statistics over valid numeric values via `vsl.stats.summarize_with_policy`.
pub fn (s Series) summarize(ddof int) !stats.Summary {
	vals := s.non_null_f64s()!
	if vals.len == 0 {
		return error('series `${s.name}`: cannot summarize zero valid numeric elements')
	}
	return stats.summarize_with_policy(vals, ddof, .reject)
}

// value_counts returns a frequency map of non-null stringified values.
pub fn (s Series) value_counts() map[string]int {
	mut counts := map[string]int{}
	for i in 0 .. s.len {
		if s.validity.is_null(i) {
			continue
		}
		key := s.get_as_string(i, '') or { continue }
		counts[key]++
	}
	return counts
}

// unique_strings returns the distinct non-null stringified values in first-seen order.
pub fn (s Series) unique_strings() []string {
	mut seen := map[string]bool{}
	mut out := []string{}
	for i in 0 .. s.len {
		if s.validity.is_null(i) {
			continue
		}
		key := s.get_as_string(i, '') or { continue }
		if key !in seen {
			seen[key] = true
			out << key
		}
	}
	return out
}

// sort_indices returns row indices sorted by this Series' values (`asc` true/false),
// placing null entries at the end deterministically.
pub fn (s Series) sort_indices(asc bool) []int {
	mut idx := []int{len: s.len, init: index}
	if s.len <= 1 {
		return idx
	}
	match s.dtype {
		.f64 {
			idx.sort_with_compare(fn [s, asc] (a &int, b &int) int {
				ia := *a
				ib := *b
				na := s.validity.is_null(ia)
				nb := s.validity.is_null(ib)
				if na != nb {
					return if na { 1 } else { -1 }
				}
				if na && nb {
					return compare_int(ia, ib)
				}
				va := s.f64_data[ia]
				vb := s.f64_data[ib]
				if math.is_nan(va) && !math.is_nan(vb) {
					return 1
				}
				if !math.is_nan(va) && math.is_nan(vb) {
					return -1
				}
				cmp := if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
				if cmp == 0 {
					return compare_int(ia, ib)
				}
				return if asc { cmp } else { -cmp }
			})
		}
		.i64 {
			idx.sort_with_compare(fn [s, asc] (a &int, b &int) int {
				ia := *a
				ib := *b
				na := s.validity.is_null(ia)
				nb := s.validity.is_null(ib)
				if na != nb {
					return if na { 1 } else { -1 }
				}
				if na && nb {
					return compare_int(ia, ib)
				}
				va := s.i64_data[ia]
				vb := s.i64_data[ib]
				cmp := if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
				if cmp == 0 {
					return compare_int(ia, ib)
				}
				return if asc { cmp } else { -cmp }
			})
		}
		.string {
			idx.sort_with_compare(fn [s, asc] (a &int, b &int) int {
				ia := *a
				ib := *b
				na := s.validity.is_null(ia)
				nb := s.validity.is_null(ib)
				if na != nb {
					return if na { 1 } else { -1 }
				}
				if na && nb {
					return compare_int(ia, ib)
				}
				va := s.str_data[ia]
				vb := s.str_data[ib]
				cmp := if va < vb {
					-1
				} else if va > vb {
					1
				} else {
					0
				}
				if cmp == 0 {
					return compare_int(ia, ib)
				}
				return if asc { cmp } else { -cmp }
			})
		}
		.bool {
			idx.sort_with_compare(fn [s, asc] (a &int, b &int) int {
				ia := *a
				ib := *b
				na := s.validity.is_null(ia)
				nb := s.validity.is_null(ib)
				if na != nb {
					return if na { 1 } else { -1 }
				}
				if na && nb {
					return compare_int(ia, ib)
				}
				va := if s.bool_data[ia] { 1 } else { 0 }
				vb := if s.bool_data[ib] { 1 } else { 0 }
				cmp := compare_int(va, vb)
				if cmp == 0 {
					return compare_int(ia, ib)
				}
				return if asc { cmp } else { -cmp }
			})
		}
	}
	return idx
}

@[inline]
fn compare_int(a int, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}
