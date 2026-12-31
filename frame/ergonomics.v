module frame

import math
import vdl.series

// describe returns a summary DataFrame with rows `count`, `mean`, `std`, `min`,
// and `max` for every numeric column (`f64` or `i64`) in `df`.
pub fn (df DataFrame) describe() !DataFrame {
	mut cols := []series.Series{cap: df.columns.len + 1}
	cols << series.new_string('metric', ['count', 'mean', 'std', 'min', 'max'])
	mut numeric_cols := 0
	for col in df.columns {
		if col.dtype != .f64 && col.dtype != .i64 {
			continue
		}
		numeric_cols++
		cnt := f64(col.count())
		if cnt == 0.0 {
			nan := math.nan()
			cols << series.new_f64(col.name, [0.0, nan, nan, nan, nan])
			continue
		}
		summary := col.summarize(if col.count() > 1 { 1 } else { 0 })!
		stddev := if col.count() > 1 { summary.stddev } else { math.nan() }
		cols << series.new_f64(col.name, [cnt, summary.mean, stddev, summary.min, summary.max])
	}
	if numeric_cols == 0 {
		return error('frame.DataFrame.describe: no numeric columns found')
	}
	return new_owned(cols)
}

// filter_gt_f64 filters rows where numeric column `column` is strictly greater
// than `threshold`, using the vectorized SIMD comparison path.
pub fn (df DataFrame) filter_gt_f64(column string, threshold f64) !DataFrame {
	idx := df.column_index(column)!
	mask := df.columns[idx].filter_gt_f64(threshold)!
	return df.filter_mask(mask)
}

// filter_ge_f64 filters rows where numeric column `column` is greater than or
// equal to `threshold`, using the vectorized SIMD comparison path.
pub fn (df DataFrame) filter_ge_f64(column string, threshold f64) !DataFrame {
	idx := df.column_index(column)!
	mask := df.columns[idx].filter_ge_f64(threshold)!
	return df.filter_mask(mask)
}

// filter_lt_f64 filters rows where numeric column `column` is strictly less
// than `threshold`, using the vectorized SIMD comparison path.
pub fn (df DataFrame) filter_lt_f64(column string, threshold f64) !DataFrame {
	idx := df.column_index(column)!
	mask := df.columns[idx].filter_lt_f64(threshold)!
	return df.filter_mask(mask)
}

// filter_le_f64 filters rows where numeric column `column` is less than or
// equal to `threshold`, using the vectorized SIMD comparison path.
pub fn (df DataFrame) filter_le_f64(column string, threshold f64) !DataFrame {
	idx := df.column_index(column)!
	mask := df.columns[idx].filter_le_f64(threshold)!
	return df.filter_mask(mask)
}
