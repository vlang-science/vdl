module interop

import vtl
import vdl.frame
import vdl.series

// vtl_bridge_enabled reports whether optional VTL tensor interop (`-d vdl_vtl`) is compiled in.
pub fn vtl_bridge_enabled() bool {
	return true
}

// to_vtl_tensor converts selected dense numeric columns of `df` into a 2D `vtl.Tensor[f64]`
// when compiled with `-d vdl_vtl`.
pub fn to_vtl_tensor(df frame.DataFrame, cols []string) !&vtl.Tensor[f64] {
	mat := to_vsl_matrix(df, cols)!
	return vtl.from_array[f64](mat.data, [mat.m, mat.n])
}

// from_vtl_tensor converts a 2D `vtl.Tensor[f64]` into a `vdl.frame.DataFrame`
// when compiled with `-d vdl_vtl`.
pub fn from_vtl_tensor(t &vtl.Tensor[f64], col_names []string) !frame.DataFrame {
	if t.rank() != 2 {
		return error('interop.from_vtl_tensor: expected rank-2 tensor, got rank ${t.rank()}')
	}
	nrows := t.shape[0]
	ncols := t.shape[1]
	names := if col_names.len == 0 {
		mut gen := []string{cap: ncols}
		for c in 0 .. ncols {
			gen << 'col_${c}'
		}
		gen
	} else {
		if col_names.len != ncols {
			return error('interop.from_vtl_tensor: col_names.len (${col_names.len}) != tensor cols (${ncols})')
		}
		col_names.clone()
	}
	mut cols := []series.Series{cap: ncols}
	for c in 0 .. ncols {
		mut vals := []f64{cap: nrows}
		for r in 0 .. nrows {
			vals << t.get([r, c])
		}
		cols << series.new_f64(names[c], vals)
	}
	return frame.new(cols)
}
