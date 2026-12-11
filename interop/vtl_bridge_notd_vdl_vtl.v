module interop

import vdl.frame

// vtl_bridge_enabled reports whether optional VTL tensor interop (`-d vdl_vtl`) is compiled in.
pub fn vtl_bridge_enabled() bool {
	return false
}

// to_vtl_tensor_unavailable explains how to enable optional VTL tensor interop (`-d vdl_vtl`).
pub fn to_vtl_tensor_unavailable(_df frame.DataFrame, _cols []string) !string {
	return error('interop: compile with `-d vdl_vtl` (with `vtl` installed in VMODULES) to enable VTL tensor interop')
}
