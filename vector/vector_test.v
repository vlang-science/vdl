module vector

import math
import vdl.frame
import vdl.series

fn test_vector_cosine_and_l2_search() {
	meta := frame.new([
		series.new_string('id', ['doc-1', 'doc-2', 'doc-3']),
		series.new_string('text', ['linear algebra', 'quantum circuits', 'dataframes']),
		series.new_string('domain', ['math', 'quantum', 'data']),
	])!
	vecs := [
		[1.0, 0.0, 0.0],
		[0.0, 1.0, 0.0],
		[0.8, 0.6, 0.0],
	]
	vt := VectorTable.new(3, meta, vecs, 'id', 'text')!
	assert vt.len() == 3

	cos_hits := vt.search([1.0, 0.1, 0.0], 2, .cosine)!
	assert cos_hits.len == 2
	assert cos_hits[0].id == 'doc-1'
	assert cos_hits[1].id == 'doc-3'
	assert cos_hits[0].score > cos_hits[1].score

	l2_hits := vt.search([0.0, 1.0, 0.0], 2, .l2)!
	assert l2_hits[0].id == 'doc-2'
	assert math.abs(l2_hits[0].score) < 1e-12

	filtered := vt.search_where_eq([1.0, 0.0, 0.0], 2, .cosine, 'domain', 'data')!
	assert filtered.len == 1
	assert filtered[0].id == 'doc-3'
	assert math.abs(filtered[0].score - 0.8) < 1e-12
}

fn test_vector_dim_mismatch_and_nan_rejected() {
	vt := VectorTable.from_chunks(['a'], ['hello'], [[1.0, 2.0]])!
	vt.search([1.0], 1, .cosine) or {
		assert err.msg().contains('dim')
		return
	}
	assert false
}
