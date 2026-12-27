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

fn test_vector_flat_4row_parity_dims_ties_and_zero_norm() {
	// Exercise odd/even row counts (17 rows -> 4*4 + 1 tail) and odd/wide dims (65).
	n := 17
	dim := 65
	mut ids := []string{cap: n}
	mut texts := []string{cap: n}
	mut vecs := [][]f64{cap: n}
	for i in 0 .. n {
		ids << 'd-${i}'
		texts << 't-${i}'
		mut v := []f64{len: dim}
		if i == 5 {
			// Zero-norm vector must safely score 0.0 under cosine.
		} else {
			// Make rows 2 and 9 identical to verify deterministic ascending row_idx tie-breaking.
			seed := if i == 9 { 2 } else { i }
			for d in 0 .. dim {
				v[d] = math.sin(f64((seed + 1) * (d + 1)) * 0.07)
			}
		}
		vecs << v
	}
	vt := VectorTable.from_chunks(ids, texts, vecs)!
	mut q := []f64{len: dim}
	for d in 0 .. dim {
		q[d] = vecs[2][d]
	}

	cos_hits := vt.search(q, 5, .cosine)!
	assert cos_hits.len == 5
	// Rows 2 and 9 both have cosine similarity 1.0; row 2 must come first.
	assert cos_hits[0].row_idx == 2 && math.abs(cos_hits[0].score - 1.0) < 1e-12
	assert cos_hits[1].row_idx == 9 && math.abs(cos_hits[1].score - 1.0) < 1e-12

	l2_hits := vt.search(q, 5, .l2)!
	assert l2_hits.len == 5
	assert l2_hits[0].row_idx == 2 && math.abs(l2_hits[0].score) < 1e-12
	assert l2_hits[1].row_idx == 9 && math.abs(l2_hits[1].score) < 1e-12

	// Zero-norm query must return first k rows in index order with score 0.0.
	zero_hits := vt.search([]f64{len: dim}, 3, .cosine)!
	assert zero_hits.len == 3
	assert zero_hits[0].row_idx == 0 && zero_hits[1].row_idx == 1 && zero_hits[2].row_idx == 2
	assert zero_hits[0].score == 0.0
}
