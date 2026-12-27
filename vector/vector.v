module vector

import math
import vsl.la
import vdl.frame
import vdl.series

// VectorMetric selects the distance or similarity metric for vector search.
pub enum VectorMetric {
	cosine
	l2
}

// SearchHit represents a single ranked result returned from a `VectorTable` query.
pub struct SearchHit {
pub:
	row_idx int
	id      string
	text    string
	score   f64
}

// VectorTable pairs contiguous `f64` embedding vectors with a typed `frame.DataFrame`
// metadata table for hybrid RAG and scientific similarity search.
pub struct VectorTable {
	flat      []f64
	inv_norms []f64
pub:
	dim      int
	id_col   string
	text_col string
	vectors  [][]f64
	norms    []f64
	metadata frame.DataFrame
}

// new creates a validated `VectorTable` pairing `metadata` with `vectors`.
// `id_col` and `text_col` must exist as string columns in `metadata`.
pub fn VectorTable.new(dim int, metadata frame.DataFrame, vectors [][]f64, id_col string, text_col string) !VectorTable {
	if dim <= 0 {
		return error('vector.VectorTable.new: embedding dim must be positive, got ${dim}')
	}
	if metadata.height() != vectors.len {
		return error('vector.VectorTable.new: metadata rows (${metadata.height()}) != vectors.len (${vectors.len})')
	}
	id_idx := metadata.column_index(id_col)!
	if metadata.columns[id_idx].dtype != .string {
		return error('vector.VectorTable.new: id column `${id_col}` must be string, got ${metadata.columns[id_idx].dtype}')
	}
	if text_col.len > 0 {
		txt_idx := metadata.column_index(text_col)!
		if metadata.columns[txt_idx].dtype != .string {
			return error('vector.VectorTable.new: text column `${text_col}` must be string, got ${metadata.columns[txt_idx].dtype}')
		}
	}

	n := vectors.len
	mut copied := [][]f64{cap: n}
	mut norms := []f64{cap: n}
	mut inv_norms := []f64{cap: n}
	mut flat := []f64{len: n * dim}
	for i, vec in vectors {
		if vec.len != dim {
			return error('vector.VectorTable.new: vector[${i}] len ${vec.len} != dim ${dim}')
		}
		base := i * dim
		for d, x in vec {
			if math.is_nan(x) || math.is_inf(x, 0) {
				return error('vector.VectorTable.new: vector[${i}] contains non-finite value')
			}
			flat[base + d] = x
		}
		copied << vec.clone()
		norm := la.vector_norm(vec)
		norms << norm
		inv_norms << if norm == 0.0 { 0.0 } else { 1.0 / norm }
	}

	return VectorTable{
		dim:       dim
		id_col:    id_col
		text_col:  text_col
		vectors:   copied
		norms:     norms
		metadata:  metadata
		flat:      flat
		inv_norms: inv_norms
	}
}

// from_chunks builds a `VectorTable` directly from parallel `ids`, `texts`, and `vectors`.
pub fn VectorTable.from_chunks(ids []string, texts []string, vectors [][]f64) !VectorTable {
	if ids.len == 0 {
		return error('vector.VectorTable.from_chunks: at least one chunk is required')
	}
	if ids.len != texts.len || ids.len != vectors.len {
		return error('vector.VectorTable.from_chunks: mismatched lengths ids=${ids.len}, texts=${texts.len}, vectors=${vectors.len}')
	}
	dim := vectors[0].len
	df := frame.new([
		series.new_string('id', ids),
		series.new_string('text', texts),
	])!
	return VectorTable.new(dim, df, vectors, 'id', 'text')
}

// len returns the number of indexed vector rows.
@[inline]
pub fn (vt VectorTable) len() int {
	return vt.vectors.len
}

// search returns the `top_k` closest vectors using `metric` (`cosine` descending, `l2` ascending).
pub fn (vt VectorTable) search(query []f64, top_k int, metric VectorMetric) ![]SearchHit {
	return vt.search_with_mask(query, top_k, metric, []bool{})
}

struct TopKEntry {
	row_idx int
	score   f64
}

@[inline]
fn is_worse_cosine(a TopKEntry, b TopKEntry) bool {
	return a.score < b.score || (a.score == b.score && a.row_idx > b.row_idx)
}

@[inline]
fn is_worse_l2(a TopKEntry, b TopKEntry) bool {
	return a.score > b.score || (a.score == b.score && a.row_idx > b.row_idx)
}

@[direct_array_access; inline]
fn heap_push_cosine(mut h []TopKEntry, entry TopKEntry) {
	h << entry
	mut idx := h.len - 1
	for idx > 0 {
		parent := (idx - 1) / 2
		if is_worse_cosine(h[idx], h[parent]) {
			tmp := h[parent]
			h[parent] = h[idx]
			h[idx] = tmp
			idx = parent
		} else {
			break
		}
	}
}

@[direct_array_access; inline]
fn heap_replace_root_cosine(mut h []TopKEntry, entry TopKEntry) {
	h[0] = entry
	n := h.len
	mut idx := 0
	for {
		left := idx * 2 + 1
		if left >= n {
			break
		}
		mut worst := left
		right := left + 1
		if right < n && is_worse_cosine(h[right], h[left]) {
			worst = right
		}
		if is_worse_cosine(h[worst], h[idx]) {
			tmp := h[idx]
			h[idx] = h[worst]
			h[worst] = tmp
			idx = worst
		} else {
			break
		}
	}
}

@[direct_array_access; inline]
fn heap_push_l2(mut h []TopKEntry, entry TopKEntry) {
	h << entry
	mut idx := h.len - 1
	for idx > 0 {
		parent := (idx - 1) / 2
		if is_worse_l2(h[idx], h[parent]) {
			tmp := h[parent]
			h[parent] = h[idx]
			h[idx] = tmp
			idx = parent
		} else {
			break
		}
	}
}

@[direct_array_access; inline]
fn heap_replace_root_l2(mut h []TopKEntry, entry TopKEntry) {
	h[0] = entry
	n := h.len
	mut idx := 0
	for {
		left := idx * 2 + 1
		if left >= n {
			break
		}
		mut worst := left
		right := left + 1
		if right < n && is_worse_l2(h[right], h[left]) {
			worst = right
		}
		if is_worse_l2(h[worst], h[idx]) {
			tmp := h[idx]
			h[idx] = h[worst]
			h[worst] = tmp
			idx = worst
		} else {
			break
		}
	}
}

// dot_f64_row computes the dot product of `q[0..dim]` and `v[0..dim]` using
// 4 independent accumulators so GCC pipelines FP multiply-add chains.
@[inline]
fn dot_f64_row(q &f64, v &f64, dim int) f64 {
	mut s0 := 0.0
	mut s1 := 0.0
	mut s2 := 0.0
	mut s3 := 0.0
	mut d := 0
	unsafe {
		for ; d + 4 <= dim; d += 4 {
			s0 += q[d] * v[d]
			s1 += q[d + 1] * v[d + 1]
			s2 += q[d + 2] * v[d + 2]
			s3 += q[d + 3] * v[d + 3]
		}
		mut total := (s0 + s1) + (s2 + s3)
		for ; d < dim; d++ {
			total += q[d] * v[d]
		}
		return total
	}
}

// dot_f64_4rows computes 4 contiguous row dot products against `q` in one pass,
// reusing each query element across 4 rows and keeping 8 independent FP chains.
@[inline]
fn dot_f64_4rows(q &f64, v0 &f64, v1 &f64, v2 &f64, v3 &f64, dim int) (f64, f64, f64, f64) {
	mut a0 := 0.0
	mut b0 := 0.0
	mut a1 := 0.0
	mut b1 := 0.0
	mut a2 := 0.0
	mut b2 := 0.0
	mut a3 := 0.0
	mut b3 := 0.0
	mut d := 0
	unsafe {
		for ; d + 2 <= dim; d += 2 {
			qd0 := q[d]
			qd1 := q[d + 1]
			a0 += qd0 * v0[d]
			b0 += qd1 * v0[d + 1]
			a1 += qd0 * v1[d]
			b1 += qd1 * v1[d + 1]
			a2 += qd0 * v2[d]
			b2 += qd1 * v2[d + 1]
			a3 += qd0 * v3[d]
			b3 += qd1 * v3[d + 1]
		}
		mut r0 := a0 + b0
		mut r1 := a1 + b1
		mut r2 := a2 + b2
		mut r3 := a3 + b3
		for ; d < dim; d++ {
			qd := q[d]
			r0 += qd * v0[d]
			r1 += qd * v1[d]
			r2 += qd * v2[d]
			r3 += qd * v3[d]
		}
		return r0, r1, r2, r3
	}
}

@[inline]
fn sq_l2_f64_row(q &f64, v &f64, dim int) f64 {
	mut s0 := 0.0
	mut s1 := 0.0
	mut s2 := 0.0
	mut s3 := 0.0
	mut d := 0
	unsafe {
		for ; d + 4 <= dim; d += 4 {
			d0 := q[d] - v[d]
			d1 := q[d + 1] - v[d + 1]
			d2 := q[d + 2] - v[d + 2]
			d3 := q[d + 3] - v[d + 3]
			s0 += d0 * d0
			s1 += d1 * d1
			s2 += d2 * d2
			s3 += d3 * d3
		}
		mut total := (s0 + s1) + (s2 + s3)
		for ; d < dim; d++ {
			diff := q[d] - v[d]
			total += diff * diff
		}
		return total
	}
}

@[inline]
fn sq_l2_f64_4rows(q &f64, v0 &f64, v1 &f64, v2 &f64, v3 &f64, dim int) (f64, f64, f64, f64) {
	mut a0 := 0.0
	mut b0 := 0.0
	mut a1 := 0.0
	mut b1 := 0.0
	mut a2 := 0.0
	mut b2 := 0.0
	mut a3 := 0.0
	mut b3 := 0.0
	mut d := 0
	unsafe {
		for ; d + 2 <= dim; d += 2 {
			qd0 := q[d]
			qd1 := q[d + 1]
			x0 := qd0 - v0[d]
			y0 := qd1 - v0[d + 1]
			a0 += x0 * x0
			b0 += y0 * y0
			x1 := qd0 - v1[d]
			y1 := qd1 - v1[d + 1]
			a1 += x1 * x1
			b1 += y1 * y1
			x2 := qd0 - v2[d]
			y2 := qd1 - v2[d + 1]
			a2 += x2 * x2
			b2 += y2 * y2
			x3 := qd0 - v3[d]
			y3 := qd1 - v3[d + 1]
			a3 += x3 * x3
			b3 += y3 * y3
		}
		mut r0 := a0 + b0
		mut r1 := a1 + b1
		mut r2 := a2 + b2
		mut r3 := a3 + b3
		for ; d < dim; d++ {
			qd := q[d]
			d0 := qd - v0[d]
			d1 := qd - v1[d]
			d2 := qd - v2[d]
			d3 := qd - v3[d]
			r0 += d0 * d0
			r1 += d1 * d1
			r2 += d2 * d2
			r3 += d3 * d3
		}
		return r0, r1, r2, r3
	}
}

// search_with_mask searches only rows where `mask[i]` is true (or all rows if `mask` is empty).
@[direct_array_access]
pub fn (vt VectorTable) search_with_mask(query []f64, top_k int, metric VectorMetric, mask []bool) ![]SearchHit {
	if query.len != vt.dim {
		return error('vector.search: query dim ${query.len} != table dim ${vt.dim}')
	}
	if top_k <= 0 {
		return error('vector.search: top_k must be positive, got ${top_k}')
	}
	for x in query {
		if math.is_nan(x) || math.is_inf(x, 0) {
			return error('vector.search: query contains non-finite value')
		}
	}
	n := vt.vectors.len
	if mask.len > 0 && mask.len != n {
		return error('vector.search_with_mask: mask len ${mask.len} != table len ${n}')
	}

	id_idx := vt.metadata.column_index(vt.id_col)!
	id_series := vt.metadata.columns[id_idx]
	has_text := vt.text_col.len > 0
	text_idx := if has_text { vt.metadata.column_index(vt.text_col)! } else { -1 }

	if n == 0 {
		return []SearchHit{}
	}

	k := if top_k < n { top_k } else { n }
	dim := vt.dim
	has_mask := mask.len > 0
	use_flat := vt.flat.len == n * dim && vt.inv_norms.len == n
	mut top := []TopKEntry{cap: k}

	match metric {
		.cosine {
			q_norm := la.vector_norm(query)
			if q_norm == 0.0 {
				for i in 0 .. n {
					if has_mask && !mask[i] {
						continue
					}
					if top.len < k {
						top << TopKEntry{
							row_idx: i
							score:   0.0
						}
					} else {
						break
					}
				}
			} else if use_flat {
				inv_q := 1.0 / q_norm
				mut scaled_q := []f64{len: dim}
				for d in 0 .. dim {
					scaled_q[d] = query[d] * inv_q
				}
				flat := vt.flat
				inv_norms := vt.inv_norms
				qp := &f64(scaled_q.data)
				fp := &f64(flat.data)
				mut worst_score := math.inf(-1)
				if !has_mask {
					mut i := 0
					mut base := 0
					dim2 := dim * 2
					dim3 := dim * 3
					dim4 := dim * 4
					for ; i + 4 <= n; i += 4 {
						d0, d1, d2, d3 := unsafe {
							dot_f64_4rows(qp, fp + base, fp + base + dim, fp + base + dim2,
								fp + base + dim3, dim)
						}
						base += dim4
						s0 := d0 * inv_norms[i]
						s1 := d1 * inv_norms[i + 1]
						s2 := d2 * inv_norms[i + 2]
						s3 := d3 * inv_norms[i + 3]
						if top.len < k || s0 > worst_score {
							if top.len < k {
								heap_push_cosine(mut top, TopKEntry{
									row_idx: i
									score:   s0
								})
								if top.len == k {
									worst_score = top[0].score
								}
							} else {
								heap_replace_root_cosine(mut top, TopKEntry{
									row_idx: i
									score:   s0
								})
								worst_score = top[0].score
							}
						}
						if top.len < k || s1 > worst_score {
							if top.len < k {
								heap_push_cosine(mut top, TopKEntry{
									row_idx: i + 1
									score:   s1
								})
								if top.len == k {
									worst_score = top[0].score
								}
							} else {
								heap_replace_root_cosine(mut top, TopKEntry{
									row_idx: i + 1
									score:   s1
								})
								worst_score = top[0].score
							}
						}
						if top.len < k || s2 > worst_score {
							if top.len < k {
								heap_push_cosine(mut top, TopKEntry{
									row_idx: i + 2
									score:   s2
								})
								if top.len == k {
									worst_score = top[0].score
								}
							} else {
								heap_replace_root_cosine(mut top, TopKEntry{
									row_idx: i + 2
									score:   s2
								})
								worst_score = top[0].score
							}
						}
						if top.len < k || s3 > worst_score {
							if top.len < k {
								heap_push_cosine(mut top, TopKEntry{
									row_idx: i + 3
									score:   s3
								})
								if top.len == k {
									worst_score = top[0].score
								}
							} else {
								heap_replace_root_cosine(mut top, TopKEntry{
									row_idx: i + 3
									score:   s3
								})
								worst_score = top[0].score
							}
						}
					}
					for ; i < n; i++ {
						inv_n := inv_norms[i]
						score := if inv_n == 0.0 {
							0.0
						} else {
							unsafe { dot_f64_row(qp, fp + base, dim) * inv_n }
						}
						base += dim
						if top.len < k {
							heap_push_cosine(mut top, TopKEntry{
								row_idx: i
								score:   score
							})
							if top.len == k {
								worst_score = top[0].score
							}
						} else if score > worst_score {
							heap_replace_root_cosine(mut top, TopKEntry{
								row_idx: i
								score:   score
							})
							worst_score = top[0].score
						}
					}
				} else {
					mut base := 0
					for i in 0 .. n {
						if !mask[i] {
							base += dim
							continue
						}
						inv_n := inv_norms[i]
						score := if inv_n == 0.0 {
							0.0
						} else {
							unsafe { dot_f64_row(qp, fp + base, dim) * inv_n }
						}
						base += dim
						if top.len < k {
							heap_push_cosine(mut top, TopKEntry{
								row_idx: i
								score:   score
							})
							if top.len == k {
								worst_score = top[0].score
							}
						} else if score > worst_score {
							heap_replace_root_cosine(mut top, TopKEntry{
								row_idx: i
								score:   score
							})
							worst_score = top[0].score
						}
					}
				}
			} else {
				mut worst_score := math.inf(-1)
				for i in 0 .. n {
					if has_mask && !mask[i] {
						continue
					}
					score := if vt.norms[i] == 0.0 {
						0.0
					} else {
						la.vector_dot(query, vt.vectors[i]) / (q_norm * vt.norms[i])
					}
					if top.len < k {
						heap_push_cosine(mut top, TopKEntry{
							row_idx: i
							score:   score
						})
						if top.len == k {
							worst_score = top[0].score
						}
					} else if score > worst_score {
						heap_replace_root_cosine(mut top, TopKEntry{
							row_idx: i
							score:   score
						})
						worst_score = top[0].score
					}
				}
			}
			top.sort_with_compare(fn (a &TopKEntry, b &TopKEntry) int {
				if a.score > b.score {
					return -1
				}
				if a.score < b.score {
					return 1
				}
				return if a.row_idx < b.row_idx { -1 } else { 1 }
			})
		}
		.l2 {
			if use_flat {
				flat := vt.flat
				qp := &f64(query.data)
				fp := &f64(flat.data)
				mut worst_sq := math.inf(1)
				if !has_mask {
					mut i := 0
					mut base := 0
					dim2 := dim * 2
					dim3 := dim * 3
					dim4 := dim * 4
					for ; i + 4 <= n; i += 4 {
						s0, s1, s2, s3 := unsafe {
							sq_l2_f64_4rows(qp, fp + base, fp + base + dim, fp + base + dim2,
								fp + base + dim3, dim)
						}
						base += dim4
						for k_off, sq in [s0, s1, s2, s3]! {
							if top.len < k {
								heap_push_l2(mut top, TopKEntry{
									row_idx: i + k_off
									score:   sq
								})
								if top.len == k {
									worst_sq = top[0].score
								}
							} else if sq < worst_sq {
								heap_replace_root_l2(mut top, TopKEntry{
									row_idx: i + k_off
									score:   sq
								})
								worst_sq = top[0].score
							}
						}
					}
					for ; i < n; i++ {
						sq := unsafe { sq_l2_f64_row(qp, fp + base, dim) }
						base += dim
						if top.len < k {
							heap_push_l2(mut top, TopKEntry{
								row_idx: i
								score:   sq
							})
							if top.len == k {
								worst_sq = top[0].score
							}
						} else if sq < worst_sq {
							heap_replace_root_l2(mut top, TopKEntry{
								row_idx: i
								score:   sq
							})
							worst_sq = top[0].score
						}
					}
				} else {
					mut base := 0
					for i in 0 .. n {
						if !mask[i] {
							base += dim
							continue
						}
						sq := unsafe { sq_l2_f64_row(qp, fp + base, dim) }
						base += dim
						if top.len < k {
							heap_push_l2(mut top, TopKEntry{
								row_idx: i
								score:   sq
							})
							if top.len == k {
								worst_sq = top[0].score
							}
						} else if sq < worst_sq {
							heap_replace_root_l2(mut top, TopKEntry{
								row_idx: i
								score:   sq
							})
							worst_sq = top[0].score
						}
					}
				}
				for idx in 0 .. top.len {
					top[idx] = TopKEntry{
						row_idx: top[idx].row_idx
						score:   math.sqrt(top[idx].score)
					}
				}
			} else {
				mut worst_d := math.inf(1)
				for i in 0 .. n {
					if has_mask && !mask[i] {
						continue
					}
					dist := la.vector_norm_diff(query, vt.vectors[i])
					if top.len < k {
						heap_push_l2(mut top, TopKEntry{
							row_idx: i
							score:   dist
						})
						if top.len == k {
							worst_d = top[0].score
						}
					} else if dist < worst_d {
						heap_replace_root_l2(mut top, TopKEntry{
							row_idx: i
							score:   dist
						})
						worst_d = top[0].score
					}
				}
			}
			top.sort_with_compare(fn (a &TopKEntry, b &TopKEntry) int {
				if a.score < b.score {
					return -1
				}
				if a.score > b.score {
					return 1
				}
				return if a.row_idx < b.row_idx { -1 } else { 1 }
			})
		}
	}

	mut hits := []SearchHit{cap: top.len}
	for entry in top {
		r := entry.row_idx
		id_val := id_series.get_as_string(r, '') or { '' }
		txt_val := if has_text {
			vt.metadata.columns[text_idx].get_as_string(r, '') or { '' }
		} else {
			''
		}
		hits << SearchHit{
			row_idx: r
			id:      id_val
			text:    txt_val
			score:   entry.score
		}
	}
	return hits
}

// search_where_eq performs metadata-filtered vector search where string column `col_name == value`.
@[direct_array_access]
pub fn (vt VectorTable) search_where_eq(query []f64, top_k int, metric VectorMetric, col_name string, value string) ![]SearchHit {
	col_idx := vt.metadata.column_index(col_name)!
	col := vt.metadata.columns[col_idx]
	if col.dtype != .string {
		return error('vector.search_where_eq: metadata column `${col_name}` must be string, got ${col.dtype}')
	}
	n := vt.vectors.len
	mut mask := []bool{len: n}
	sdata := col.str_data
	no_nulls := !col.has_nulls()
	for i in 0 .. n {
		mask[i] = (no_nulls || col.is_valid(i)) && sdata[i] == value
	}
	return vt.search_with_mask(query, top_k, metric, mask)
}
