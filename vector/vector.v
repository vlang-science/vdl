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
	id_s := metadata.column(id_col)!
	if id_s.dtype != .string {
		return error('vector.VectorTable.new: id column `${id_col}` must be string, got ${id_s.dtype}')
	}
	if text_col.len > 0 {
		txt_s := metadata.column(text_col)!
		if txt_s.dtype != .string {
			return error('vector.VectorTable.new: text column `${text_col}` must be string, got ${txt_s.dtype}')
		}
	}

	mut copied := [][]f64{cap: vectors.len}
	mut norms := []f64{cap: vectors.len}
	for i, vec in vectors {
		if vec.len != dim {
			return error('vector.VectorTable.new: vector[${i}] len ${vec.len} != dim ${dim}')
		}
		for x in vec {
			if math.is_nan(x) || math.is_inf(x, 0) {
				return error('vector.VectorTable.new: vector[${i}] contains non-finite value')
			}
		}
		copied << vec.clone()
		norms << la.vector_norm(vec)
	}

	return VectorTable{
		dim:      dim
		id_col:   id_col
		text_col: text_col
		vectors:  copied
		norms:    norms
		metadata: metadata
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

// search_with_mask searches only rows where `mask[i]` is true (or all rows if `mask` is empty).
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
	if mask.len > 0 && mask.len != vt.vectors.len {
		return error('vector.search_with_mask: mask len ${mask.len} != table len ${vt.vectors.len}')
	}

	q_norm := if metric == .cosine { la.vector_norm(query) } else { 0.0 }
	id_series := vt.metadata.column(vt.id_col)!
	has_text := vt.text_col.len > 0
	text_series := if has_text {
		vt.metadata.column(vt.text_col)!
	} else {
		series.new_string('', []string{})
	}

	mut hits := []SearchHit{cap: vt.vectors.len}
	for i, vec in vt.vectors {
		if mask.len > 0 && !mask[i] {
			continue
		}
		score := match metric {
			.cosine {
				if q_norm == 0.0 || vt.norms[i] == 0.0 {
					0.0
				} else {
					la.vector_dot(query, vec) / (q_norm * vt.norms[i])
				}
			}
			.l2 {
				la.vector_norm_diff(query, vec)
			}
		}
		id_val := id_series.get_as_string(i, '') or { '' }
		txt_val := if has_text { text_series.get_as_string(i, '') or { '' } } else { '' }
		hits << SearchHit{
			row_idx: i
			id:      id_val
			text:    txt_val
			score:   score
		}
	}

	match metric {
		.cosine {
			hits.sort_with_compare(fn (a &SearchHit, b &SearchHit) int {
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
			hits.sort_with_compare(fn (a &SearchHit, b &SearchHit) int {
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

	if hits.len > top_k {
		return hits[..top_k]
	}
	return hits
}

// search_where_eq performs metadata-filtered vector search where string column `col_name == value`.
pub fn (vt VectorTable) search_where_eq(query []f64, top_k int, metric VectorMetric, col_name string, value string) ![]SearchHit {
	col := vt.metadata.column(col_name)!
	if col.dtype != .string {
		return error('vector.search_where_eq: metadata column `${col_name}` must be string, got ${col.dtype}')
	}
	n := vt.vectors.len
	mut mask := []bool{len: n}
	for i in 0 .. n {
		mask[i] = col.is_valid(i) && col.str_data[i] == value
	}
	return vt.search_with_mask(query, top_k, metric, mask)
}
