module main

import vdl.frame
import vdl.interop
import vdl.series
import vdl.vector

fn main() {
	meta := frame.new([
		series.new_string('id', ['chunk-1', 'chunk-2', 'chunk-3', 'chunk-4']),
		series.new_string('domain', ['physics', 'data', 'data', 'quantum']),
		series.new_string('text', [
			'Hamiltonian dynamics and symplectic integrators',
			'Columnar DataFrames with Arrow IPC buffers',
			'Parquet Zstd column pages and RLE dictionaries',
			'Quantum error correction with Steane [[7,1,3]]',
		]),
		series.new_f64('score_prior', [0.8, 0.95, 0.9, 0.85]),
	]) or { panic(err) }

	embeddings := [
		[0.10, 0.90, 0.10, 0.00],
		[0.95, 0.05, 0.00, 0.10],
		[0.85, 0.10, 0.05, 0.20],
		[0.05, 0.10, 0.95, 0.00],
	]

	vt := vector.VectorTable.new(4, meta, embeddings, 'id', 'text') or { panic(err) }
	hits := vt.search_where_eq([0.9, 0.1, 0.0, 0.1], 2, .cosine, 'domain', 'data') or {
		panic(err)
	}

	println('=== Filtered RAG Vector Search (domain == data) ===')
	for h in hits {
		println('  ${h.id} (score=${h.score:.4f}): ${h.text}')
	}

	// Interop with vsl.la.Matrix[f64] and vlib/x/dataframe
	mat := interop.to_vsl_matrix(meta, ['score_prior']) or { panic(err) }
	xdf := interop.to_vlib_dataframe(meta, '') or { panic(err) }
	println('=== Interop ===')
	println('vsl.la.Matrix shape: ${mat.m}x${mat.n}, vlib/x/dataframe shape: ${xdf.height()}x${xdf.width()}')
}
