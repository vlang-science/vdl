module io

import compress.snappy
import compress.zstd
import encoding.csv

fn test_simd_csv_fast_scanner_long_lines_match_vlib() {
	// Exercise multi-block SIMD scanning (> 16, > 32, > 64 bytes per line) with LF and CRLF.
	input := 'col_alpha_0001,col_beta_0002,col_gamma_0003,col_delta_0004\r\n' +
		'1000000000001,2000000000002,3000000000003,4000000000004\r\n' +
		'alpha_long_token_16b,beta_long_token_32b_padding_here,gamma_token,delta_token\r\n'
	assert can_scan_csv_fast(input, `,`, `#`)

	mut reader := csv.new_reader(input, delimiter: `,`, comment: `#`)
	mut scanner := new_fast_csv_scanner(input, `,`)
	mut rec := []string{}
	for {
		want := reader.read() or { break }
		assert scanner.next_into(mut rec)
		assert rec == want
	}
	assert !scanner.next_into(mut rec)

	// Bare CR beyond byte 16 must disable fast path cleanly.
	bare_cr := '0123456789abcdef0123456789\r0123456789\n'
	assert !can_scan_csv_fast(bare_cr, `,`, `#`)
	// Quote beyond byte 32 must disable fast path cleanly.
	late_quote := '0123456789abcdef0123456789abcdef,"quoted"\n'
	assert !can_scan_csv_fast(late_quote, `,`, `#`)
}

fn test_parquet_bounded_decompression_rejects_oversized_payloads() {
	payload := 'A'.repeat(4096).bytes()

	// Snappy bomb guard: compressed payload expands to 4096 B, declared limit 64 B -> must fail.
	snappy_comp := snappy.compress(payload)
	if _ := decompress_pq_page(snappy_comp, 64, pq_codec_snappy) {
		assert false, 'Snappy decompression exceeding declared page size must fail'
	}
	snappy_ok := decompress_pq_page(snappy_comp, payload.len, pq_codec_snappy) or { panic(err) }
	assert snappy_ok == payload

	// Zstd bomb guard: compressed payload expands to 4096 B, declared limit 64 B -> must fail.
	zstd_comp := zstd.compress(payload) or { panic(err) }
	if _ := decompress_pq_page(zstd_comp, 64, pq_codec_zstd) {
		assert false, 'Zstd decompression exceeding declared page size must fail'
	}
	zstd_ok := decompress_pq_page(zstd_comp, payload.len, pq_codec_zstd) or { panic(err) }
	assert zstd_ok == payload

	// Declared page size exceeding hard safety cap must fail before any allocation.
	if _ := decompress_pq_page(snappy_comp, max_pq_page_uncompressed_bytes + 1, pq_codec_snappy) {
		assert false, 'declared page size above safety cap must be rejected'
	}
}
