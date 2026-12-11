module codecs

fn test_compat_csv_jsonl_arrow_parquet_roundtrip() {
	csv_text := 'id,region,score\n1,north,10.5\n2,south,20.25\n'
	df := from_csv(csv_text, has_header: true)!
	assert df.height() == 2
	assert df.width() == 3

	jsonl := to_jsonl(df)!
	df_jsonl := from_jsonl(jsonl)!
	assert df_jsonl.height() == 2

	arrow_bytes := to_arrow_file(df)!
	df_arrow := from_arrow_file(arrow_bytes)!
	assert df_arrow.height() == 2

	pq_bytes := to_parquet(df, compression: .zstd, encoding: .rle_dictionary)!
	df_pq := from_parquet(pq_bytes)!
	assert df_pq.height() == 2
}
