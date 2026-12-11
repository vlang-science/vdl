// Package codecs provides backwards-compatible aliases for `vdl.io`.
// New code should import `vdl.io` directly (enabled by upstream vlang/v#33865).
module codecs

import vdl.frame
import vdl.io as vdlio

// CsvReadConfig aliases `vdl.io.CsvReadConfig` for `v0.1.0` compatibility.
pub type CsvReadConfig = vdlio.CsvReadConfig

// CsvWriteConfig aliases `vdl.io.CsvWriteConfig` for `v0.1.0` compatibility.
pub type CsvWriteConfig = vdlio.CsvWriteConfig

// JsonlConfig aliases `vdl.io.JsonlConfig` for `v0.1.0` compatibility.
pub type JsonlConfig = vdlio.JsonlConfig

// ParquetCompression aliases `vdl.io.ParquetCompression` for `v0.1.0` compatibility.
pub type ParquetCompression = vdlio.ParquetCompression

// ParquetEncoding aliases `vdl.io.ParquetEncoding` for `v0.1.0` compatibility.
pub type ParquetEncoding = vdlio.ParquetEncoding

// ParquetWriteConfig aliases `vdl.io.ParquetWriteConfig` for `v0.1.0` compatibility.
pub type ParquetWriteConfig = vdlio.ParquetWriteConfig

// read_csv forwards to `vdl.io.read_csv`.
pub fn read_csv(path string, cfg vdlio.CsvReadConfig) !frame.DataFrame {
	return vdlio.read_csv(path, cfg)
}

// from_csv forwards to `vdl.io.from_csv`.
pub fn from_csv(text string, cfg vdlio.CsvReadConfig) !frame.DataFrame {
	return vdlio.from_csv(text, cfg)
}

// to_csv forwards to `vdl.io.to_csv`.
pub fn to_csv(df frame.DataFrame, cfg vdlio.CsvWriteConfig) !string {
	return vdlio.to_csv(df, cfg)
}

// write_csv forwards to `vdl.io.write_csv`.
pub fn write_csv(df frame.DataFrame, path string, cfg vdlio.CsvWriteConfig) ! {
	return vdlio.write_csv(df, path, cfg)
}

// read_jsonl forwards to `vdl.io.read_jsonl`.
pub fn read_jsonl(path string, cfg vdlio.JsonlConfig) !frame.DataFrame {
	return vdlio.read_jsonl(path, cfg)
}

// from_jsonl forwards to `vdl.io.from_jsonl`.
pub fn from_jsonl(text string, cfg vdlio.JsonlConfig) !frame.DataFrame {
	return vdlio.from_jsonl(text, cfg)
}

// to_jsonl forwards to `vdl.io.to_jsonl`.
pub fn to_jsonl(df frame.DataFrame) !string {
	return vdlio.to_jsonl(df)
}

// write_jsonl forwards to `vdl.io.write_jsonl`.
pub fn write_jsonl(df frame.DataFrame, path string) ! {
	return vdlio.write_jsonl(df, path)
}

// to_arrow_stream forwards to `vdl.io.to_arrow_stream`.
pub fn to_arrow_stream(df frame.DataFrame) ![]u8 {
	return vdlio.to_arrow_stream(df)
}

// write_arrow_stream forwards to `vdl.io.write_arrow_stream`.
pub fn write_arrow_stream(df frame.DataFrame, path string) ! {
	return vdlio.write_arrow_stream(df, path)
}

// from_arrow_stream forwards to `vdl.io.from_arrow_stream`.
pub fn from_arrow_stream(data []u8) !frame.DataFrame {
	return vdlio.from_arrow_stream(data)
}

// read_arrow_stream forwards to `vdl.io.read_arrow_stream`.
pub fn read_arrow_stream(path string) !frame.DataFrame {
	return vdlio.read_arrow_stream(path)
}

// to_arrow_file forwards to `vdl.io.to_arrow_file`.
pub fn to_arrow_file(df frame.DataFrame) ![]u8 {
	return vdlio.to_arrow_file(df)
}

// write_arrow_file forwards to `vdl.io.write_arrow_file`.
pub fn write_arrow_file(df frame.DataFrame, path string) ! {
	return vdlio.write_arrow_file(df, path)
}

// from_arrow_file forwards to `vdl.io.from_arrow_file`.
pub fn from_arrow_file(data []u8) !frame.DataFrame {
	return vdlio.from_arrow_file(data)
}

// read_arrow_file forwards to `vdl.io.read_arrow_file`.
pub fn read_arrow_file(path string) !frame.DataFrame {
	return vdlio.read_arrow_file(path)
}

// to_parquet forwards to `vdl.io.to_parquet`.
pub fn to_parquet(df frame.DataFrame, cfg vdlio.ParquetWriteConfig) ![]u8 {
	return vdlio.to_parquet(df, cfg)
}

// write_parquet forwards to `vdl.io.write_parquet`.
pub fn write_parquet(df frame.DataFrame, path string, cfg vdlio.ParquetWriteConfig) ! {
	return vdlio.write_parquet(df, path, cfg)
}

// from_parquet forwards to `vdl.io.from_parquet`.
pub fn from_parquet(data []u8) !frame.DataFrame {
	return vdlio.from_parquet(data)
}

// read_parquet forwards to `vdl.io.read_parquet`.
pub fn read_parquet(path string) !frame.DataFrame {
	return vdlio.read_parquet(path)
}
