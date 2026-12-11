# VDL — The V Data Library

Typed columnar `Series` and `DataFrame`s, bounded CSV & JSONL I/O, Apache Arrow IPC Stream/File,
Parquet subset (`UNCOMPRESSED` / `SNAPPY` / `ZSTD` + `PLAIN` / `RLE_DICTIONARY`), a lazy query
optimizer (`explain()`), interoperability bridges (`vlib/x/dataframe`, `vsl.la.Matrix[f64]`,
optional `-d vdl_vtl` `vtl.Tensor[f64]`), and vector similarity search (`vdl.vector`) for V
`0.5.3+`.

## Installation

```bash
v install https://github.com/vlang-science/vdl
```

VDL depends on [`vlang-science/vsl`](https://github.com/vlang-science/vsl) (`v0.2.0-beta.6`). If
`vsl` is not yet installed in `~/.vmodules/vsl`, install it with:

```bash
v install https://github.com/vlang-science/vsl
```

## Architecture & Packages

| Package | Highlights |
|---|---|
| `vdl.series` | Contiguous `f64`, `i64`, `string`, `bool` columns with LSB-first Arrow/Parquet `ValidityBitmap`, `cast`, `take`, `slice`, `sort_indices`, and `vsl.la` / `vsl.stats` reductions (`sum`, `mean`, `min`, `max`, `summarize`). |
| `vdl.frame` | Schema-validated `DataFrame` with `select`, `drop`, `with_column`, zero-alloc `RowView` `filter`, `sort`, `group_by` (`sum`, `mean`, `min`, `max`, `count`), and hash `inner`/`left` `join`. |
| `vdl.io.codecs` | Bounded CSV (`vlib/encoding/csv`) & JSONL (`vlib/x/json2`) readers/writers, Apache Arrow IPC Stream & File (`ARROW1` + FlatBuffers), and documented Parquet subset (`PAR1` + Thrift Compact + `PLAIN`/`RLE_DICTIONARY` + `UNCOMPRESSED`/`SNAPPY`/`ZSTD`). |
| `vdl.lazy` | `LazyFrame` query builder (`Scan -> Filter -> Project -> Aggregate -> Limit`) with predicate pushdown, top-down projection pruning, and `explain()`. |
| `vdl.interop` | Bidirectional `vlib/x/dataframe` conversions, `vsl.la.Matrix[f64]` / `[]f64` bridges, and optional `-d vdl_vtl` `vtl.Tensor[f64]` bridge. |
| `vdl.vector` | `VectorTable` cosine & L2 similarity search (`vsl.la` dot/norm) paired with typed DataFrame metadata filtering for RAG and scientific retrieval. |

## Quick Start

```v
module main

import vdl.frame
import vdl.io.codecs as vdlio
import vdl.lazy

fn main() {
	csv_text := 'id,region,score\n1,us,42.5\n2,eu,\n3,us,88.0\n'
	df := vdlio.from_csv(csv_text) or { panic(err) }

	res := lazy.scan(df)
		.filter(lazy.is_not_null(lazy.col('score')))
		.group_by_agg(['region'], [
			frame.AggSpec{ column: 'score', op: .mean },
			frame.AggSpec{ column: 'score', op: .count },
		])
		.collect() or { panic(err) }

	println(res.pretty(10))
}
```

## Parquet Subset Contract

`vdl.io.codecs` implements a verified, bounds-checked subset of Apache Parquet
(`docs/PARQUET_SUBSET.md`):
- `PAR1` leading and trailing magic + Apache Thrift `TCompactProtocol` metadata
- Flat `REQUIRED` and `OPTIONAL` columns (`BOOLEAN`, `INT64`, `DOUBLE`, `BYTE_ARRAY`/`UTF8`)
- `PLAIN` and `RLE_DICTIONARY` (`DICTIONARY_PAGE` + RLE/bit-packed indices)
- `UNCOMPRESSED`, `SNAPPY` (`vlib/compress/snappy`), and `ZSTD` (`vlib/compress/zstd`)

## Examples & Benchmarks

- Examples: `examples/dataframe_etl`, `examples/arrow_parquet_lazy`, `examples/rag_vector_interop`
- Benchmarks (`-prod`, `taskset -c 0`): `python3 benchmarks/run_benchmarks.py`

## Verification

```bash
./bin/test
./bin/test --prod
python3 tools/audit_public_docs.py --summary
node --test .github/danger/dangerfile.test.mjs
```

## License

MIT — see [`LICENSE`](LICENSE).
