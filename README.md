<div align="center">
  <p>
    <img
        width="188"
        height="188"
        src="assets/vdl-logo.svg"
        alt="VDL data engineering logo"
    >
  </p>
  <h1>VDL — The V Data Library</h1>

[Vlang Science](https://github.com/vlang-science) |
[vlang.io](https://vlang.io) |
[Portal](https://vlang-science.github.io/vdl/) |
[Architecture](./docs/ARCHITECTURE.md) |
[Parquet Subset](./docs/PARQUET_SUBSET.md) |
[Roadmap](./ROADMAP.md) |
[Examples](./examples/) |
[Benchmarks](./benchmarks/RESULTS.md) |
[Contributing](CONTRIBUTING.md)

[![VDL CI][cibadge]][ciurl]
[![V Lint][lintbadge]][linturl]
[![Danger PR Policy][dangerbadge]][dangerurl]
[![MegaLinter][mlbadge]][mlurl]
[![License: MIT][licensebadge]][licenseurl]

</div>

Typed columnar `Series` and `DataFrame`s, bounded CSV & JSONL I/O, Apache Arrow IPC Stream/File,
Parquet subset (`UNCOMPRESSED` / `SNAPPY` / `GZIP` / `ZSTD` / `LZ4_RAW` + `PLAIN` /
`RLE_DICTIONARY` / `DELTA_*`), a lazy query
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
| `vdl.io` | Bounded CSV (`vlib/encoding/csv`) & JSONL (`vlib/x/json2`) readers/writers, Apache Arrow IPC Stream & File (`ARROW1` + FlatBuffers), and documented Parquet subset (`PAR1` + Thrift Compact + `PLAIN`/`RLE_DICTIONARY` + `UNCOMPRESSED`/`SNAPPY`/`GZIP`/`ZSTD`/`LZ4_RAW`/`LZ4`). (`vdl.io.codecs` retained as a compatibility alias.) |
| `vdl.lazy` | `LazyFrame` query builder (`Scan -> Filter -> Project -> Aggregate -> Limit`) with predicate pushdown, top-down projection pruning, and `explain()`. |
| `vdl.interop` | Bidirectional `vlib/x/dataframe` conversions, `vsl.la.Matrix[f64]` / `[]f64` bridges, and optional `-d vdl_vtl` `vtl.Tensor[f64]` bridge. |
| `vdl.vector` | `VectorTable` cosine & L2 similarity search (`vsl.la` dot/norm) paired with typed DataFrame metadata filtering for RAG and scientific retrieval. |

## Quick Start

```v
module main

import vdl.frame
import vdl.io
import vdl.lazy

fn main() {
	csv_text := 'id,region,score\n1,us,42.5\n2,eu,\n3,us,88.0\n'
	df := io.from_csv(csv_text) or { panic(err) }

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

`vdl.io` implements a verified, bounds-checked subset of Apache Parquet
(`docs/PARQUET_SUBSET.md`):
- `PAR1` leading and trailing magic + Apache Thrift `TCompactProtocol` metadata
- Flat `REQUIRED` and `OPTIONAL` columns (`BOOLEAN`, `INT32`, `INT64`, `INT96`, `FLOAT`,
  `DOUBLE`, `BYTE_ARRAY`/`UTF8`, `FIXED_LEN_BYTE_ARRAY`); INT96 timestamps become i64
  nanoseconds since epoch
- Data Page V1 and V2, `PLAIN` / `RLE_DICTIONARY` values, RLE-encoded booleans, and
  `DELTA_BINARY_PACKED` / `DELTA_LENGTH_BYTE_ARRAY` / `DELTA_BYTE_ARRAY` /
  `BYTE_STREAM_SPLIT`
- `UNCOMPRESSED`, `SNAPPY` (`vlib/compress/snappy`), `GZIP` (`vlib/compress/gzip`),
  `ZSTD` (`vlib/compress/zstd`), `LZ4_RAW`, and legacy `LZ4` framings

## Examples & Benchmarks

- Examples: `examples/dataframe_etl`, `examples/arrow_parquet_lazy`, `examples/rag_vector_interop`
- Benchmarks (`-prod`, `taskset -c 0`): [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md)
  (`python3 benchmarks/run_benchmarks.py`)
- PNG logo asset: [`assets/vdl-logo.png`](assets/vdl-logo.png)

## Verification

```bash
./bin/test
./bin/test --prod
python3 tools/audit_public_docs.py --summary
node --test .github/danger/dangerfile.test.mjs
```

## License

MIT — see [`LICENSE`](LICENSE).

[cibadge]: https://github.com/vlang-science/vdl/actions/workflows/ci.yml/badge.svg
[ciurl]: https://github.com/vlang-science/vdl/actions/workflows/ci.yml
[lintbadge]: https://github.com/vlang-science/vdl/actions/workflows/v-lint.yml/badge.svg
[linturl]: https://github.com/vlang-science/vdl/actions/workflows/v-lint.yml
[dangerbadge]: https://github.com/vlang-science/vdl/actions/workflows/danger.yml/badge.svg
[dangerurl]: https://github.com/vlang-science/vdl/actions/workflows/danger.yml
[mlbadge]: https://github.com/vlang-science/vdl/actions/workflows/mega-linter.yml/badge.svg
[mlurl]: https://github.com/vlang-science/vdl/actions/workflows/mega-linter.yml
[licensebadge]: https://img.shields.io/badge/License-MIT-blue.svg
[licenseurl]: LICENSE
