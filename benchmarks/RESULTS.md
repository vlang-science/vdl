# VDL v0.1.0 Benchmark Results

Measured on **2026-12-11** with pinned single-core execution (`taskset -c 0`) and `-prod` builds.

## Environment & Flags

- **Host:** `x86_64` AMD Ryzen 9 5900X (`Linux`)
- **Compiler:** `V 0.5.3 60dc762` / `gcc (GCC) 16.2.1 20260810`
- **Python / NumPy:** `Python 3.14.10` / `NumPy 2.5.5`
- **VDL build flags:** `v -no-parallel -cc gcc -prod -cflags -fno-lto`
- **Pinning:** `taskset -c 0`, `VJOBS=1`, `systemd-run` (`MemoryMax=2G`, `MemorySwapMax=0`)
- **Reproduce:** `python3 benchmarks/run_benchmarks.py`

## Results (`100,000` Synthetic Rows)

| Workload | VDL (`-prod`) | Baseline | Notes |
|---|---:|---:|---|
| CSV scan + type inference (100k rows) | `119.250 ms` | `49.774 ms` (`vlib/x/dataframe`) / `50.568 ms` (Python `csv`) | VDL infers typed `i64`/`f64`/`bool`/`string` + null bitmaps |
| Lazy filter + `group_by` (`sum`/`mean`/`count`) | `11.699 ms` | `1.398 ms` (Python NumPy array) | Includes predicate pushdown + group hashing |
| Apache Arrow IPC File round-trip (100k rows) | `11.565 ms` | — | `2,388,538` bytes (`ARROW1` + FlatBuffers) |
| Parquet Zstd + RLE Dictionary round-trip (100k rows) | `28.508 ms` | — | `351,004` bytes (`6.8x` smaller than Arrow IPC) |
| Vector Cosine Top-10 (`10k` x `64` dims) | `1.532 ms` | `0.361 ms` (Python NumPy BLAS) | Pure-V/CBLAS `vsl.la.vector_dot` + precomputed norms |
