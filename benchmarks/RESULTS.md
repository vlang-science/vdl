# VDL v0.1.0 Benchmark Results

Measured on **2026-12-27** with pinned single-core execution (`taskset -c 0`) and `-prod` builds
(median of 5 runs on the same workstation).

## Environment & Flags

- **Host:** `x86_64` AMD Ryzen 9 5900X (`Linux`)
- **Compiler:** `V 0.5.3 65b0966` / `gcc (GCC) 16.2.1 20260810`
- **Python / NumPy:** `Python 3.14.10` / `NumPy 2.5.5`
- **VDL build flags:** `v -no-parallel -cc gcc -prod -cflags -fno-lto`
- **Pinning:** `taskset -c 0`, `VJOBS=1`, `systemd-run` (`MemoryMax=1500M`, `CPUQuota=150%`)
- **Reproduce:** `v run benchmarks/run_benchmarks.vsh`

## Results (`100,000` Synthetic Rows)

| Workload | VDL Before (`-prod`) | VDL Now (`-prod`) | Baseline (same host) | Notes |
|---|---:|---:|---:|---|
| CSV scan + type inference (100k rows) | `73.711 ms` (orig. `119.250 ms`) | `8.129 ms` | `87.106 ms` (`vlib/x/dataframe`) / `72.713 ms` (Python `csv`) | SIMD `U8x64` scan + zero-alloc byte-span parsers + direct-mapped string cache + lazy null bitmaps |
| Lazy filter + `group_by` (`sum`/`mean`/`count`) | `14.509 ms` (orig. `11.699 ms`) | `0.462 ms` | `1.207 ms` (Python NumPy array) | Fused zero-mask Scan -> Aggregate + open-addressing hash table + Knuth TwoSum |
| Apache Arrow IPC File round-trip (100k rows) | `14.758 ms` | `21.766 ms` | n/a | `2,388,538` bytes (`ARROW1` + FlatBuffers) |
| Parquet Zstd + RLE Dictionary round-trip (100k rows) | `27.438 ms` | `36.137 ms` | n/a | `351,004` bytes (`6.8x` smaller than Arrow IPC) |
| Vector Cosine Top-10 (`10k` x `64` dims) | `1.497 ms` (orig. `1.532 ms`) | `0.100 ms` | `0.736 ms` (Python NumPy BLAS) | Contiguous flat `[]f64` + 4-row blocked dot kernel + fixed `k`-heap |
