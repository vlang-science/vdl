#!/usr/bin/env python3
"""Run VDL -prod single-core benchmark against Python 3 stdlib + NumPy baseline."""

from __future__ import annotations

import csv
import io
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np


def run_python_baseline(nrows: int = 100_000) -> dict[str, float]:
    regions = ["us", "eu", "apac", "latam"]
    buf = io.StringIO()
    buf.write("id,region,score,flag\n")
    for i in range(nrows):
        reg = regions[i & 3]
        score = ((i * 17) % 1000) * 0.25 + 1.0
        flag = "true" if (i & 1) == 0 else "false"
        buf.write(f"{i},{reg},{score:.2f},{flag}\n")
    csv_text = buf.getvalue()

    # Warmup
    list(csv.reader(io.StringIO(csv_text[:4096])))

    t0 = time.perf_counter()
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader)
    assert len(header) == 4
    ids = []
    regs = []
    scores = []
    flags = []
    for row in reader:
        ids.append(int(row[0]))
        regs.append(row[1])
        scores.append(float(row[2]))
        flags.append(row[3] == "true")
    csv_ms = (time.perf_counter() - t0) * 1e3

    scores_np = np.array(scores, dtype=np.float64)
    regs_np = np.array(regs)
    iters = 5
    t1 = time.perf_counter()
    for _ in range(iters):
        mask = scores_np > 100.0
        f_regs = regs_np[mask]
        f_scores = scores_np[mask]
        for reg in regions:
            sub = f_scores[f_regs == reg]
            _ = (float(sub.sum()), float(sub.mean()), int(sub.size))
    groupby_ms = ((time.perf_counter() - t1) * 1e3) / iters

    # Vector cosine 10k x 64d
    vec_n, dim = 10_000, 64
    idx = np.arange(1, vec_n + 1, dtype=np.float64)[:, None]
    dims = np.arange(1, dim + 1, dtype=np.float64)[None, :]
    mat = np.sin(idx * dims * 0.01)
    norms = np.linalg.norm(mat, axis=1)
    q = np.full(dim, 0.5, dtype=np.float64)
    q_norm = np.linalg.norm(q)
    _ = np.argsort(-(mat @ q) / (norms * q_norm))[:10]

    t2 = time.perf_counter()
    for _ in range(iters):
        sims = (mat @ q) / (norms * q_norm)
        _ = np.argpartition(-sims, 10)[:10]
    vec_ms = ((time.perf_counter() - t2) * 1e3) / iters

    return {
        "python_csv_scan_ms": csv_ms,
        "python_numpy_filter_groupby_ms": groupby_ms,
        "python_numpy_vector_cosine_10k_64d_ms": vec_ms,
    }


def main() -> int:
    vdl_root = Path(__file__).resolve().parent.parent
    vmodules_dir = vdl_root.parent
    bench_src = vdl_root / "benchmarks" / "vdl_bench.v"

    with tempfile.TemporaryDirectory() as tmp:
        bin_path = Path(tmp) / "vdl_bench"
        cmd_build = [
            "flock",
            "/tmp/vlang_science_v.lock",
            "systemd-run",
            "--user",
            "--scope",
            "--quiet",
            "-p",
            "MemoryMax=2G",
            "-p",
            "MemorySwapMax=0",
            "-p",
            "CPUQuota=150%",
            "/usr/bin/env",
            "VJOBS=1",
            f"VMODULES={vmodules_dir}",
            "v",
            "-no-parallel",
            "-cc",
            "gcc",
            "-prod",
            "-cflags",
            "-fno-lto",
            "-o",
            str(bin_path),
            str(bench_src),
        ]
        subprocess.run(cmd_build, cwd=vmodules_dir, check=True)
        out = subprocess.check_output(
            ["taskset", "-c", "0", str(bin_path)],
            text=True,
        )
        print(out.strip())

    py_res = run_python_baseline()
    for k, v in py_res.items():
        print(f"{k}={v:.3f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
