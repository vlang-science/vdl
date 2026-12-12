#!/usr/bin/env python3
"""Deterministic 1e6-row fixture for the vdl cross-engine benchmark.

Writes bench-vdl/fixture_1e6.csv and fixture_1e6.parquet with columns:
  id  int64   0..n-1
  grp string  one of 8 groups g0..g7 (i % 8)
  x   float64 sin-based pseudo-signal in [-1, 1]
  y   float64 deterministic hash-like values; ~1% empty (null) in CSV
No RNG: every value is a pure function of the row index, so the fixture is
bit-reproducible and every engine reads identical input.
"""
import math
import os

N = 1_000_000
OUT = os.path.dirname(os.path.abspath(__file__))


def rows():
    for i in range(N):
        x = math.sin(i * 0.001) * math.cos(i * 0.00013)
        y = ((i * 2654435761) % 100000) / 100.0
        yield i, "g%d" % (i % 8), x, (None if i % 97 == 0 else y)


def main():
    csv_path = os.path.join(OUT, "fixture_1e6.csv")
    with open(csv_path, "w") as f:
        f.write("id,grp,x,y\n")
        for i, g, x, y in rows():
            f.write(f"{i},{g},{x:.10f},{'' if y is None else f'{y:.2f}'}\n")
    print("wrote", csv_path, os.path.getsize(csv_path))

    import pyarrow as pa
    import pyarrow.parquet as pq

    ids, grps, xs, ys = [], [], [], []
    for i, g, x, y in rows():
        ids.append(i)
        grps.append(g)
        xs.append(x)
        ys.append(y)
    table = pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "grp": pa.array(grps, pa.string()),
            "x": pa.array(xs, pa.float64()),
            "y": pa.array(ys, pa.float64()),
        }
    )
    pq_path = os.path.join(OUT, "fixture_1e6.parquet")
    pq.write_table(table, pq_path)
    print("wrote", pq_path, os.path.getsize(pq_path))


if __name__ == "__main__":
    main()
