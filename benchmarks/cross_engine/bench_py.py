#!/usr/bin/env python3
"""Reference engines for the vdl cross-engine benchmark.

Same workload as bench_vdl.v on the same fixture:
  read   : CSV -> dataframe
  query  : filter x > 0, group_by grp count/sum/mean of y (nulls skipped)
  sort10 : sort by x desc (stable, nulls last), first 10 ids
Prints CSV lines: engine,phase,rep,ms,checksum
Run under taskset -c 0 with POLARS_MAX_THREADS=1 etc. (see run_all.sh).
"""
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CSV = os.path.join(HERE, "fixture_1e6.csv")
REPS = int(sys.argv[1]) if len(sys.argv) > 1 else 7


def emit(engine, phase, rep, t0, checksum):
    print(f"{engine},{phase},{rep},{(time.perf_counter()-t0)*1000:.3f},{checksum}", flush=True)


def qchecksum(pairs):
    # pairs: iterable of (grp, n, sum_y) -> same format as bench_vdl.v
    parts = sorted(f"{g}:{float(n)}:{float(s):.6f}" for g, n, s in pairs)
    return "|".join(parts)


def run_pandas():
    import pandas as pd

    for rep in range(REPS):
        t0 = time.perf_counter()
        df = pd.read_csv(CSV)
        emit("pandas", "read", rep, t0, f"rows={len(df)}")
    df = pd.read_csv(CSV)
    for rep in range(REPS):
        t0 = time.perf_counter()
        g = (
            df[df.x > 0]
            .groupby("grp")["y"]
            .agg(["count", "sum", "mean"])
            .reset_index()
        )
        emit("pandas", "query", rep, t0, qchecksum(zip(g.grp, g["count"], g["sum"])))
    for rep in range(REPS):
        t0 = time.perf_counter()
        top = df.sort_values("x", ascending=False, kind="stable").head(10)
        emit("pandas", "sort10", rep, t0, "-".join(str(int(v)) for v in top.id))


def run_polars():
    import polars as pl

    for rep in range(REPS):
        t0 = time.perf_counter()
        df = pl.read_csv(CSV)
        emit("polars", "read", rep, t0, f"rows={df.height}")
    df = pl.read_csv(CSV)
    for rep in range(REPS):
        t0 = time.perf_counter()
        g = (
            df.filter(pl.col("x") > 0)
            .group_by("grp")
            .agg(
                pl.col("y").count().alias("n"),
                pl.col("y").sum().alias("sum_y"),
                pl.col("y").mean().alias("mean_y"),
            )
        )
        emit("polars", "query", rep, t0, qchecksum(zip(g["grp"], g["n"], g["sum_y"])))
    for rep in range(REPS):
        t0 = time.perf_counter()
        top = df.sort("x", descending=True, nulls_last=True).head(10)
        emit("polars", "sort10", rep, t0, "-".join(str(int(v)) for v in top["id"]))


def run_duckdb():
    import duckdb

    con = duckdb.connect()
    con.execute("PRAGMA threads=1")
    for rep in range(REPS):
        t0 = time.perf_counter()
        # Materialize into a temp table: comparable to a dataframe read (a
        # lazy view would re-scan the CSV inside the query/sort phases).
        con.execute(f"CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM read_csv('{CSV}', header=true)")
        n = con.execute("SELECT count(*) FROM t").fetchone()[0]
        emit("duckdb", "read", rep, t0, f"rows={n}")
    for rep in range(REPS):
        t0 = time.perf_counter()
        rows = con.execute(
            "SELECT grp, count(y), sum(y) FROM t WHERE x > 0 GROUP BY grp"
        ).fetchall()
        emit("duckdb", "query", rep, t0, qchecksum(rows))
    for rep in range(REPS):
        t0 = time.perf_counter()
        rows = con.execute("SELECT id FROM t ORDER BY x DESC NULLS LAST LIMIT 10").fetchall()
        emit("duckdb", "sort10", rep, t0, "-".join(str(int(r[0])) for r in rows))


if __name__ == "__main__":
    engine = sys.argv[2] if len(sys.argv) > 2 else "all"
    if engine in ("all", "pandas"):
        run_pandas()
    if engine in ("all", "polars"):
        run_polars()
    if engine in ("all", "duckdb"):
        run_duckdb()
