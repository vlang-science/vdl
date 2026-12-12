#!/usr/bin/env python3
"""Regenerate the PyArrow golden interop fixtures in this directory.

Requires PyArrow (generated with pyarrow 26.0.1). The table is:

    i: int64    [1, -2, None, 4000000000]
    f: float64  [1.5, -0.25, None, 3.0]
    s: string   ["alpha", None, "gamma", ""]
    b: bool     [True, False, None, True]

Files: golden.parquet (plain, no dict), golden_snappy_dict.parquet
(PyArrow defaults), golden.arrow (IPC file), golden.arrows (IPC stream),
golden_multipage.parquet (4000 rows i=0..3999 / s="v{i%7}" written with
data_page_size=256 so each column chunk spans many data pages),
golden_int32_float32{,_dict}.parquet (INT32/FLOAT columns with nulls and
range extremes; vdl widens them losslessly to i64/f64).

The V tests in ../io_test.v assert vdl reads these byte-exactly. The
reverse direction (vdl writes, PyArrow reads) was verified manually with
the same table via io.write_parquet / write_arrow_file /
write_arrow_stream and `to_pydict()` equality; re-run that check here
after regenerating if writer code changes.
"""
import os

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

OUT = os.path.dirname(os.path.abspath(__file__))


def main():
    t = pa.table(
        {
            "i": pa.array([1, -2, None, 4000000000], pa.int64()),
            "f": pa.array([1.5, -0.25, None, 3.0], pa.float64()),
            "s": pa.array(["alpha", None, "gamma", ""], pa.string()),
            "b": pa.array([True, False, None, True], pa.bool_()),
        }
    )
    pq.write_table(
        t, os.path.join(OUT, "golden.parquet"), compression=None, use_dictionary=False
    )
    pq.write_table(t, os.path.join(OUT, "golden_snappy_dict.parquet"))
    with pa.OSFile(os.path.join(OUT, "golden.arrow"), "wb") as sink:
        with ipc.new_file(sink, t.schema) as w:
            w.write_table(t)
    with pa.OSFile(os.path.join(OUT, "golden.arrows"), "wb") as sink:
        with ipc.new_stream(sink, t.schema) as w:
            w.write_table(t)
    multi = pa.table(
        {
            "i": pa.array(list(range(4000)), pa.int64()),
            "s": pa.array([f"v{i % 7}" for i in range(4000)], pa.string()),
        }
    )
    pq.write_table(
        multi,
        os.path.join(OUT, "golden_multipage.parquet"),
        data_page_size=256,
        write_statistics=False,
    )
    narrow = pa.table(
        {
            "i32": pa.array([2147483647, -2147483648, None, -1], pa.int32()),
            "f32": pa.array([1.5, -0.25, None, 16777216.0], pa.float32()),
        }
    )
    pq.write_table(
        narrow,
        os.path.join(OUT, "golden_int32_float32.parquet"),
        compression=None,
        use_dictionary=False,
    )
    pq.write_table(
        narrow, os.path.join(OUT, "golden_int32_float32_dict.parquet")
    )
    print("regenerated goldens in", OUT)


if __name__ == "__main__":
    main()
