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
range extremes; vdl widens them losslessly to i64/f64), and the Data Page
V2 fixtures golden_v2_{snappy,gzip,lz4_raw}.parquet (same 8-row typed
table, V2 pages across codecs), golden_v2_plain_multipage.parquet (400 rows
written with data_page_size=96 so V2 pages repeat within a chunk), and
golden_v2_all_null.parquet (an all-null column whose compressed V2 values
section is empty), golden_delta_binary_packed.parquet (INT32/INT64 with
DELTA_BINARY_PACKED across several blocks and one null), and
golden_delta_byte_array.parquet (the same string column written with
DELTA_BYTE_ARRAY and DELTA_LENGTH_BYTE_ARRAY), golden_int96_timestamp.parquet
(deprecated INT96 timestamps, read back as i64 nanoseconds), and
golden_byte_stream_split.parquet (BYTE_STREAM_SPLIT over f64/f32/i64/i32),
and golden_flba{,_dict}.parquet (FIXED_LEN_BYTE_ARRAY, plain and dictionary),
golden_v2_required.parquet (REQUIRED columns in V2 pages).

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
    v2 = pa.table(
        {
            "i": pa.array([1, -2, None, 4000000000, 5, None, 7, 8], pa.int64()),
            "f": pa.array([1.5, -0.25, None, 3.0, 5.5, None, 7.25, 8.0], pa.float64()),
            "s": pa.array(["alpha", None, "gamma", "", "e", None, "g", "h"], pa.string()),
            "b": pa.array([True, False, None, True, False, None, True, False], pa.bool_()),
        }
    )
    for name, compression, use_dictionary in [
        ("golden_v2_snappy.parquet", "snappy", True),
        ("golden_v2_gzip.parquet", "gzip", False),
        ("golden_v2_lz4_raw.parquet", "lz4", False),
    ]:
        pq.write_table(
            v2,
            os.path.join(OUT, name),
            data_page_version="2.0",
            compression=compression,
            use_dictionary=use_dictionary,
            write_statistics=False,
        )
    v2_multi = pa.table(
        {
            "i": pa.array(list(range(400)), pa.int64()),
            "s": pa.array([f"v{i % 5}" for i in range(400)], pa.string()),
        }
    )
    pq.write_table(
        v2_multi,
        os.path.join(OUT, "golden_v2_plain_multipage.parquet"),
        data_page_version="2.0",
        compression=None,
        use_dictionary=False,
        data_page_size=96,
        write_statistics=False,
    )
    all_null = pa.table({"n": pa.array([None] * 8, pa.int64())})
    pq.write_table(
        all_null,
        os.path.join(OUT, "golden_v2_all_null.parquet"),
        data_page_version="2.0",
        compression="zstd",
        write_statistics=False,
    )
    # Delta encodings: 300 values force several 128-value blocks plus a
    # partial last block, and the nulls make the encoded stream shorter than
    # the logical row count.
    n = 300
    ints = [(i * 37) - 5000 for i in range(n)]
    ints[7] = None
    i64_wide = []
    i32_wrap = []
    for i in range(n):
        if i % 2 == 0:
            i64_wide.append((1 << 62) - i * 123456789123)
        else:
            i64_wide.append(-(1 << 62) + i * 987654321987)
        u = (i * 2654435761) % (1 << 32)
        i32_wrap.append(u - (1 << 32) if u >= (1 << 31) else u)
    delta_int = pa.table(
        {
            "i64": pa.array(ints, pa.int64()),
            "i32": pa.array(ints, pa.int32()),
            "i64_wide": pa.array(i64_wide, pa.int64()),
            "i32_wrap": pa.array(i32_wrap, pa.int32()),
        }
    )
    pq.write_table(
        delta_int,
        os.path.join(OUT, "golden_delta_binary_packed.parquet"),
        compression=None,
        use_dictionary=False,
        column_encoding={
            "i64": "DELTA_BINARY_PACKED",
            "i32": "DELTA_BINARY_PACKED",
            "i64_wide": "DELTA_BINARY_PACKED",
            "i32_wrap": "DELTA_BINARY_PACKED",
        },
        write_statistics=False,
    )
    strs = [f"prefix_{i % 17}_{'x' * (i % 23)}" for i in range(n)]
    strs[3] = None
    delta_str = pa.table(
        {
            "dba": pa.array(strs, pa.string()),
            "dlba": pa.array(strs, pa.string()),
        }
    )
    pq.write_table(
        delta_str,
        os.path.join(OUT, "golden_delta_byte_array.parquet"),
        compression=None,
        use_dictionary=False,
        column_encoding={
            "dba": "DELTA_BYTE_ARRAY",
            "dlba": "DELTA_LENGTH_BYTE_ARRAY",
        },
        write_statistics=False,
    )
    # INT96 is the deprecated timestamp representation; vdl returns its
    # columns as i64 nanoseconds since the Unix epoch.
    int96 = pa.table(
        {
            "ts": pa.array(
                [0, 1577836800123456789, -2208988800000000000],
                pa.timestamp("ns"),
            ),
        }
    )
    pq.write_table(
        int96,
        os.path.join(OUT, "golden_int96_timestamp.parquet"),
        use_deprecated_int96_timestamps=True,
        compression=None,
        use_dictionary=False,
        write_statistics=False,
    )
    # BYTE_STREAM_SPLIT for every numeric physical type vdl maps.
    bss = pa.table(
        {
            "f64": pa.array([1.5, -0.25, 3.0, None, 1e300], pa.float64()),
            "f32": pa.array([1.5, -0.25, 3.0, None, 2.0], pa.float32()),
            "i64": pa.array([1, -2, 3, None, 4000000000], pa.int64()),
            "i32": pa.array([1, -2, 3, None, 2147483647], pa.int32()),
        }
    )
    pq.write_table(
        bss,
        os.path.join(OUT, "golden_byte_stream_split.parquet"),
        compression="zstd",
        use_dictionary=False,
        column_encoding={
            "f64": "BYTE_STREAM_SPLIT",
            "f32": "BYTE_STREAM_SPLIT",
            "i64": "BYTE_STREAM_SPLIT",
            "i32": "BYTE_STREAM_SPLIT",
        },
        write_statistics=False,
    )
    # FIXED_LEN_BYTE_ARRAY, plain and dictionary encoded. vdl exposes the raw
    # bytes in a string column.
    flba = pa.table(
        {
            "fixed": pa.array([b"abcd", b"wxyz", None, b"\x00\x01\x02\x03"], pa.binary(4)),
        }
    )
    pq.write_table(
        flba,
        os.path.join(OUT, "golden_flba.parquet"),
        compression=None,
        use_dictionary=False,
        write_statistics=False,
    )
    pq.write_table(flba, os.path.join(OUT, "golden_flba_dict.parquet"))
    # REQUIRED (non-nullable) columns in Data Page V2: no definition levels.
    required_schema = pa.schema(
        [
            pa.field("i", pa.int64(), nullable=False),
            pa.field("s", pa.string(), nullable=False),
        ]
    )
    required = pa.Table.from_arrays(
        [pa.array([1, 2, 3, 4], pa.int64()), pa.array(["a", "b", "c", "d"], pa.string())],
        schema=required_schema,
    )
    pq.write_table(
        required,
        os.path.join(OUT, "golden_v2_required.parquet"),
        data_page_version="2.0",
        compression="snappy",
        write_statistics=False,
    )
    print("regenerated goldens in", OUT)


if __name__ == "__main__":
    main()
