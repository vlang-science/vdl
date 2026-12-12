#!/usr/bin/env python3
"""Summarize bench-vdl raw CSV lines into median/IQR per engine+phase.

Also verifies that every engine produced the identical checksum per phase;
exits non-zero on any mismatch.
"""
import csv
import json
import statistics
import sys
from collections import defaultdict

raw_path, out_path = sys.argv[1], sys.argv[2]
times = defaultdict(list)
checks = defaultdict(set)
with open(raw_path) as f:
    for row in csv.reader(f):
        if len(row) < 4:
            continue
        engine = "vdl" if row[0] in ("read", "query", "sort10") else row[0]
        if engine != "vdl" and len(row) < 5:
            continue
        phase = row[0] if engine == "vdl" else row[1]
        ms = float(row[2] if engine == "vdl" else row[3])
        checksum = ",".join(row[3:]) if engine == "vdl" else ",".join(row[4:])
        times[(engine, phase)].append(ms)
        checks[phase].add(checksum)

bad = {p: c for p, c in checks.items() if len(c) != 1}
if bad:
    print("CHECKSUM MISMATCH:", bad, file=sys.stderr)
    sys.exit(1)

summary = {}
for (engine, phase), vals in sorted(times.items()):
    vals = sorted(vals)
    q = statistics.quantiles(vals, n=4, method="inclusive")
    summary.setdefault(engine, {})[phase] = {
        "reps": len(vals),
        "median_ms": round(statistics.median(vals), 3),
        "iqr_ms": round(q[2] - q[0], 3),
        "min_ms": vals[0],
        "max_ms": vals[-1],
    }
with open(out_path, "w") as f:
    json.dump({"checksums_identical": True, "engines": summary}, f, indent=2)
print(json.dumps(summary, indent=2))
