# Security Policy

## Supported Versions

Security fixes target the latest release and the `main` branch of `vlang-science/vdl`.

## Scope & Parser Safety

`vdl` ingests untrusted tabular and binary files (CSV, JSONL, Apache Arrow IPC, and Parquet
subset). All readers enforce explicit bounds, magic-byte validation, and integer-range checks and
return V `!` errors instead of panicking or reading out-of-bounds slices.

## Reporting a Vulnerability

Please report suspected vulnerabilities (including parser out-of-bounds reads, integer overflows in
Arrow/Parquet offset handling, or decompression-bomb bounds bypasses) via GitHub's Private
Vulnerability Reporting feature on `https://github.com/vlang-science/vdl/security` rather than in
public issues or pull requests.

Maintainers acknowledge private reports within 72 hours and publish fixes with regression tests.
