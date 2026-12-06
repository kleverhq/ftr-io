# ftr-io

Rust library for reading and writing FTR transaction traces.

The reader filters transaction chunks by stream and time window. The writer accepts complete and overlapping transactions in plain or raw LZ4 chunks.

In a 104-cell benchmark with 1–1,000 MB traces, the reader was **2.82× as fast** as `ftr_parser` 0.3.0 with **93.6% lower peak RSS**. The writer was **1.11× as fast** as the MINRES LWTR4SC C++ writer with **41.7% lower peak RSS**. These figures use geometric means of per-cell ratios. See the [benchmark guide](docs/benchmarking.md).

The reader was tested with plain and raw LZ4 traces from MINRES LWTR4SC and plain traces from JKU Function Lifetime Diagram. Writer output in both modes was checked with `ftr_parser`, MINRES SCViewer, and `dump_ftr.py`. See the [compatibility matrix](docs/compatibility.md) for limits on attribute types and time handling.

With Docker, run `./dev just ci` for project checks and `./dev just bench` for benchmarks. See the [development guide](docs/development.md) and [FTR profile](docs/format.md).
