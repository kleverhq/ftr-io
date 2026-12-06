# ftr-io

Rust library for reading and writing FTR transaction traces.

The reader filters transaction chunks by stream and time window. The writer accepts complete and overlapping transactions in plain or raw LZ4 chunks.

With Docker, run `./dev just ci` for project checks and `./dev just bench` for benchmarks. See the [development guide](docs/development.md), [benchmark guide](docs/benchmarking.md), [FTR profile](docs/format.md), and [compatibility matrix](docs/compatibility.md).
