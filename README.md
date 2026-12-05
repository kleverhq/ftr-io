# ftr-io

Rust library for reading and writing FTR transaction traces.

The reader filters transaction chunks by stream and time window. The writer accepts complete and overlapping transactions in plain or raw LZ4 chunks.

Run `./dev just ci` with Docker and the Dev Container CLI. See the [development guide](docs/development.md), [FTR profile](docs/format.md) and [compatibility matrix](docs/compatibility.md).
