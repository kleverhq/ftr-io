# ftr-io

Rust library for reading and writing FTR transaction traces.

- Read transactions by stream and time window.
- Write complete or overlapping transactions in plain or raw LZ4 chunks.

## Installation

```sh
cargo add ftr-io
```

## Performance

- Reader vs. `ftr_parser` 0.3.0 — **2.82× as fast**, **93.6% lower peak RSS**.
- Writer vs. MINRES LWTR4SC C++ — **1.11× as fast**, **41.7% lower peak RSS**.

Geometric means across 104 benchmark cells with synthetic 1–1,000 MB traces and a limited set of scenarios. [Benchmark guide](docs/benchmarking.md)

## Compatibility

- Reader fixtures — MINRES LWTR4SC (plain and raw LZ4) and the JKU Function Lifetime Diagram low-level writer (plain).
- Writer fixtures with float32 attributes — plain and raw LZ4 checked with `ftr_parser` (path API), MINRES SCViewer, and `dump_ftr.py`. The tested Rust and Java readers reject float64.

[Compatibility limits](docs/compatibility.md) · [FTR profile](docs/format.md)

## Development

- `./dev just ci` — project checks in Docker.
- `./dev just bench` — benchmark and generate the HTML report in Docker.

[Development guide](docs/development.md) · [Contributing](https://github.com/kleverhq/ftr-io/blob/main/CONTRIBUTING.md)
