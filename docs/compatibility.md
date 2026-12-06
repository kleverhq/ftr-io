# FTR compatibility

## Reproduce

Run the test suite from the repository root. The dev container includes all required tools. The first run downloads pinned upstream sources and dependencies.

```sh
./dev just test
```

The `test` recipe also runs in CI. The harness prepares the upstream tools and fixtures, runs the external probe cases and all Rust tests, and verifies writer output with the upstream readers. The work directory is `artifacts/interop`. It contains `fixtures/` and the command logs, outputs, and summaries in `raw/`. The upstream cache is `artifacts/upstream`. Producer creation times vary between runs.

The plain and raw LZ4 cases check the actual chunk tags for dictionary, directory, transactions, and relations. The Rust integration tests compare `File` with `Cursor` and assert the catalog, event IDs and ticks, attribute phases and values, and directed edges. The comparator uses a CBOR/LZ4 projection for upstream fixtures. For ftr-io output, it compares the external readers with expected rows defined by the test scenario. It reads the dictionary to match the vector IDs printed by the Python dump. Python assertions must be enabled. The harness builds the Java database and FTR plugin code directly from source and calls the loader and its transaction and attribute decoding paths.

## Matrix

| Producer and profile | ftr-io reader | Rust `ftr_parser` path | Java `FtrDbLoader` | Python `dump_ftr.py` |
| --- | --- | --- | --- | --- |
| MINRES C++, plain and LZ4, float64 and wide unsigned | Pass | Rejects float64 | Rejects float64 | Catalog, events, and attributes match |
| JKU Python, plain, integer Bool and UTF-8 | Pass | Rejects integer Bool | Rejects integer Bool | Catalog, events, and attributes match |
| JKU-derived legacy edges, plain, native CBOR Bool | Pass, both endpoints unlocated | Accepts, edge streams `0 → 0` | Accepts, edge streams `-1 → -1` | Reports the relation chunk |
| ftr-io, plain and LZ4, float32 and all 12 attribute types | Pass | Pass with the timescale caveat below | Pass with the unsigned caveat below | Catalog, events, and attributes match, with dictionary IDs for bit and logic vectors |
| ftr-io, plain and LZ4, float64 `0.1` | Pass | Rejects float64 | Rejects float64 | Catalog, events, and attributes match, with dictionary IDs for bit and logic vectors |
| `ftr_parser` packaged `examples/test.ftr` | Rejects an inverted block header at open (byte 11389) | — | — | — |

The ftr-io writer test uses a timescale exponent of −9, a transaction at ticks 5–20, and a distinct `Time(37)` attribute. Version 0.3.0 of `ftr_parser` returns the original ticks and reports `Timescale::None` for exponent −9. Its bytes API decodes the plain file and fails on the tested LZ4 file with `Incorrect major type!`. Java converts the transaction times to femtoseconds and prints `Time(37)` as the original numeric value. Java prints unsigned `9223372036854775809` as `-9223372036854775807`. ftr-io, Rust `ftr_parser` and the Python dump preserve the positive unsigned value. The float32 profile preserves UTF-8 and leading zeroes in bit and logic vectors in ftr-io, Rust and Java.

The writer scenario expects `precedes` to connect transaction 1 on stream 0 to transaction 0 on stream 1. The `loop` edge points from transaction 1 back to itself. Together the edges distinguish all four relation fields in the Rust and Java output for the float32 profile.

SCViewer's femtosecond conversion is limited by the width of Java `long`. In plain and LZ4 probes at exponent −9, the interval from tick 9223372036854 to tick 9223372036855 collapsed to one displayed time. At exponent −18, the loader showed 1000 ticks as 1000 fs instead of 1 fs. ftr-io preserves the original ticks and exponent.

The Rust oracle compares the global relation list. In ftr_parser 0.3.0 the checked loop appears in that list and in the transaction's outgoing relations. The incoming list omits the same loop in both path and bytes modes.

The legacy derivative retains the transaction IDs. Rust's bytes API returns stream IDs `1 → 1` for the same legacy file. The two transactions are actually on streams `1 → 2`. The Python dump prints stream and generator definitions, transactions, attribute phases, names, types, and values. It logs the presence of the info and relation chunks without printing their contents.

The JKU fixture calls the low-level `FTRWriter` directly and sets valid block bounds. In a separate probe, JKU's `generateFTRFile()` emitted a transaction beyond its block bounds when a call had no return. ftr-io reported a format error when iterating that block. The control file with all calls closed was readable.

## Upstream versions

- [MINRES LWTR4SC `24e7f951`](https://github.com/Minres/LWTR4SC/tree/24e7f951f3c7e372787f91ffb648e51dfb641356) supplies both `ftr_writer.h` and `dump_ftr.py`.
- [JKU Function Lifetime Diagram `3d98b830`](https://github.com/ics-jku/function_lifetime_diagram/tree/3d98b830cf76e4471bf0b5c984e458a19ae19d4a) supplies `fld/ftr_writer.py`.
- [`ftr_parser` 0.3.0](https://docs.rs/crate/ftr_parser/0.3.0) is called with `parse_ftr` and `load_stream_into_memory`. Its Cargo dependencies are locked.
- [MINRES SCViewer `96b248f4`](https://github.com/Minres/SCViewer/tree/96b248f4a1c4903a213381385f8c6f07f58a8f2c) supplies `FtrDbLoader`.
