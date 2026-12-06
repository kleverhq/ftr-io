# FTR benchmarks

Run the harness in the development container. Install Docker on the host. From the repository root, run:

```sh
./dev just bench
```

The recipe builds the adapters, prepares the inputs, measures five pairs per cell, and generates the English HTML report at `artifacts/bench/report.html`. Use a new run directory for another run, for example `./dev just bench artifacts/bench-2`. Git ignores `artifacts/`. The upstream source cache is in `artifacts/upstream`. If you need CPU affinity, use `./dev taskset -c CPU just bench artifacts/bench-pinned` with a CPU available to the container.

The build uses the MINRES, LZ4, and string-view-lite revisions in `tools/interop/upstream.sh`. It compiles MINRES with GCC `-O3 -DNDEBUG` and uses the pinned LZ4 C source. Both Rust adapters use Cargo's release profile with the benchmark lockfile. The reference reader is `ftr_parser = "=0.3.0"` and uses `parse_ftr(PathBuf)`. Use a clean, fixed source revision for the matrix. The build log records the revision, worktree status, compiler versions, arguments, and binary hashes.

Run a small end-to-end check or regenerate HTML from saved results:

```sh
./dev just bench-smoke
./dev just bench-report artifacts/bench/measurements artifacts/bench/report.html
```

The smoke report is at `artifacts/bench-smoke/report.html`. For a targeted rerun, use `./dev uv run tools/bench/matrix.py measure` with the run directory, `--codec`, `--mb`, `--scenario`, and a new `--output`. Use `bench-report` to render that output as a separate report.

## SystemC bus session

The bus workload uses the pinned MINRES LWTR4SC example. It repeats each of the two test processes 10,000 times with seed 1. Capture uses the native SystemC event order and time resolution. The harness verifies 180,000 parent operations, 360,000 phases, and 360,000 directed relations.

```sh
./dev just bus-prepare artifacts/bus-baseline
./dev sha256sum artifacts/bus-baseline/workload.json
./dev taskset -c CPU just bus-measure artifacts/bus-baseline artifacts/bus-baseline artifacts/bus-before WORKLOAD_SHA256
./dev just bus-build artifacts/bus-candidate
./dev taskset -c CPU just bus-measure artifacts/bus-baseline artifacts/bus-candidate artifacts/bus-after WORKLOAD_SHA256
```

Use the same available CPU for both measurements. Prepare once and keep the workload directory. The manifest freezes the journal, four writer files, expected answers, and file hashes. Preparation verifies every transaction, attribute and relation in the files against the journal. Both reader adapters must produce the expected answers from each file. A new measurement directory holds six measured pairs per cell, one warm-up, exact commands, and an English HTML report.

Writer timing includes API values and handles, the write calls, and close. Journal decoding is outside the timer. Both adapters keep handles or endpoint IDs until end. The journal verifier checks that both endpoints are open at each relation. The Rust adapter interns owned attribute strings by text during replay. The C++ adapter constructs native strings from the same text.

The reader reports time to the first read answer, the next write answer, the phase expansion, and the full session. Ties use the first begin event. Each reader can retain session state. The reference keeps the original relations in its session and uses its public stream-loading API without building unused per-transaction relation lists. Phase answers use those retained relations. ftr-io searches for the target phases in each parent's time window. The journal verifier checks those bounds. The sessions use the same frozen files across revisions.

## Datasets

The fixture generator writes eight streams and one generator per stream. It alternates streams, starts a transaction every ten ticks, and ends it fifteen ticks after it starts. Two adjacent transactions overlap in each pair. The row source stores one little-endian 48-bit pseudorandom address in a 64-bit word per transaction. Transaction identity, stream, start/end ticks, and the four typed attributes follow from row order and address. The timescale exponent is −9. The attributes are begin `addr` (Uint), record `stamp` (Time), record `data` (Uint), and end `response` (Uint). Up to 16 evenly spaced pairs have a directed relation from the first to the second transaction. The fixed edge budget enables large traces with the reference reader, which scans the relation list for each decoded transaction. The relation cases characterize sparse edges.

Calibration targets 1, 10, 100, and 1000 MB (1 MB = 1,000,000 bytes), independently for plain and raw LZ4. MINRES writes each candidate fixture. If its file length is outside ±10% of the target, scale the row count by the ratio of target to actual length and round to a multiple of eight. Each trial is logged. After five unsuccessful attempts the harness stops and reports the missed target. This attempt limit bounds calibration work. A smoke fixture uses an explicit small row count. The fixture and row source are kept with their actual byte lengths and SHA-256 hashes. The producer creation timestamp can change between builds of a fixture.

Both readers use the same MINRES file. Both writers consume the row source for that cell with the same timescale, codec, catalog, typed values, and event order for that scenario. Writer comparisons use the same row count; the resulting bytes can differ with the native chunking and compression implementations. Record both output lengths. MINRES flushes transaction chunks per stream and retains the running minimum start time across flushes of a stream. The reader cases measure these actual headers, including the reduced selectivity of the time bounds on later chunks.

## Scenarios

| Reader | Result |
| --- | --- |
| `catalog` | Stream and generator IDs, names, kinds, stream membership, and maximum declared tick. |
| `scan` | All transactions and their attributes. |
| `stream` | All transactions and their attributes in stream 1. |
| `viewport-cold` | One closed window around the middle of stream 1 after opening a fresh reader. |
| `viewport-repeat` | Sixteen shifted windows on the same reader and stream. |
| `overlap-edge` | Transactions present at a point exactly equal to a transaction's end tick. |
| `addr` | Transactions whose unsigned `addr` satisfies `addr & 1023 == 0`. |
| `txkey` | One transaction and its attributes by exact stream and ID near the middle of the file. |
| `relations` | All named, directed edges with located endpoints. |
| `relation-jump` | The edge by its source ID near the middle, followed by its destination transaction by stream and ID. |

| Writer | Calls |
| --- | --- |
| `dpi` | Begin both transactions, send typed attributes in order, and end them at their recorded ticks. The second end falls between the next pair's begins. The adapter invokes the library calls directly. |
| `dpi-relations` | The same calls, with a directed relation while both source and sink handles are open for each selected pair. |
| `convert` | Submit complete transactions in order. ftr-io uses `write_transaction`. MINRES uses its public start, attribute, and end calls for each complete record. |

The reference path API loads relations during open. It preserves event ticks but returns `Timescale::None` for exponent −9 and exposes neither the creation timestamp nor the minimum declared tick. The catalog result uses the fields both readers expose. Verification checks the raw exponent in the Info chunk outside the timer.

The reference path API loads whole streams. The adapter uses the loaded transactions for subsequent queries and applies the same closed interval and predicates. Native reference loading also computes rows and attaches relations. These fields are ignored in the projected result. ftr-io uses its stream and overlap filters and can reuse fully validated rows from a small block for later windows. Its internal reuse budget is four slots of up to 512 KiB each. There is no client-side cache. On all-stream queries the reference releases the records after each stream through its public API. The vector capacity can remain allocated. A measured comparison includes these native differences. It does not isolate a decoder, index, or compression kernel.

MINRES is a C++ writer with caller-assigned IDs and no complete-record method. The adapter has no extra simulation layer for ftr-io handles, validates both files outside timing, and permits different numeric starting IDs and catalog IDs. The writer comparison covers native library entry points, not a simulator or DPI bridge.

## Timing, memory, and checks

- Use a fresh process for every side of every pair. Prime the input by reading it sequentially to EOF immediately before each process. This applies to FTR inputs for readers and row inputs for writers. The method controls the priming operation. OS page residency can still vary. A cold viewport uses a fresh reader with a primed file.
- Reader timing starts before open and includes the scenario and its count/checksum. Results use the same order-independent multiset digest and retain attribute order within each record. The digest includes the stream, ID, generator, both ticks, and every projected attribute name, phase, type, and value or both directed endpoints and the relation name. Repeated viewport results include the count and checksum for each window in query order. Destruction of the reader is outside timing.
- Writer timing includes output creation, metadata, transaction and relation calls, finish, and close. A native C++ buffered file stream is compared with Rust's 8 KiB `BufWriter<File>`; both write to regular files in the same directory and neither calls `fsync`. Each adapter reads and unpacks batches of 4096 addresses outside the timer and builds the library call arguments from the same row fields inside it. The reported writer time is the sum of open, batch processing, and close intervals. Input generation, validation, file length checks, and logging run outside timing.
- Peak RSS comes from `VmHWM` in the benchmark process just after timing, in KiB. It includes process startup, retained reader data, or writer staging. Take the largest peak across measured repeats per backend. At 1000 MB, inspect `catalog`, `viewport-repeat`, and `relation-jump` for both codecs. Also retain RSS for other scenarios. The harness stops and logs an unsuccessful process exit, including an out-of-memory kill. Missing pairs cannot produce a verdict.
- During preparation, verify the MINRES fixture with the reference path API against the source rows. For measurement, a single Rust pass over the source rows computes the expected count and digest for all reader scenarios once per selected dataset. Both reader results must match these expectations for every repeat and for each viewport window. For the first writer pair in each cell, verify each output file with the reference path API against the source rows. This checks catalog mapping, unique sequential identity, ticks, typed attributes, relation direction and endpoints, and maximum declared tick. For every writer output, verify the Info shape, exact timescale, and codec of each dictionary, directory, transaction, and relation chunk. Hash the bytes after Info with SHA-256. Each measured file must match the digest of the independently verified warm-up file from the same writer. Creation time can vary between files. Record validation before counting a pair as measured.
- Run a discarded warm-up pair per cell, then at least three measured pairs (default five). Run sequentially. Start the warm-up with the reference, then alternate which side goes first. Keep affinity, host load, filesystem, and toolchain consistent. The report includes the recorded platform, CPU, affinity, and memory snapshot.

## Results and decision rule

`datasets.json` contains fixture paths, row counts, actual bytes, and source hashes. `calibration.jsonl` contains every calibration attempt. `prepare-commands.jsonl` and `commands.jsonl` contain exact child arguments, output, times, and exit status. `raw.jsonl` contains every timed process, including warm-ups, with its time, peak RSS and actual byte count. Reader rows include the count and checksum. `verified.jsonl` marks the pairs that passed checks and stores each writer's verified body digest. The output files from writer trials are temporary. Keep the fixture directory, build log, and full result directory with the HTML.

The summary compares the reader with `ftr_parser` and the writer with MINRES LWTR4SC. It gives each complete cell equal weight, including noisy and inconclusive cells. For each role, it takes the geometric mean of the per-cell speed ratios and of the ratios of reference peak RSS to ftr-io peak RSS. The percentages show the change in ftr-io time or memory relative to the reference. The highest peak RSS for each side can come from a different cell. The summary excludes warm-ups and smoke runs.

The report shows the session's selected scenarios, codecs, and target sizes. For each side, show median, minimum and maximum time, actual bytes, and maximum peak RSS. The speed ratio is the median of paired reference time divided by ftr-io time. A cell is noisy if either side's median absolute deviation exceeds 5% of its median. Otherwise ftr-io wins when every pair has a ratio above 1.05, and loses when every ratio is below 1/1.05. Other complete cells are inconclusive. Incomplete cells and smoke runs have no speed verdict. Keep the per-cell data when investigating a reproducible loss or repeating a noisy cell.
