#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = ["cbor2==5.6.5", "lz4==4.4.4"]
# ///
"""Prepare, compare, and report the pinned SystemC bus session."""

import argparse
import html
import json
import os
from pathlib import Path
from statistics import geometric_mean, median
import sys
import tempfile

from journal import Journal, body_offset, verify_trace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bench"))
from matrix import append, command, dump, hash_file, load_lines, metadata, prime_file


CODECS = ("plain", "lz4")
WRITERS = ("product", "minres")
READERS = ("product", "reference")
REPEATS = 6
QUERIES = (
    "Find the longest read after opening.",
    "Find the longest write in the same session.",
    "Follow relations to the address and data phases of both operations.",
)
TIMES = (
    "first_answer_ns",
    "switch_to_write_ns",
    "expand_phases_ns",
    "session_ns",
)


def writer_binary(build, side):
    return build / "bin" / ("bus_writer" if side == "product" else "bus_minres")


def write_trace(log, build, writer, codec, journal, trace):
    prime_file(journal)
    ns, rss = map(int, command(log, [writer_binary(build, writer), codec, journal, trace]).split())
    return {"session_ns": ns, "peak_rss_kib": rss, "bytes": trace.stat().st_size}


def read_trace(log, build, side, trace, expected):
    prime_file(trace)
    timing, *answer = command(log, [build / "bin/bus_reader", side, trace]).splitlines()
    metrics = dict(zip((*TIMES, "peak_rss_kib"), map(int, timing.split()), strict=True))
    if metrics["session_ns"] != sum(metrics[key] for key in TIMES[:-1]):
        raise ValueError(f"{side}: reader interval totals do not match")
    decoded = []
    for row in answer:
        label, *values = row.split("\t")
        decoded.append([label, *map(int, values)])
    if decoded != expected:
        raise ValueError(f"{side} on {trace}: expected {expected}, got {decoded}")
    return {**metrics, "answer": decoded}


def describe(path):
    return {"name": path.name, "sha256": hash_file(path), "bytes": path.stat().st_size}


def prepare(work):
    journal_path = work / "journal.tsv"
    journal = Journal().read(journal_path)
    counts = journal.validate_counts()
    traces = work / "traces"
    traces.mkdir()
    log = work / "prepare-commands.jsonl"
    manifest = {
        "model": "MINRES LWTR4SC 24e7f951, example/lwtr_example.cpp",
        "seed": 1,
        "iterations_per_process": 10_000,
        "timescale_exp": journal.exponent,
        "counts": counts,
        "queries": QUERIES,
        "repeats": REPEATS,
        "journal": describe(journal_path),
        "answers": {writer: journal.answers(writer) for writer in WRITERS},
        "traces": [],
    }
    for writer in WRITERS:
        for codec in CODECS:
            path = traces / f"{writer}-{codec}.ftr"
            write_trace(log, work, writer, codec, journal_path, path)
            verify_trace(journal, writer, codec, path)
            for reader in READERS:
                read_trace(log, work, reader, path, manifest["answers"][writer])
            manifest["traces"].append({"writer": writer, "codec": codec, **describe(path)})
    dump(work / "workload.json", manifest)


def writer_measure(output, build, manifest, journal_path):
    journal = Journal().read(journal_path)
    log = output / "commands.jsonl"
    for codec in CODECS:
        fingerprints = {}
        cell = {"kind": "writer", "codec": codec}
        print(f"writer / {codec}", flush=True)
        for repeat in range(REPEATS + 1):
            order = WRITERS if repeat % 2 else WRITERS[::-1]
            with tempfile.TemporaryDirectory(dir=output, prefix=".trial-") as tmp:
                pending = []
                for position, writer in enumerate(order):
                    trace = Path(tmp) / f"{writer}.ftr"
                    metrics = write_trace(log, build, writer, codec, journal_path, trace)
                    pending.append((position, writer, trace, metrics))
                for position, writer, trace, metrics in pending:
                    offset = (body_offset(trace, manifest["timescale_exp"]) if repeat else
                              verify_trace(journal, writer, codec, trace))
                    digest = hash_file(trace, offset)
                    if not repeat:
                        fingerprints[writer] = digest
                    if digest != fingerprints[writer]:
                        raise ValueError(f"writer body mismatch for {writer}/{codec}, repeat {repeat}")
                    append(output / "raw.jsonl", {
                        **cell, "repeat": repeat, "warmup": repeat == 0,
                        "position": position, "side": writer, "body_sha256": digest, **metrics,
                    })
            append(output / "verified.jsonl", {**cell, "repeat": repeat})


def reader_measure(output, build, work, manifest):
    log = output / "commands.jsonl"
    for item in manifest["traces"]:
        writer, codec = item["writer"], item["codec"]
        trace = work / "traces" / item["name"]
        cell = {"kind": "reader", "writer": writer, "codec": codec}
        print(f"reader / {writer} / {codec}", flush=True)
        for repeat in range(REPEATS + 1):
            order = READERS if repeat % 2 else READERS[::-1]
            for position, reader in enumerate(order):
                metrics = read_trace(log, build, reader, trace, manifest["answers"][writer])
                append(output / "raw.jsonl", {
                    **cell, "repeat": repeat, "warmup": repeat == 0,
                    "position": position, "side": reader, **metrics,
                })
            append(output / "verified.jsonl", {**cell, "repeat": repeat})


def measure(work, build, output, workload_sha256):
    if len(os.sched_getaffinity(0)) != 1:
        raise ValueError("Pin the benchmark to one available CPU before measuring")
    manifest_path = work / "workload.json"
    if hash_file(manifest_path) != workload_sha256:
        raise ValueError(f"workload checksum mismatch: {manifest_path}")
    manifest = json.loads(manifest_path.read_text())
    trace_keys = [(trace["writer"], trace["codec"]) for trace in manifest["traces"]]
    if (sorted(trace_keys) != sorted((writer, codec) for writer in WRITERS for codec in CODECS)
            or tuple(manifest["queries"]) != QUERIES or manifest["repeats"] != REPEATS):
        raise ValueError("the workload must contain all four traces and the fixed session")
    journal_path = work / manifest["journal"]["name"]
    if describe(journal_path) != manifest["journal"]:
        raise ValueError(f"journal checksum mismatch: {journal_path}")
    for item in manifest["traces"]:
        trace = work / "traces" / item["name"]
        if describe(trace) != {key: item[key] for key in ("name", "sha256", "bytes")}:
            raise ValueError(f"trace checksum mismatch: {trace}")
    system = metadata([writer_binary(build, side) for side in WRITERS] + [build / "bin/bus_reader"])
    build_hashes = {name: digest for digest, name in (
        line.split() for line in (build / "binaries.sha256").read_text().splitlines()
    )}
    if system["binaries"] != build_hashes:
        raise ValueError(f"binary checksum mismatch: {build}")
    output.mkdir()
    dump(output / "workload.json", manifest)
    dump(output / "session.json", {
        **system,
        "build": (build / "build.log").read_text(),
        "workload_sha256": workload_sha256,
        "measure_repeats": REPEATS,
    })
    writer_measure(output, build, manifest, journal_path)
    reader_measure(output, build, work, manifest)


def report(output, destination):
    manifest = json.loads((output / "workload.json").read_text())
    raw = load_lines(output / "raw.jsonl")
    verified = load_lines(output / "verified.jsonl")

    def key(row):
        return row["kind"], row.get("writer"), row["codec"], row["repeat"]

    checked = {key(pair) for pair in verified}
    rows = []
    summary = []
    trace_sources = {None: "", "product": " · ftr-io trace", "minres": " · MINRES trace"}
    for kind, writers, sides, times in (("writer", (None,), WRITERS, (TIMES[-1],)),
                                        ("reader", WRITERS, READERS, TIMES)):
        time_ratios = []
        rss_ratios = []
        reference_name = "MINRES LWTR4SC" if kind == "writer" else "ftr_parser 0.3.0"
        for writer in writers:
            for codec in CODECS:
                scope = (kind, writer, codec)
                groups = [{row["side"]: row for row in raw if key(row) == (*scope, repeat)}
                          for repeat in range(1, REPEATS + 1) if (*scope, repeat) in checked]
                if len(groups) != REPEATS or any(set(pair) != set(sides) for pair in groups):
                    raise ValueError(f"incomplete cell: {scope}")
                product, reference = sides
                ratio = median(pair[reference]["session_ns"] / pair[product]["session_ns"] for pair in groups)
                peaks = {side: max(pair[side]["peak_rss_kib"] for pair in groups) for side in sides}
                time_ratios.append(ratio)
                rss_ratios.append(peaks[reference] / peaks[product])
                rows.append(f"<tr><th colspan=\"4\">{kind.capitalize()} · {codec}{trace_sources[writer]}"
                            f" · {reference_name} / ftr-io {ratio:.3f}×</th></tr>")
                for side in sides:
                    memory = peaks[side] / 1024
                    size = groups[0][side]["bytes"] if kind == "writer" else next(
                        trace["bytes"] for trace in manifest["traces"]
                        if trace["writer"] == writer and trace["codec"] == codec
                    )
                    name = "ftr-io" if side == "product" else reference_name
                    durations = []
                    for field in times:
                        ns = [pair[side][field] for pair in groups]
                        label = field.removesuffix("_ns").replace("_", " ")
                        middle = median(ns)
                        divisor, unit = (1e6, "ms") if middle >= 1e6 else (1e3, "µs")
                        durations.append(f"{label}: {middle / divisor:.3f} {unit} "
                                         f"({min(ns) / divisor:.3f}–{max(ns) / divisor:.3f})")
                    rows.append(f"<tr><td>{name}</td><td>{'<br>'.join(durations)}</td>"
                                f"<td>{memory:.2f}</td><td>{size:,}</td></tr>")
        time = geometric_mean(time_ratios)
        rss = geometric_mean(rss_ratios)
        summary.append(f"<tr><td>{kind.capitalize()} vs {reference_name}</td><td>{len(time_ratios)}</td>"
                       f"<td>{(1 / time - 1):+.1%} ({time:.2f}×)</td>"
                       f"<td>{(1 / rss - 1):+.1%} ({rss:.2f}×)</td></tr>")
    raw_text = html.escape(json.dumps(raw, ensure_ascii=False, indent=2))
    hashes = html.escape(json.dumps(manifest, ensure_ascii=False, indent=2))
    destination.write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>FTR bus session benchmark</title>
<style>
:root {{color-scheme: dark}} body {{font: 15px system-ui; margin: 2rem auto; max-width: 62rem; padding: 0 1rem}}
table {{border-collapse: collapse; width: 100%}}
th, td {{padding: .6rem; text-align: left; vertical-align: top; border-bottom: 1px solid #444}}
pre {{overflow: auto}}
</style>
<h1>FTR bus session benchmark</h1>
<h2>Summary</h2>
<p>Changes are for ftr-io relative to the named reference. Ratios divide reference by ftr-io.
The summary uses geometric means of the cell ratios.</p>
<table><thead><tr><th>Comparison</th><th>Cells</th><th>Session time change (ratio)</th>
<th>Peak RSS change (ratio)</th></tr></thead><tbody>{''.join(summary)}</tbody></table>
<h2>Results by trace and codec</h2>
<p>One warm-up and six measured pairs per cell. Each time includes its median and measured range.
Peak RSS is the highest measured process value in each cell.</p>
<table><thead><tr><th>Implementation</th><th>Time (range)</th><th>Peak RSS, MiB</th><th>FTR bytes</th></tr></thead>
<tbody>{''.join(rows)}</tbody></table>
<details><summary>Workload, checksums and expected answers</summary><pre>{hashes}</pre></details>
<details><summary>All raw results and answers</summary><pre>{raw_text}</pre></details>
""", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    prepare_cli = actions.add_parser("prepare")
    prepare_cli.add_argument("work", type=Path)
    measure_cli = actions.add_parser("measure")
    for argument in ("work", "build", "output"):
        measure_cli.add_argument(argument, type=Path)
    measure_cli.add_argument("--workload-sha256", required=True)
    report_cli = actions.add_parser("report")
    report_cli.add_argument("output", type=Path)
    report_cli.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.work.resolve())
    elif args.action == "measure":
        measure(args.work.resolve(), args.build.resolve(), args.output.resolve(), args.workload_sha256)
    else:
        report(args.output, args.destination)


if __name__ == "__main__":
    main()
