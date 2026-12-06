#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = []
# ///
import argparse
from datetime import datetime, timezone
import hashlib
import html
import json
import os
from pathlib import Path
import platform
import shutil
from statistics import geometric_mean, median
import tempfile

CODECS = ("plain", "lz4")
SIZES = (1, 10, 100, 1000)
READ = {
    "catalog": "Catalog and last tick. ftr_parser also loads relations during open.",
    "scan": "All transactions and attributes. The reference loads and releases records one stream at a time.",
    "stream": "All transactions in one stream.",
    "viewport-cold": "First window after opening the reader. The reference loads the entire stream.",
    "viewport-repeat": "Sixteen shifted windows. The reference reuses the loaded stream.",
    "overlap-edge": "A point at the end tick of a transaction.",
    "addr": "Transactions whose address satisfies addr & 1023 == 0.",
    "txkey": "Lookup by stream and transaction ID near the middle of the trace.",
    "relations": "All directed relations. Timing includes opening the reader for both implementations.",
    "relation-jump": "Find a relation by source, then read the destination transaction.",
}
WRITE = {
    "dpi": "Two overlapping transactions with typed attributes.",
    "dpi-relations": "Two overlapping transactions with typed attributes and relations between open transactions.",
    "convert": "Write complete transactions. MINRES uses begin, attribute, and end calls.",
}
REFERENCES = {
    "Reader": "ftr_parser 0.3.0 (Rust path API)",
    "Writer": "MINRES LWTR4SC (C++ FTR writer)",
}


def append(path, row):
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(row, ensure_ascii=False) + "\n")


def dump(path, value):
    with path.open("x", encoding="utf-8") as file:
        json.dump(value, file, ensure_ascii=False, indent=2)
        file.write("\n")


def now():
    return datetime.now(timezone.utc).isoformat()


def command(log, argv):
    argv = [str(arg) for arg in argv]
    started = now()
    with tempfile.TemporaryFile() as output:
        pid = os.posix_spawn(
            argv[0],
            argv,
            os.environ,
            file_actions=[
                (os.POSIX_SPAWN_DUP2, output.fileno(), 1),
                (os.POSIX_SPAWN_DUP2, output.fileno(), 2),
            ],
        )
        _, status, usage = os.wait4(pid, 0)
        output.seek(0)
        result = output.read().decode(errors="replace").strip()
    exit_code = os.waitstatus_to_exitcode(status)
    append(log, {
        "argv": argv, "start_utc": started, "end_utc": now(),
        "exit": exit_code, "output": result, "wait4_max_rss_kib": usage.ru_maxrss,
    })
    if exit_code:
        raise RuntimeError(f"exit {exit_code} from {argv}: {result}")
    return result


def hash_file(path, offset=0):
    with path.open("rb") as file:
        file.seek(offset)
        return hashlib.file_digest(file, "sha256").hexdigest()


def verify_envelope(path, codec):
    with path.open("rb") as file:
        def argument(major):
            token = file.read(1)
            if not token or token[0] >> 5 != major:
                raise ValueError(f"{path}: expected CBOR major type {major} at {file.tell()}")
            value = token[0] & 31
            if value < 24:
                return value
            if value > 27:
                raise ValueError(f"{path}: expected definite CBOR argument at {file.tell()}")
            width = 1 << (value - 24)
            data = file.read(width)
            if len(data) != width:
                raise ValueError(f"{path}: truncated CBOR argument")
            return int.from_bytes(data, "big")

        def skip_payload(length):
            if file.tell() + length >= size:
                raise ValueError(f"{path}: truncated FTR payload")
            file.seek(length, os.SEEK_CUR)

        size = os.fstat(file.fileno()).st_size
        if file.read(5) != bytes.fromhex("d9d9f79fc6"):
            raise ValueError(f"{path}: unexpected FTR envelope")
        length = argument(2)
        body_offset = file.tell() + length
        if length < 3 or file.read(3) != b"\x82\x28\xc1":
            raise ValueError(f"{path}: expected timescale -9")
        argument(0)  # Integral creation epoch in the benchmark writers.
        if file.tell() != body_offset:
            raise ValueError(f"{path}: unexpected Info length")
        expected_lz4 = int(codec == "lz4")
        while True:
            offset = file.tell()
            token = file.read(1)
            if token == b"\xff" and file.tell() == size:
                return body_offset
            if not token or not 0xc8 <= token[0] <= 0xcf:
                raise ValueError(f"{path}: unexpected FTR chunk tag at {offset}")
            tag = token[0] - 0xc0
            if tag % 2 != expected_lz4:
                raise ValueError(f"{path}: expected {codec} codec for chunk tag {tag} at {offset}")
            fields = (3 if tag in (12, 13) else 0) + expected_lz4
            if fields and argument(4) != fields + 1:
                raise ValueError(f"{path}: unexpected FTR chunk array length at {offset}")
            for _ in range(fields):
                argument(0)
            skip_payload(argument(2))


def prepare(args):
    run = args.work
    suite = run / args.suite
    suite.mkdir()
    log = suite / "prepare-commands.jsonl"
    calibration = suite / "calibration.jsonl"
    datasets = []
    sizes = [args.mb] if args.mb else SIZES
    for codec in args.codec or CODECS:
        for mb in sizes:
            target = mb * 1_000_000
            count = args.smoke_rows or max(8, round(target / (55 if codec == "plain" else 45) / 8) * 8)
            stem = f"{codec}-{mb}mb"
            with tempfile.TemporaryDirectory(dir=suite, prefix=f".{stem}-") as tmp:
                rows = Path(tmp) / "rows.bin"
                fixture = Path(tmp) / "fixture.ftr"
                for attempt in range(1, 6):
                    command(log, [run / "bin/reference", "inputs", rows, count])
                    command(log, [run / "bin/minres", "dpi-relations", codec, rows, fixture, count])
                    size = fixture.stat().st_size
                    append(calibration, {
                        "codec": codec, "target_mb": mb, "attempt": attempt,
                        "rows": count, "reader_bytes": size,
                    })
                    if args.smoke_rows or abs(size - target) <= target / 10:
                        break
                    count = max(8, round(count * target / size / 8) * 8)
                    rows.unlink()
                    fixture.unlink()
                else:
                    raise RuntimeError(f"{stem}: calibration missed ±10% after five attempts")
                verify_envelope(fixture, codec)
                command(log, [run / "bin/reference", "verify", fixture, rows, count, "edges"])
                data = {
                    "codec": codec, "target_mb": mb, "rows": count,
                    "input": f"{stem}.bin", "fixture": f"{stem}.ftr",
                    "input_bytes": rows.stat().st_size, "reader_bytes": size,
                    "input_sha256": hash_file(rows), "fixture_sha256": hash_file(fixture),
                }
                rows.rename(suite / data["input"])
                fixture.rename(suite / data["fixture"])
                datasets.append(data)
    dump(suite / "datasets.json", {"smoke": bool(args.smoke_rows), "datasets": datasets})


def metadata(binaries):
    cpu_model = next(
        (line.partition(":")[2].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
         if line.startswith("model name")),
        platform.machine(),
    )
    return {
        "start_utc": now(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpu": cpu_model,
        "affinity": sorted(os.sched_getaffinity(0)),
        "meminfo": Path("/proc/meminfo").read_text().splitlines()[:5],
        "binaries": {binary.name: hash_file(binary) for binary in binaries},
    }


def prime_file(path):
    with path.open("rb", buffering=0) as file:
        buffer = bytearray(1024 * 1024)
        while file.readinto(buffer):
            pass


def reader_result(fields):
    count, checksum, *windows = fields
    result = {"count": int(count), "checksum": checksum}
    if windows:
        result["windows"] = [
            {"count": int(count), "checksum": checksum}
            for count, checksum in zip(windows[::2], windows[1::2], strict=True)
        ]
    return result


def expected_readers(log, binary, rows, count):
    expected = {}
    for line in command(log, [binary, "expected", rows, count]).splitlines():
        scenario, *fields = line.split()
        expected[scenario] = reader_result(fields)
    return expected


def trial(log, binaries, data, suite, scenario, side, output):
    count = data["rows"]
    if scenario in READ:
        result = command(log, [binaries[side]["read"], "read", scenario, suite / data["fixture"], count])
        ns, rss, *fields = result.split()
        return {"ns": int(ns), "peak_rss_kib": int(rss), **reader_result(fields)}
    else:
        codec = data["codec"]
        argv = [binaries[side]["write"]]
        if side == "product":
            argv.append("write")
        ns, rss = command(log, [*argv, scenario, codec, suite / data["input"], output, count]).split()
        return {"ns": int(ns), "peak_rss_kib": int(rss)}


def measure(args):
    root = args.work
    suite = root / args.suite
    dataset_info = json.loads((suite / "datasets.json").read_text())
    output = root / args.output
    output.mkdir()
    shutil.copyfile(suite / "datasets.json", output / "datasets.json")
    log = output / "commands.jsonl"
    binaries = {
        "product": {"read": root / "bin/product", "write": root / "bin/product"},
        "reference": {"read": root / "bin/reference", "write": root / "bin/minres"},
    }
    dataset_list = [
        data for data in dataset_info["datasets"]
        if (not args.codec or data["codec"] in args.codec) and (not args.mb or data["target_mb"] == args.mb)
    ]
    scenarios = list(dict.fromkeys(args.scenario)) if args.scenario else [*READ, *WRITE]
    if not dataset_list:
        raise ValueError("the selection contains no prepared dataset")
    if args.repeats < 3 and not dataset_info["smoke"]:
        raise ValueError("the matrix requires at least three measured pairs")
    dump(output / "session.json", {
        **metadata(sorted({path for role in binaries.values() for path in role.values()})),
        "suite": str(suite), "repeats": args.repeats, "scenarios": scenarios,
        "selection": [[data["codec"], data["target_mb"]] for data in dataset_list],
        "smoke": dataset_info["smoke"],
    })
    shutil.copyfile(root / "build.log", output / "build.log")
    for data in dataset_list:
        for name in ("input", "fixture"):
            if hash_file(suite / data[name]) != data[f"{name}_sha256"]:
                raise ValueError(f"hash mismatch for {suite / data[name]}")
        if any(scenario in READ for scenario in scenarios):
            expected = expected_readers(
                log, binaries["reference"]["read"], suite / data["input"], data["rows"]
            )
        for scenario in scenarios:
            codec, mb = data["codec"], data["target_mb"]
            print(f"{codec}/{mb} MB/{scenario}", flush=True)
            writer_fingerprints = {}
            for repeat in range(args.repeats + 1):
                order = ["reference", "product"] if repeat % 2 == 0 else ["product", "reference"]
                source_file = data["fixture" if scenario in READ else "input"]
                with tempfile.TemporaryDirectory(dir=output, prefix=".trial-") as tmp:
                    pair = []
                    for position, side in enumerate(order):
                        prime_file(suite / source_file)
                        trace = Path(tmp) / f"{side}.ftr"
                        metrics = trial(log, binaries, data, suite, scenario, side, trace)
                        row = {
                            "codec": codec, "target_mb": mb, "scenario": scenario,
                            "repeat": repeat, "warmup": repeat == 0, "side": side, "position": position,
                            "rows": data["rows"], **metrics,
                        }
                        row["bytes"] = data["reader_bytes"] if scenario in READ else trace.stat().st_size
                        append(output / "raw.jsonl", row)
                        pair.append(row)
                    verification = {
                        "codec": codec, "target_mb": mb, "scenario": scenario, "repeat": repeat,
                    }
                    if scenario in READ:
                        wanted = expected[scenario]
                        for row in pair:
                            actual = {field: row[field] for field in ("count", "checksum")}
                            if "windows" in row:
                                actual["windows"] = row["windows"]
                            if actual != wanted:
                                raise ValueError(
                                    f"reader result mismatch for {codec}/{mb} MB/{scenario}, "
                                    f"{row['side']} repeat {repeat}: expected {wanted}, got {actual}"
                                )
                    else:
                        for side in order:
                            trace = Path(tmp) / f"{side}.ftr"
                            body_offset = verify_envelope(trace, codec)
                            fingerprint = hash_file(trace, body_offset)
                            if repeat == 0:
                                command(log, [
                                    binaries["reference"]["read"], "verify", trace, suite / data["input"],
                                    data["rows"], "edges" if scenario == "dpi-relations" else "none",
                                ])
                                writer_fingerprints[side] = fingerprint
                            elif fingerprint != writer_fingerprints[side]:
                                raise ValueError(
                                    f"writer body mismatch for {codec}/{mb} MB/{scenario}, "
                                    f"{side} repeat {repeat}"
                                )
                        verification["writer_body_sha256"] = dict(writer_fingerprints)
                    append(output / "verified.jsonl", verification)


def load_lines(path):
    if path.exists():
        return [json.loads(line) for line in path.read_text().splitlines()]
    return []


def verdict(pairs, smoke):
    if smoke:
        return "Smoke"
    if len(pairs) < 3:
        return "No data" if not pairs else "Incomplete"
    series = [[pair[side]["ns"] for pair in pairs] for side in ("product", "reference")]
    for values in series:
        center = median(values)
        if median(abs(value - center) for value in values) / center > 0.05:
            return "Noisy"
    ratios = [ref / product for product, ref in zip(*series)]
    if min(ratios) > 1.05:
        return "Win"
    if max(ratios) < 1 / 1.05:
        return "Loss"
    return "Inconclusive"


def peak_rss(side, pairs):
    return max(pair[side]["peak_rss_kib"] for pair in pairs)


def comparison_rows(cells_by_role):
    def relative_change(ratio):
        change = (1 - 1 / ratio) * 100
        direction = "lower" if change >= 0 else "higher"
        return f"{ratio:.2f}×<br>{abs(change):.1f}% {direction}"

    rows = []
    for role, reference in REFERENCES.items():
        cells = cells_by_role[role]
        prefix = f"<tr><th scope=\"row\">{role}</th><td>{reference}</td><td>{len(cells)}</td>"
        if not cells:
            rows.append(f'{prefix}<td colspan="3">—</td></tr>')
            continue
        time_ratio = geometric_mean(speed for speed, _, _ in cells)
        rss_ratio = geometric_mean(ref / product for _, product, ref in cells)
        product_peak = max(product for _, product, _ in cells) / 1024
        ref_peak = max(ref for _, _, ref in cells) / 1024
        rows.append(
            f"{prefix}<td>{relative_change(time_ratio)}</td><td>{relative_change(rss_ratio)}</td>"
            f"<td>{product_peak:,.2f} / {ref_peak:,.2f} MiB</td></tr>"
        )
    return "".join(rows)


def report(args):
    session = json.loads((args.directory / "session.json").read_text())
    datasets = {
        (data["codec"], data["target_mb"]): data
        for data in json.loads((args.directory / "datasets.json").read_text())["datasets"]
    }
    key = lambda row: (row["codec"], row["target_mb"], row["scenario"], row["repeat"])
    passed = {key(row) for row in load_lines(args.directory / "verified.jsonl")}
    raw = load_lines(args.directory / "raw.jsonl")
    grouped = {}
    for row in raw:
        grouped.setdefault(key(row), {})[row["side"]] = row

    def summary(side, pairs):
        if not pairs:
            return "—"
        ns = [pair[side]["ns"] for pair in pairs]
        sizes = sorted({pair[side]["bytes"] for pair in pairs})
        docs = [
            f"{median(ns) / 1e6:.3f} ms ({min(ns) / 1e6:.3f}–{max(ns) / 1e6:.3f})",
            f"{', '.join(f'{size:,}' for size in sizes)} B",
            f"{peak_rss(side, pairs) / 1024:.2f} MiB RSS",
        ]
        return "<br>".join(docs)

    rows = []
    descriptions = READ | WRITE
    cells_by_role = {role: [] for role in REFERENCES}
    scenarios = dict.fromkeys(session["scenarios"])
    for codec, mb in session["selection"]:
        data = datasets[codec, mb]
        for scenario in scenarios:
            description = descriptions[scenario]
            role = "Reader" if scenario in READ else "Writer"
            matching = sorted(
                (key_value, pair) for key_value, pair in grouped.items()
                if key_value[:3] == (codec, mb, scenario)
            )
            pairs = [pair for key_value, pair in matching if key_value in passed and key_value[3] > 0]
            complete = len(pairs) == session["repeats"]
            status = verdict(pairs, session["smoke"]) if complete else (
                "Incomplete" if matching else "No data"
            )
            ratio = median(pair["reference"]["ns"] / pair["product"]["ns"] for pair in pairs) if pairs else None
            if complete and pairs and not session["smoke"]:
                cells_by_role[role].append((ratio, peak_rss("product", pairs), peak_rss("reference", pairs)))
            raw_rows = [
                {**row, "verified_pair": key_value in passed}
                for key_value, pair in matching
                for row in sorted(pair.values(), key=lambda row: row["position"])
            ]
            raw_text = html.escape(json.dumps(raw_rows, ensure_ascii=False, indent=2))
            raw_link = f"<details><summary>{scenario}</summary><p>{html.escape(description)}</p><pre>{raw_text}</pre></details>"
            rows.append(
                f"<tr><td>{codec}</td><td>{mb}</td><td>{data['rows']:,}</td><td>{raw_link}</td>"
                f"<td>{summary('product', pairs)}</td><td>{REFERENCES[role]}<br>{summary('reference', pairs)}</td>"
                f"<td>{f'{ratio:.3f}×' if ratio is not None else '—'}</td><td>{status}</td></tr>"
            )

    title = "ftr-io · smoke" if session["smoke"] else "ftr-io · benchmark"
    metadata_text = html.escape(json.dumps(session, ensure_ascii=False, indent=2))
    summary_note = (
        "Smoke runs check the harness and have no performance summary."
        if session["smoke"] else
        "Ratios are reference divided by ftr-io. Averages are geometric means across complete cells, "
        "with equal weight per cell, including noisy and inconclusive cells. Warm-ups are excluded. "
        "The memory ratio uses each side's peak RSS in each cell. The highest peaks can come from different cells."
    )
    args.file.write_text(f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>{title}</title>
<style>
:root {{color-scheme: dark}} body {{font: 15px system-ui; margin: 2rem auto; padding: 0 1rem; max-width: 90rem}}
table {{border-collapse: collapse; width: 100%}} td, th {{text-align: left; padding: .5rem; border-bottom: 1px solid #444;
vertical-align: top}} th {{background: #23252c}} summary {{cursor: pointer}} pre {{overflow: auto; max-width: 48vw}}
.scroll {{overflow-x: auto}}
</style>
<h1>{title}</h1>
<h2>Benchmark summary</h2>
<div class="scroll"><table>
<thead><tr><th>Operation</th><th>Compared with</th><th>Cells averaged</th><th>Speedup and time change</th>
<th>Peak RSS ratio and change</th><th>Highest peak RSS<br>ftr-io / reference</th></tr></thead>
<tbody>{comparison_rows(cells_by_role)}</tbody></table></div>
<p>{summary_note}</p>
<h2>Results by scenario</h2>
<p>MB is the target FTR size (1 MB = 1,000,000 B). Each cell shows the median and range of measured times,
actual bytes, and maximum peak RSS. The ratio is the median of paired reference time divided by ftr-io time.
Expand a scenario to see every repeat, including the warm-up.</p>
<p>A cell is noisy if either side's median absolute deviation exceeds 5% of its median.
A complete cell is a win if every verified ratio exceeds 1.05, or a loss if every ratio is below 1/1.05.
A smoke run checks the harness.</p>
<details><summary>Run conditions</summary><pre>{metadata_text}</pre></details>
<div class="scroll"><table>
<thead><tr><th>Codec</th><th>MB</th><th>Transactions</th><th>Scenario</th><th>ftr-io</th>
<th>Reference</th><th>Ratio</th><th>Verdict</th></tr></thead>
<tbody>{''.join(rows)}</tbody></table></div>
</html>
""", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Run the FTR benchmark matrix on Linux.")
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("prepare", "measure"):
        command_parser = sub.add_parser(action)
        command_parser.add_argument("work", type=lambda value: Path(value).resolve())
        command_parser.add_argument("--suite", default="fixtures")
        command_parser.add_argument("--codec", choices=CODECS, action="append")
        command_parser.add_argument("--mb", type=int, choices=SIZES)
        if action == "prepare":
            command_parser.add_argument("--smoke-rows", type=int)
            command_parser.set_defaults(run=prepare)
        else:
            command_parser.add_argument("--scenario", choices=[*READ, *WRITE], action="append")
            command_parser.add_argument("--repeats", type=int, default=5)
            command_parser.add_argument("--output", default="measurements")
            command_parser.set_defaults(run=measure)
    render_parser = sub.add_parser("report")
    render_parser.add_argument("directory", type=Path)
    render_parser.add_argument("file", type=Path)
    render_parser.set_defaults(run=report)
    args = parser.parse_args()
    if getattr(args, "repeats", 1) < 1:
        parser.error("--repeats must be at least one")
    smoke_rows = getattr(args, "smoke_rows", None)
    if smoke_rows is not None and (smoke_rows < 128 or smoke_rows % 8 or args.mb != 1):
        parser.error("--smoke-rows requires --mb 1 and a multiple of eight of at least 128")
    args.run(args)


if __name__ == "__main__":
    main()
