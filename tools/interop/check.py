# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = ["cbor2==5.6.5", "lz4==4.4.4"]
# ///
"""Check upstream fixtures and the expected semantics of the writer scenario."""

from difflib import unified_diff
from pathlib import Path
import sys

if not __debug__:
    sys.exit("Interop checks require Python assertions. Remove PYTHONOPTIMIZE or -O.")

from cbor2 import loads
from lz4.block import decompress


def row(*columns):
    return "\t".join(map(str, columns))


def read_chunks(path):
    encoded = loads(path.read_bytes())
    # Check the transport of every chunk family before decoding the payloads.
    expected_tags = {6, 9, 11, 13, 15} if path.stem.endswith("-lz4") else {6, 8, 10, 12, 14}
    tags = {chunk.tag for chunk in encoded}
    assert tags == expected_tags, (path, tags)
    chunks = []
    for chunk in encoded:
        tag, value = chunk.tag, chunk.value
        if tag in (9, 11, 13, 15):
            size, block = value[-2:]
            plain = decompress(block, uncompressed_size=size)
            assert len(plain) == size
            value = [*value[:3], plain] if tag == 13 else plain
            tag -= 1
        chunks.append((tag, value))
    return chunks


def attr_row(reader, tx, phase, name, kind, value):
    if reader == "java" and kind in (3, 9, 11) and value >= 1 << 63:
        value -= 1 << 64
    if reader == "rust" and kind == 0:
        value = str(value).lower()
    if reader == "dump":
        return f"  {'bre'[phase - 7]}attr {name}, type_id:{kind}, value:{value}"
    return row("attr", tx, phase, name, kind, value)


def project(path, reader, legacy_streams):
    dictionary = {}
    rows = []
    for tag, value in read_chunks(path):
        if tag == 6:
            exponent, _ = loads(value)
            factor = 10 ** (exponent + 15) if reader == "java" else 1
            if reader == "java":
                rows.append(row("scale", -15, factor))
            elif reader == "rust":
                units = {0: "S", -4: "Ms", -8: "Us", -12: "Ns", -16: "Ps", -20: "Fs"}
                rows.append(row("scale", units.get(exponent, "None")))
        elif tag == 8:
            dictionary.update(loads(value))
        elif tag == 10:
            for entry in loads(value):
                key, name, last = entry.value
                if entry.tag == 16:
                    kind = dictionary[last]
                    rows.append(f"stream id:{key}, name:{dictionary[name]}, kind;:{kind}"
                                if reader == "dump" else row("stream", key, dictionary[name], kind))
                else:
                    assert entry.tag == 17
                    rows.append(f"generator id:{key}, name:{dictionary[name]}, stream:{last}"
                                if reader == "dump" else row("gen", key, dictionary[name], last))
        elif tag == 12:
            stream, _, _, payload = value
            for event, *attributes in loads(payload):
                assert event.tag == 6
                key, gen, start, end = event.value
                if reader == "dump":
                    rows.append(f"trans id:{key}, gen:{gen}, start:{start}, end:{end}")
                else:
                    rows.append(row("tx", key, gen, start * factor, end * factor, stream))
                for attr in attributes:
                    name, kind, value = attr.value
                    name = dictionary[name]
                    if kind in (1, 10) or (kind in (5, 6) and reader != "dump"):
                        value = dictionary[value]
                    rows.append(attr_row(reader, key, attr.tag, name, kind, value))
        elif tag == 14:
            if reader != "dump":
                for name, source, sink, *streams in loads(value):
                    rows.append(row("edge", dictionary[name], source, sink, *(streams or legacy_streams)))
        else:
            raise AssertionError(f"Unknown test fixture tag {tag}")
    return rows


def writer_rows(reader, sample, vector_ids):
    # Keep these values in sync with writes_native_oracle_inputs in tests/interop.rs.
    attributes = (
        (7, "enabled", 0, True),
        (7, "state", 1, "READY"),
        (8, "signed", 2, -7),
        (8, "addr", 3, 9223372036854775809),
        (8, "sample", 4, sample),
        (8, "bits", 5, vector_ids["00101"] if reader == "dump" else "00101"),
        (8, "logic", 6, vector_ids["00XZ1"] if reader == "dump" else "00XZ1"),
        (8, "fixed", 7, -2.5),
        (8, "ufixed", 8, 3.25),
        (8, "pointer", 9, 0x1020),
        (9, "label", 10, "café_日本"),
        (9, "latence", 11, 37),
    )
    if reader == "dump":
        rows = [
            "stream id:0, name:système.发送, kind;:CPU",
            "stream id:1, name:soc.rx, kind;:DMA",
            "generator id:0, name:read, stream:0",
            "generator id:1, name:move, stream:1",
            "trans id:1, gen:0, start:5, end:20",
        ]
    else:
        factor = 1_000_000 if reader == "java" else 1
        rows = [
            row("scale", -15, factor) if reader == "java" else row("scale", "None"),
            row("stream", 0, "système.发送", "CPU"),
            row("stream", 1, "soc.rx", "DMA"),
            row("gen", 0, "read", 0),
            row("gen", 1, "move", 1),
            row("tx", 1, 0, 5 * factor, 20 * factor, 0),
        ]
    rows.extend(attr_row(reader, 1, *attr) for attr in attributes)
    if reader == "dump":
        rows.append("trans id:0, gen:1, start:8, end:18")
    else:
        rows.append(row("tx", 0, 1, 8 * factor, 18 * factor, 1))
        rows.append(row("edge", "precedes", 1, 0, 0, 1))
        rows.append(row("edge", "loop", 1, 1, 0, 0))
    rows.append(attr_row(reader, 0, 9, "enabled", 0, False))
    return rows


def check(work, fixture, reader, *, error=None, mode="", legacy_streams=(), expected=None):
    path = work / "fixtures" / f"{fixture}.ftr"
    output = work / "raw" / f"{fixture}.{reader}{'-' + mode if mode else ''}"
    status = int(Path(f"{output}.status").read_text())
    stderr = Path(f"{output}.stderr").read_text()
    if error is not None:
        assert status and error in stderr, (output, status, stderr)
        print(f"{fixture} {reader} {mode} observed rejection: {stderr.splitlines()[0]}")
        return
    assert status == 0, (output, status, stderr)
    if expected is None:
        expected = project(path, reader, legacy_streams)
        reference = "CBOR projection"
    else:
        reference = "writer scenario"
    actual = Path(f"{output}.stdout").read_text().splitlines()
    if reader != "dump":
        actual.sort()
        expected = sorted(expected)
    diff = list(unified_diff(expected, actual, fromfile=reference, tofile=str(output)))
    assert not diff, "\n".join(diff)
    if reader == "dump":
        # Upstream reports discovering these chunks, without printing their contents.
        assert "Found info chunk" in stderr and "Found relationship chunk" in stderr
    print(f"{fixture} {reader} {mode} matched {len(expected)} output rows")


def float64(work, fixture, dump_expected=None):
    check(work, fixture, "rust", error="Expected (26) and received (27)")
    check(work, fixture, "java", error="Unexpected subtype: 27, expected: 26")
    check(work, fixture, "dump", expected=dump_expected)


def upstream(work):
    for fixture in ("minres-plain", "minres-lz4"):
        float64(work, fixture)
    check(work, "jku-plain", "rust", error="Incorrect major type!")
    check(work, "jku-plain", "java", error="at jacob.CborDecoder.readBoolean")
    check(work, "jku-plain", "dump")
    check(work, "legacy-plain", "rust", legacy_streams=(0, 0))
    check(work, "legacy-plain", "rust", mode="bytes", legacy_streams=(1, 1))
    check(work, "legacy-plain", "java", legacy_streams=(-1, -1))
    check(work, "legacy-plain", "dump")


def writer(work):
    for codec in ("plain", "lz4"):
        for profile, sample in (("", 1.5), ("-f64", 0.1)):
            fixture = f"ftr-io{profile}-{codec}"
            chunks = read_chunks(work / "fixtures" / f"{fixture}.ftr")
            # The Python dump prints dictionary IDs for vectors. Resolve the scenario's
            # literal strings to those IDs without using the encoded attributes.
            vector_ids = {
                text: key for tag, payload in chunks if tag == 8
                for key, text in loads(payload).items() if text in ("00101", "00XZ1")
            }
            if profile:
                float64(work, fixture, writer_rows("dump", sample, vector_ids))
            else:
                for reader in ("rust", "java", "dump"):
                    check(work, fixture, reader, expected=writer_rows(reader, sample, vector_ids))
    check(work, "ftr-io-plain", "rust", mode="bytes", expected=writer_rows("rust", 1.5, {}))
    check(work, "ftr-io-lz4", "rust", mode="bytes", error="Incorrect major type!")


if __name__ == "__main__":
    {"upstream": upstream, "writer": writer}[sys.argv[2]](Path(sys.argv[1]))
