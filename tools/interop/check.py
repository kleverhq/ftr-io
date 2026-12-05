# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = ["cbor2==5.6.5", "lz4==4.4.4"]
# ///
"""Compare native upstream output to an independent CBOR/LZ4 projection."""

from difflib import unified_diff
from pathlib import Path
import sys

from cbor2 import loads
from lz4.block import decompress


def row(*columns):
    return "\t".join(map(str, columns))


def project(path, reader, legacy_streams):
    chunks = loads(path.read_bytes())
    dictionary = {}
    rows = []
    tags = []
    for chunk in chunks:
        tag, value = chunk.tag, chunk.value
        tags.append(tag)
        if tag in (9, 11, 13, 15):
            size, block = value[-2:]
            plain = decompress(block, uncompressed_size=size)
            assert len(plain) == size
            value = [*value[:3], plain] if tag == 13 else plain
            tag -= 1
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
                    if reader == "java" and kind in (3, 9, 11) and value >= 1 << 63:
                        value -= 1 << 64
                    if reader == "rust" and kind == 0:
                        value = str(value).lower()
                    if reader == "dump":
                        phase = "bre"[attr.tag - 7]
                        rows.append(f"  {phase}attr {name}, type_id:{kind}, value:{value}")
                    else:
                        rows.append(row("attr", key, attr.tag, name, kind, value))
        elif tag == 14:
            if reader != "dump":
                for name, source, sink, *streams in loads(value):
                    rows.append(row("edge", dictionary[name], source, sink, *(streams or legacy_streams)))
        else:
            raise AssertionError(f"Unknown test fixture tag {tag}")
    # Assert which transport actually reached all data chunk families.
    expected_tags = {6, 9, 11, 13, 15} if path.stem.endswith("-lz4") else {6, 8, 10, 12, 14}
    assert set(tags) == expected_tags, (path, tags)
    return rows


def check(work, fixture, reader, *, error=None, mode="", legacy_streams=()):
    path = work / "fixtures" / f"{fixture}.ftr"
    output = work / "raw" / f"{fixture}.{reader}{'-' + mode if mode else ''}"
    status = int(Path(f"{output}.status").read_text())
    stderr = Path(f"{output}.stderr").read_text()
    if error is not None:
        assert status and error in stderr, (output, status, stderr)
        print(f"{fixture} {reader} {mode} observed rejection: {stderr.splitlines()[0]}")
        return
    assert status == 0, (output, status, stderr)
    expected = project(path, reader, legacy_streams)
    actual = Path(f"{output}.stdout").read_text().splitlines()
    if reader != "dump":
        actual.sort()
        expected.sort()
    diff = list(unified_diff(expected, actual, fromfile="CBOR projection", tofile=str(output)))
    assert not diff, "\n".join(diff)
    if reader == "dump":
        # Upstream reports discovering these chunks, without printing their contents.
        assert "Found info chunk" in stderr and "Found relationship chunk" in stderr
    print(f"{fixture} {reader} {mode} matched {len(expected)} output rows")


def float64(work, fixture):
    check(work, fixture, "rust", error="Expected (26) and received (27)")
    check(work, fixture, "java", error="Unexpected subtype: 27, expected: 26")
    check(work, fixture, "dump")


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
        for reader in ("rust", "java", "dump"):
            check(work, f"ftr-io-{codec}", reader)
        float64(work, f"ftr-io-f64-{codec}")
    check(work, "ftr-io-plain", "rust", mode="bytes")
    check(work, "ftr-io-lz4", "rust", mode="bytes", error="Incorrect major type!")


if __name__ == "__main__":
    {"upstream": upstream, "writer": writer}[sys.argv[2]](Path(sys.argv[1]))
