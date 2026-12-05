# /// script
# requires-python = ">=3.13,<3.14"
# dependencies = ["cbor2==5.6.5", "lz4==4.4.4"]
# ///
"""Generate a JKU trace and a small derivative with a legacy relation."""

from pathlib import Path
import runpy
import sys

from cbor2 import CBORTag, dumps, loads


def indefinite(items):
    return b"\x9f" + b"".join(map(dumps, items)) + b"\xff"


def main(writer_path, work):
    writer = runpy.run_path(writer_path)["FTRWriter"]()
    writer.GenerateInfoChunk(-9)
    for value in ("système.发送", "CPU", "soc.rx", "DMA", "read", "move", "flag",
                  "label", "café_日本", "precedes", "signed"):
        writer.AddToDictionary(value)
    writer.GenerateDictionaryChunk()
    send = writer.AddToStreams("système.发送", "CPU")
    recv = writer.AddToStreams("soc.rx", "DMA")
    read = writer.AddToGenerators("read", send)
    move = writer.AddToGenerators("move", recv)
    writer.GenerateDirectoryChunk()
    first = writer.AddTransaction(writer.AddTXStream(send, 5, 20), read, 5, 20)
    last = writer.AddTransaction(writer.AddTXStream(recv, 8, 18), move, 8, 18)
    writer.AddAttribute(first, 7, "flag", 0, 1)
    writer.AddAttribute(first, 8, "label", 10, writer.Dictionary.index("café_日本"))
    writer.AddAttribute(last, 9, "signed", 2, -7)
    writer.GenerateTXBlockChunk()
    writer.AddRelation("precedes", first, last, send, recv)
    writer.GenerateRelationChunk()
    writer.WriteFTRFile(work / "jku-plain.ftr")

    chunks = loads((work / "jku-plain.ftr").read_bytes())
    legacy = []
    for chunk in chunks:
        match chunk.tag:
            case 12:
                stream, start, end, payload = chunk.value
                transactions = loads(payload)
                if stream == send:
                    tx = transactions[0]
                    name, kind, value = tx[1].value
                    assert (tx[1].tag, kind, value) == (7, 0, 1)
                    tx[1] = CBORTag(7, [name, kind, True])
                legacy.append(CBORTag(12, [stream, start, end, indefinite(transactions)]))
            case 14:
                edges = [edge[:3] for edge in loads(chunk.value)]
                legacy.append(CBORTag(14, indefinite(edges)))
            case _:
                legacy.append(chunk)
    (work / "legacy-plain.ftr").write_bytes(b"\xd9\xd9\xf7" + indefinite(legacy))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
