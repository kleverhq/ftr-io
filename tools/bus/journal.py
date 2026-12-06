"""Verify the model journal and compare it with independently decoded FTR."""

from collections import Counter
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path

from cbor2 import CBORDecoder, loads
from lz4.block import decompress

if not __debug__:
    raise SystemExit("Bus benchmark verification requires Python assertions.")


@dataclass(slots=True)
class Transaction:
    generator: int
    start: int
    end: int | None = None
    attributes: list = field(default_factory=list)


@dataclass(slots=True)
class Journal:
    exponent: int | None = None
    streams: dict = field(default_factory=dict)
    generators: dict = field(default_factory=dict)
    transactions: dict = field(default_factory=dict)
    relations: list = field(default_factory=list)

    def read(self, path: Path):
        open_ids = set()
        last_tick = 0
        last_id = -1
        with path.open(encoding="utf-8") as file:
            for line in file:
                event, *fields = line.rstrip("\n").split("\t")
                if event == "info":
                    assert self.exponent is None
                    self.exponent = int(fields[0])
                    continue
                assert self.exponent is not None, event
                if event == "stream":
                    key, name, kind = fields
                    assert int(key) not in self.streams
                    self.streams[int(key)] = (name, kind)
                    continue
                if event == "generator":
                    key, stream, name = fields
                    assert int(key) not in self.generators and int(stream) in self.streams
                    self.generators[int(key)] = (int(stream), name)
                    continue
                if event == "begin":
                    key, generator, tick = map(int, fields)
                    assert key > last_id and generator in self.generators
                    last_id = key
                    self.transactions[key] = Transaction(generator, tick)
                    open_ids.add(key)
                elif event == "attribute":
                    key, tick, phase, name, kind, value = fields
                    tick = int(tick)
                    assert int(key) in open_ids and phase in ("begin", "record", "end")
                    assert kind in ("uint", "text")
                    if kind == "uint":
                        value = int(value)
                        assert 0 <= value < 2**64
                    self.transactions[int(key)].attributes.append((phase, name, kind, value))
                elif event == "relation":
                    tick, name, source, sink = fields
                    tick = int(tick)
                    assert int(source) in open_ids and int(sink) in open_ids
                    self.relations.append((name, int(source), int(sink)))
                elif event == "end":
                    key, tick = map(int, fields)
                    open_ids.remove(key)
                    self.transactions[key].end = tick
                else:
                    raise ValueError(f"{path}: unknown journal event {event!r}")
                assert tick >= last_tick, (event, tick, last_tick)
                last_tick = tick
        assert not open_ids
        return self

    def validate_counts(self):
        names = {key: name for key, (_, name) in self.generators.items()}
        generators = Counter(names[tx.generator] for tx in self.transactions.values())
        assert generators == Counter(read=120_000, write=60_000, addr=180_000, rdata=120_000, wdata=60_000), generators
        relations = Counter(name for name, _, _ in self.relations)
        assert relations == Counter(addr_phase=180_000, data_phase=180_000), relations
        phases = Counter()
        children = set()
        for name, parent, child in self.relations:
            transaction, nested = self.transactions[parent], self.transactions[child]
            operation = names[transaction.generator]
            assert operation in ("read", "write")
            phase = "addr" if name == "addr_phase" else ("rdata" if operation == "read" else "wdata")
            assert names[nested.generator] == phase
            assert transaction.start <= nested.start <= nested.end <= transaction.end, (parent, child)
            phases[parent, name] += 1
            assert child not in children, child
            children.add(child)
        assert len(phases) == len(self.relations) and set(phases.values()) == {1}, phases.most_common(3)
        assert all(
            (key, "addr_phase") in phases and (key, "data_phase") in phases
            for key, tx in self.transactions.items() if names[tx.generator] in ("read", "write")
        )
        return {"transactions_by_generator": dict(generators), "relations_by_kind": dict(relations)}

    def ids(self, writer):
        if writer == "product":
            return tuple({original: index for index, original in enumerate(table)} for table in
                         (self.streams, self.generators, self.transactions))
        assert writer == "minres"
        return tuple({key: key for key in table} for table in (self.streams, self.generators, self.transactions))

    def answers(self, writer):
        _, _, tx_ids = self.ids(writer)
        def duration(key):
            tx = self.transactions[key]
            return tx.end - tx.start

        def answer(label, key):
            tx = self.transactions[key]
            return [label, tx_ids[key], tx.start, tx.end, duration(key)]

        winners = {
            operation: max((key for key, tx in self.transactions.items()
                            if self.generators[tx.generator][1] == operation), key=duration)
            for operation in ("read", "write")
        }
        edges = {(source, name): sink for name, source, sink in self.relations if source in winners.values()}
        results = [answer(operation, key) for operation, key in winners.items()]
        for operation, key in winners.items():
            for phase in ("addr", "data"):
                results.append(answer(f"{operation}_{phase}", edges[key, f"{phase}_phase"]))
        return results


def wire_unsigned(*values):
    assert all(type(value) is int and 0 <= value < 2**64 for value in values), values


def verify_trace(journal, writer, codec, path):
    streams, generators, transactions = journal.ids(writer)
    stream_rows = {streams[key]: value for key, value in journal.streams.items()}
    generator_rows = {generators[key]: (streams[value[0]], value[1]) for key, value in journal.generators.items()}
    pending_generators = set(generator_rows)
    tx_rows = {transactions[key]: tx for key, tx in journal.transactions.items()}
    expected_edges = Counter(
        (name, transactions[source], transactions[sink],
         generator_rows[generators[journal.transactions[source].generator]][0],
         generator_rows[generators[journal.transactions[sink].generator]][0])
        for name, source, sink in journal.relations
    )
    phases = {7: "begin", 8: "record", 9: "end"}
    dictionary = {}
    compressed = codec == "lz4"
    with path.open("rb") as file:
        decoder = CBORDecoder(file)
        offset = read_info(file, decoder, journal.exponent)
        while (tag_byte := file.read(1)) != b"\xff":
            assert tag_byte, f"{path}: missing end of FTR"
            file.seek(-1, 1)
            chunk = decoder.decode()
            tag = chunk.tag
            assert 8 <= tag <= 15 and tag % 2 == compressed, (path, tag)
            value = chunk.value
            if compressed:
                size, compressed_payload = value[-2:]
                wire_unsigned(size)
                payload = decompress(compressed_payload, uncompressed_size=size)
                assert len(payload) == size
                value = (*value[:3], payload) if tag == 13 else payload
                tag -= 1
            if tag == 8:
                for key, text in loads(value).items():
                    wire_unsigned(key)
                    assert key not in dictionary
                    dictionary[key] = text
            elif tag == 10:
                for entry in loads(value):
                    key, name, third = entry.value
                    wire_unsigned(key, name, third)
                    if entry.tag == 16:
                        assert stream_rows[key] == (dictionary[name], dictionary[third]), (path, entry)
                        del stream_rows[key]
                    else:
                        assert entry.tag == 17 and generator_rows[key] == (third, dictionary[name]), (path, entry)
                        pending_generators.remove(key)
            elif tag == 12:
                stream, start_bound, end_bound, payload = value
                wire_unsigned(stream, start_bound, end_bound)
                for event, *attributes in loads(payload):
                    key, generator, start, end = event.value
                    wire_unsigned(key, generator, start, end)
                    tx = tx_rows.pop(key)
                    assert event.tag == 6 and (generator, start, end) == (
                        generators[tx.generator], tx.start, tx.end
                    ), (path, event, tx)
                    assert stream == generator_rows[generator][0] and start_bound <= start <= end <= end_bound, (path, event)
                    actual = []
                    for attr in attributes:
                        name, kind, attr_value = attr.value
                        wire_unsigned(name, kind, attr_value)
                        assert kind in (3, 10), (path, attr)
                        actual.append((phases[attr.tag], dictionary[name], "uint" if kind == 3 else "text",
                                       attr_value if kind == 3 else dictionary[attr_value]))
                    assert actual == tx.attributes, (path, key, actual, tx.attributes)
            else:
                for name, source, sink, source_stream, sink_stream in loads(value):
                    wire_unsigned(name, source, sink, source_stream, sink_stream)
                    edge = (dictionary[name], source, sink, source_stream, sink_stream)
                    expected_edges[edge] -= 1
                    assert expected_edges[edge] >= 0, (path, edge)
        assert not file.read(1), f"{path}: data follows the FTR envelope"
    assert not tx_rows and not stream_rows and not pending_generators and not +expected_edges, path
    return offset


def read_info(file, decoder, exponent):
    assert file.read(4) == bytes.fromhex("d9d9f79f"), file.name
    info = decoder.decode()
    assert info.tag == 6 and isinstance(info.value, bytes), (file.name, info)
    with BytesIO(info.value) as payload:
        assert payload.read(1) == b"\x82", file.name
        fields = CBORDecoder(payload)
        actual = read_info_integer(payload, fields, file.name)
        assert actual == exponent, (file.name, actual)
        assert payload.read(1) == b"\xc1", f"{file.name}: missing epoch tag"
        read_info_integer(payload, fields, file.name)
        assert not payload.read(1), f"{file.name}: extra Info fields"
    return file.tell()


def read_info_integer(payload, decoder, name):
    position = payload.tell()
    head = payload.read(1)
    assert head and head[0] >> 5 in (0, 1), f"{name}: expected an Info integer"
    payload.seek(position)
    return decoder.decode()


def body_offset(path, exponent):
    with path.open("rb") as file:
        return read_info(file, CBORDecoder(file), exponent)
