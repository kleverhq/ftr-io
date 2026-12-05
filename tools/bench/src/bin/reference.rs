use std::{
    env,
    fs::File,
    io::{BufReader, BufWriter, Write},
    path::PathBuf,
};

use ftr_bench::{
    ATTRS, Digest, GENERATOR, Hash, KIND, Query, RELATION, STREAMS, addr, catalog_generator,
    catalog_stream, has_edge,
    impl_reader::{Backend, RelationResult},
    relation, stream, stream_name, transaction, values,
};
use ftr_parser::{
    parse::parse_ftr,
    types::{AttributeType, DataType, FTR, StreamId, Transaction, TxGenerator},
};

#[path = "reference/expected.rs"]
mod expected;

struct Oracle(FTR);

impl Oracle {
    fn open(path: PathBuf) -> Self {
        Self(parse_ftr(path).unwrap())
    }

    fn load(&mut self, stream: StreamId) {
        if !self.0.tx_streams[&stream].transactions_loaded {
            self.0.load_stream_into_memory(stream).unwrap();
        }
    }
}

fn hash_attributes(mut hash: Hash, tx: &Transaction) -> Hash {
    for attribute in &tx.attributes {
        let phase = match attribute.kind {
            AttributeType::BEGIN => 0,
            AttributeType::RECORD => 1,
            AttributeType::END => 2,
            AttributeType::NONE => panic!("missing phase"),
        };
        let (ty, value) = match attribute.data_type {
            DataType::Unsigned(value) => (3, value),
            DataType::Time(value) => (11, value),
            ref other => panic!("unexpected attribute {other:?}"),
        };
        hash.attribute(phase, &attribute.name, ty, value);
    }
    hash
}

fn times(tx: &Transaction) -> (u64, u64) {
    (
        (&tx.event.start_time).try_into().unwrap(),
        (&tx.event.end_time).try_into().unwrap(),
    )
}

fn matches_addr(tx: &Transaction) -> bool {
    tx.attributes.iter().any(|a| {
        a.name == "addr" && matches!(a.data_type, DataType::Unsigned(value) if value & 1023 == 0)
    })
}

impl Backend for Oracle {
    fn catalog(&self) -> Digest {
        let mut digest = Digest::default();
        for entry in self.0.tx_streams.values() {
            digest.add(catalog_stream(entry.id.0 as u64, &entry.name, &entry.kind));
        }
        for entry in self.0.tx_generators.values() {
            digest.add(catalog_generator(
                entry.id.0 as u64,
                entry.stream_id.0 as u64,
                &entry.name,
            ));
        }
        let max: u64 = (&self.0.max_timestamp).try_into().unwrap();
        digest.add(Hash::of(&[4, max]));
        digest
    }

    fn query(&mut self, query: Query) -> Digest {
        let mut digest = Digest::default();
        for stream in query.stream.unwrap_or(1)..=query.stream.unwrap_or(STREAMS) {
            let sid = StreamId(stream.try_into().unwrap());
            self.load(sid);
            for generator_id in &self.0.tx_streams[&sid].generators {
                for tx in &self.0.tx_generators[generator_id].transactions {
                    let id = tx.event.tx_id.0 as u64;
                    if query.exact_id.is_some_and(|target| target != id) {
                        continue;
                    }
                    if query.address && !matches_addr(tx) {
                        continue;
                    }
                    let (start, end) = times(tx);
                    if !query.overlaps(start, end) {
                        continue;
                    }
                    digest.add(hash_attributes(
                        transaction(
                            stream,
                            id,
                            generator_id.0 as u64,
                            start,
                            end,
                            tx.attributes.len(),
                        ),
                        tx,
                    ));
                    if query.exact_id.is_some() {
                        return digest;
                    }
                }
            }
            if query.stream.is_none() {
                self.0.drop_stream_from_memory(sid);
            }
        }
        digest
    }

    fn edges(&mut self, source_id: Option<u64>) -> RelationResult {
        let mut digest = Digest::default();
        for edge in &self.0.tx_relations {
            let from = edge.source_tx_id.0 as u64;
            if source_id.is_some_and(|wanted| wanted != from) {
                continue;
            }
            let source = edge.source_stream_id.0 as u64;
            let sink = edge.sink_stream_id.0 as u64;
            let to = edge.sink_tx_id.0 as u64;
            digest.add(relation(&edge.name, source, from, sink, to));
            if source_id.is_some() {
                return (digest, Some((sink, to)));
            }
        }
        (digest, None)
    }
}

fn verify(mut reader: Oracle, input: PathBuf, count: u64, with_edges: bool) {
    let count_usize = usize::try_from(count).unwrap();
    let mut input = BufReader::new(File::open(input).unwrap());
    assert_eq!(input.get_ref().metadata().unwrap().len(), count * 8);
    assert_eq!(reader.0.tx_streams.len(), STREAMS as usize);
    assert_eq!(reader.0.tx_generators.len(), STREAMS as usize);
    let mut expected = [Digest::default(); STREAMS as usize];
    let mut bytes = vec![0; ftr_bench::BATCH as usize * 8];
    let mut index = 0;
    while index < count {
        let len = (count - index).min(ftr_bench::BATCH) as usize;
        for address in ftr_bench::read_batch(&mut input, &mut bytes[..len * 8]) {
            let stream = stream(index);
            let mut hash = transaction(
                stream,
                index,
                stream,
                index * 10,
                index * 10 + 15,
                ATTRS.len(),
            );
            for ((phase, name, ty), value) in ATTRS.into_iter().zip(values(index, address)) {
                hash.attribute(phase, name, ty, value);
            }
            expected[(stream - 1) as usize].add(hash);
            index += 1;
        }
    }
    let streams: Vec<_> = (1..=STREAMS)
        .map(|ordinal| {
            let entry = reader.0.get_stream_from_name(stream_name(ordinal)).unwrap();
            assert_eq!(entry.kind, KIND);
            assert_eq!(entry.generators.len(), 1);
            entry.id
        })
        .collect();
    let mut identity_base = None;
    for (offset, &sid) in streams.iter().enumerate() {
        let ordinal = offset as u64 + 1;
        reader.load(sid);
        let generator_id = reader.0.tx_streams[&sid].generators[0];
        let TxGenerator {
            name,
            transactions,
            stream_id,
            ..
        } = &reader.0.tx_generators[&generator_id];
        assert_eq!(name, GENERATOR);
        assert_eq!(*stream_id, sid);
        let mut actual = Digest::default();
        for tx in transactions {
            let (start, end) = times(tx);
            assert_eq!(tx.event.gen_id, generator_id);
            let id = tx.event.tx_id.0;
            let row = usize::try_from(start / 10).unwrap();
            assert!(row < count_usize);
            let base = id.checked_sub(row).unwrap();
            assert_eq!(*identity_base.get_or_insert(base), base);
            actual.add(hash_attributes(
                transaction(
                    ordinal,
                    row as u64,
                    ordinal,
                    start,
                    end,
                    tx.attributes.len(),
                ),
                tx,
            ));
        }
        assert_eq!(actual, expected[offset], "stream {ordinal}");
        reader.0.drop_stream_from_memory(sid);
    }

    let mut actual = Digest::default();
    let mut expected = Digest::default();
    if with_edges {
        for index in (0..count).step_by((ftr_bench::edge_step(count) * 2) as usize) {
            assert!(has_edge(index, count));
            expected.add(relation(
                RELATION,
                stream(index),
                index,
                stream(index + 1),
                index + 1,
            ));
        }
    }
    let base = identity_base.unwrap();
    for edge in &reader.0.tx_relations {
        let ordinal = |id| streams.iter().position(|&sid| sid == id).unwrap() as u64 + 1;
        actual.add(relation(
            &edge.name,
            ordinal(edge.source_stream_id),
            (edge.source_tx_id.0 - base) as u64,
            ordinal(edge.sink_stream_id),
            (edge.sink_tx_id.0 - base) as u64,
        ));
    }
    assert_eq!(actual, expected, "relations");
    assert_eq!(
        reader.0.max_timestamp.to_string(),
        ((count - 1) * 10 + 15).to_string()
    );
    println!("verified");
}

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, scenario, path, count] if cmd == "read" => {
            let path = PathBuf::from(path);
            ftr_bench::read_case(scenario, count.parse().unwrap(), || Oracle::open(path));
        }
        [cmd, path, count] if cmd == "inputs" => {
            let mut output = BufWriter::new(File::create_new(path).unwrap());
            for index in 0..count.parse().unwrap() {
                output.write_all(&addr(index).to_le_bytes()).unwrap();
            }
            output.flush().unwrap();
        }
        [cmd, path, count] if cmd == "expected" => {
            expected::print(path, count.parse().unwrap());
        }
        [cmd, path, input, count, edges] if cmd == "verify" => {
            verify(
                Oracle::open(path.into()),
                input.into(),
                count.parse().unwrap(),
                edges == "edges",
            );
        }
        _ => panic!(
            "expected read SCENARIO FTR COUNT, inputs ROWS COUNT, expected ROWS COUNT or verify FTR ROWS COUNT edges|none"
        ),
    }
}
