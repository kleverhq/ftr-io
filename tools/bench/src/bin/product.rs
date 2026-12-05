use std::{
    env,
    fs::File,
    io::{BufReader, BufWriter},
    sync::Arc,
    time::Instant,
};

use ftr_bench::{
    ATTRS, BATCH, Digest, GENERATOR, Hash, KIND, Query, RELATION, STREAMS, TIMESCALE,
    catalog_generator, catalog_stream, has_edge,
    impl_reader::{Backend, RelationResult},
    read_batch, relation, stream, stream_name, transaction, values,
};
use ftr_io::{Attribute, Compression, Endpoint, Phase, Reader, StreamId, TxFilter, Value, Writer};

struct Product(Reader<File>);

impl Backend for Product {
    fn catalog(&self) -> Digest {
        let mut digest = Digest::default();
        for entry in self.0.streams() {
            digest.add(catalog_stream(entry.id.0, &entry.name, &entry.kind));
        }
        for entry in self.0.generators() {
            digest.add(catalog_generator(entry.id.0, entry.stream.0, &entry.name));
        }
        let info = self.0.info();
        digest.add(Hash::of(&[
            4,
            *info.block_time_bounds.as_ref().unwrap().end(),
        ]));
        digest
    }

    fn query(&mut self, query: Query) -> Digest {
        let mut digest = Digest::default();
        let filter = TxFilter {
            stream: query.stream.map(StreamId),
            overlap: query.window.map(|(left, right)| left..=right),
        };
        for tx in self.0.transactions(filter).unwrap() {
            let tx = tx.unwrap();
            if query.exact_id.is_some_and(|target| target != tx.key.id.0) {
                continue;
            }
            if query.address
                && !tx.attributes.iter().any(|a| {
                    &*a.name == "addr" && matches!(a.value, Value::Uint(value) if value & 1023 == 0)
                })
            {
                continue;
            }
            let mut hash = transaction(
                tx.key.stream.0,
                tx.key.id.0,
                tx.generator.0,
                tx.start,
                tx.end,
                tx.attributes.len(),
            );
            for a in &tx.attributes {
                let phase = match a.phase {
                    Phase::Begin => 0,
                    Phase::Record => 1,
                    Phase::End => 2,
                };
                let (ty, value) = match a.value {
                    Value::Uint(value) => (3, value),
                    Value::Time(value) => (11, value),
                    ref other => panic!("unexpected attribute {other:?}"),
                };
                hash.attribute(phase, &a.name, ty, value);
            }
            digest.add(hash);
            if query.exact_id.is_some() {
                break;
            }
        }
        digest
    }

    fn edges(&mut self, source_id: Option<u64>) -> RelationResult {
        let mut digest = Digest::default();
        for edge in self.0.relations() {
            let edge = edge.unwrap();
            let (Endpoint::Located(from), Endpoint::Located(to)) = (edge.source, edge.sink) else {
                panic!("expected located endpoints");
            };
            if source_id.is_some_and(|wanted| wanted != from.id.0) {
                continue;
            }
            digest.add(relation(
                &edge.name,
                from.stream.0,
                from.id.0,
                to.stream.0,
                to.id.0,
            ));
            if source_id.is_some() {
                return (digest, Some((to.stream.0, to.id.0)));
            }
        }
        (digest, None)
    }
}

fn attributes(
    index: u64,
    address: u64,
    names: &[Arc<str>; 4],
) -> impl Iterator<Item = Attribute> + '_ {
    let phases = [Phase::Begin, Phase::Record, Phase::Record, Phase::End];
    let [addr, stamp, data, response] = values(index, address);
    let values = [
        Value::Uint(addr),
        Value::Time(stamp),
        Value::Uint(data),
        Value::Uint(response),
    ];
    phases
        .into_iter()
        .zip(names)
        .zip(values)
        .map(|((phase, name), value)| Attribute {
            phase,
            name: name.clone(),
            value,
        })
}

fn write(scenario: &str, codec: &str, input: &str, output: &str, count: u64) {
    let convert = match scenario {
        "convert" => true,
        "dpi" | "dpi-relations" => false,
        _ => panic!("unknown write scenario {scenario}"),
    };
    let with_relations = scenario == "dpi-relations";
    let compression = match codec {
        "plain" => Compression::None,
        "lz4" => Compression::Lz4,
        _ => panic!("unknown codec {codec}"),
    };
    assert!(count >= STREAMS && count.is_multiple_of(STREAMS));
    let names = ATTRS.map(|(_, name, _)| Arc::from(name));
    let stream_names: Vec<_> = (1..=STREAMS).map(stream_name).collect();
    let mut input = BufReader::new(File::open(input).unwrap());
    assert_eq!(input.get_ref().metadata().unwrap().len(), count * 8);
    let mut bytes = vec![0; BATCH as usize * 8];
    let mut addresses = vec![0; BATCH as usize];
    let started = Instant::now();
    let file = BufWriter::with_capacity(8192, File::create(output).unwrap());
    let mut writer = Writer::new(file, TIMESCALE, compression).unwrap();
    let generators = stream_names
        .iter()
        .map(|name| {
            let stream = writer.add_stream(name, KIND).unwrap();
            writer.add_generator(stream, GENERATOR).unwrap()
        })
        .collect::<Vec<_>>();
    let mut elapsed = started.elapsed();
    let generator = |index| generators[(stream(index) - 1) as usize];
    let mut pending = None;
    for first in (0..count).step_by(BATCH as usize) {
        let size = (count - first).min(BATCH) as usize;
        for (out, address) in addresses
            .iter_mut()
            .zip(read_batch(&mut input, &mut bytes[..size * 8]))
        {
            *out = address;
        }
        let started = Instant::now();
        let (pairs, _) = addresses[..size].as_chunks::<2>();
        for (row, pair) in pairs.iter().enumerate() {
            let a = first + row as u64 * 2;
            let b = a + 1;
            if convert {
                for (index, address) in [(a, pair[0]), (b, pair[1])] {
                    writer
                        .write_transaction(
                            generator(index),
                            index * 10,
                            index * 10 + 15,
                            attributes(index, address, &names).collect(),
                        )
                        .unwrap();
                }
            } else {
                let a_handle = writer.begin(generator(a), a * 10).unwrap();
                // The previous pair's second end falls between these begins.
                if let Some((handle, tick)) = pending.take() {
                    writer.end(&handle, tick).unwrap();
                }
                let b_handle = writer.begin(generator(b), b * 10).unwrap();
                for (index, address, handle) in [(a, pair[0], &a_handle), (b, pair[1], &b_handle)] {
                    for attr in attributes(index, address, &names) {
                        writer.attribute(handle, attr).unwrap();
                    }
                }
                if with_relations && has_edge(a, count) {
                    writer.relate(RELATION, &a_handle, &b_handle).unwrap();
                }
                writer.end(&a_handle, a * 10 + 15).unwrap();
                pending = Some((b_handle, b * 10 + 15));
            }
        }
        elapsed += started.elapsed();
    }
    let started = Instant::now();
    if let Some((handle, tick)) = pending {
        writer.end(&handle, tick).unwrap();
    }
    drop(writer.finish().unwrap());
    elapsed += started.elapsed();
    println!("{} {}", elapsed.as_nanos(), ftr_bench::peak_rss_kib());
}

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd, scenario, path, count] if cmd == "read" => {
            ftr_bench::read_case(scenario, count.parse().unwrap(), || {
                Product(Reader::open(path).unwrap())
            });
        }
        [cmd, scenario, codec, input, output, count] if cmd == "write" => {
            write(scenario, codec, input, output, count.parse().unwrap());
        }
        _ => panic!("expected read SCENARIO FTR COUNT or write SCENARIO CODEC ROWS FTR COUNT"),
    }
}
