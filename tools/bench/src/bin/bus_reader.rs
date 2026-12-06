//! Run the three bus latency queries on one reader session.
//!
//! Product scans the parent stream once and charges both maxima to the first
//! action. Reference loads that stream once and searches the two in-memory
//! generators in their respective actions. Its path API decodes global
//! relations during open. The session takes that list before loading any
//! stream. The loader still decodes attributes and computes rows. Its
//! per-transaction relation loop sees an empty list. Expansion uses the
//! preserved global edges.
//! Product decodes relations during expansion and queries each parent's time window.

use std::{cmp::Reverse, env, fs::File, mem, path::PathBuf, time::Instant};

use ftr_bench::peak_rss_kib;
use ftr_io::{Endpoint, Reader, StreamId, TxFilter, TxId, TxKey};
use ftr_parser::{
    parse::parse_ftr,
    types::{FTR, GeneratorId, StreamId as ReferenceStreamId, Transaction, TxRelation},
};

const PARENT_STREAM: &str = "tr.pipelined_stream";
const OPERATIONS: [&str; 2] = ["read", "write"];
const PHASE_LABELS: [&str; 4] = ["read_addr", "read_data", "write_addr", "write_data"];

#[derive(Clone, Copy)]
struct Span {
    key: TxKey,
    start: u64,
    end: u64,
    duration: u64,
}

impl Span {
    fn new(key: TxKey, start: u64, end: u64) -> Self {
        let duration = end
            .checked_sub(start)
            .expect("inverted transaction interval");
        Self {
            key,
            start,
            end,
            duration,
        }
    }

    fn reference(stream: StreamId, tx: &Transaction) -> Self {
        Self::new(
            reference_key(stream, tx),
            (&tx.event.start_time).try_into().unwrap(),
            (&tx.event.end_time).try_into().unwrap(),
        )
    }

    fn rank(&self) -> (u64, Reverse<u64>) {
        // Both writers assign increasing transaction IDs in begin order.
        (self.duration, Reverse(self.key.id.0))
    }

    fn print(self, label: &str) {
        println!(
            "{label}\t{}\t{}\t{}\t{}",
            self.key.id.0, self.start, self.end, self.duration
        );
    }
}

fn reference_key(stream: StreamId, tx: &Transaction) -> TxKey {
    TxKey {
        stream,
        id: TxId(tx.event.tx_id.0 as u64),
    }
}

fn phase_index(name: &str) -> Option<usize> {
    match name {
        "addr_phase" => Some(0),
        "data_phase" => Some(1),
        _ => None,
    }
}

struct Phases {
    keys: [TxKey; 4],
    spans: [Option<Span>; 4],
}

impl Phases {
    fn select(read: Span, write: Span, edges: impl Iterator<Item = (usize, TxKey, TxKey)>) -> Self {
        let mut keys = [None; 4];
        for (phase, source, sink) in edges {
            if let Some(operation) = [read.key, write.key].iter().position(|key| *key == source) {
                let slot = 2 * operation + phase;
                assert!(
                    keys[slot].replace(sink).is_none(),
                    "multiple edges for {}",
                    PHASE_LABELS[slot]
                );
            }
        }
        Self {
            keys: std::array::from_fn(|i| {
                keys[i].unwrap_or_else(|| panic!("missing edge for {}", PHASE_LABELS[i]))
            }),
            spans: [None; 4],
        }
    }

    fn streams(&self) -> Vec<StreamId> {
        let mut streams = Vec::new();
        for key in self.keys {
            if !streams.contains(&key.stream) {
                streams.push(key.stream);
            }
        }
        streams
    }

    fn fill<T>(
        &mut self,
        stream: StreamId,
        rows: impl Iterator<Item = (TxKey, T)>,
        span: impl Fn(T) -> Span,
    ) {
        let mut remaining = self
            .keys
            .iter()
            .zip(&self.spans)
            .filter(|(key, answer)| key.stream == stream && answer.is_none())
            .count();
        if remaining == 0 {
            return;
        }
        for (key, row) in rows {
            if !self.keys.contains(&key) {
                continue;
            }
            let result = span(row);
            for (target, answer) in self.keys.iter().zip(&mut self.spans) {
                if key == *target && answer.is_none() {
                    *answer = Some(result);
                    remaining -= 1;
                }
            }
            if remaining == 0 {
                break;
            }
        }
    }

    fn answers(self) -> [Span; 4] {
        std::array::from_fn(|i| {
            self.spans[i].unwrap_or_else(|| panic!("missing transaction for {}", PHASE_LABELS[i]))
        })
    }
}

trait Session: Sized {
    fn open_read(path: PathBuf) -> (Self, Span);
    fn write(&self) -> Span;
    fn expand(&mut self, read: Span, write: Span) -> [Span; 4];
}

struct Product {
    reader: Reader<File>,
    write: Span,
}

impl Session for Product {
    fn open_read(path: PathBuf) -> (Self, Span) {
        let mut reader = Reader::open(path).unwrap();
        let stream = reader
            .streams()
            .iter()
            .find(|stream| &*stream.name == PARENT_STREAM)
            .expect("missing parent stream")
            .id;
        let generators = OPERATIONS.map(|name| {
            reader
                .generators()
                .iter()
                .find(|generator| generator.stream == stream && &*generator.name == name)
                .unwrap_or_else(|| panic!("missing {name} generator"))
                .id
        });
        let mut best: [Option<Span>; 2] = [None; 2];
        for tx in reader.transactions(stream_filter(stream)).unwrap() {
            let tx = tx.unwrap();
            if let Some(i) = generators.iter().position(|&id| id == tx.generator) {
                let candidate = Span::new(tx.key, tx.start, tx.end);
                if best[i].is_none_or(|current| candidate.rank() > current.rank()) {
                    best[i] = Some(candidate);
                }
            }
        }
        let [read, write] = best;
        let write = write.expect("missing write transaction");
        (
            Self { reader, write },
            read.expect("missing read transaction"),
        )
    }

    fn write(&self) -> Span {
        self.write
    }

    fn expand(&mut self, read: Span, write: Span) -> [Span; 4] {
        let edges = self.reader.relations().filter_map(|edge| {
            let edge = edge.unwrap();
            let phase = phase_index(&edge.name)?;
            let (Endpoint::Located(source), Endpoint::Located(sink)) = (edge.source, edge.sink)
            else {
                panic!("expected located phase endpoints");
            };
            Some((phase, source, sink))
        });
        let mut phases = Phases::select(read, write, edges);
        for (i, parent) in [read, write].into_iter().enumerate() {
            let [address, data] = [phases.keys[2 * i].stream, phases.keys[2 * i + 1].stream];
            for stream in [Some(address), (data != address).then_some(data)]
                .into_iter()
                .flatten()
            {
                let filter = TxFilter {
                    stream: Some(stream),
                    overlap: Some(parent.start..=parent.end),
                };
                let rows = self.reader.transactions(filter).unwrap();
                phases.fill(
                    stream,
                    rows.map(|tx| {
                        let tx = tx.unwrap();
                        (tx.key, tx)
                    }),
                    |tx| Span::new(tx.key, tx.start, tx.end),
                );
            }
        }
        phases.answers()
    }
}

fn stream_filter(stream: StreamId) -> TxFilter {
    TxFilter {
        stream: Some(stream),
        ..TxFilter::default()
    }
}

struct Reference {
    reader: FTR,
    relations: Vec<TxRelation>,
    write: GeneratorId,
}

impl Reference {
    fn longest(&self, id: GeneratorId) -> Span {
        let generator = &self.reader.tx_generators[&id];
        let stream = StreamId(generator.stream_id.0 as u64);
        generator
            .transactions
            .iter()
            .map(|tx| Span::reference(stream, tx))
            .max_by_key(Span::rank)
            .unwrap_or_else(|| panic!("missing {} transaction", generator.name))
    }

    fn load(&mut self, stream: ReferenceStreamId) {
        if !self.reader.tx_streams[&stream].transactions_loaded {
            self.reader.load_stream_into_memory(stream).unwrap();
        }
    }
}

impl Session for Reference {
    fn open_read(path: PathBuf) -> (Self, Span) {
        let mut reader = parse_ftr(path).unwrap();
        let relations = mem::take(&mut reader.tx_relations);
        let stream = reader
            .get_stream_from_name(PARENT_STREAM.to_owned())
            .expect("missing parent stream")
            .id;
        let [read, write] = OPERATIONS.map(|name| {
            reader
                .get_generator_from_name(Some(stream), name.to_owned())
                .unwrap_or_else(|| panic!("missing {name} generator"))
                .id
        });
        let mut session = Self {
            reader,
            relations,
            write,
        };
        session.load(stream);
        let read = session.longest(read);
        (session, read)
    }

    fn write(&self) -> Span {
        self.longest(self.write)
    }

    fn expand(&mut self, read: Span, write: Span) -> [Span; 4] {
        let edges = self.relations.iter().filter_map(|edge| {
            let phase = phase_index(&edge.name)?;
            let source = TxKey {
                stream: StreamId(edge.source_stream_id.0 as u64),
                id: TxId(edge.source_tx_id.0 as u64),
            };
            let sink = TxKey {
                stream: StreamId(edge.sink_stream_id.0 as u64),
                id: TxId(edge.sink_tx_id.0 as u64),
            };
            Some((phase, source, sink))
        });
        let mut phases = Phases::select(read, write, edges);
        for stream in phases.streams() {
            let id = ReferenceStreamId(stream.0.try_into().unwrap());
            self.load(id);
            let rows = self.reader.tx_streams[&id]
                .generators
                .iter()
                .flat_map(|id| &self.reader.tx_generators[id].transactions);
            phases.fill(
                stream,
                rows.map(|tx| (reference_key(stream, tx), tx)),
                |tx| Span::reference(stream, tx),
            );
        }
        phases.answers()
    }
}

fn run<S: Session>(path: PathBuf) {
    let started = Instant::now();
    let (mut session, read) = S::open_read(path);
    let read_ready = Instant::now();
    let write = session.write();
    let write_ready = Instant::now();
    let phases = session.expand(read, write);
    let finished = Instant::now();
    let rss = peak_rss_kib();
    println!(
        "{} {} {} {} {rss}",
        (read_ready - started).as_nanos(),
        (write_ready - read_ready).as_nanos(),
        (finished - write_ready).as_nanos(),
        (finished - started).as_nanos(),
    );
    for (label, span) in OPERATIONS.into_iter().zip([read, write]) {
        span.print(label);
    }
    for (label, span) in PHASE_LABELS.into_iter().zip(phases) {
        span.print(label);
    }
}

fn main() {
    let mut args = env::args_os().skip(1);
    let backend = args.next();
    let path = args.next();
    match (backend.as_deref().and_then(|arg| arg.to_str()), path) {
        (Some("product"), Some(path)) if args.next().is_none() => run::<Product>(path.into()),
        (Some("reference"), Some(path)) if args.next().is_none() => run::<Reference>(path.into()),
        _ => panic!("expected product|reference TRACE"),
    }
}
