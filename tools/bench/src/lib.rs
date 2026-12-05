use std::{
    fmt,
    fs::{self, File},
    io::{BufReader, Read},
    time::Instant,
};

pub const STREAMS: u64 = 8;
pub const BATCH: u64 = 4096;
pub const KIND: &str = "bus";
pub const GENERATOR: &str = "request";
pub const RELATION: &str = "responds";
pub const TIMESCALE: i64 = -9;

pub fn stream_name(stream: u64) -> String {
    format!("bus.{stream}")
}

pub fn stream(index: u64) -> u64 {
    index % STREAMS + 1
}

pub fn edge_step(count: u64) -> u64 {
    (count / 2).div_ceil(16)
}

pub fn has_edge(index: u64, count: u64) -> bool {
    (index / 2).is_multiple_of(edge_step(count))
}

pub fn addr(index: u64) -> u64 {
    // SplitMix64 finalizer. Keep the payload within signed CBOR reader limits.
    let mut value = index.wrapping_add(0x9e3779b97f4a7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    (value ^ (value >> 31)) & ((1 << 48) - 1)
}

pub const ATTRS: [(u64, &str, u64); 4] = [
    (0, "addr", 3),
    (1, "stamp", 11),
    (1, "data", 3),
    (2, "response", 3),
];

pub fn values(index: u64, address: u64) -> [u64; 4] {
    [address, index * 10 + 3, address << 11, index % 4]
}

pub fn read_batch<'a>(
    input: &mut BufReader<File>,
    bytes: &'a mut [u8],
) -> impl Iterator<Item = u64> + 'a {
    input.read_exact(bytes).unwrap();
    let (rows, remainder) = bytes.as_chunks();
    assert!(remainder.is_empty());
    rows.iter().copied().map(u64::from_le_bytes)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Digest {
    count: u64,
    sum: u64,
    xor: u64,
}

impl Digest {
    pub fn add(&mut self, hash: Hash) {
        self.count += 1;
        self.sum = self.sum.wrapping_add(hash.0);
        self.xor ^= hash.0;
    }

    pub fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.sum = self.sum.wrapping_add(other.sum);
        self.xor ^= other.xor;
    }
}

#[derive(Clone, Copy)]
pub struct Hash(u64);

impl Hash {
    pub fn of(fields: &[u64]) -> Self {
        let mut hash = Self(0xcbf29ce484222325);
        for &field in fields {
            hash.number(field);
        }
        hash
    }

    pub fn number(&mut self, value: u64) {
        self.0 = (self.0 ^ value).rotate_left(17).wrapping_mul(0x100000001b3);
    }

    pub fn string(&mut self, value: &str) {
        self.number(value.len() as u64);
        for byte in value.bytes() {
            self.byte(byte);
        }
    }

    fn byte(&mut self, value: u8) {
        self.0 = (self.0 ^ u64::from(value)).wrapping_mul(0x100000001b3);
    }

    pub fn attribute(&mut self, phase: u64, name: &str, ty: u64, value: u64) {
        self.number(phase);
        self.string(name);
        self.number(ty);
        self.number(value);
    }
}

pub fn transaction(stream: u64, id: u64, generator: u64, start: u64, end: u64, len: usize) -> Hash {
    Hash::of(&[0, stream, id, generator, start, end, len as u64])
}

pub fn relation(name: &str, source: u64, from: u64, sink: u64, to: u64) -> Hash {
    let mut hash = Hash::of(&[1, source, from, sink, to]);
    hash.string(name);
    hash
}

pub fn catalog_stream(id: u64, name: &str, kind: &str) -> Hash {
    let mut hash = Hash::of(&[2, id]);
    hash.string(name);
    hash.string(kind);
    hash
}

pub fn catalog_generator(id: u64, stream: u64, name: &str) -> Hash {
    let mut hash = Hash::of(&[3, id, stream]);
    hash.string(name);
    hash
}

impl fmt::Display for Digest {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{} {:016x}{:016x}", self.count, self.sum, self.xor)
    }
}

pub fn signature(digest: Digest, windows: &[Digest]) -> String {
    std::iter::once(&digest)
        .chain(windows)
        .map(Digest::to_string)
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn peak_rss_kib() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|field| field.split_whitespace().next())
        .unwrap()
        .parse()
        .unwrap()
}

#[derive(Clone, Copy, Default)]
pub struct Query {
    pub stream: Option<u64>,
    pub window: Option<(u64, u64)>,
    pub exact_id: Option<u64>,
    pub address: bool,
}

impl Query {
    pub fn overlaps(self, start: u64, end: u64) -> bool {
        self.window
            .is_none_or(|(left, right)| start <= right && left <= end)
    }
}

pub fn read_case<R: impl_reader::Backend>(scenario: &str, count: u64, open: impl FnOnce() -> R) {
    // Construct query parameters before starting the timer.
    let anchor = (count / 2 / STREAMS) * STREAMS;
    let tick = anchor * 10;
    let mut queries = (0..16).map(|i| Query {
        stream: Some(1),
        window: Some((tick + i * 80 + 10, tick + i * 80 + 410)),
        ..Query::default()
    });
    let started = Instant::now();
    let mut reader = open();
    let mut windows = Vec::new();
    let digest = match scenario {
        "catalog" => reader.catalog(),
        "scan" => reader.query(Query::default()),
        "stream" => reader.query(Query {
            stream: Some(1),
            ..Query::default()
        }),
        "viewport-cold" => reader.query(queries.next().unwrap()),
        "viewport-repeat" => {
            let mut digest = Digest::default();
            for query in queries {
                let window = reader.query(query);
                windows.push(window);
                digest.merge(window);
            }
            digest
        }
        "overlap-edge" => reader.query(Query {
            stream: Some(1),
            window: Some((tick + 15, tick + 15)),
            ..Query::default()
        }),
        "addr" => reader.query(Query {
            address: true,
            ..Query::default()
        }),
        "txkey" => reader.query(Query {
            stream: Some(1),
            exact_id: Some(anchor + 1),
            ..Query::default()
        }),
        "relations" => reader.edges(None).0,
        "relation-jump" => {
            let step = edge_step(count);
            let edge_index = ((count / 2).div_ceil(step) / 2) * step * 2;
            let (mut digest, target) = reader.edges(Some(edge_index + 1));
            let (stream, id) = target.unwrap();
            digest.merge(reader.query(Query {
                stream: Some(stream),
                exact_id: Some(id),
                ..Query::default()
            }));
            digest
        }
        _ => panic!("unknown read scenario {scenario}"),
    };
    let elapsed = started.elapsed().as_nanos();
    println!(
        "{elapsed} {} {}",
        peak_rss_kib(),
        signature(digest, &windows)
    );
}

pub mod impl_reader {
    use super::{Digest, Query};

    pub type RelationResult = (Digest, Option<(u64, u64)>);

    pub trait Backend {
        fn catalog(&self) -> Digest;
        fn query(&mut self, query: Query) -> Digest;
        fn edges(&mut self, source_id: Option<u64>) -> RelationResult;
    }
}
