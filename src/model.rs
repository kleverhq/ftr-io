use std::{fmt, io, ops::RangeInclusive, sync::Arc};

/// An identifier for a stream within one file.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct StreamId(pub u64);

/// An identifier for a generator within one file.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct GeneratorId(pub u64);

/// A transaction identifier within a stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TxId(pub u64);

/// Time in ticks of the file's timescale.
pub type Tick = u64;

/// File metadata and the aggregate bounds declared by transaction chunks.
#[derive(Clone, Debug, PartialEq)]
pub struct Info {
    /// One tick is 10 to this power seconds.
    pub timescale_exp: i64,
    pub created_at: Epoch,
    pub block_time_bounds: Option<RangeInclusive<Tick>>,
}

/// Creation time in seconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Epoch {
    Integer(i128),
    Float(f64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stream {
    pub id: StreamId,
    pub name: Arc<str>,
    pub kind: Arc<str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Generator {
    pub id: GeneratorId,
    pub stream: StreamId,
    pub name: Arc<str>,
}

/// Producer-assigned transaction identity within one file.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct TxKey {
    pub stream: StreamId,
    pub id: TxId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Transaction {
    pub key: TxKey,
    pub generator: GeneratorId,
    pub start: Tick,
    pub end: Tick,
    /// Attributes in file order, including repeated names and phases.
    pub attributes: Vec<Attribute>,
}

/// Header filters for a transaction query. An absent field imposes no restriction.
#[derive(Clone, Debug, Default)]
pub struct TxFilter {
    pub stream: Option<StreamId>,
    /// Closed interval. A result can begin before the interval or end after it.
    pub overlap: Option<RangeInclusive<Tick>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Attribute {
    pub phase: Phase,
    pub name: Arc<str>,
    pub value: Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Begin,
    Record,
    End,
}

/// The value of an attribute, preserving its wire type.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Bool(bool),
    Enum(Arc<str>),
    Int(i64),
    Uint(u64),
    Float(f64),
    Bits(Arc<str>),
    Logic(Arc<str>),
    Fixed(f64),
    UFixed(f64),
    Pointer(u64),
    Text(Arc<str>),
    Time(Tick),
}

/// A directed edge from source to sink.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Relation {
    pub name: Arc<str>,
    pub source: Endpoint,
    pub sink: Endpoint,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Endpoint {
    Located(TxKey),
    /// A legacy reference without a stream ID.
    Unlocated(TxId),
}

/// Chunk encoding used by a writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Compression {
    None,
    /// A raw LZ4 block with a separate uncompressed length.
    Lz4,
}

pub type Result<T> = std::result::Result<T, Error>;

/// The error returned by an FTR operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    Io(io::Error),
    /// The offset is a file position or the chunk start for compressed data.
    Format {
        offset: u64,
        message: String,
    },
    Unsupported {
        offset: u64,
        message: String,
    },
    Limit {
        message: String,
    },
    InvalidInput {
        message: String,
    },
    InvalidState {
        message: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(out, "I/O error: {error}"),
            Self::Format { offset, message } => {
                write!(out, "invalid FTR at byte {offset}: {message}")
            }
            Self::Unsupported { offset, message } => {
                write!(out, "unsupported FTR at byte {offset}: {message}")
            }
            Self::Limit { message } => write!(out, "FTR limit: {message}"),
            Self::InvalidInput { message } => write!(out, "invalid input: {message}"),
            Self::InvalidState { message } => write!(out, "invalid state: {message}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
