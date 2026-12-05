//! Read and write FTR transaction traces.
//!
//! The reader indexes metadata and chunk headers at open. Queries decode the
//! selected chunks in file order. The writer emits bounded chunks to any
//! [`std::io::Write`] destination.

mod decode;
mod model;
mod profile;
mod reader;
mod writer;

pub use model::{
    Attribute, Compression, Endpoint, Epoch, Error, Generator, GeneratorId, Info, Phase, Relation,
    Result, Stream, StreamId, Tick, Transaction, TxFilter, TxId, TxKey, Value,
};
pub use reader::Reader;
pub use writer::{TxHandle, Writer};
