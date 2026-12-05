use std::{
    collections::{HashMap, hash_map::Entry},
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
    sync::Arc,
};

use crate::{
    Attribute, Endpoint, Epoch, Error, Generator, GeneratorId, Info, Phase, Relation, Result,
    Stream, StreamId, Tick, Transaction, TxFilter, TxId, TxKey, Value,
    decode::{Decoder, Items},
    profile::*,
};

/// An indexed reader for a complete, immutable FTR source.
///
/// ```no_run
/// use ftr_io::{Reader, TxFilter};
///
/// let mut trace = Reader::open("capture.ftr")?;
/// let filter = TxFilter {
///     overlap: Some(100..=180),
///     ..TxFilter::default()
/// };
/// for tx in trace.transactions(filter)? {
///     let tx = tx?;
///     println!("{:?} {}..={}", tx.key, tx.start, tx.end);
/// }
/// # Ok::<(), ftr_io::Error>(())
/// ```
pub struct Reader<R> {
    source: BufReader<R>,
    info: Info,
    catalog: Catalog,
    transactions: Vec<TxBlock>,
    relations: Vec<Payload>,
}

#[derive(Default)]
struct Catalog {
    strings: HashMap<u64, (u64, Arc<str>)>,
    string_bytes: usize,
    streams: Vec<Stream>,
    stream_positions: HashMap<StreamId, u64>,
    generators: Vec<Generator>,
    generator_positions: HashMap<GeneratorId, (u64, StreamId)>,
}

#[derive(Clone, Copy)]
struct Payload {
    chunk: u64,
    start: u64,
    len: usize,
    raw_len: Option<usize>,
}

struct TxBlock {
    stream: StreamId,
    start: Tick,
    end: Tick,
    payload: Payload,
}

struct TxScan<'a> {
    block: &'a mut TxBlock,
    bounds: Option<(Tick, Tick)>,
}

#[derive(Default)]
struct Buffers {
    raw: Vec<u8>,
    packed: Vec<u8>,
}

impl Reader<File> {
    /// Open an FTR file and index its chunk headers.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::new(File::open(path)?)
    }
}

impl<R: Read + Seek> Reader<R> {
    /// Index the source from offset zero, regardless of its initial position.
    ///
    /// The index checks chunk framing, time bounds and the catalog. Transaction
    /// and relation payloads are validated only as an iterator visits them.
    pub fn new(source: R) -> Result<Self> {
        // Keep scan read-ahead small. Payload reads use the chunk buffer.
        let mut source = BufReader::with_capacity(256, source);
        let len = source.seek(SeekFrom::End(0))?;
        source.seek(SeekFrom::Start(0))?;

        let mut input = Decoder::new(&mut source, 0, None);
        input.expect_tag(55799)?;
        if input.items(4)?.len().is_some() {
            return Err(input.format("expected an indefinite FTR container"));
        }
        let mut buffers = Buffers::default();
        let mut info = read_info(&mut input, len, &mut buffers)?;
        let mut catalog = Catalog::default();
        let mut transactions = Vec::new();
        let mut relations = Vec::new();
        while !input.take_break()? {
            let chunk = input.position();
            let tag = input.tag()?;
            let indefinite = match tag {
                6 => return Err(input.format("repeated Info chunk")),
                8 | 10 | 14 => false,
                9 | 11 | 15 => input.tuple(2)?,
                12 => input.tuple(4)?,
                13 => input.tuple(5)?,
                _ => return Err(unsupported(chunk, "chunk tag", tag)),
            };
            let bounds = if matches!(tag, 12 | 13) {
                let stream = StreamId(input.uint()?);
                let start = input.uint()?;
                let end = input.uint()?;
                catalog.check_stream(stream, chunk, &input)?;
                if start > end {
                    return Err(input.format("inverted transaction block bounds"));
                }
                Some((stream, start, end))
            } else {
                None
            };
            let payload = Payload::read_header(&mut input, chunk, tag % 2 == 1, len)?;
            match tag {
                8..=11 => {
                    let bytes = payload.read(&mut input, &mut buffers)?;
                    let mut data = payload.decoder(bytes, 0);
                    if matches!(tag, 8 | 9) {
                        catalog.read_dictionary(&mut data, chunk)?;
                    } else {
                        catalog.read_directory(&mut data, chunk)?;
                    }
                    data.end()?;
                }
                _ => {
                    if transactions.len() + relations.len() == MAX_INDEX_ENTRIES {
                        return Err(limit("deferred chunk count", MAX_INDEX_ENTRIES));
                    }
                    input.skip(payload.len as u64)?;
                    if let Some((stream, start, end)) = bounds {
                        info.block_time_bounds = Some(match &info.block_time_bounds {
                            Some(range) => start.min(*range.start())..=end.max(*range.end()),
                            None => start..=end,
                        });
                        transactions.push(TxBlock {
                            stream,
                            start,
                            end,
                            payload,
                        });
                    } else {
                        relations.push(payload);
                    }
                }
            }
            input.end_tuple(indefinite)?;
        }
        input.end()?;

        Ok(Self {
            source,
            info,
            catalog,
            transactions,
            relations,
        })
    }

    pub fn info(&self) -> &Info {
        &self.info
    }

    /// Streams in declaration order.
    pub fn streams(&self) -> &[Stream] {
        &self.catalog.streams
    }

    /// Generators in declaration order.
    pub fn generators(&self) -> &[Generator] {
        &self.catalog.generators
    }

    /// Iterate over transactions in file order.
    ///
    /// Only blocks that can intersect the filter are decoded. After a successful
    /// block scan, later queries can use the bounds found in its rows. The
    /// iterator yields the first payload error and then stops. It does not
    /// check for duplicate transaction keys.
    pub fn transactions(
        &mut self,
        filter: TxFilter,
    ) -> Result<impl Iterator<Item = Result<Transaction>> + '_> {
        if let Some(stream) = filter.stream
            && !self.catalog.stream_positions.contains_key(&stream)
        {
            return Err(Error::InvalidInput {
                message: format!("unknown stream {}", stream.0),
            });
        }
        if filter
            .overlap
            .as_ref()
            .is_some_and(|range| range.is_empty())
        {
            return Err(Error::InvalidInput {
                message: "inverted query interval".into(),
            });
        }

        let catalog = &self.catalog;
        let blocks = self
            .transactions
            .iter_mut()
            .filter({
                let filter = filter.clone();
                move |block| {
                    filter.stream.is_none_or(|stream| stream == block.stream)
                        && overlaps(&filter, block.start, block.end)
                }
            })
            .map(|block| {
                let scan = TxScan {
                    block,
                    bounds: None,
                };
                (scan.block.payload, scan)
            });
        Ok(rows(
            &mut self.source,
            blocks,
            move |input, scan| {
                let row = read_transaction(input, scan.block, catalog)?;
                scan.bounds = Some(match scan.bounds {
                    Some((start, end)) => (start.min(row.start), end.max(row.end)),
                    None => (row.start, row.end),
                });
                Ok(overlaps(&filter, row.start, row.end).then_some(row))
            },
            |scan| {
                if let Some((start, end)) = scan.bounds {
                    scan.block.start = start;
                    scan.block.end = end;
                }
            },
        ))
    }

    /// Iterate over edges in file order. Endpoints are not resolved to
    /// transaction records. The iterator stops after its first error.
    pub fn relations(&mut self) -> impl Iterator<Item = Result<Relation>> + '_ {
        let catalog = &self.catalog;
        let chunks = self
            .relations
            .iter()
            .copied()
            .map(|payload| (payload, payload.chunk));
        rows(
            &mut self.source,
            chunks,
            |input, chunk| read_relation(input, *chunk, catalog).map(Some),
            |_| {},
        )
    }
}

fn overlaps(filter: &TxFilter, start: Tick, end: Tick) -> bool {
    filter
        .overlap
        .as_ref()
        .is_none_or(|range| start <= *range.end() && *range.start() <= end)
}

fn limit(name: &str, max: usize) -> Error {
    Error::Limit {
        message: format!("{name} exceeds {max}"),
    }
}

fn unsupported(offset: u64, kind: &str, value: u64) -> Error {
    Error::Unsupported {
        offset,
        message: format!("unknown {kind} {value}"),
    }
}

impl Payload {
    fn read_header(
        input: &mut Decoder<impl BufRead>,
        chunk: u64,
        packed: bool,
        end: u64,
    ) -> Result<Self> {
        let raw_len = if packed {
            let len = input.uint()?;
            if len > MAX_CHUNK as u64 {
                return Err(limit("decoded chunk bytes", MAX_CHUNK));
            }
            Some(len as usize)
        } else {
            None
        };
        let len = input.string_len(2)?;
        let bound = if packed { MAX_PACKED_CHUNK } else { MAX_CHUNK };
        let start = input.position();
        if len > end.saturating_sub(start) {
            return Err(input.format("payload extends past end of file"));
        }
        if len > bound as u64 {
            return Err(limit("stored chunk bytes", bound));
        }
        Ok(Self {
            chunk,
            start,
            len: len as usize,
            raw_len,
        })
    }

    fn read<'a>(
        self,
        input: &mut Decoder<impl BufRead>,
        buffers: &'a mut Buffers,
    ) -> Result<&'a [u8]> {
        if let Some(raw_len) = self.raw_len {
            buffers.packed.resize(self.len, 0);
            input.read(&mut buffers.packed)?;
            buffers.raw.resize(raw_len, 0);
            let actual = lz4_flex::block::decompress_into(&buffers.packed, &mut buffers.raw)
                .map_err(|error| Error::Format {
                    offset: self.chunk,
                    message: format!("invalid raw LZ4 block: {error}"),
                })?;
            if actual != raw_len {
                return Err(Error::Format {
                    offset: self.chunk,
                    message: format!("LZ4 produced {actual} bytes, expected {raw_len}"),
                });
            }
        } else {
            buffers.raw.resize(self.len, 0);
            input.read(&mut buffers.raw)?;
        }
        Ok(&buffers.raw)
    }

    fn decoder(self, bytes: &[u8], consumed: usize) -> Decoder<&[u8]> {
        Decoder::new(
            &bytes[consumed..],
            self.start + consumed as u64,
            self.raw_len.map(|_| self.chunk),
        )
    }
}

fn read_info(input: &mut Decoder<impl BufRead>, end: u64, buffers: &mut Buffers) -> Result<Info> {
    let chunk = input.position();
    let tag = input.tag()?;
    match tag {
        6 => {}
        8..=17 => return Err(input.format("Info must be the first chunk")),
        _ => return Err(unsupported(chunk, "chunk tag", tag)),
    }
    if input.peek()?.is_some_and(|head| head >> 5 == 2) {
        let payload = Payload::read_header(input, chunk, false, end)?;
        let mut data = payload.decoder(payload.read(input, buffers)?, 0);
        let info = read_info_fields(&mut data)?;
        data.end()?;
        Ok(info)
    } else {
        read_info_fields(input)
    }
}

fn read_info_fields(input: &mut Decoder<impl BufRead>) -> Result<Info> {
    let indefinite = input.tuple(2)?;
    let timescale_exp = input.i64()?;
    input.expect_tag(1)?;
    let created_at = if input.peek()?.is_some_and(|head| head >> 5 == 7) {
        Epoch::Float(input.float()?)
    } else {
        Epoch::Integer(input.integer()?)
    };
    input.end_tuple(indefinite)?;
    Ok(Info {
        timescale_exp,
        created_at,
        block_time_bounds: None,
    })
}

impl Catalog {
    fn read_dictionary(&mut self, input: &mut Decoder<&[u8]>, chunk: u64) -> Result<()> {
        let mut items = input.items(5)?;
        while items.next(input)? {
            if self.strings.len() == MAX_DICTIONARY_ENTRIES {
                return Err(limit("dictionary entries", MAX_DICTIONARY_ENTRIES));
            }
            let id = input.uint()?;
            let len = input.string_len(3)?;
            if len > (MAX_DICTIONARY_BYTES - self.string_bytes) as u64 {
                return Err(limit("dictionary UTF-8 bytes", MAX_DICTIONARY_BYTES));
            }
            let text = input.text(len as usize)?;
            match self.strings.entry(id) {
                Entry::Vacant(slot) => slot.insert((chunk, Arc::from(text))),
                Entry::Occupied(_) => return Err(input.format("repeated dictionary ID")),
            };
            self.string_bytes += len as usize;
        }
        Ok(())
    }

    fn read_directory(&mut self, input: &mut Decoder<&[u8]>, chunk: u64) -> Result<()> {
        let mut items = input.items(4)?;
        while items.next(input)? {
            if self.streams.len() + self.generators.len() == MAX_CATALOG_ENTRIES {
                return Err(limit("catalog entries", MAX_CATALOG_ENTRIES));
            }
            let offset = input.offset();
            let tag = input.tag()?;
            if !matches!(tag, 16 | 17) {
                return Err(unsupported(offset, "directory tag", tag));
            }
            let indefinite = input.tuple(3)?;
            let id = input.uint()?;
            let name = self.read_string(input, chunk)?;
            let kind_or_stream = input.uint()?;
            input.end_tuple(indefinite)?;
            if tag == 16 {
                let id = StreamId(id);
                let kind = self.string(kind_or_stream, chunk, input)?;
                match self.stream_positions.entry(id) {
                    Entry::Vacant(slot) => slot.insert(chunk),
                    Entry::Occupied(_) => return Err(input.format("repeated stream ID")),
                };
                self.streams.push(Stream { id, name, kind });
            } else {
                let id = GeneratorId(id);
                let stream = StreamId(kind_or_stream);
                self.check_stream(stream, chunk, input)?;
                match self.generator_positions.entry(id) {
                    Entry::Vacant(slot) => slot.insert((chunk, stream)),
                    Entry::Occupied(_) => return Err(input.format("repeated generator ID")),
                };
                self.generators.push(Generator { id, stream, name });
            }
        }
        Ok(())
    }

    fn check_stream(&self, id: StreamId, chunk: u64, input: &Decoder<impl BufRead>) -> Result<()> {
        if self
            .stream_positions
            .get(&id)
            .is_some_and(|at| *at <= chunk)
        {
            Ok(())
        } else {
            Err(input.format(format!("unknown or late stream ID {}", id.0)))
        }
    }

    fn read_string(&self, input: &mut Decoder<impl BufRead>, chunk: u64) -> Result<Arc<str>> {
        let id = input.uint()?;
        self.string(id, chunk, input)
    }

    fn string(&self, id: u64, chunk: u64, input: &Decoder<impl BufRead>) -> Result<Arc<str>> {
        match self.strings.get(&id) {
            Some((at, text)) if *at < chunk => Ok(Arc::clone(text)),
            _ => Err(input.format(format!("unknown or late dictionary ID {id}"))),
        }
    }
}

fn read_transaction(
    input: &mut Decoder<&[u8]>,
    block: &TxBlock,
    catalog: &Catalog,
) -> Result<Transaction> {
    let mut fields = input.items(4)?;
    if !fields.next(input)? {
        return Err(input.format("empty transaction"));
    }
    let offset = input.offset();
    match input.tag()? {
        6 => {}
        7..=9 => return Err(input.format("transaction must start with its header")),
        tag => return Err(unsupported(offset, "transaction header tag", tag)),
    }
    let indefinite = input.tuple(4)?;
    let id = TxId(input.uint()?);
    let generator = GeneratorId(input.uint()?);
    let start = input.uint()?;
    let end = input.uint()?;
    input.end_tuple(indefinite)?;
    if start > end || start < block.start || end > block.end {
        return Err(input.format("invalid transaction bounds for this block"));
    }
    if !matches!(catalog.generator_positions.get(&generator), Some((at, stream))
        if *at < block.payload.chunk && *stream == block.stream)
    {
        return Err(input.format(format!(
            "generator {} is unavailable for this stream",
            generator.0
        )));
    }

    if fields.len().is_some_and(|n| n > MAX_ATTRIBUTES as u64) {
        return Err(limit("attributes in one transaction", MAX_ATTRIBUTES));
    }
    // Reserve only what can fit in the remaining payload.
    let capacity = fields
        .len()
        .unwrap_or(0)
        .min((input.remaining() / 5) as u64) as usize;
    let mut attributes = Vec::with_capacity(capacity);
    while fields.next(input)? {
        if attributes.len() == MAX_ATTRIBUTES {
            return Err(limit("attributes in one transaction", MAX_ATTRIBUTES));
        }
        attributes.push(read_attribute(input, block.payload.chunk, catalog)?);
    }
    Ok(Transaction {
        key: TxKey {
            stream: block.stream,
            id,
        },
        generator,
        start,
        end,
        attributes,
    })
}

fn read_attribute(input: &mut Decoder<&[u8]>, chunk: u64, catalog: &Catalog) -> Result<Attribute> {
    let offset = input.offset();
    let phase = match input.tag()? {
        7 => Phase::Begin,
        8 => Phase::Record,
        9 => Phase::End,
        tag => return Err(unsupported(offset, "attribute phase tag", tag)),
    };
    let indefinite = input.tuple(3)?;
    let name = catalog.read_string(input, chunk)?;
    let offset = input.offset();
    let value = match input.uint()? {
        0 => Value::Bool(input.boolean()?),
        1 => Value::Enum(catalog.read_string(input, chunk)?),
        2 => Value::Int(input.i64()?),
        3 => Value::Uint(input.uint()?),
        4 => Value::Float(input.float()?),
        5 => Value::Bits(catalog.read_string(input, chunk)?),
        6 => Value::Logic(catalog.read_string(input, chunk)?),
        7 => Value::Fixed(input.float()?),
        8 => Value::UFixed(input.float()?),
        9 => Value::Pointer(input.uint()?),
        10 => Value::Text(catalog.read_string(input, chunk)?),
        11 => Value::Time(input.uint()?),
        tag => return Err(unsupported(offset, "attribute type", tag)),
    };
    input.end_tuple(indefinite)?;
    Ok(Attribute { phase, name, value })
}

fn read_relation(input: &mut Decoder<&[u8]>, chunk: u64, catalog: &Catalog) -> Result<Relation> {
    let len = input.items(4)?.len();
    if len.is_some_and(|n| !matches!(n, 3 | 5)) {
        return Err(input.format("expected a 3- or 5-element relation"));
    }
    let name = catalog.read_string(input, chunk)?;
    let source = TxId(input.uint()?);
    let sink = TxId(input.uint()?);
    let (source, sink) = if len == Some(3) || (len.is_none() && input.take_break()?) {
        (Endpoint::Unlocated(source), Endpoint::Unlocated(sink))
    } else {
        let from = StreamId(input.uint()?);
        let to = StreamId(input.uint()?);
        input.end_tuple(len.is_none())?;
        catalog.check_stream(from, chunk, input)?;
        catalog.check_stream(to, chunk, input)?;
        (
            Endpoint::Located(TxKey {
                stream: from,
                id: source,
            }),
            Endpoint::Located(TxKey {
                stream: to,
                id: sink,
            }),
        )
    };
    Ok(Relation { name, source, sink })
}

/// Both iterators use one reusable set of payload buffers. A row is decoded
/// only when requested, even when its chunk contains more rows.
fn rows<'a, R: Read + Seek, M: 'a, T>(
    source: &'a mut BufReader<R>,
    mut chunks: impl Iterator<Item = (Payload, M)> + 'a,
    mut read_row: impl FnMut(&mut Decoder<&[u8]>, &mut M) -> Result<Option<T>> + 'a,
    mut finish: impl FnMut(&mut M) + 'a,
) -> impl Iterator<Item = Result<T>> + 'a {
    let mut buffers = Buffers::default();
    let mut active: Option<(Payload, M, Items, usize)> = None;
    let mut failed = false;

    std::iter::from_fn(move || {
        if failed {
            return None;
        }
        let result = (|| loop {
            if let Some((payload, meta, items, consumed)) = &mut active {
                let mut input = payload.decoder(&buffers.raw, *consumed);
                if items.next(&mut input)? {
                    let row = read_row(&mut input, meta)?;
                    *consumed = (input.position() - payload.start) as usize;
                    if row.is_some() {
                        return Ok(row);
                    }
                    continue;
                }
                input.end()?;
                finish(meta);
            }

            let Some((payload, meta)) = chunks.next() else {
                active = None;
                return Ok(None);
            };
            source.seek(SeekFrom::Start(payload.start))?;
            let mut input = Decoder::new(
                &mut *source,
                payload.start,
                payload.raw_len.map(|_| payload.chunk),
            );
            let bytes = payload.read(&mut input, &mut buffers)?;
            let mut data = payload.decoder(bytes, 0);
            let items = data.items(4)?;
            active = Some((
                payload,
                meta,
                items,
                (data.position() - payload.start) as usize,
            ));
        })();
        failed = result.is_err();
        result.transpose()
    })
}
