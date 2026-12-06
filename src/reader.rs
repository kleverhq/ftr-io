use std::{
    collections::{HashMap, hash_map::Entry},
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::Path,
    sync::Arc,
};

use foldhash::fast::RandomState;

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
    reuse: BlockReuse,
}

#[derive(Default)]
struct Catalog {
    strings: HashMap<u64, (u64, Arc<str>), RandomState>,
    string_bytes: usize,
    streams: Vec<Stream>,
    stream_positions: HashMap<StreamId, u64, RandomState>,
    generators: Vec<Generator>,
    generator_positions: HashMap<GeneratorId, (u64, StreamId), RandomState>,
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
    rows: ChunkRows,
    bounds: Option<(Tick, Tick)>,
    slot: Option<usize>,
    candidate: Option<BlockCandidate>,
}

const REUSE_SLOTS: usize = 4;
const REUSE_RAW_BYTES: usize = 128 * 1024;
const REUSE_SLOT_BYTES: usize = 512 * 1024;

#[derive(Default)]
struct BlockReuse {
    slots: [Option<RememberedBlock>; REUSE_SLOTS],
    next: usize,
}

struct RememberedBlock {
    chunk: u64,
    state: ReuseState,
}

enum ReuseState {
    Seen,
    TooLarge,
    Cached(Vec<Transaction>),
}

impl BlockReuse {
    fn find(&self, chunk: u64) -> Option<usize> {
        self.slots
            .iter()
            .position(|slot| slot.as_ref().is_some_and(|block| block.chunk == chunk))
    }

    fn remember(&mut self, chunk: u64) {
        self.slots[self.next] = Some(RememberedBlock {
            chunk,
            state: ReuseState::Seen,
        });
        self.next = (self.next + 1) % REUSE_SLOTS;
    }
}

enum TransactionRows<A, B> {
    Scan(A),
    Window(B),
}

impl<A, B> Iterator for TransactionRows<A, B>
where
    A: Iterator<Item = Result<Transaction>>,
    B: Iterator<Item = Result<Transaction>>,
{
    type Item = Result<Transaction>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Scan(rows) => rows.next(),
            Self::Window(rows) => rows.next(),
        }
    }
}

#[derive(Default)]
struct BlockCandidate {
    rows: Vec<Transaction>,
    attribute_bytes: usize,
}

impl BlockCandidate {
    fn reserve_row(&mut self, row: &Transaction) -> bool {
        let capacity = self.rows.capacity();
        let next_capacity = if capacity == self.rows.len() {
            capacity.max(2) * 2
        } else {
            capacity
        };
        // The strings already belong to the catalog. Count the full capacities
        // of both vectors, including unused space.
        let attributes = self.attribute_bytes.saturating_add(
            row.attributes
                .capacity()
                .saturating_mul(size_of::<Attribute>()),
        );
        if attributes.saturating_add(next_capacity * size_of::<Transaction>()) > REUSE_SLOT_BYTES {
            return false;
        }
        self.rows.reserve_exact(next_capacity - self.rows.len());
        self.attribute_bytes = attributes;
        true
    }
}

#[cold]
fn retain_row(
    candidate: &mut Option<BlockCandidate>,
    row: Transaction,
    matched: bool,
) -> Option<Transaction> {
    let staging = candidate.as_mut().unwrap();
    if staging.reserve_row(&row) {
        let result = matched.then(|| row.clone());
        staging.rows.push(row);
        result
    } else {
        *candidate = None;
        matched.then_some(row)
    }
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
            reuse: BlockReuse::default(),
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
        Ok(if filter.overlap.is_some() {
            TransactionRows::Window(self.transaction_rows::<true>(filter))
        } else {
            TransactionRows::Scan(self.transaction_rows::<false>(filter))
        })
    }

    fn transaction_rows<const WINDOW: bool>(
        &mut self,
        filter: TxFilter,
    ) -> impl Iterator<Item = Result<Transaction>> + '_ {
        let catalog = &self.catalog;
        let source = &mut self.source;
        let reuse = &mut self.reuse;
        let mut blocks = self.transactions.iter_mut().filter({
            let filter = filter.clone();
            move |block| {
                filter.stream.is_none_or(|stream| stream == block.stream)
                    && overlaps(&filter, block.start, block.end)
            }
        });
        let mut buffers = Buffers::default();
        let mut scan: Option<TxScan<'_>> = None;
        let mut replay: Option<(usize, usize)> = None;
        until_error(move || {
            loop {
                if WINDOW && let Some((slot, index)) = &mut replay {
                    let ReuseState::Cached(rows) = &reuse.slots[*slot].as_ref().unwrap().state
                    else {
                        unreachable!("replay references a cached block")
                    };
                    while let Some(row) = rows.get(*index) {
                        *index += 1;
                        if overlaps(&filter, row.start, row.end) {
                            return Ok(Some(row.clone()));
                        }
                    }
                    replay = None;
                }

                if let Some(active) = &mut scan {
                    if let Some(row) = active.rows.next(&buffers, |input| {
                        read_transaction(input, active.block, catalog)
                    })? {
                        active.bounds = Some(match active.bounds {
                            Some((start, end)) => (start.min(row.start), end.max(row.end)),
                            None => (row.start, row.end),
                        });
                        if !WINDOW {
                            return Ok(Some(row));
                        }
                        let matched = overlaps(&filter, row.start, row.end);
                        if active.candidate.is_some() {
                            if let Some(row) = retain_row(&mut active.candidate, row, matched) {
                                return Ok(Some(row));
                            }
                        } else if matched {
                            return Ok(Some(row));
                        }
                        continue;
                    }
                    if let Some((start, end)) = active.bounds {
                        active.block.start = start;
                        active.block.end = end;
                    }
                    if WINDOW {
                        let payload = active.block.payload;
                        if let Some(slot) = active.slot {
                            let state = &mut reuse.slots[slot].as_mut().unwrap().state;
                            if matches!(state, ReuseState::Seen) {
                                *state = match active.candidate.take() {
                                    Some(candidate) => ReuseState::Cached(candidate.rows),
                                    None => ReuseState::TooLarge,
                                };
                            }
                        } else if reusable(payload)
                            && active
                                .bounds
                                .is_some_and(|(start, end)| overlaps(&filter, start, end))
                        {
                            reuse.remember(payload.chunk);
                        }
                    }
                    scan = None;
                }

                let Some(block) = blocks.next() else {
                    return Ok(None);
                };
                let payload = block.payload;
                let slot = if WINDOW && reusable(payload) {
                    reuse.find(payload.chunk)
                } else {
                    None
                };
                if let Some(slot) = slot
                    && matches!(
                        reuse.slots[slot].as_ref().unwrap().state,
                        ReuseState::Cached(_)
                    )
                {
                    replay = Some((slot, 0));
                    continue;
                }
                scan = Some(TxScan {
                    block,
                    rows: ChunkRows::open(source, payload, &mut buffers)?,
                    bounds: None,
                    slot,
                    candidate: slot
                        .filter(|&slot| {
                            matches!(reuse.slots[slot].as_ref().unwrap().state, ReuseState::Seen)
                        })
                        .map(|_| BlockCandidate::default()),
                });
            }
        })
    }

    /// Iterate over edges in file order. Endpoints are not resolved to
    /// transaction records. The iterator stops after its first error.
    pub fn relations(&mut self) -> impl Iterator<Item = Result<Relation>> + '_ {
        let catalog = &self.catalog;
        let source = &mut self.source;
        let mut chunks = self.relations.iter().copied();
        let mut buffers = Buffers::default();
        let mut active: Option<ChunkRows> = None;
        until_error(move || {
            loop {
                if let Some(rows) = &mut active {
                    let chunk = rows.payload.chunk;
                    if let Some(relation) =
                        rows.next(&buffers, |input| read_relation(input, chunk, catalog))?
                    {
                        return Ok(Some(relation));
                    }
                }
                let Some(payload) = chunks.next() else {
                    active = None;
                    return Ok(None);
                };
                active = Some(ChunkRows::open(source, payload, &mut buffers)?);
            }
        })
    }
}

fn overlaps(filter: &TxFilter, start: Tick, end: Tick) -> bool {
    filter
        .overlap
        .as_ref()
        .is_none_or(|range| start <= *range.end() && *range.start() <= end)
}

fn reusable(payload: Payload) -> bool {
    payload.raw_len.unwrap_or(payload.len) <= REUSE_RAW_BYTES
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
        6 => {
            return Err(Error::Format {
                offset,
                message: "repeated transaction header".into(),
            });
        }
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

/// A lazy scan of a payload with buffers shared between chunks.
struct ChunkRows {
    payload: Payload,
    items: Items,
    consumed: usize,
}

impl ChunkRows {
    fn open<R: Read + Seek>(
        source: &mut BufReader<R>,
        payload: Payload,
        buffers: &mut Buffers,
    ) -> Result<Self> {
        source.seek(SeekFrom::Start(payload.start))?;
        let mut input = Decoder::new(
            source,
            payload.start,
            payload.raw_len.map(|_| payload.chunk),
        );
        let bytes = payload.read(&mut input, buffers)?;
        let mut data = payload.decoder(bytes, 0);
        let items = data.items(4)?;
        Ok(Self {
            payload,
            items,
            consumed: (data.position() - payload.start) as usize,
        })
    }

    #[inline]
    fn next<T>(
        &mut self,
        buffers: &Buffers,
        read_row: impl FnOnce(&mut Decoder<&[u8]>) -> Result<T>,
    ) -> Result<Option<T>> {
        let mut input = self.payload.decoder(&buffers.raw, self.consumed);
        if self.items.next(&mut input)? {
            let row = read_row(&mut input)?;
            self.consumed = (input.position() - self.payload.start) as usize;
            Ok(Some(row))
        } else {
            input.end()?;
            Ok(None)
        }
    }
}

fn until_error<T>(next: impl FnMut() -> Result<Option<T>>) -> impl Iterator<Item = Result<T>> {
    let mut next = Some(next);
    std::iter::from_fn(move || {
        let result = next.as_mut()?().transpose();
        if !matches!(result, Some(Ok(_))) {
            next = None;
        }
        result
    })
}
