use std::{
    collections::BTreeMap,
    fs::File,
    io::Write,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{
    Attribute, Compression, Error, GeneratorId, Phase, Result, StreamId, Tick, TxId, TxKey, Value,
    profile::{MAX_ATTRIBUTES, MAX_CATALOG_ENTRIES, MAX_CHUNK, MAX_INDEX_ENTRIES},
};

mod dictionary;
mod wire;

use dictionary::Dictionary;

const PORTION: usize = 256 * 1024;
const MAX_SPARE_BLOCKS: usize = 8;
const MAX_SPARE_BLOCK_CAPACITY: usize = 64 * 1024;
const METADATA_PORTION: usize = 64 * 1024;
const ARRAY_OVERHEAD: usize = 2;
const MAX_REUSED_OPEN_ATTR_BYTES: usize = 128;
const MAX_EXTRA_OPEN_ATTR_BUFFERS: usize = 3;
// Session IDs stay valid in handles after a writer is dropped.
static NEXT_ORIGIN: AtomicUsize = AtomicUsize::new(0);

/// A transaction handle issued by one writer.
///
/// Use it with that writer. A handle can identify an endpoint for a relation
/// even after the transaction ends.
#[derive(Debug)]
pub struct TxHandle {
    origin: usize,
    key: TxKey,
    slot: Option<usize>,
}

/// A synchronous FTR writer.
///
/// The writer keeps all unique strings in memory until it is finished or
/// dropped. A large dictionary can exhaust available memory.
///
/// The writer accepts overlapping transactions and buffers completed records
/// in chunks. Call [`finish`](Self::finish) to close the file and flush the
/// destination. After an I/O error, all further operations return an I/O error.
///
/// ```
/// use ftr_io::{Compression, Writer};
///
/// let mut writer = Writer::new(Vec::new(), -12, Compression::None)?;
/// let bus = writer.add_stream("bus", "AXI")?;
/// let read = writer.add_generator(bus, "read")?;
/// let tx = writer.begin(read, 100)?;
/// writer.end(&tx, 160)?;
/// let bytes = writer.finish()?;
/// # Ok::<(), ftr_io::Error>(())
/// ```
pub struct Writer<W> {
    out: wire::Output<W>,
    origin: usize,
    streams: u64,
    generators: Vec<StreamId>,
    next_tx: u64,
    slots: Vec<OpenSlot>,
    free_slot: Option<usize>,
    open_count: usize,
    dictionary: Dictionary,
    directory: Vec<u8>,
    blocks: BTreeMap<u64, TxBlock>,
    spare_blocks: Vec<Vec<u8>>,
    relations: Vec<u8>,
    ready_bytes: usize,
    emitted_chunks: usize,
    // Keep the largest returned buffer available for bulk writes.
    attribute_buffer: Vec<u8>,
    small_attribute_buffers: [Vec<u8>; MAX_EXTRA_OPEN_ATTR_BUFFERS],
    small_attribute_count: usize,
}

impl Writer<File> {
    /// Create or truncate a file and write its FTR header.
    pub fn create(
        path: impl AsRef<Path>,
        timescale_exp: i64,
        compression: Compression,
    ) -> Result<Self> {
        Self::new(
            File::create(path).map_err(Error::Io)?,
            timescale_exp,
            compression,
        )
    }
}

impl<W: Write> Writer<W> {
    /// Write the FTR header to a destination. One tick is `10^timescale_exp` seconds.
    pub fn new(out: W, timescale_exp: i64, compression: Compression) -> Result<Self> {
        let origin = NEXT_ORIGIN
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| limit("writer ID space"))?;
        Ok(Self {
            out: wire::Output::new(out, timescale_exp, compression)?,
            origin,
            streams: 0,
            generators: Vec::new(),
            next_tx: 0,
            slots: Vec::new(),
            free_slot: None,
            open_count: 0,
            dictionary: Dictionary::default(),
            directory: Vec::new(),
            blocks: BTreeMap::new(),
            spare_blocks: Vec::new(),
            relations: Vec::new(),
            ready_bytes: 0,
            emitted_chunks: 0,
            attribute_buffer: Vec::new(),
            small_attribute_buffers: Default::default(),
            small_attribute_count: 0,
        })
    }

    /// Declare a stream. Names and kinds can repeat.
    pub fn add_stream(&mut self, name: &str, kind: &str) -> Result<StreamId> {
        self.out.healthy()?;
        self.check_catalog()?;
        self.stage(|writer| {
            let name = writer.dictionary.id(name)?;
            let kind = writer.dictionary.id(kind)?;
            let stream = StreamId(writer.streams);
            writer.append_directory(16, [stream.0, name, kind])?;
            writer.streams += 1;
            Ok(stream)
        })
    }

    /// Declare a generator for a stream already issued by this writer.
    pub fn add_generator(&mut self, stream: StreamId, name: &str) -> Result<GeneratorId> {
        self.out.healthy()?;
        if stream.0 >= self.streams {
            return Err(invalid_input("unknown stream"));
        }
        self.check_catalog()?;
        let name = self.dictionary.id(name)?;
        let generator = GeneratorId(self.generators.len() as u64);
        self.append_directory(17, [generator.0, name, stream.0])?;
        self.generators.push(stream);
        Ok(generator)
    }

    /// Open a transaction at the given tick and return its handle.
    pub fn begin(&mut self, generator: GeneratorId, start: Tick) -> Result<TxHandle> {
        self.out.healthy()?;
        let key = self.next_key(generator)?;
        // Reserve one index entry so a successful begin can always emit a
        // block at end, regardless of the other transactions and relations.
        self.check_index_entries(self.open_count + 1)?;
        // Move at most a small allocation. A large bulk buffer stays available
        // to the next bulk write, even if this transaction stays open.
        let capacity = self.attribute_buffer.capacity();
        let attributes = if capacity != 0 && capacity <= MAX_REUSED_OPEN_ATTR_BYTES {
            std::mem::take(&mut self.attribute_buffer)
        } else if self.small_attribute_count != 0 {
            self.small_attribute_count -= 1;
            std::mem::take(&mut self.small_attribute_buffers[self.small_attribute_count])
        } else {
            Vec::new()
        };
        let open = OpenSlot::Active(OpenTx {
            id: key.id,
            generator,
            start,
            count: 0,
            attributes,
        });
        let slot = if let Some(slot) = self.free_slot {
            let OpenSlot::Free(next) = std::mem::replace(&mut self.slots[slot], open) else {
                unreachable!("free transaction slot");
            };
            self.free_slot = next;
            slot
        } else {
            let slot = self.slots.len();
            self.slots.push(open);
            slot
        };
        self.open_count += 1;
        Ok(self.issue(key, Some(slot)))
    }

    /// Append an attribute to an open transaction in call order.
    #[inline]
    pub fn attribute(&mut self, tx: &TxHandle, attr: Attribute) -> Result<()> {
        self.out.healthy()?;
        self.check_handle(tx)?;
        self.stage(|writer| {
            let slot = tx.slot.ok_or_else(closed_transaction)?;
            let open = writer.slots[slot].active(tx.key.id)?;
            check_attributes(open.count + 1)?;
            encode_attribute(&mut writer.dictionary, &mut open.attributes, &attr)?;
            open.count += 1;
            Ok(())
        })
    }

    /// End an open transaction. The end tick must be at least its start tick.
    pub fn end(&mut self, tx: &TxHandle, end: Tick) -> Result<()> {
        self.out.healthy()?;
        self.check_handle(tx)?;
        let slot = tx.slot.ok_or_else(closed_transaction)?;
        let open = self.slots[slot].active(tx.key.id)?;
        check_time(open.start, end)?;
        let record = TxRecord {
            key: tx.key,
            generator: open.generator,
            start: open.start,
            end,
        };
        let mut bytes = [0; TX_PREFIX_BYTES];
        let prefix = record.encode_prefix(&mut bytes, open.count);
        let len = prefix.len() + open.attributes.len();
        self.prepare_record(Some(record.key.stream), len, self.open_count - 1)?;
        let OpenSlot::Active(mut open) =
            std::mem::replace(&mut self.slots[slot], OpenSlot::Free(self.free_slot))
        else {
            unreachable!("open transaction slot");
        };
        self.free_slot = Some(slot);
        self.open_count -= 1;
        let result = self.append_transaction(record, prefix, &open.attributes);
        open.attributes.clear();
        if open.attributes.capacity() > self.attribute_buffer.capacity() {
            std::mem::swap(&mut self.attribute_buffer, &mut open.attributes);
        }
        let capacity = open.attributes.capacity();
        if capacity != 0
            && capacity <= MAX_REUSED_OPEN_ATTR_BYTES
            && self.small_attribute_count < MAX_EXTRA_OPEN_ATTR_BUFFERS
        {
            self.small_attribute_buffers[self.small_attribute_count] = open.attributes;
            self.small_attribute_count += 1;
        }
        result
    }

    /// Write a complete transaction and return a handle for relations.
    pub fn write_transaction(
        &mut self,
        generator: GeneratorId,
        start: Tick,
        end: Tick,
        attributes: Vec<Attribute>,
    ) -> Result<TxHandle> {
        self.out.healthy()?;
        let key = self.next_key(generator)?;
        check_time(start, end)?;
        check_attributes(attributes.len())?;

        let record = TxRecord {
            key,
            generator,
            start,
            end,
        };
        let mut encoded = std::mem::take(&mut self.attribute_buffer);
        let result = self.stage(|writer| {
            for attr in &attributes {
                encode_attribute(&mut writer.dictionary, &mut encoded, attr)?;
            }
            let mut bytes = [0; TX_PREFIX_BYTES];
            let prefix = record.encode_prefix(&mut bytes, attributes.len());
            writer.prepare_record(
                Some(key.stream),
                prefix.len() + encoded.len(),
                writer.open_count,
            )?;
            writer.append_transaction(record, prefix, &encoded)?;
            Ok(writer.issue(key, None))
        });
        encoded.clear();
        self.attribute_buffer = encoded;
        result
    }

    /// Record a directed relation from source to sink.
    ///
    /// Both handles must belong to this writer. Their transactions can still
    /// be open when this method is called.
    pub fn relate(&mut self, name: &str, source: &TxHandle, sink: &TxHandle) -> Result<()> {
        self.out.healthy()?;
        self.check_handle(source)?;
        self.check_handle(sink)?;
        self.stage(|writer| {
            let name = writer.dictionary.id(name)?;
            let mut bytes = [0; 1 + 5 * wire::MAX_SCALAR_BYTES];
            let mut len = wire::encode_head(&mut bytes, 4, 5);
            for field in [
                name,
                source.key.id.0,
                sink.key.id.0,
                source.key.stream.0,
                sink.key.stream.0,
            ] {
                len += wire::encode_head(&mut bytes[len..], 0, field);
            }
            writer.prepare_record(None, len, writer.open_count)?;
            if writer.relations.is_empty() {
                writer.relations.push(wire::ARRAY);
                writer.ready_bytes += ARRAY_OVERHEAD;
            }
            writer.relations.extend_from_slice(&bytes[..len]);
            writer.ready_bytes += len;
            writer.flush_full()
        })
    }

    /// Complete the FTR file, flush the destination and return it.
    ///
    /// Returns an error if any transactions are open. This method consumes the
    /// writer, including on error.
    pub fn finish(mut self) -> Result<W> {
        self.out.healthy()?;
        if self.open_count != 0 {
            return Err(invalid_state("transactions are still open"));
        }
        self.flush_ready()?;
        self.out.finish()
    }

    fn next_key(&self, generator: GeneratorId) -> Result<TxKey> {
        let stream = usize::try_from(generator.0)
            .ok()
            .and_then(|index| self.generators.get(index))
            .copied()
            .ok_or_else(|| invalid_input("unknown generator"))?;
        if self.next_tx == u64::MAX {
            return Err(limit("transaction ID space"));
        }
        Ok(TxKey {
            stream,
            id: TxId(self.next_tx),
        })
    }

    fn issue(&mut self, key: TxKey, slot: Option<usize>) -> TxHandle {
        self.next_tx += 1; // next_key checks the counter before a record is accepted.
        TxHandle {
            origin: self.origin,
            key,
            slot,
        }
    }

    fn check_handle(&self, tx: &TxHandle) -> Result<()> {
        if self.origin != tx.origin {
            return Err(invalid_state("handle belongs to another writer"));
        }
        Ok(())
    }

    fn check_catalog(&self) -> Result<()> {
        if self.streams as usize + self.generators.len() == MAX_CATALOG_ENTRIES {
            return Err(limit("catalog entry count"));
        }
        Ok(())
    }

    // Only dictionary entries can change before argument and profile checks
    // complete. An I/O error ends the session and can follow a partial write.
    fn stage<T>(&mut self, operation: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let checkpoint = self.dictionary.checkpoint();
        let result = operation(self);
        if matches!(&result, Err(error) if !matches!(error, Error::Io(_))) {
            self.dictionary.rollback(checkpoint);
        }
        result
    }

    fn append_directory(&mut self, tag: u64, fields: [u64; 3]) -> Result<()> {
        if self.directory.is_empty() {
            self.directory.push(wire::ARRAY);
        }
        wire::head(&mut self.directory, 6, tag);
        wire::head(&mut self.directory, 4, 3);
        for field in fields {
            wire::uint(&mut self.directory, field);
        }
        if self.directory.len() >= METADATA_PORTION {
            self.flush_metadata()?;
        }
        Ok(())
    }

    fn check_index_entries(&self, extra: usize) -> Result<()> {
        let pending = self.blocks.len() + usize::from(!self.relations.is_empty());
        if self.emitted_chunks + pending + extra > MAX_INDEX_ENTRIES {
            return Err(limit("indexed chunk count"));
        }
        Ok(())
    }

    // A stream identifies a transaction block. None identifies the relation chunk.
    fn prepare_record(
        &mut self,
        stream: Option<StreamId>,
        record_len: usize,
        reserved: usize,
    ) -> Result<()> {
        let standalone_len = record_len + ARRAY_OVERHEAD;
        if standalone_len > MAX_CHUNK {
            return Err(limit("record exceeds chunk size"));
        }

        let existing = match stream {
            Some(stream) => self.blocks.contains_key(&stream.0),
            None => !self.relations.is_empty(),
        };
        let extra = if existing { record_len } else { standalone_len };
        let split = self.ready_bytes != 0 && self.ready_bytes + extra > PORTION;
        self.check_index_entries(reserved + usize::from(split || !existing))?;
        if split {
            self.flush_ready()?;
        }
        Ok(())
    }

    fn append_transaction(
        &mut self,
        record: TxRecord,
        prefix: &[u8],
        attributes: &[u8],
    ) -> Result<()> {
        let block = self.blocks.entry(record.key.stream.0).or_insert_with(|| {
            self.ready_bytes += ARRAY_OVERHEAD;
            let mut payload = self.spare_blocks.pop().unwrap_or_default();
            payload.push(wire::ARRAY);
            TxBlock {
                min_start: record.start,
                max_end: record.end,
                payload,
            }
        });
        block.min_start = block.min_start.min(record.start);
        block.max_end = block.max_end.max(record.end);
        block.payload.extend_from_slice(prefix);
        block.payload.extend_from_slice(attributes);
        self.ready_bytes += prefix.len() + attributes.len();
        self.flush_full()
    }

    fn flush_full(&mut self) -> Result<()> {
        if self.ready_bytes >= PORTION {
            self.flush_ready()?;
        }
        Ok(())
    }

    fn flush_metadata(&mut self) -> Result<()> {
        self.dictionary.flush(&mut self.out)?;
        if !self.directory.is_empty() {
            self.directory.push(wire::BREAK);
            self.out.chunk(10, &[], &self.directory)?;
            self.directory.clear();
        }
        Ok(())
    }

    fn flush_ready(&mut self) -> Result<()> {
        self.flush_metadata()?;
        while let Some((stream, mut block)) = self.blocks.pop_first() {
            block.payload.push(wire::BREAK);
            self.out.chunk(
                12,
                &[stream, block.min_start, block.max_end],
                &block.payload,
            )?;
            self.emitted_chunks += 1;
            if self.spare_blocks.len() < MAX_SPARE_BLOCKS
                && block.payload.capacity() <= MAX_SPARE_BLOCK_CAPACITY
            {
                block.payload.clear();
                self.spare_blocks.push(block.payload);
            }
        }
        if !self.relations.is_empty() {
            self.relations.push(wire::BREAK);
            self.out.chunk(14, &[], &self.relations)?;
            self.relations.clear();
            self.emitted_chunks += 1;
        }
        self.ready_bytes = 0;
        Ok(())
    }
}

enum OpenSlot {
    Active(OpenTx),
    Free(Option<usize>),
}

impl OpenSlot {
    #[inline]
    fn active(&mut self, id: TxId) -> Result<&mut OpenTx> {
        match self {
            Self::Active(tx) if tx.id == id => Ok(tx),
            _ => Err(closed_transaction()),
        }
    }
}

struct OpenTx {
    id: TxId,
    generator: GeneratorId,
    start: Tick,
    count: usize,
    attributes: Vec<u8>,
}

struct TxBlock {
    min_start: Tick,
    max_end: Tick,
    payload: Vec<u8>,
}

struct TxRecord {
    key: TxKey,
    generator: GeneratorId,
    start: Tick,
    end: Tick,
}

// Outer array length, transaction tag, inner array, and four unsigned fields.
const TX_PREFIX_BYTES: usize = 2 + 5 * wire::MAX_SCALAR_BYTES;

impl TxRecord {
    #[inline]
    fn encode_prefix<'a>(&self, bytes: &'a mut [u8; TX_PREFIX_BYTES], count: usize) -> &'a [u8] {
        let mut len = wire::encode_head(bytes, 4, count as u64 + 1);
        bytes[len..len + 2].copy_from_slice(&[0xc6, 0x84]);
        len += 2;
        for field in [self.key.id.0, self.generator.0, self.start, self.end] {
            len += wire::encode_head(&mut bytes[len..], 0, field);
        }
        &bytes[..len]
    }
}

enum AttrData {
    Bool(bool),
    Uint(u64),
    Int(i64),
    Float(f64),
}

#[inline]
fn encode_attribute(dict: &mut Dictionary, out: &mut Vec<u8>, attr: &Attribute) -> Result<()> {
    let name = dict.attribute_id(&attr.name)?;
    use AttrData::{Bool, Float, Int, Uint};
    let (type_id, data) = match &attr.value {
        Value::Bool(value) => (0, Bool(*value)),
        Value::Enum(text) => (1, Uint(dict.id(text)?)),
        Value::Int(value) => (2, Int(*value)),
        Value::Uint(value) => (3, Uint(*value)),
        Value::Float(value) => (4, Float(*value)),
        Value::Bits(text) => (5, Uint(dict.id(text)?)),
        Value::Logic(text) => (6, Uint(dict.id(text)?)),
        Value::Fixed(value) => (7, Float(*value)),
        Value::UFixed(value) => (8, Float(*value)),
        Value::Pointer(value) => (9, Uint(*value)),
        Value::Text(text) => (10, Uint(dict.id(text)?)),
        Value::Time(value) => (11, Uint(*value)),
    };
    let phase = match attr.phase {
        Phase::Begin => 7,
        Phase::Record => 8,
        Phase::End => 9,
    };

    // The tag, array header, and type ID each occupy one byte.
    let mut record = [0; 3 + 2 * wire::MAX_SCALAR_BYTES];
    record[0] = 0xc0 | phase;
    record[1] = 0x83;
    let type_offset = 2 + wire::encode_head(&mut record[2..], 0, name);
    record[type_offset] = type_id;
    let value_offset = type_offset + 1;
    let encoded = &mut record[value_offset..];
    let value_len = match data {
        Bool(value) => {
            encoded[0] = 0xf4 + u8::from(value);
            1
        }
        Uint(value) => wire::encode_head(encoded, 0, value),
        Int(value) => wire::encode_int(encoded, value),
        Float(value) => wire::encode_float(encoded, value),
    };
    out.extend_from_slice(&record[..value_offset + value_len]);
    Ok(())
}

fn check_time(start: Tick, end: Tick) -> Result<()> {
    if end < start {
        return Err(invalid_input("end tick precedes start tick"));
    }
    Ok(())
}

fn check_attributes(count: usize) -> Result<()> {
    if count > MAX_ATTRIBUTES {
        return Err(limit("transaction attribute count"));
    }
    Ok(())
}

fn closed_transaction() -> Error {
    invalid_state("transaction is not open")
}

fn invalid_input(message: &str) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

fn invalid_state(message: &str) -> Error {
    Error::InvalidState {
        message: message.into(),
    }
}

fn limit(message: &str) -> Error {
    Error::Limit {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_transactions_reuse_small_attribute_buffers() -> Result<()> {
        let mut writer = Writer::new(Vec::new(), -9, Compression::None)?;
        let stream = writer.add_stream("stream", "test")?;
        let generator = writer.add_generator(stream, "tx")?;
        writer.attribute_buffer.reserve(64);
        let previous = writer.begin(generator, 0)?;
        writer.attribute_buffer.reserve(32);
        let first = writer.begin(generator, 1)?;
        writer.end(&previous, 2)?;
        let second = writer.begin(generator, 3)?;
        for handle in [&first, &second] {
            let slot = handle.slot.unwrap();
            assert!(
                writer.slots[slot]
                    .active(handle.key.id)?
                    .attributes
                    .capacity()
                    >= 32
            );
        }
        writer.end(&first, 4)?;
        writer.end(&second, 5)?;
        writer.finish()?;
        Ok(())
    }

    #[test]
    fn empty_and_small_open_transactions_do_not_take_bulk_buffers() -> Result<()> {
        let mut writer = Writer::new(Vec::new(), -9, Compression::None)?;
        let stream = writer.add_stream("stream", "test")?;
        let generator = writer.add_generator(stream, "tx")?;
        writer.attribute_buffer.reserve(1 << 20);
        let reserved = writer.attribute_buffer.capacity();
        let empty = writer.begin(generator, 0)?;
        let small = writer.begin(generator, 1)?;
        assert_eq!(writer.attribute_buffer.capacity(), reserved);
        writer.attribute(
            &small,
            Attribute {
                name: "flag".into(),
                phase: Phase::Begin,
                value: Value::Bool(true),
            },
        )?;
        assert_eq!(writer.attribute_buffer.capacity(), reserved);
        assert!(
            writer.slots[empty.slot.unwrap()]
                .active(empty.key.id)?
                .attributes
                .capacity()
                == 0
        );
        assert!(
            writer.slots[small.slot.unwrap()]
                .active(small.key.id)?
                .attributes
                .capacity()
                <= MAX_REUSED_OPEN_ATTR_BYTES
        );
        writer.end(&empty, 2)?;
        writer.end(&small, 2)?;
        writer.finish()?;
        Ok(())
    }

    #[test]
    fn open_transactions_reserve_room_at_the_index_limit() -> Result<()> {
        let mut writer = Writer::new(Vec::new(), -9, Compression::None)?;
        let first = writer.add_stream("first", "test")?;
        let second = writer.add_stream("second", "test")?;
        let g1 = writer.add_generator(first, "tx")?;
        let g2 = writer.add_generator(second, "tx")?;
        writer.emitted_chunks = MAX_INDEX_ENTRIES - 2;
        let tx = writer.begin(g2, 0)?;
        writer.write_transaction(g1, 0, 0, Vec::new())?;

        assert!(matches!(writer.begin(g1, 0), Err(Error::Limit { .. })));
        assert!(matches!(writer.begin(g2, 0), Err(Error::Limit { .. })));
        assert!(matches!(
            writer.relate("edge", &tx, &tx),
            Err(Error::Limit { .. })
        ));
        writer.write_transaction(g1, 0, 0, Vec::new())?;
        writer.end(&tx, 0)?;
        writer.finish()?;
        Ok(())
    }
}
