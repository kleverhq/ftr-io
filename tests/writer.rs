use std::{
    cell::{Cell, RefCell},
    io::{self, Cursor, Write},
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
};

use ftr_io::{
    Attribute, Compression, Endpoint, Epoch, Error, GeneratorId, Phase, Reader, Relation, StreamId,
    TxFilter, TxId, TxKey, Value, Writer,
};

#[test]
fn minres_wire_forms() {
    let chunks = chunks(&sample(Compression::None));
    assert_eq!(
        chunks,
        [
            // Dense keys, from stream name and kind through relation name.
            Chunk::new(
                8,
                b"\xae\x00\x63bus\x01\x63AXI\x02\x64read\x03\x63dst\x04\x65write\x05\x64edge\x06\x64attr\x07\x61E\x08\x64001X\x09\x62XZ\x0a\x62hi\x0b\x65later\x0c\x63log\x0d\x64emit",
            ),
            Chunk::new(
                10,
                b"\x9f\xd0\x83\x00\x00\x01\xd1\x83\x00\x02\x00\xd0\x83\x01\x03\x01\xd1\x83\x01\x04\x01\xd0\x83\x02\x0b\x0c\xd1\x83\x02\x0d\x02\xff",
            ),
            Chunk {
                tag: 12,
                bounds: Some([0, 10, 20]),
                payload: [
                    b"\x9f\x8e\xc6\x84\x00\x00\x0a\x14".as_slice(),
                    b"\xc7\x83\x06\x00\xf5\xc8\x83\x06\x01\x07",
                    b"\xc8\x83\x06\x02\x3b\x7f\xff\xff\xff\xff\xff\xff\xff",
                    b"\xc8\x83\x06\x03\x1b\xff\xff\xff\xff\xff\xff\xff\xff",
                    b"\xc8\x83\x06\x04\xfa\x3f\xc0\x00\x00",
                    b"\xc8\x83\x06\x05\x08\xc8\x83\x06\x06\x09",
                    b"\xc8\x83\x06\x07\xfa\x80\x00\x00\x00",
                    b"\xc8\x83\x06\x08\xfb\x3f\xb9\x99\x99\x99\x99\x99\x9a",
                    b"\xc8\x83\x06\x09\x18\x40\xc8\x83\x06\x0a\x0a",
                    b"\xc8\x83\x06\x0b\x18\x42",
                    b"\xc9\x83\x06\x04\xfb\x7f\xf8\x00\x00\x00\x00\x42\x00\xff",
                ]
                .concat(),
            },
            Chunk {
                tag: 12,
                bounds: Some([1, 12, 12]),
                payload: b"\x9f\x81\xc6\x84\x01\x01\x0c\x0c\xff".to_vec(),
            },
            Chunk {
                tag: 12,
                bounds: Some([2, 0, u64::MAX]),
                payload: b"\x9f\x81\xc6\x84\x02\x02\x00\x1b\xff\xff\xff\xff\xff\xff\xff\xff\xff"
                    .to_vec(),
            },
            Chunk::new(14, b"\x9f\x85\x05\x00\x01\x00\x01\x85\x05\x01\x00\x01\x00\xff"),
        ],
    );
}

#[test]
fn writer_records_creation_time_in_epoch_seconds() -> ftr_io::Result<()> {
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let bytes = Writer::new(Vec::new(), -12, Compression::None)?.finish()?;
    let after = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let reader = Reader::new(Cursor::new(bytes))?;
    let Epoch::Integer(seconds) = reader.info().created_at else {
        panic!("expected an integer creation time");
    };
    assert!((i128::from(before)..=i128::from(after)).contains(&seconds));
    Ok(())
}

#[test]
fn stream_only_scan_returns_transactions_from_the_selected_stream() -> ftr_io::Result<()> {
    for compression in [Compression::None, Compression::Lz4] {
        let mut reader = Reader::new(Cursor::new(sample(compression)))?;
        let stream = StreamId(1);
        let keys = reader
            .transactions(TxFilter {
                stream: Some(stream),
                overlap: None,
            })?
            .map(|row| row.map(|row| row.key))
            .collect::<ftr_io::Result<Vec<_>>>()?;
        assert_eq!(
            keys,
            [TxKey {
                stream,
                id: TxId(1)
            }]
        );
    }
    Ok(())
}

#[test]
fn raw_lz4_has_same_chunk_payloads() {
    let plain = chunks(&sample(Compression::None));
    let compressed = chunks(&sample(Compression::Lz4));
    assert_eq!(plain.len(), compressed.len());
    for (plain, compressed) in plain.into_iter().zip(compressed) {
        assert_eq!(compressed.tag, plain.tag + 1);
        assert_eq!(compressed.bounds, plain.bounds);
        assert_eq!(compressed.payload, plain.payload);
    }
}

fn sample(compression: Compression) -> Vec<u8> {
    let mut writer = Writer::new(Vec::new(), -12, compression).unwrap();
    let bus = writer.add_stream("bus", "AXI").unwrap();
    let read = writer.add_generator(bus, "read").unwrap();
    let dst = writer.add_stream("dst", "AXI").unwrap();
    let write = writer.add_generator(dst, "write").unwrap();

    let a = writer.begin(read, 10).unwrap();
    let b = writer.begin(write, 12).unwrap();
    writer.relate("edge", &a, &b).unwrap();
    writer.end(&b, 12).unwrap();

    for (phase, value) in [
        (Phase::Begin, Value::Bool(true)),
        (Phase::Record, Value::Enum("E".into())),
        (Phase::Record, Value::Int(i64::MIN)),
        (Phase::Record, Value::Uint(u64::MAX)),
        (Phase::Record, Value::Float(1.5)),
        (Phase::Record, Value::Bits("001X".into())),
        (Phase::Record, Value::Logic("XZ".into())),
        (Phase::Record, Value::Fixed(-0.0)),
        (Phase::Record, Value::UFixed(0.1)),
        (Phase::Record, Value::Pointer(64)),
        (Phase::Record, Value::Text("hi".into())),
        (Phase::Record, Value::Time(66)),
        (
            Phase::End,
            Value::Float(f64::from_bits(0x7ff8_0000_0000_4200)),
        ),
    ] {
        writer
            .attribute(
                &a,
                Attribute {
                    name: "attr".into(),
                    phase,
                    value,
                },
            )
            .unwrap();
    }

    assert!(matches!(writer.end(&a, 9), Err(Error::InvalidInput { .. })));
    writer.end(&a, 20).unwrap();
    writer.relate("edge", &b, &a).unwrap();

    let later = writer.add_stream("later", "log").unwrap();
    let emit = writer.add_generator(later, "emit").unwrap();
    writer.write_transaction(emit, 0, u64::MAX, vec![]).unwrap();
    writer.finish().unwrap()
}

#[test]
fn batches_share_budget_and_isolate_large_transactions() {
    let mut writer = Writer::new(Vec::new(), -12, Compression::Lz4).unwrap();
    let a = writer.add_stream("a", "").unwrap();
    let b = writer.add_stream("b", "").unwrap();
    let a = writer.add_generator(a, "gen").unwrap();
    let b = writer.add_generator(b, "gen").unwrap();
    let first = writer.write_transaction(a, 100, 110, vec![]).unwrap();
    let second = writer.write_transaction(b, 200, 220, vec![]).unwrap();
    for _ in 0..30_000 {
        writer.relate("edge", &first, &second).unwrap();
    }
    for _ in 0..30_000 {
        writer.write_transaction(a, 100, 110, vec![]).unwrap();
    }

    let attr = Attribute {
        name: "attr".into(),
        phase: Phase::Record,
        value: Value::Uint(u64::MAX),
    };
    writer
        .write_transaction(a, 300, 330, vec![attr; 23_000])
        .unwrap();
    let last = writer.write_transaction(a, 1, 2, vec![]).unwrap();
    writer.relate("edge", &last, &second).unwrap();
    let chunks = chunks(&writer.finish().unwrap());

    let records: Vec<_> = chunks
        .iter()
        .filter(|chunk| matches!(chunk.tag, 13 | 15))
        .collect();
    let first_relations = records.iter().position(|chunk| chunk.tag == 15).unwrap();
    let before_large = records
        .iter()
        .position(|chunk| chunk.bounds == Some([0, 300, 330]))
        .unwrap();
    assert!(first_relations < before_large);
    assert!(
        records[first_relations..before_large]
            .iter()
            .any(|chunk| chunk.tag == 13)
    );
    assert_eq!(
        records
            .iter()
            .filter(|chunk| chunk.payload.len() > 256 * 1024)
            .count(),
        1
    );
    assert_eq!(records[before_large + 1].bounds, Some([0, 1, 2]));
    assert_eq!(records[before_large + 2].tag, 15);
}

#[test]
fn late_metadata_precedes_new_references() -> ftr_io::Result<()> {
    let mut writer = Writer::new(Vec::new(), -12, Compression::Lz4)?;
    let first_stream = writer.add_stream("first", "kind")?;
    let first_generator = writer.add_generator(first_stream, "gen")?;
    let open = writer.begin(first_generator, 500)?;
    let large_attr = Attribute {
        name: "flag".into(),
        phase: Phase::Record,
        value: Value::Bool(true),
    };
    writer.write_transaction(first_generator, 10, 20, vec![large_attr.clone(); 54_000])?;

    let late_stream = writer.add_stream("late", "kind")?;
    let late_generator = writer.add_generator(late_stream, "new")?;
    let late = writer.begin(late_generator, 100)?;
    writer.relate("forward", &open, &late)?;
    let late_attr = Attribute {
        name: "late attribute".into(),
        phase: Phase::End,
        value: Value::Text("x".repeat(70_000).into()),
    };
    writer.attribute(&late, late_attr.clone())?;
    for _ in 0..54_000 {
        writer.attribute(&late, large_attr.clone())?;
    }
    writer.end(&late, 110)?;
    writer.end(&open, 600)?;
    let bytes = writer.finish()?;

    let wire = chunks(&bytes);
    let tags: Vec<_> = wire.iter().map(|chunk| chunk.tag).collect();
    assert_eq!(tags, [9, 11, 13, 9, 9, 11, 15, 13, 13]);

    let mut reader = Reader::new(Cursor::new(bytes))?;
    assert_eq!(reader.info().block_time_bounds, Some(10..=600));
    let filter = TxFilter {
        stream: Some(late_stream),
        overlap: Some(110..=110),
    };
    let rows = reader
        .transactions(filter)?
        .collect::<ftr_io::Result<Vec<_>>>()?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].generator, late_generator);
    assert_eq!(rows[0].attributes[0], late_attr);
    assert_eq!(
        reader.relations().collect::<ftr_io::Result<Vec<_>>>()?,
        [Relation {
            name: "forward".into(),
            source: Endpoint::Located(TxKey {
                stream: first_stream,
                id: TxId(0)
            }),
            sink: Endpoint::Located(rows[0].key),
        }],
    );
    Ok(())
}

#[test]
fn invalid_arguments_preserve_writer_state() {
    let mut writer = Writer::new(Vec::new(), -12, Compression::None).unwrap();
    assert!(matches!(
        writer.add_generator(StreamId(0), "invalid"),
        Err(Error::InvalidInput { .. })
    ));
    let too_large = "x".repeat(64 * 1024 * 1024);
    assert!(matches!(
        writer.add_stream("discarded", &too_large),
        Err(Error::Limit { .. })
    ));
    // A one-string dictionary chunk also needs space for its map, key and text heads.
    assert!(matches!(
        writer.add_stream(&too_large, ""),
        Err(Error::Limit { .. })
    ));
    let stream = writer.add_stream("s", "k").unwrap();
    let generator = writer.add_generator(stream, "g").unwrap();
    assert!(matches!(
        writer.begin(GeneratorId(1), 0),
        Err(Error::InvalidInput { .. })
    ));
    assert!(matches!(
        writer.write_transaction(generator, 1, 0, vec![]),
        Err(Error::InvalidInput { .. })
    ));

    let mut foreign = Writer::new(io::sink(), -12, Compression::None).unwrap();
    let other_stream = foreign.add_stream("s", "k").unwrap();
    let other_generator = foreign.add_generator(other_stream, "g").unwrap();
    let other = foreign
        .write_transaction(other_generator, 0, 0, vec![])
        .unwrap();
    let tx = writer.begin(generator, 0).unwrap();
    let attr = Attribute {
        name: "a".into(),
        phase: Phase::Begin,
        value: Value::Bool(false),
    };
    assert!(matches!(
        writer.attribute(&other, attr.clone()),
        Err(Error::InvalidState { .. })
    ));
    assert!(matches!(
        writer.end(&other, 0),
        Err(Error::InvalidState { .. })
    ));
    assert!(matches!(
        writer.relate("invalid", &tx, &other),
        Err(Error::InvalidState { .. })
    ));

    writer.end(&tx, 0).unwrap();
    assert!(matches!(
        writer.end(&tx, 0),
        Err(Error::InvalidState { .. })
    ));
    assert!(matches!(
        writer.attribute(&tx, attr),
        Err(Error::InvalidState { .. })
    ));
    writer.relate("ok", &tx, &tx).unwrap();

    let chunks = chunks(&writer.finish().unwrap());
    assert_eq!(
        chunks[0],
        Chunk::new(8, b"\xa4\x00\x61s\x01\x61k\x02\x61g\x03\x62ok")
    );
    assert_eq!(chunks[2].payload, b"\x9f\x81\xc6\x84\x00\x00\x00\x00\xff");
}

#[test]
fn closed_handles_cannot_modify_a_reused_slot() -> ftr_io::Result<()> {
    let mut writer = Writer::new(Vec::new(), -12, Compression::None)?;
    let stream = writer.add_stream("s", "k")?;
    let generator = writer.add_generator(stream, "g")?;
    let closed = writer.begin(generator, 0)?;
    writer.end(&closed, 1)?;
    let active = writer.begin(generator, 2)?;

    assert!(matches!(
        writer.end(&closed, 3),
        Err(Error::InvalidState { .. })
    ));
    assert!(matches!(
        writer.attribute(
            &closed,
            Attribute {
                name: "closed".into(),
                phase: Phase::Record,
                value: Value::Bool(false),
            }
        ),
        Err(Error::InvalidState { .. })
    ));
    writer.relate("edge", &closed, &active)?;
    writer.end(&active, 3)?;
    writer.finish()?;
    Ok(())
}

#[test]
fn event_and_bulk_paths_share_the_attribute_limit() {
    let mut writer = Writer::new(Vec::new(), -12, Compression::None).unwrap();
    let stream = writer.add_stream("s", "k").unwrap();
    let generator = writer.add_generator(stream, "g").unwrap();
    let attr = Attribute {
        name: "a".into(),
        phase: Phase::End,
        value: Value::Bool(false),
    };
    let max = 1 << 18;
    assert!(matches!(
        writer.write_transaction(generator, 0, 0, vec![attr.clone(); max + 1]),
        Err(Error::Limit { .. })
    ));
    let tx = writer.begin(generator, 0).unwrap();
    for _ in 0..max {
        writer.attribute(&tx, attr.clone()).unwrap();
    }
    assert!(matches!(
        writer.attribute(&tx, attr.clone()),
        Err(Error::Limit { .. })
    ));
    writer.end(&tx, 0).unwrap();
    writer
        .write_transaction(generator, 0, 0, vec![attr; max])
        .unwrap();
    let chunks = chunks(&writer.finish().unwrap());
    assert_eq!(chunks[2].payload.len(), 13 + max * 5);
    assert_eq!(chunks[3].payload.len(), chunks[2].payload.len());
    assert_eq!(chunks[2].payload[8], 0);
    assert_eq!(chunks[3].payload[8], 1);
}

#[test]
fn partial_io_failure_is_terminal() {
    let sink = Probe::default();
    let mut writer = Writer::new(sink.clone(), -12, Compression::None).unwrap();
    let stream = writer.add_stream("s", "k").unwrap();
    let generator = writer.add_generator(stream, "g").unwrap();
    let tx = writer.begin(generator, 0).unwrap();
    let attr = Attribute {
        name: "a".into(),
        phase: Phase::End,
        value: Value::Bool(false),
    };
    for _ in 0..54_000 {
        writer.attribute(&tx, attr.clone()).unwrap();
    }

    let header_len = sink.bytes.borrow().len();
    sink.remaining.set(Some(3));
    assert!(broken_pipe(writer.end(&tx, 0)));
    assert_eq!(sink.bytes.borrow().len(), header_len + 3);
    sink.remaining.set(None);
    assert!(broken_pipe(writer.add_stream("s", "k")));
    assert!(broken_pipe(writer.add_generator(stream, "g")));
    assert!(broken_pipe(writer.begin(generator, 0)));
    assert!(broken_pipe(writer.attribute(&tx, attr)));
    assert!(broken_pipe(writer.end(&tx, 0)));
    assert!(broken_pipe(writer.write_transaction(
        generator,
        0,
        0,
        vec![]
    )));
    assert!(broken_pipe(writer.relate("edge", &tx, &tx)));
    assert!(broken_pipe(writer.finish()));
    assert_eq!(sink.bytes.borrow().len(), header_len + 3);
    assert_eq!(sink.flushes.get(), 0);
}

#[test]
fn finish_requires_closed_transactions_and_propagates_flush_errors() {
    let sink = Probe::default();
    let mut writer = Writer::new(sink.clone(), -12, Compression::None).unwrap();
    let stream = writer.add_stream("s", "k").unwrap();
    let generator = writer.add_generator(stream, "g").unwrap();
    let _tx = writer.begin(generator, 0).unwrap();
    let header_len = sink.bytes.borrow().len();
    assert!(matches!(writer.finish(), Err(Error::InvalidState { .. })));
    assert_eq!(sink.bytes.borrow().len(), header_len);
    assert_eq!(sink.flushes.get(), 0);

    let sink = Probe::default();
    sink.fail_flush.set(true);
    let writer = Writer::new(sink.clone(), -12, Compression::Lz4).unwrap();
    assert!(broken_pipe(writer.finish()));
    assert_eq!(sink.flushes.get(), 1);
    assert!(chunks(&sink.bytes.borrow()).is_empty());
}

fn broken_pipe<T>(result: ftr_io::Result<T>) -> bool {
    matches!(result, Err(Error::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe)
}

#[derive(Clone, Default)]
struct Probe {
    bytes: Rc<RefCell<Vec<u8>>>,
    remaining: Rc<Cell<Option<usize>>>,
    flushes: Rc<Cell<usize>>,
    fail_flush: Rc<Cell<bool>>,
}

impl Write for Probe {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let len = match self.remaining.get() {
            Some(0) => return Err(io::ErrorKind::BrokenPipe.into()),
            Some(remaining) => {
                let len = data.len().min(remaining);
                self.remaining.set(Some(remaining - len));
                len
            }
            None => data.len(),
        };
        self.bytes.borrow_mut().extend_from_slice(&data[..len]);
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes.set(self.flushes.get() + 1);
        if self.fail_flush.get() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Chunk {
    tag: u64,
    bounds: Option<[u64; 3]>,
    payload: Vec<u8>,
}

impl Chunk {
    fn new(tag: u64, payload: &[u8]) -> Self {
        Self {
            tag,
            bounds: None,
            payload: payload.to_vec(),
        }
    }
}

fn chunks(mut input: &[u8]) -> Vec<Chunk> {
    assert_eq!(head(&mut input, 6), 55799);
    assert_eq!(take(&mut input, 1), b"\x9f");
    assert_eq!(head(&mut input, 6), 6);
    let len = head(&mut input, 2) as usize;
    let mut info = take(&mut input, len);
    assert_eq!(take(&mut info, 3), b"\x82\x2b\xc1");
    assert!(head(&mut info, 0) > 0);
    assert!(info.is_empty());

    let mut result = Vec::new();
    while input != b"\xff" {
        let tag = head(&mut input, 6);
        assert!((8..=15).contains(&tag));
        let tx = matches!(tag, 12 | 13);
        let compressed = tag % 2 == 1;
        if tx || compressed {
            assert_eq!(
                head(&mut input, 4),
                1 + u64::from(tx) * 3 + u64::from(compressed)
            );
        }
        let bounds = tx.then(|| {
            [
                head(&mut input, 0),
                head(&mut input, 0),
                head(&mut input, 0),
            ]
        });
        let raw_len = compressed.then(|| head(&mut input, 0) as usize);
        let len = head(&mut input, 2) as usize;
        let payload = take(&mut input, len);
        let payload = if let Some(raw_len) = raw_len {
            let raw = lz4_flex::block::decompress(payload, raw_len).unwrap();
            assert_eq!(raw.len(), raw_len);
            raw
        } else {
            payload.to_vec()
        };
        result.push(Chunk {
            tag,
            bounds,
            payload,
        });
    }
    result
}

fn head(input: &mut &[u8], major: u8) -> u64 {
    let byte = take(input, 1)[0];
    assert_eq!(byte >> 5, major);
    let add = byte & 31;
    match add {
        0..=23 => u64::from(add),
        24 => u64::from(take(input, 1)[0]),
        25 => u64::from(u16::from_be_bytes(take(input, 2).try_into().unwrap())),
        26 => u64::from(u32::from_be_bytes(take(input, 4).try_into().unwrap())),
        27 => u64::from_be_bytes(take(input, 8).try_into().unwrap()),
        _ => panic!("unexpected CBOR head {byte:#04x}"),
    }
}

fn take<'a>(input: &mut &'a [u8], count: usize) -> &'a [u8] {
    let (value, rest) = input.split_at(count);
    *input = rest;
    value
}
