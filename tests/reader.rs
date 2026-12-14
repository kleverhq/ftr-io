use std::{
    cell::Cell,
    io::{self, Cursor, Read, Seek, SeekFrom},
};

use ftr_io::{Endpoint, Epoch, Error, Reader, StreamId, TxFilter, TxId, TxKey, Value};

fn file(exponent_and_epoch: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0xd9, 0xd9, 0xf7, 0x9f, 0xc6];
    bytes.extend(exponent_and_epoch);
    bytes
}

fn bytes_item(out: &mut Vec<u8>, bytes: &[u8]) {
    match bytes.len() {
        0..=23 => out.push(0x40 | bytes.len() as u8),
        24..=255 => out.extend([0x58, bytes.len() as u8]),
        256..=65535 => {
            out.push(0x59);
            out.extend((bytes.len() as u16).to_be_bytes());
        }
        _ => panic!("test payload too large"),
    }
    out.extend(bytes);
}

fn dictionary(out: &mut Vec<u8>) {
    out.push(0xc8);
    // Indefinite map with sparse IDs. ID 24 is also used as an attribute name.
    bytes_item(out, &[0xbf, 4, 0x61, b's', 0x18, 24, 0x61, b'x', 0xff]);
}

fn directory(out: &mut Vec<u8>) {
    out.push(0xca);
    bytes_item(out, &[0x82, 0xd0, 0x83, 5, 4, 24, 24, 0xd1, 0x83, 7, 4, 5]);
}

fn prefix() -> Vec<u8> {
    let mut out = file(&[0x44, 0x82, 0x28, 0xc1, 0]); // Wrapped Info, exponent -9.
    dictionary(&mut out);
    directory(&mut out);
    out
}

fn tx_block(out: &mut Vec<u8>, payload: &[u8]) {
    out.extend([0xcc, 0x84, 5, 2, 20]); // Stream 5, reported bounds 2..=20.
    bytes_item(out, payload);
}

fn complete(mut out: Vec<u8>) -> Vec<u8> {
    out.push(0xff);
    out
}

struct CountReads<'a> {
    source: Cursor<Vec<u8>>,
    reads: &'a Cell<usize>,
}

impl Read for CountReads<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        self.source.read(bytes)
    }
}

impl Seek for CountReads<'_> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.source.seek(position)
    }
}

fn point(tick: u64) -> TxFilter {
    TxFilter {
        stream: Some(StreamId(5)),
        overlap: Some(tick..=tick),
    }
}

#[test]
fn complete_scan_tightens_bounds_using_all_rows() {
    let payload = [
        0x9f, 0x81, 0xc6, 0x84, 1, 7, 8, 10, // tx 1, actual minimum
        0x81, 0xc6, 0x84, 2, 7, 9, 16, // tx 2, actual maximum
        0x81, 0xc6, 0x84, 3, 7, 12, 14, // tx 3, ends before tx 2
        0xff,
    ];
    for compressed in [false, true] {
        let mut out = prefix();
        if compressed {
            out.extend([0xcd, 0x85, 5, 2, 20, payload.len() as u8]);
            bytes_item(&mut out, &lz4_flex::block::compress(&payload));
        } else {
            tx_block(&mut out, &payload);
        }
        let reads = Cell::new(0);
        let mut reader = Reader::new(CountReads {
            source: Cursor::new(complete(out)),
            reads: &reads,
        })
        .unwrap();
        let before = reads.get();
        assert!(reader.transactions(point(2)).unwrap().next().is_none());
        assert!(reads.get() > before);
        let before = reads.get();
        for tick in [2, 20] {
            assert!(reader.transactions(point(tick)).unwrap().next().is_none());
        }
        assert_eq!(reads.get(), before);
        assert_eq!(reader.info().block_time_bounds, Some(2..=20));
        for (tick, ids) in [(8, &[1][..]), (16, &[2][..]), (13, &[2, 3][..])] {
            let rows = reader
                .transactions(point(tick))
                .unwrap()
                .map(|row| row.map(|row| row.key.id.0))
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(rows, ids);
        }
    }
}

#[test]
fn partial_scan_cannot_hide_errors_outside_the_window() {
    for payload in [
        &[
            0x82, 0x81, 0xc6, 0x84, 1, 7, 8, 10, // valid first row
            0x82, 0xc6, 0x84, 2, 7, 11, 14, 0xc7, 0x83, 3, 0, 0xf4, // invalid attribute
        ][..],
        &[0x81, 0x81, 0xc6, 0x84, 1, 7, 8, 10, 0], // trailing byte
    ] {
        let mut out = prefix();
        tx_block(&mut out, payload);
        let mut reader = Reader::new(Cursor::new(complete(out))).unwrap();
        assert!(
            reader
                .transactions(point(8))
                .unwrap()
                .next()
                .unwrap()
                .is_ok()
        );
        for _ in 0..2 {
            let mut rows = reader.transactions(point(2)).unwrap();
            assert!(matches!(rows.next(), Some(Err(Error::Format { .. }))));
            assert!(rows.next().is_none());
        }
    }
}

#[test]
fn repeated_windows_reuse_complete_blocks_in_file_order() {
    let first = [
        0x82, 0x82, 0xc6, 0x84, 1, 7, 8, 10, 0xc7, 0x83, 4, 0, 0xf4, 0x81, 0xc6, 0x84, 2, 7, 10, 14,
    ];
    let second = [0x81, 0x81, 0xc6, 0x84, 3, 8, 8, 14];
    let third = [0x81, 0x81, 0xc6, 0x84, 4, 7, 8, 14];
    let mut out = prefix();
    out.push(0xca);
    bytes_item(&mut out, &[0x82, 0xd0, 0x83, 6, 4, 4, 0xd1, 0x83, 8, 4, 6]);
    tx_block(&mut out, &first);
    out.extend([0xcd, 0x85, 6, 2, 20, second.len() as u8]);
    bytes_item(&mut out, &lz4_flex::block::compress(&second));
    tx_block(&mut out, &third);

    let reads = Cell::new(0);
    let mut reader = Reader::new(CountReads {
        source: Cursor::new(complete(out)),
        reads: &reads,
    })
    .unwrap();
    let window = |tick| TxFilter {
        stream: None,
        overlap: Some(tick..=tick),
    };
    let mut first_pass = reader
        .transactions(window(8))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        first_pass
            .iter()
            .map(|row| row.key.id.0)
            .collect::<Vec<_>>(),
        [1, 3, 4]
    );
    // Drop halfway through the second visit to the first block.
    let row = reader
        .transactions(window(8))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(row, first_pass[0]);
    let before = reads.get();
    let mut second_pass = reader
        .transactions(window(8))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(reads.get() > before);
    assert_eq!(first_pass, second_pass);
    second_pass[0].attributes.clear();
    let before = reads.get();
    let mut replay = reader
        .transactions(window(10))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        replay.iter().map(|row| row.key.id.0).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(replay.remove(1).key.id, TxId(2));
    assert_eq!(replay, first_pass);
    first_pass.remove(1);
    let stream_rows = reader
        .transactions(point(8))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(stream_rows, first_pass);
    assert_eq!(reads.get(), before);
}

#[test]
fn a_small_payload_can_exceed_the_materialized_block_budget() {
    let row = [0x81, 0xc6, 0x84, 1, 7, 8, 10];
    let mut payload = vec![0x9f];
    for _ in 0..9000 {
        payload.extend(row);
    }
    payload.push(0xff);
    let mut out = prefix();
    tx_block(&mut out, &payload);
    let reads = Cell::new(0);
    let mut reader = Reader::new(CountReads {
        source: Cursor::new(complete(out)),
        reads: &reads,
    })
    .unwrap();
    for _ in 0..3 {
        let before = reads.get();
        let count = reader
            .transactions(point(8))
            .unwrap()
            .map(Result::unwrap)
            .count();
        assert_eq!(count, 9000);
        assert!(reads.get() > before);
    }
}

#[test]
fn accepts_both_relation_forms_and_preserves_a_forward_edge() {
    let mut out = file(&[0x82, 0x28, 0xc1, 0xf9, 0x3e, 0]); // Direct Info, half 1.5.
    dictionary(&mut out);
    directory(&mut out);
    out.push(0xce);
    bytes_item(&mut out, &[0x9f, 0x83, 4, 2, 1, 0x85, 4, 2, 1, 5, 5, 0xff]);
    tx_block(
        &mut out,
        &[
            0x9f, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc8, 0x83, 4, 0, 1, // tx 1, uint boolean
            0x81, 0xc6, 0x84, 2, 7, 11, 14, // tx 2
            0xff,
        ],
    );
    let mut source = Cursor::new(complete(out));
    source.set_position(4);
    let mut reader = Reader::new(source).unwrap();
    assert_eq!(reader.info().created_at, Epoch::Float(1.5));
    assert_eq!(reader.info().timescale_exp, -9);
    assert_eq!(reader.info().block_time_bounds, Some(2..=20));
    assert_eq!(reader.streams()[0].kind.as_ref(), "x");
    assert_eq!(reader.generators()[0].stream, StreamId(5));

    let edges: Vec<_> = reader.relations().map(Result::unwrap).collect();
    assert_eq!(edges[0].source, Endpoint::Unlocated(TxId(2)));
    assert_eq!(edges[0].sink, Endpoint::Unlocated(TxId(1)));
    assert_eq!(
        edges[1].source,
        Endpoint::Located(TxKey {
            stream: StreamId(5),
            id: TxId(2)
        })
    );
    assert_eq!(
        edges[1].sink,
        Endpoint::Located(TxKey {
            stream: StreamId(5),
            id: TxId(1)
        })
    );
    let rows: Vec<_> = reader
        .transactions(TxFilter {
            stream: Some(StreamId(5)),
            overlap: Some(10..=10),
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key.id, TxId(1));
    assert_eq!(rows[0].attributes[0].value, Value::Bool(true));
}

#[test]
fn rejects_a_text_length_that_exceeds_the_dictionary_chunk() {
    let mut out = prefix();
    out.push(0xc8);
    let mut entry = vec![0xa1, 3, 0x7b];
    entry.extend((1_u64 << 32).to_be_bytes());
    bytes_item(&mut out, &entry);
    assert!(matches!(
        Reader::new(Cursor::new(complete(out))),
        Err(Error::Format { .. })
    ));
}

#[test]
fn a_late_dictionary_entry_is_an_error_only_in_a_visited_block() {
    let mut out = prefix();
    tx_block(
        &mut out,
        &[0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 3, 0, 0xf4],
    );
    out.push(0xc8);
    bytes_item(&mut out, &[0xa1, 3, 0x61, b'y']);
    let mut reader = Reader::new(Cursor::new(complete(out))).unwrap();
    let outside = TxFilter {
        stream: None,
        overlap: Some(21..=25),
    };
    assert!(reader.transactions(outside).unwrap().next().is_none());

    let mut rows = reader.transactions(TxFilter::default()).unwrap();
    assert!(matches!(rows.next(), Some(Err(Error::Format { .. }))));
    assert!(rows.next().is_none());
}

#[test]
fn validates_file_framing_at_open_and_payload_on_demand() {
    let mut invalid_bound = prefix();
    invalid_bound.extend([0xcc, 0x84, 5, 20, 2, 0x41, 0x80]);
    for broken in [
        prefix(),
        complete(invalid_bound),
        [complete(prefix()), vec![0]].concat(),
    ] {
        assert!(matches!(
            Reader::new(Cursor::new(broken)),
            Err(Error::Format { .. })
        ));
    }

    let mut packed = prefix();
    let offset = packed.len() as u64;
    let encoded = lz4_flex::block::compress(&[0x80]);
    // The compressed bytes decode to one byte, but the header declares two.
    packed.extend([0xcd, 0x85, 5, 2, 20, 2]);
    bytes_item(&mut packed, &encoded);
    let mut reader = Reader::new(Cursor::new(complete(packed))).unwrap();
    let mut rows = reader.transactions(TxFilter::default()).unwrap();
    assert!(matches!(rows.next(), Some(Err(Error::Format { offset: at, .. })) if at == offset));
    assert!(rows.next().is_none());

    let mut trailing = prefix();
    tx_block(&mut trailing, &[0x80, 0x00]);
    let mut reader = Reader::new(Cursor::new(complete(trailing))).unwrap();
    assert!(matches!(
        reader.transactions(TxFilter::default()).unwrap().next(),
        Some(Err(Error::Format { .. }))
    ));
}

#[test]
fn does_not_narrow_unsupported_type_ids() {
    let mut out = prefix();
    tx_block(
        &mut out,
        &[
            0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 4, 0x19, 1, 0, 0,
        ],
    );
    let mut reader = Reader::new(Cursor::new(complete(out))).unwrap();
    let mut rows = reader.transactions(TxFilter::default()).unwrap();
    assert!(matches!(rows.next(), Some(Err(Error::Unsupported { .. }))));
    assert!(rows.next().is_none());
}

#[test]
fn distinguishes_an_unknown_epoch_tag_from_a_missing_tag() {
    let unknown = complete(file(&[0x82, 0x28, 0xd8, 100, 0]));
    assert!(matches!(
        Reader::new(Cursor::new(unknown)),
        Err(Error::Unsupported { offset: 7, .. })
    ));
    let missing = complete(file(&[0x82, 0x28, 0]));
    assert!(matches!(
        Reader::new(Cursor::new(missing)),
        Err(Error::Format { offset: 7, .. })
    ));
}

#[test]
fn malformed_transaction_fields_report_the_offending_offset() {
    for (payload, error_index) in [
        (
            &[0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc6, 0x84, 1, 7, 2, 10][..],
            8,
        ),
        (
            &[0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 4, 2, 0xf6][..],
            12,
        ),
        (
            &[0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 4, 4, 0xf6][..],
            12,
        ),
        (
            &[0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 4, 2, 0x1c][..],
            12,
        ),
        (
            &[
                0x81, 0x82, 0xc6, 0x84, 1, 7, 2, 10, 0xc7, 0x83, 4, 2, 0x1b, 0x80, 0, 0, 0, 0, 0,
                0, 0,
            ][..],
            12,
        ),
    ] {
        for compressed in [false, true] {
            let mut out = prefix();
            let chunk_offset = out.len();
            let offset = if compressed {
                out.extend([0xcd, 0x85, 5, 2, 20, payload.len() as u8]);
                bytes_item(&mut out, &lz4_flex::block::compress(payload));
                chunk_offset
            } else {
                tx_block(&mut out, payload);
                out.len() - payload.len() + error_index
            };
            let mut reader = Reader::new(Cursor::new(complete(out))).unwrap();
            let mut rows = reader.transactions(TxFilter::default()).unwrap();
            assert!(matches!(
                rows.next(),
                Some(Err(Error::Format { offset: at, .. })) if at == offset as u64
            ));
            assert!(rows.next().is_none());
        }
    }
}

#[test]
fn rejects_unknown_streams_and_inverted_intervals_before_iteration() {
    let mut reader = Reader::new(Cursor::new(complete(prefix()))).unwrap();
    assert!(reader.info().block_time_bounds.is_none());
    for filter in [
        TxFilter {
            stream: Some(StreamId(99)),
            overlap: None,
        },
        TxFilter {
            stream: None,
            overlap: Some(std::ops::RangeInclusive::new(2, 1)),
        },
    ] {
        assert!(matches!(
            reader.transactions(filter),
            Err(Error::InvalidInput { .. })
        ));
    }
}
