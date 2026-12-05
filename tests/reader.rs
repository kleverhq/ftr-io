use std::io::Cursor;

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
