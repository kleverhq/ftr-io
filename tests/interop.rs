use ftr_io::{
    Attribute, Compression, Endpoint, Error, Generator, GeneratorId, Info, Phase, Reader, Relation,
    Stream, StreamId, Transaction, TxFilter, TxId, TxKey, Value, Writer,
};
use std::{
    fs,
    io::{Cursor, Read, Seek},
    path::PathBuf,
};

const WIDE: u64 = 0x8000_0000_0000_0001;

#[derive(Debug, PartialEq)]
struct Trace {
    info: Info,
    streams: Vec<Stream>,
    generators: Vec<Generator>,
    transactions: Vec<Transaction>,
    relations: Vec<Relation>,
}

fn read_all<R: Read + Seek>(mut reader: Reader<R>) -> ftr_io::Result<Trace> {
    let transactions = reader
        .transactions(TxFilter::default())?
        .collect::<ftr_io::Result<_>>()?;
    let mut trace = Trace {
        info: reader.info().clone(),
        streams: reader.streams().to_vec(),
        generators: reader.generators().to_vec(),
        transactions,
        relations: reader.relations().collect::<ftr_io::Result<_>>()?,
    };
    trace.streams.sort_by_key(|stream| stream.id.0);
    trace.generators.sort_by_key(|generator| generator.id.0);
    trace.transactions.sort_by_key(|tx| (tx.start, tx.key.id.0));
    Ok(trace)
}

fn fixtures() -> PathBuf {
    std::env::var_os("FTR_INTEROP_FIXTURES")
        .map(PathBuf::from)
        .expect("run tools/interop/run.sh to prepare the fixtures")
}

fn file_and_cursor(name: &str) -> ftr_io::Result<Trace> {
    let path = fixtures().join(format!("{name}.ftr"));
    let file = read_all(Reader::open(&path)?)?;
    let cursor = read_all(Reader::new(Cursor::new(fs::read(path).unwrap()))?)?;
    assert_eq!(file, cursor, "{name}");
    Ok(file)
}

fn attr(phase: Phase, name: &str, value: Value) -> Attribute {
    Attribute {
        phase,
        name: name.into(),
        value,
    }
}

fn check_trace(
    trace: &Trace,
    exponent: i64,
    catalog: [(&str, &str, &str); 2],
    attributes: [Vec<Attribute>; 2],
    legacy: bool,
) {
    assert_eq!(trace.info.timescale_exp, exponent);
    assert_eq!(trace.info.block_time_bounds, Some(5..=20));
    assert_eq!(trace.streams.len(), 2);
    assert_eq!(trace.generators.len(), 2);
    assert_eq!(trace.transactions.len(), 2);

    for (((name, kind, generator), attrs), ((start, end), tx)) in catalog
        .into_iter()
        .zip(attributes)
        .zip([(5, 20), (8, 18)].into_iter().zip(&trace.transactions))
    {
        let stream = trace
            .streams
            .iter()
            .find(|stream| stream.id == tx.key.stream)
            .unwrap();
        let generator_row = trace
            .generators
            .iter()
            .find(|item| item.id == tx.generator)
            .unwrap();
        assert_eq!((stream.name.as_ref(), stream.kind.as_ref()), (name, kind));
        assert_eq!(
            (generator_row.name.as_ref(), generator_row.stream),
            (generator, stream.id)
        );
        assert_eq!((tx.start, tx.end), (start, end));
        assert_eq!(tx.attributes, attrs);
    }

    let [first, second] = trace.transactions.as_slice() else {
        unreachable!();
    };
    assert_ne!(first.key.id, second.key.id);
    let endpoint = |key: TxKey| {
        if legacy {
            Endpoint::Unlocated(key.id)
        } else {
            Endpoint::Located(key)
        }
    };
    assert_eq!(
        trace.relations,
        [Relation {
            name: "precedes".into(),
            source: endpoint(first.key),
            sink: endpoint(second.key),
        }]
    );
}

fn check_ids(trace: &Trace, rows: [(u64, u64, u64); 2]) {
    for (tx, (stream, generator, id)) in trace.transactions.iter().zip(rows) {
        assert_eq!(
            tx.key,
            TxKey {
                stream: StreamId(stream),
                id: TxId(id)
            }
        );
        assert_eq!(tx.generator, GeneratorId(generator));
    }
}

#[test]
#[ignore = "requires upstream fixtures from tools/interop/run.sh"]
fn reads_minres_lwtr4sc() -> ftr_io::Result<()> {
    for name in ["minres-plain", "minres-lz4"] {
        let trace = file_and_cursor(name)?;
        check_ids(&trace, [(3, 7, 10), (6, 8, 11)]);
        check_trace(
            &trace,
            -12,
            [("soc.bus", "AXI", "read"), ("soc.dma", "DMA", "move")],
            [
                vec![
                    attr(Phase::Begin, "flag", Value::Bool(true)),
                    attr(Phase::Record, "signed", Value::Int(-7)),
                    attr(Phase::Record, "exact", Value::Float(0.1)),
                ],
                vec![attr(Phase::End, "addr", Value::Uint(WIDE))],
            ],
            false,
        );
        println!("{name}: File and Cursor match expected catalog, transactions and edge");
    }
    Ok(())
}

#[test]
#[ignore = "requires upstream fixtures from tools/interop/run.sh"]
fn reads_jku_and_legacy_relation() -> ftr_io::Result<()> {
    for (name, legacy) in [("jku-plain", false), ("legacy-plain", true)] {
        let trace = file_and_cursor(name)?;
        check_ids(&trace, [(1, 3, 1), (2, 4, 2)]);
        check_trace(
            &trace,
            -9,
            [("système.发送", "CPU", "read"), ("soc.rx", "DMA", "move")],
            [
                vec![
                    attr(Phase::Begin, "flag", Value::Bool(true)),
                    attr(Phase::Record, "label", Value::Text("café_日本".into())),
                ],
                vec![attr(Phase::End, "signed", Value::Int(-7))],
            ],
            legacy,
        );
        println!("{name}: File and Cursor match expected catalog, transactions and edge");
    }
    Ok(())
}

#[test]
#[ignore = "requires upstream fixtures from tools/interop/run.sh"]
fn rejects_inverted_packaged_block_header() {
    let path = fixtures().join("ftr-parser-test.ftr");
    let file = Reader::open(&path);
    let cursor = Reader::new(Cursor::new(fs::read(path).unwrap()));
    for result in [file.err(), cursor.err()] {
        let Some(Error::Format { offset, message }) = result else {
            panic!("expected Format at open, got {result:?}");
        };
        assert!(message.contains("inverted transaction block bounds"));
        println!("ftr-parser-test.ftr: Format at byte {offset}, {message}");
    }
}

fn main_attributes(float: f64) -> Vec<Attribute> {
    vec![
        attr(Phase::Begin, "enabled", Value::Bool(true)),
        attr(Phase::Begin, "state", Value::Enum("READY".into())),
        attr(Phase::Record, "signed", Value::Int(-7)),
        attr(Phase::Record, "addr", Value::Uint(WIDE)),
        attr(Phase::Record, "sample", Value::Float(float)),
        attr(Phase::Record, "bits", Value::Bits("00101".into())),
        attr(Phase::Record, "logic", Value::Logic("00XZ1".into())),
        attr(Phase::Record, "fixed", Value::Fixed(-2.5)),
        attr(Phase::Record, "ufixed", Value::UFixed(3.25)),
        attr(Phase::Record, "pointer", Value::Pointer(0x1020)),
        attr(Phase::End, "label", Value::Text("café_日本".into())),
        attr(Phase::End, "latence", Value::Time(37)),
    ]
}

#[test]
#[ignore = "writes oracle inputs to the external interop directory"]
fn writes_native_oracle_inputs() -> ftr_io::Result<()> {
    let catalog = [("système.发送", "CPU", "read"), ("soc.rx", "DMA", "move")];
    for (codec, compression) in [("plain", Compression::None), ("lz4", Compression::Lz4)] {
        for (profile, float) in [("", 1.5), ("-f64", 0.1)] {
            let name = format!("ftr-io{profile}-{codec}");
            let path = fixtures().join(format!("{name}.ftr"));
            let mut writer = Writer::create(path, -9, compression)?;
            let [(name1, kind1, gen1), (name2, kind2, gen2)] = catalog;
            let bus = writer.add_stream(name1, kind1)?;
            let dma = writer.add_stream(name2, kind2)?;
            let read = writer.add_generator(bus, gen1)?;
            let move_ = writer.add_generator(dma, gen2)?;
            // Create the sink first so neither endpoint's transaction ID equals its stream ID.
            let last_attrs = vec![attr(Phase::End, "enabled", Value::Bool(false))];
            let next = writer.write_transaction(move_, 8, 18, last_attrs.clone())?;
            let tx = writer.begin(read, 5)?;
            for attr in main_attributes(float) {
                writer.attribute(&tx, attr)?;
            }
            writer.relate("precedes", &tx, &next)?;
            writer.relate("loop", &tx, &tx)?;
            writer.end(&tx, 20)?;
            writer.finish()?;

            let mut trace = file_and_cursor(&name)?;
            check_ids(&trace, [(0, 0, 1), (1, 1, 0)]);
            let endpoint = Endpoint::Located(TxKey {
                stream: StreamId(0),
                id: TxId(1),
            });
            assert_eq!(
                trace.relations.pop(),
                Some(Relation {
                    name: "loop".into(),
                    source: endpoint,
                    sink: endpoint
                })
            );
            check_trace(
                &trace,
                -9,
                catalog,
                [main_attributes(float), last_attrs],
                false,
            );
            println!("{name}: File and Cursor match expected catalog, transactions and edges");
        }
    }
    Ok(())
}
