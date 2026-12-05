use ftr_parser::{
    parse::{parse_ftr, parse_ftr_from_bytes},
    types::{AttributeType, DataType},
};
use std::path::PathBuf;

fn load(path: PathBuf, from_bytes: bool) -> Result<(), String> {
    let trace = if from_bytes {
        parse_ftr_from_bytes(std::fs::read(path).map_err(|error| error.to_string())?)?
    } else {
        let mut trace = parse_ftr(path)?;
        let streams: Vec<_> = trace.tx_streams.keys().copied().collect();
        for stream in streams {
            trace.load_stream_into_memory(stream)?;
        }
        trace
    };
    println!("scale\t{}", trace.time_scale);
    for stream in trace.tx_streams.values() {
        println!("stream\t{}\t{}\t{}", stream.id.0, stream.name, stream.kind);
    }
    for generator in trace.tx_generators.values() {
        let stream = generator.stream_id.0;
        println!("gen\t{}\t{}\t{}", generator.id.0, generator.name, stream);
        for tx in &generator.transactions {
            let event = &tx.event;
            let id = event.tx_id.0;
            println!(
                "tx\t{id}\t{}\t{}\t{}\t{stream}",
                event.gen_id.0, event.start_time, event.end_time,
            );
            for attr in &tx.attributes {
                let phase = match attr.kind {
                    AttributeType::BEGIN => 7,
                    AttributeType::RECORD => 8,
                    AttributeType::END => 9,
                    AttributeType::NONE => return Err("unclassified attribute".into()),
                };
                let kind = match attr.data_type {
                    DataType::Boolean(_) => 0,
                    DataType::Enumeration(_) => 1,
                    DataType::Integer(_) => 2,
                    DataType::Unsigned(_) => 3,
                    DataType::FloatingPointNumber(_) => 4,
                    DataType::BitVector(_) => 5,
                    DataType::LogicVector(_) => 6,
                    DataType::FixedPointInteger(_) => 7,
                    DataType::UnsignedFixedPointInteger(_) => 8,
                    DataType::Pointer(_) => 9,
                    DataType::String(_) => 10,
                    DataType::Time(_) => 11,
                    DataType::Error => return Err("unsupported attribute".into()),
                };
                println!(
                    "attr\t{id}\t{phase}\t{}\t{kind}\t{}",
                    attr.name,
                    attr.value()
                );
            }
        }
    }
    for edge in &trace.tx_relations {
        println!(
            "edge\t{}\t{}\t{}\t{}\t{}",
            edge.name,
            edge.source_tx_id.0,
            edge.sink_tx_id.0,
            edge.source_stream_id.0,
            edge.sink_stream_id.0
        );
    }
    Ok(())
}

fn main() -> Result<(), String> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or("missing FTR path")?;
    let from_bytes = args.next().is_some_and(|mode| mode == "bytes");
    load(path.into(), from_bytes)
}
