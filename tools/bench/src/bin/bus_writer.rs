use std::{
    collections::{HashMap, HashSet},
    env,
    error::Error,
    fs::File,
    io::{BufRead, BufReader, BufWriter},
    str::FromStr,
    sync::Arc,
    time::Instant,
};

use ftr_bench::{BATCH, peak_rss_kib};
use ftr_io::{Attribute, Compression, Phase, TxHandle, Value, Writer};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone, Copy)]
enum Position {
    Begin,
    Record,
    End,
}

#[derive(Clone, Copy)]
enum Data<'a> {
    Uint(u64),
    Text(&'a str),
}

enum Event<'a> {
    Stream(u64, &'a str, &'a str),
    Generator(u64, u64, &'a str),
    Begin(u64, u64, u64),
    Attribute(u64, Position, &'a str, Data<'a>),
    Relation(&'a str, u64, u64),
    End(u64, u64),
}

fn number<T: FromStr>(field: &str) -> Result<T> {
    if field.starts_with('+') {
        return Err("invalid decimal field".into());
    }
    field.parse().map_err(|_| "invalid decimal field".into())
}

fn read_line(input: &mut impl BufRead, line: &mut String) -> Result<bool> {
    line.clear();
    if input.read_line(line)? == 0 {
        return Ok(false);
    }
    if line.ends_with('\n') {
        line.pop();
    }
    if line.contains('\0') {
        return Err("NUL is unsupported by the MINRES dictionary".into());
    }
    Ok(true)
}

fn parse(line: &str) -> Result<Event<'_>> {
    let mut fields = [""; 7];
    let mut count = 0;
    for field in line.split('\t') {
        *fields.get_mut(count).ok_or("too many event fields")? = field;
        count += 1;
    }
    Ok(match &fields[..count] {
        ["stream", id, name, kind] => Event::Stream(number(id)?, name, kind),
        ["generator", id, stream, name] => Event::Generator(number(id)?, number(stream)?, name),
        ["begin", id, generator, tick] => {
            Event::Begin(number(id)?, number(generator)?, number(tick)?)
        }
        ["attribute", id, tick, phase, name, kind, value] => {
            // The writer APIs accept the call order and phase, with no attribute tick.
            let _: u64 = number(tick)?;
            let phase = match *phase {
                "begin" => Position::Begin,
                "record" => Position::Record,
                "end" => Position::End,
                _ => return Err("unknown attribute phase".into()),
            };
            let data = match *kind {
                "uint" => Data::Uint(number(value)?),
                "text" => Data::Text(value),
                _ => return Err("unknown attribute type".into()),
            };
            Event::Attribute(number(id)?, phase, name, data)
        }
        ["relation", tick, name, source, sink] => {
            // The writer APIs store only the directed endpoints and name.
            let _: u64 = number(tick)?;
            Event::Relation(name, number(source)?, number(sink)?)
        }
        ["end", id, tick] => Event::End(number(id)?, number(tick)?),
        _ => return Err("invalid journal event".into()),
    })
}

fn insert<T>(ids: &mut HashMap<u64, T>, id: u64, value: T) -> Result<()> {
    if ids.insert(id, value).is_some() {
        return Err(format!("duplicate ID {id}").into());
    }
    Ok(())
}

fn intern(strings: &mut HashSet<Arc<str>>, text: &str) -> Arc<str> {
    if let Some(value) = strings.get(text) {
        return Arc::clone(value);
    }
    let value = Arc::from(text);
    strings.insert(Arc::clone(&value));
    value
}

fn replay(compression: Compression, journal: &str, output: &str) -> Result<()> {
    let mut input = BufReader::new(File::open(journal)?);
    let mut info = String::new();
    if !read_line(&mut input, &mut info)? {
        return Err("missing info row".into());
    }
    let exponent: i8 = number(info.strip_prefix("info\t").ok_or("expected info row")?)?;
    let mut lines = vec![String::new(); BATCH as usize];
    let mut first_line = 2;

    let started = Instant::now();
    let mut writer = Writer::new(
        BufWriter::with_capacity(8192, File::create(output)?),
        i64::from(exponent),
        compression,
    )?;
    let mut streams = HashMap::new();
    let mut generators = HashMap::new();
    let mut transactions: HashMap<u64, TxHandle> = HashMap::new();
    let mut strings = HashSet::new();
    let mut elapsed = started.elapsed();

    loop {
        let mut size = 0;
        for line in &mut lines {
            if !read_line(&mut input, line)? {
                break;
            }
            size += 1;
        }
        if size == 0 {
            break;
        }
        let events = lines[..size]
            .iter()
            .enumerate()
            .map(|(index, line)| {
                parse(line).map_err(|error| format!("line {}: {error}", first_line + index))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        first_line += size;

        let started = Instant::now();
        for event in &events {
            match *event {
                Event::Stream(id, name, kind) => {
                    insert(&mut streams, id, writer.add_stream(name, kind)?)?;
                }
                Event::Generator(id, stream, name) => {
                    let stream = *streams.get(&stream).ok_or("unknown generator stream")?;
                    insert(&mut generators, id, writer.add_generator(stream, name)?)?;
                }
                Event::Begin(id, generator, tick) => {
                    let generator = *generators.get(&generator).ok_or("unknown generator")?;
                    insert(&mut transactions, id, writer.begin(generator, tick)?)?;
                }
                Event::Attribute(id, phase, name, data) => {
                    let tx = transactions
                        .get(&id)
                        .ok_or("unknown attribute transaction")?;
                    let phase = match phase {
                        Position::Begin => Phase::Begin,
                        Position::Record => Phase::Record,
                        Position::End => Phase::End,
                    };
                    let value = match data {
                        Data::Uint(value) => Value::Uint(value),
                        Data::Text(value) => Value::Text(intern(&mut strings, value)),
                    };
                    writer.attribute(
                        tx,
                        Attribute {
                            phase,
                            name: intern(&mut strings, name),
                            value,
                        },
                    )?;
                }
                Event::Relation(name, source, sink) => writer.relate(
                    name,
                    transactions.get(&source).ok_or("unknown relation source")?,
                    transactions.get(&sink).ok_or("unknown relation sink")?,
                )?,
                Event::End(id, tick) => {
                    let tx = transactions.remove(&id).ok_or("unknown end transaction")?;
                    writer.end(&tx, tick)?;
                }
            }
        }
        elapsed += started.elapsed();
    }

    let started = Instant::now();
    drop(writer.finish()?);
    elapsed += started.elapsed();
    println!("{} {}", elapsed.as_nanos(), peak_rss_kib());
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [codec, journal, output] = args.as_slice() else {
        return Err("expected plain|lz4 JOURNAL OUTPUT".into());
    };
    let compression = match codec.as_str() {
        "plain" => Compression::None,
        "lz4" => Compression::Lz4,
        _ => return Err("unknown codec".into()),
    };
    replay(compression, journal, output)
}
