use std::{fs::File, io::BufReader};

use ftr_bench::{
    BATCH, Digest, Hash, catalog_generator, catalog_stream, read_batch, relation, signature,
    transaction,
};

pub fn print(path: &str, count: u64) {
    let mut input = BufReader::new(File::open(path).unwrap());
    assert_eq!(input.get_ref().metadata().unwrap().len(), count * 8);

    let mut catalog = Digest::default();
    for id in 1..=8 {
        catalog.add(catalog_stream(id, &format!("bus.{id}"), "bus"));
        catalog.add(catalog_generator(id, id, "request"));
    }
    catalog.add(Hash::of(&[4, (count - 1) * 10 + 15]));

    let edges: Vec<_> = (0..count)
        .step_by(((count / 2).div_ceil(16) * 2) as usize)
        .collect();
    let mut relations = Digest::default();
    let mut jump = Digest::default();
    let jump_source = edges[edges.len() / 2];
    for index in edges {
        let edge = relation(
            "responds",
            index % 8 + 1,
            index + 1,
            index % 8 + 2,
            index + 2,
        );
        relations.add(edge);
        if index == jump_source {
            jump.add(edge);
        }
    }

    let anchor = count / 16 * 8;
    let mut scan = Digest::default();
    let mut stream = Digest::default();
    let mut addr = Digest::default();
    let mut middle = Digest::default();
    let mut windows = [Digest::default(); 16];
    let mut bytes = vec![0; BATCH as usize * 8];
    for first in (0..count).step_by(BATCH as usize) {
        let size = (count - first).min(BATCH) as usize;
        for (offset, address) in read_batch(&mut input, &mut bytes[..size * 8]).enumerate() {
            let index = first + offset as u64;
            let id = index + 1;
            let stream_id = index % 8 + 1;
            let start = index * 10;
            let mut tx = transaction(stream_id, id, stream_id, start, start + 15, 4);
            tx.attribute(0, "addr", 3, address);
            tx.attribute(1, "stamp", 11, start + 3);
            tx.attribute(1, "data", 3, address << 11);
            tx.attribute(2, "response", 3, index % 4);
            scan.add(tx);
            if address.is_multiple_of(1024) {
                addr.add(tx);
            }
            if index == jump_source + 1 {
                jump.add(tx);
            }
            if stream_id != 1 {
                continue;
            }
            stream.add(tx);
            if index == anchor {
                middle.add(tx);
            }
            // Each window contains its anchor row and the next five stream rows.
            if (anchor..anchor + 21 * 8).contains(&index) {
                let offset = ((index - anchor) / 8) as usize;
                for window in &mut windows[offset.saturating_sub(5)..=offset.min(15)] {
                    window.add(tx);
                }
            }
        }
    }
    let mut repeated = Digest::default();
    for window in windows {
        repeated.merge(window);
    }
    for (name, digest) in [
        ("catalog", catalog),
        ("scan", scan),
        ("stream", stream),
        ("viewport-cold", windows[0]),
        ("overlap-edge", middle),
        ("addr", addr),
        ("txkey", middle),
        ("relations", relations),
        ("relation-jump", jump),
    ] {
        println!("{name} {digest}");
    }
    println!("viewport-repeat {}", signature(repeated, &windows));
}
