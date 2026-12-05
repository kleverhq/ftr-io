use std::{
    io::{self, Write},
    time::{SystemTime, UNIX_EPOCH},
};

use lz4_flex::block::{CompressTable, compress_into_with_table, get_maximum_output_size};

use crate::{Compression, Error, Result};

pub(super) const ARRAY: u8 = 0x9f;
pub(super) const BREAK: u8 = 0xff;

#[inline]
pub(super) fn head_len(value: u64) -> usize {
    match value {
        0..=23 => 1,
        24..=0xff => 2,
        0x100..=0xffff => 3,
        0x1_0000..=0xffff_ffff => 5,
        _ => 9,
    }
}

#[inline]
pub(super) fn head(out: &mut Vec<u8>, major: u8, value: u64) {
    let base = major << 5;
    match value {
        0..=23 => out.push(base | value as u8),
        24..=0xff => out.extend_from_slice(&[base | 24, value as u8]),
        0x100..=0xffff => {
            out.push(base | 25);
            out.extend_from_slice(&(value as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(base | 26);
            out.extend_from_slice(&(value as u32).to_be_bytes());
        }
        _ => {
            out.push(base | 27);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }
}

#[inline]
pub(super) fn uint(out: &mut Vec<u8>, value: u64) {
    head(out, 0, value);
}

#[inline]
pub(super) fn int(out: &mut Vec<u8>, value: i64) {
    if value < 0 {
        head(out, 1, !value as u64);
    } else {
        uint(out, value as u64);
    }
}

#[inline]
pub(super) fn float(out: &mut Vec<u8>, value: f64) {
    let narrow = value as f32;
    if f64::from(narrow).to_bits() == value.to_bits() && !value.is_nan() {
        out.push(0xfa);
        out.extend_from_slice(&narrow.to_be_bytes());
    } else {
        out.push(0xfb);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

pub(super) struct Output<W> {
    out: W,
    compression: Compression,
    header: Vec<u8>,
    compressor: Option<Compressor>,
    failed: Option<io::ErrorKind>,
}

#[derive(Default)]
struct Compressor {
    table: CompressTable,
    buffer: Vec<u8>,
}

impl<W: Write> Output<W> {
    pub(super) fn new(out: W, timescale_exp: i64, compression: Compression) -> Result<Self> {
        let mut info = vec![0x82];
        int(&mut info, timescale_exp);
        head(&mut info, 6, 1);
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => uint(&mut info, duration.as_secs()),
            Err(error) => {
                let duration = error.duration();
                head(
                    &mut info,
                    1,
                    duration.as_secs() - u64::from(duration.subsec_nanos() == 0),
                );
            }
        }

        let mut writer = Self {
            out,
            compression,
            header: Vec::with_capacity(48),
            compressor: None,
            failed: None,
        };
        head(&mut writer.header, 6, 55799);
        writer.header.extend_from_slice(&[ARRAY, 0xc6]);
        head(&mut writer.header, 2, info.len() as u64);
        writer.header.extend_from_slice(&info);
        let result = writer.out.write_all(&writer.header);
        writer.observe(result)?;
        Ok(writer)
    }

    pub(super) fn healthy(&self) -> Result<()> {
        if let Some(kind) = self.failed {
            return Err(Error::Io(io::Error::new(
                kind,
                "FTR output previously failed",
            )));
        }
        Ok(())
    }

    pub(super) fn chunk(&mut self, tag: u8, fields: &[u64], payload: &[u8]) -> Result<()> {
        let compressed = self.compression == Compression::Lz4;
        self.header.clear();
        head(&mut self.header, 6, u64::from(tag) + u64::from(compressed));
        if compressed || !fields.is_empty() {
            head(
                &mut self.header,
                4,
                fields.len() as u64 + 1 + u64::from(compressed),
            );
            for &field in fields {
                uint(&mut self.header, field);
            }
        }
        let bytes = if compressed {
            uint(&mut self.header, payload.len() as u64);
            let compressor = self.compressor.get_or_insert_with(Compressor::default);
            let bound = get_maximum_output_size(payload.len());
            if compressor.buffer.len() < bound {
                compressor.buffer.resize(bound, 0);
            }
            let len =
                compress_into_with_table(payload, &mut compressor.buffer, &mut compressor.table)
                    .expect("LZ4 output buffer holds the compression bound");
            &compressor.buffer[..len]
        } else {
            payload
        };
        head(&mut self.header, 2, bytes.len() as u64);
        let result = self
            .out
            .write_all(&self.header)
            .and_then(|()| self.out.write_all(bytes));
        self.observe(result)
    }

    pub(super) fn finish(mut self) -> Result<W> {
        let result = self.out.write_all(&[BREAK]).and_then(|()| self.out.flush());
        self.observe(result)?;
        Ok(self.out)
    }

    fn observe(&mut self, result: io::Result<()>) -> Result<()> {
        result.map_err(|error| {
            self.failed = Some(error.kind());
            Error::Io(error)
        })
    }
}
