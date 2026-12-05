use std::{
    io::{self, Write},
    time::{SystemTime, UNIX_EPOCH},
};

use lz4_flex::block::{CompressTable, compress_into_with_table, get_maximum_output_size};

use crate::{Compression, Error, Result};

pub(super) const ARRAY: u8 = 0x9f;
pub(super) const BREAK: u8 = 0xff;
pub(super) const MAX_SCALAR_BYTES: usize = 9;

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
    let mut bytes = [0; MAX_SCALAR_BYTES];
    let len = encode_head(&mut bytes, major, value);
    out.extend_from_slice(&bytes[..len]);
}

#[inline]
pub(super) fn encode_head(out: &mut [u8], major: u8, value: u64) -> usize {
    let base = major << 5;
    match value {
        0..=23 => {
            out[0] = base | value as u8;
            1
        }
        24..=0xff => {
            out[..2].copy_from_slice(&[base | 24, value as u8]);
            2
        }
        0x100..=0xffff => {
            out[0] = base | 25;
            out[1..3].copy_from_slice(&(value as u16).to_be_bytes());
            3
        }
        0x1_0000..=0xffff_ffff => {
            out[0] = base | 26;
            out[1..5].copy_from_slice(&(value as u32).to_be_bytes());
            5
        }
        _ => {
            out[0] = base | 27;
            out[1..9].copy_from_slice(&value.to_be_bytes());
            9
        }
    }
}

#[inline]
pub(super) fn uint(out: &mut Vec<u8>, value: u64) {
    head(out, 0, value);
}

#[inline]
pub(super) fn encode_int(out: &mut [u8], value: i64) -> usize {
    if value < 0 {
        encode_head(out, 1, !value as u64)
    } else {
        encode_head(out, 0, value as u64)
    }
}

#[inline]
pub(super) fn encode_float(out: &mut [u8], value: f64) -> usize {
    let narrow = value as f32;
    if f64::from(narrow).to_bits() == value.to_bits() && !value.is_nan() {
        out[0] = 0xfa;
        out[1..5].copy_from_slice(&narrow.to_be_bytes());
        5
    } else {
        out[0] = 0xfb;
        out[1..9].copy_from_slice(&value.to_be_bytes());
        9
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
        let mut scale = [0; MAX_SCALAR_BYTES];
        let len = encode_int(&mut scale, timescale_exp);
        info.extend_from_slice(&scale[..len]);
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
