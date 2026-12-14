use std::io::{self, BufRead, Seek};

use crate::{Error, Result};

/// The CBOR primitives used by FTR. A compressed payload reports the position
/// of its outer chunk because its decoded bytes have no file positions.
pub(crate) struct Decoder<R> {
    input: R,
    position: u64,
    chunk_offset: Option<u64>,
}

pub(crate) struct Items(Option<u64>);

impl Items {
    pub(crate) fn next(&mut self, input: &mut Decoder<impl BufRead>) -> Result<bool> {
        match &mut self.0 {
            Some(0) => Ok(false),
            Some(count) => {
                *count -= 1;
                Ok(true)
            }
            None => Ok(!input.take_break()?),
        }
    }

    pub(crate) fn len(&self) -> Option<u64> {
        self.0
    }
}

impl<R: BufRead> Decoder<R> {
    pub(crate) fn new(input: R, position: u64, chunk_offset: Option<u64>) -> Self {
        Self {
            input,
            position,
            chunk_offset,
        }
    }

    pub(crate) fn position(&self) -> u64 {
        self.position
    }

    pub(crate) fn offset(&self) -> u64 {
        self.chunk_offset.unwrap_or(self.position)
    }

    pub(crate) fn format(&self, message: impl Into<String>) -> Error {
        Error::Format {
            offset: self.offset(),
            message: message.into(),
        }
    }

    pub(crate) fn read(&mut self, bytes: &mut [u8]) -> Result<()> {
        self.input.read_exact(bytes).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                self.format("truncated CBOR item")
            } else {
                error.into()
            }
        })?;
        self.position += bytes.len() as u64;
        Ok(())
    }

    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.read(&mut bytes)?;
        Ok(bytes)
    }

    pub(crate) fn peek(&mut self) -> Result<Option<u8>> {
        Ok(self.input.fill_buf()?.first().copied())
    }

    pub(crate) fn end(&mut self) -> Result<()> {
        if self.peek()?.is_some() {
            return Err(self.format("trailing bytes"));
        }
        Ok(())
    }

    pub(crate) fn take_break(&mut self) -> Result<bool> {
        if self.peek()? == Some(0xff) {
            self.input.consume(1);
            self.position += 1;
            return Ok(true);
        }
        Ok(false)
    }

    fn number(&mut self, head: u8) -> Result<u64> {
        let value = match head & 31 {
            inline @ 0..=23 => inline.into(),
            24 => self.bytes::<1>()?[0].into(),
            25 => u16::from_be_bytes(self.bytes()?).into(),
            26 => u32::from_be_bytes(self.bytes()?).into(),
            27 => u64::from_be_bytes(self.bytes()?),
            _ => {
                return Err(Error::Format {
                    offset: self.chunk_offset.unwrap_or(self.position - 1),
                    message: "invalid CBOR argument".into(),
                });
            }
        };
        Ok(value)
    }

    fn head(&mut self, major: u8) -> Result<u8> {
        let offset = self.offset();
        let head = self.bytes::<1>()?[0];
        if head >> 5 != major {
            return Err(Error::Format {
                offset,
                message: "unexpected CBOR major type".into(),
            });
        }
        Ok(head)
    }

    pub(crate) fn uint(&mut self) -> Result<u64> {
        let head = self.head(0)?;
        self.number(head)
    }

    pub(crate) fn integer(&mut self) -> Result<i128> {
        let offset = self.offset();
        let head = self.bytes::<1>()?[0];
        match head >> 5 {
            0 => Ok(self.number(head)?.into()),
            1 => Ok(-1 - i128::from(self.number(head)?)),
            _ => Err(Error::Format {
                offset,
                message: "expected CBOR integer".into(),
            }),
        }
    }

    pub(crate) fn i64(&mut self) -> Result<i64> {
        let offset = self.offset();
        self.integer()?.try_into().map_err(|_| Error::Format {
            offset,
            message: "integer outside i64".into(),
        })
    }

    pub(crate) fn tag(&mut self) -> Result<u64> {
        let head = self.head(6)?;
        self.number(head)
    }

    pub(crate) fn expect_tag(&mut self, expected: u64) -> Result<()> {
        let offset = self.offset();
        let tag = self.tag()?;
        match tag {
            tag if tag == expected => Ok(()),
            1 | 6..=17 | 55799 => Err(Error::Format {
                offset,
                message: format!("expected CBOR tag {expected}, found {tag}"),
            }),
            _ => Err(Error::Unsupported {
                offset,
                message: format!("unknown CBOR tag {tag}"),
            }),
        }
    }

    pub(crate) fn items(&mut self, major: u8) -> Result<Items> {
        let head = self.head(major)?;
        let len = if head & 31 == 31 {
            None
        } else {
            Some(self.number(head)?)
        };
        Ok(Items(len))
    }

    /// Read a tuple header and report whether it requires a trailing break.
    pub(crate) fn tuple(&mut self, expected: u64) -> Result<bool> {
        match self.items(4)?.len() {
            Some(len) if len == expected => Ok(false),
            None => Ok(true),
            _ => Err(self.format(format!("expected a {expected}-element array"))),
        }
    }

    pub(crate) fn end_tuple(&mut self, indefinite: bool) -> Result<()> {
        if indefinite && !self.take_break()? {
            return Err(self.format("expected end of array"));
        }
        Ok(())
    }

    pub(crate) fn string_len(&mut self, major: u8) -> Result<u64> {
        let head = self.head(major)?;
        self.number(head)
    }

    pub(crate) fn boolean(&mut self) -> Result<bool> {
        match self.peek()? {
            Some(0xf4 | 0xf5) => Ok(self.bytes::<1>()?[0] == 0xf5),
            Some(head) if head >> 5 == 0 => match self.uint()? {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err(self.format("expected boolean or uint 0/1")),
            },
            _ => Err(self.format("expected boolean or uint 0/1")),
        }
    }

    pub(crate) fn float(&mut self) -> Result<f64> {
        let offset = self.offset();
        match self.bytes::<1>()?[0] {
            0xf9 => Ok(half::f16::from_bits(u16::from_be_bytes(self.bytes()?)).to_f64()),
            0xfa => Ok(f32::from_be_bytes(self.bytes()?).into()),
            0xfb => Ok(f64::from_be_bytes(self.bytes()?)),
            _ => Err(Error::Format {
                offset,
                message: "expected CBOR float".into(),
            }),
        }
    }
}

impl<R: BufRead + Seek> Decoder<R> {
    pub(crate) fn skip(&mut self, len: u64) -> Result<()> {
        self.input.seek_relative(len as i64)?;
        self.position += len;
        Ok(())
    }
}

impl<'a> Decoder<&'a [u8]> {
    pub(crate) fn remaining(&self) -> usize {
        self.input.len()
    }

    pub(crate) fn text(&mut self) -> Result<&'a str> {
        let len = usize::try_from(self.string_len(3)?)
            .map_err(|_| self.format("truncated text string"))?;
        let Some((text, rest)) = self.input.split_at_checked(len) else {
            return Err(self.format("truncated text string"));
        };
        let text =
            std::str::from_utf8(text).map_err(|_| self.format("invalid UTF-8 in dictionary"))?;
        self.input = rest;
        self.position += len as u64;
        Ok(text)
    }
}
