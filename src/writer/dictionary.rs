use std::{collections::HashMap, io::Write, sync::Arc};

use crate::{
    Result,
    profile::{MAX_CHUNK, MAX_DICTIONARY_BYTES, MAX_DICTIONARY_ENTRIES},
};

use super::{PORTION, limit, wire};

#[derive(Default)]
pub(super) struct Dictionary {
    ids: HashMap<Arc<str>, u64>,
    entries: Vec<Arc<str>>,
    bytes: usize,
    emitted: usize,
    payload: Vec<u8>,
}

impl Dictionary {
    pub(super) fn id(&mut self, text: &str) -> Result<u64> {
        if let Some(&id) = self.ids.get(text) {
            return Ok(id);
        }

        let index = self.entries.len();
        if index == MAX_DICTIONARY_ENTRIES {
            return Err(limit("dictionary entry count"));
        }
        if text.len() > MAX_DICTIONARY_BYTES - self.bytes {
            return Err(limit("dictionary UTF-8 bytes"));
        }
        if Self::entry_len(index, text) + 1 > MAX_CHUNK {
            return Err(limit("dictionary chunk size"));
        }

        let id = index as u64;
        let text: Arc<str> = text.into();
        self.ids.insert(Arc::clone(&text), id);
        self.bytes += text.len();
        self.entries.push(text);
        Ok(id)
    }

    pub(super) fn checkpoint(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn rollback(&mut self, checkpoint: usize) {
        while self.entries.len() > checkpoint {
            let text = self.entries.pop().expect("entry after checkpoint");
            self.ids.remove(text.as_ref());
            self.bytes -= text.len();
        }
    }

    pub(super) fn flush<W: Write>(&mut self, out: &mut wire::Output<W>) -> Result<()> {
        while self.emitted < self.entries.len() {
            let mut end = self.emitted;
            let mut entries_len = 0;
            for (index, text) in self.entries.iter().enumerate().skip(self.emitted) {
                let len = Self::entry_len(index, text);
                let count = index - self.emitted + 1;
                if count > 1 && wire::head_len(count as u64) + entries_len + len > PORTION {
                    break;
                }
                entries_len += len;
                end = index + 1;
            }

            self.payload.clear();
            wire::head(&mut self.payload, 5, (end - self.emitted) as u64);
            for index in self.emitted..end {
                let text = &self.entries[index];
                wire::uint(&mut self.payload, index as u64);
                wire::head(&mut self.payload, 3, text.len() as u64);
                self.payload.extend_from_slice(text.as_bytes());
            }
            out.chunk(8, &[], &self.payload)?;
            self.emitted = end;
        }
        Ok(())
    }

    fn entry_len(index: usize, text: &str) -> usize {
        wire::head_len(index as u64) + wire::head_len(text.len() as u64) + text.len()
    }
}
