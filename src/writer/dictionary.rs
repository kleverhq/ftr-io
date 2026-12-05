use std::{collections::HashMap, io::Write, sync::Arc};

use foldhash::fast::RandomState;

use crate::{
    Result,
    profile::{MAX_CHUNK, MAX_DICTIONARY_BYTES, MAX_DICTIONARY_ENTRIES},
};

use super::{METADATA_PORTION, limit, wire};

const MAX_CACHED_NAME_BYTES: usize = 256;

#[derive(Default)]
pub(super) struct Dictionary {
    ids: HashMap<Arc<str>, u64, RandomState>,
    entries: Vec<Arc<str>>,
    attribute_ids: [Option<(Arc<str>, u64)>; 16],
    bytes: usize,
    emitted: usize,
    payload: Vec<u8>,
}

impl Dictionary {
    #[inline]
    pub(super) fn attribute_id(&mut self, text: &Arc<str>) -> Result<u64> {
        // Bound memory held by distinct Arc allocations for the same text.
        if text.len() > MAX_CACHED_NAME_BYTES {
            return self.id(text);
        }
        // Skip low address bits to distribute aligned allocations across slots.
        let slot = (text.as_ptr() as usize >> 4) % self.attribute_ids.len();
        if let Some((cached, id)) = &self.attribute_ids[slot]
            && Arc::ptr_eq(text, cached)
        {
            return Ok(*id);
        }
        let id = self.id(text)?;
        self.attribute_ids[slot] = Some((Arc::clone(text), id));
        Ok(id)
    }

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
        for entry in &mut self.attribute_ids {
            if entry
                .as_ref()
                .is_some_and(|(_, id)| *id >= checkpoint as u64)
            {
                *entry = None;
            }
        }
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
                if count > 1 && wire::head_len(count as u64) + entries_len + len > METADATA_PORTION
                {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attribute_cache_uses_content_and_discards_rolled_back_ids() -> Result<()> {
        let mut dictionary = Dictionary::default();
        let name: Arc<str> = "name".into();
        let same_text: Arc<str> = "name".into();

        assert_eq!(dictionary.attribute_id(&name)?, 0);
        assert_eq!(dictionary.attribute_id(&same_text)?, 0);
        let checkpoint = dictionary.checkpoint();
        let discarded: Arc<str> = "discarded".into();
        assert_eq!(dictionary.attribute_id(&discarded)?, 1);
        dictionary.rollback(checkpoint);

        assert_eq!(dictionary.id("replacement")?, 1);
        assert_eq!(dictionary.attribute_id(&discarded)?, 2);
        assert_eq!(dictionary.attribute_id(&discarded)?, 2);
        Ok(())
    }

    #[test]
    fn attribute_cache_does_not_keep_large_aliases_alive() -> Result<()> {
        let mut dictionary = Dictionary::default();
        let name: Arc<str> = "x".repeat(MAX_CACHED_NAME_BYTES + 1).into();
        let alias = Arc::downgrade(&name);
        assert_eq!(dictionary.attribute_id(&name)?, 0);
        drop(name);
        assert!(alias.upgrade().is_none());
        Ok(())
    }
}
