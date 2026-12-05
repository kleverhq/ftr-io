pub(crate) const MAX_CHUNK: usize = 64 * 1024 * 1024;
pub(crate) const MAX_PACKED_CHUNK: usize = MAX_CHUNK + MAX_CHUNK / 255 + 16;
pub(crate) const MAX_DICTIONARY_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_DICTIONARY_ENTRIES: usize = 1 << 20;
pub(crate) const MAX_CATALOG_ENTRIES: usize = 1 << 20;
pub(crate) const MAX_INDEX_ENTRIES: usize = 1 << 21;
pub(crate) const MAX_ATTRIBUTES: usize = 1 << 18;
