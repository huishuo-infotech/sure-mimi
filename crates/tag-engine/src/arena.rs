//! Compact contiguous UTF-8 path interning arena.
//!
//! Stores 1,000,000 UNS tag paths (~50 bytes avg) in ~57 MB total memory instead of ~300+ MB
//! of individual `String` heap allocations.

use crate::TagEngineError;
use ahash::RandomState;
use hashbrown::HashTable;
use suremimi_core_types::TagId;

/// Contiguous byte arena + open-addressed `HashTable<u32>` mapping UNS paths <-> `TagId`.
pub struct PathArena {
    bytes: Vec<u8>,
    /// `offsets[id]..offsets[id + 1]` is the UTF-8 slice for `TagId(id)`.
    offsets: Vec<u32>,
    index: HashTable<u32>,
    hasher: RandomState,
}

impl PathArena {
    pub fn with_capacity(tag_capacity: usize, avg_path_bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(tag_capacity.saturating_add(1));
        offsets.push(0);
        Self {
            bytes: Vec::with_capacity(tag_capacity.saturating_mul(avg_path_bytes)),
            offsets,
            index: HashTable::with_capacity(tag_capacity),
            hasher: RandomState::new(),
        }
    }

    pub fn new() -> Self {
        Self::with_capacity(1024, 48)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    fn slice_for_raw(&self, id: u32) -> &str {
        let idx = id as usize;
        let start = self.offsets[idx] as usize;
        let end = self.offsets[idx + 1] as usize;
        // SAFETY: only valid UTF-8 `&str` bytes are ever appended to `self.bytes`.
        unsafe { std::str::from_utf8_unchecked(&self.bytes[start..end]) }
    }

    /// Look up an existing `TagId` by UNS path with zero allocations.
    #[inline]
    pub fn lookup(&self, path: &str) -> Option<TagId> {
        let hash = self.hasher.hash_one(path.as_bytes());
        self.index
            .find(hash, |&id| self.slice_for_raw(id) == path)
            .copied()
            .map(TagId::new)
    }

    /// Resolve a `TagId` back to its borrowed UNS path slice.
    #[inline]
    pub fn resolve(&self, id: TagId) -> Option<&str> {
        let idx = id.raw() as usize;
        if idx + 1 >= self.offsets.len() {
            return None;
        }
        Some(self.slice_for_raw(id.raw()))
    }

    /// Intern a UNS path, returning `(TagId, is_new)`.
    pub fn intern(&mut self, path: &str) -> Result<(TagId, bool), TagEngineError> {
        let hash = self.hasher.hash_one(path.as_bytes());
        if let Some(&existing) = self.index.find(hash, |&id| self.slice_for_raw(id) == path) {
            return Ok((TagId::new(existing), false));
        }

        let new_end = self
            .bytes
            .len()
            .checked_add(path.len())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(TagEngineError::ArenaOverflow)?;

        let new_id = u32::try_from(self.len()).map_err(|_| TagEngineError::ArenaOverflow)?;
        self.bytes.extend_from_slice(path.as_bytes());
        self.offsets.push(new_end);

        let bytes = &self.bytes;
        let offsets = &self.offsets;
        let hasher = &self.hasher;
        self.index.insert_unique(hash, new_id, |&id| {
            let i = id as usize;
            let s = &bytes[offsets[i] as usize..offsets[i + 1] as usize];
            hasher.hash_one(s)
        });

        Ok((TagId::new(new_id), true))
    }

    /// Prefix browse across interned UNS paths up to `limit` matches.
    pub fn browse_prefix(&self, prefix: &str, limit: usize) -> Vec<(TagId, String)> {
        let mut results = Vec::with_capacity(limit.min(256));
        let count = self.len();
        for raw in 0..count as u32 {
            let p = self.slice_for_raw(raw);
            if p.starts_with(prefix) {
                results.push((TagId::new(raw), p.to_owned()));
                if results.len() >= limit {
                    break;
                }
            }
        }
        results
    }

    /// Exact heap bytes allocated by the arena buffers and hash table.
    pub fn memory_bytes(&self) -> usize {
        self.bytes.capacity()
            + self.offsets.capacity() * std::mem::size_of::<u32>()
            + self.index.allocation_size()
    }
}

impl Default for PathArena {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intern_lookup_and_browse() {
        let mut arena = PathArena::with_capacity(16, 32);
        let (id0, is_new0) = arena.intern("Plant/Weld/Line01/Rob01/Torque").unwrap();
        let (id0_dup, is_new_dup) = arena.intern("Plant/Weld/Line01/Rob01/Torque").unwrap();
        let (id1, is_new1) = arena.intern("Plant/Weld/Line01/Rob01/Current").unwrap();
        let (id2, _) = arena.intern("Plant/Paint/Line02/Booth01/Temp").unwrap();

        assert!(is_new0);
        assert!(!is_new_dup);
        assert!(is_new1);
        assert_eq!(id0, id0_dup);
        assert_eq!(id0.raw(), 0);
        assert_eq!(id1.raw(), 1);
        assert_eq!(id2.raw(), 2);
        assert_eq!(arena.lookup("Plant/Weld/Line01/Rob01/Current"), Some(id1));
        assert_eq!(arena.resolve(id2), Some("Plant/Paint/Line02/Booth01/Temp"));

        let weld = arena.browse_prefix("Plant/Weld/", 10);
        assert_eq!(weld.len(), 2);
    }
}
