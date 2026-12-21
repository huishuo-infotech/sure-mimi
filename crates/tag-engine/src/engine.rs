//! 64-shard SoA real-time Tag Engine with RBE deadband filtering and zero-allocation batch writes.

use crate::arena::PathArena;
use crate::TagEngineError;
use crossbeam_channel::Sender;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use suremimi_core_types::{
    CovEvent, DataType, DeadbandMode, Quality, TagId, TagSlot, TagValue, TagWrite, Vtq, NUM_SHARDS,
};

/// Compact 8-byte per-tag metadata kept in parallel SoA storage inside each shard.
#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct TagMeta {
    pub deadband_value: f32,
    pub deadband_mode: DeadbandMode,
    pub data_type: DataType,
    pub flags: u8,
    pub scan_class_id: u8,
}

impl TagMeta {
    #[inline(always)]
    pub const fn new(
        data_type: DataType,
        deadband_mode: DeadbandMode,
        deadband_value: f32,
        flags: u8,
        scan_class_id: u8,
    ) -> Self {
        Self {
            deadband_value,
            deadband_mode,
            data_type,
            flags,
            scan_class_id,
        }
    }
}

/// Parameters for registering a tag into `TagEngine`.
#[derive(Clone, Debug)]
pub struct TagRegistration {
    pub path: String,
    pub data_type: DataType,
    pub deadband_mode: DeadbandMode,
    pub deadband_value: f32,
    pub history_enabled: bool,
    pub is_expression: bool,
    pub scan_class_id: u8,
}

impl TagRegistration {
    pub fn simple(path: impl Into<String>, data_type: DataType) -> Self {
        Self {
            path: path.into(),
            data_type,
            deadband_mode: DeadbandMode::None,
            deadband_value: 0.0,
            history_enabled: false,
            is_expression: false,
            scan_class_id: 0,
        }
    }
}

/// Summary metrics returned by `write_batch` / `write_shard_batch`.
#[derive(Copy, Clone, Debug, Default)]
pub struct BatchWriteStats {
    pub processed: u64,
    pub cov_emitted: u64,
    pub filtered_by_deadband: u64,
    pub invalid_ids: u64,
}

/// Memory footprint breakdown of the in-memory `TagEngine`.
#[derive(Copy, Clone, Debug)]
pub struct EngineMemoryStats {
    pub tag_count: usize,
    pub arena_bytes: usize,
    pub hot_slots_bytes: usize,
    pub meta_and_rbe_bytes: usize,
    pub strings_count: usize,
}

impl EngineMemoryStats {
    pub fn total_bytes(&self) -> usize {
        self.arena_bytes + self.hot_slots_bytes + self.meta_and_rbe_bytes
    }
}

struct TagShard {
    slots: Vec<TagSlot>,
    meta: Vec<TagMeta>,
    last_emitted_bits: Vec<u64>,
    last_emitted_quality: Vec<Quality>,
    strings: FxHashMap<u32, Arc<str>>,
}

impl TagShard {
    fn with_capacity(cap: usize) -> Self {
        Self {
            slots: Vec::with_capacity(cap),
            meta: Vec::with_capacity(cap),
            last_emitted_bits: Vec::with_capacity(cap),
            last_emitted_quality: Vec::with_capacity(cap),
            strings: FxHashMap::default(),
        }
    }

    #[inline]
    fn push_slot(&mut self, meta: TagMeta) -> usize {
        let local_idx = self.slots.len();
        self.slots.push(TagSlot::new(meta.data_type, meta.flags));
        self.meta.push(meta);
        self.last_emitted_bits.push(0);
        self.last_emitted_quality.push(Quality::UNCERTAIN_INITIAL);
        local_idx
    }

    #[inline(always)]
    fn apply_scalar_write(&mut self, write: &TagWrite) -> Result<Option<CovEvent>, ()> {
        let local_idx = write.tag_id.local_index();
        if local_idx >= self.slots.len() {
            return Err(());
        }

        // SAFETY: bounds checked immediately above; all parallel SoA vectors share length.
        let slot = unsafe { self.slots.get_unchecked_mut(local_idx) };
        let meta = unsafe { *self.meta.get_unchecked(local_idx) };
        let last_bits = unsafe { self.last_emitted_bits.get_unchecked_mut(local_idx) };
        let last_q = unsafe { self.last_emitted_quality.get_unchecked_mut(local_idx) };

        let was_initialized = slot.is_initialized();

        slot.value_bits = write.value_bits;
        slot.timestamp_ns = write.timestamp_ns;
        slot.quality = write.quality;
        slot.data_type = write.data_type;
        slot.flags |= TagSlot::FLAG_INITIALIZED;
        slot.version = slot.version.wrapping_add(1);

        let should_emit = if !was_initialized || write.quality != *last_q {
            true
        } else if write.value_bits == *last_bits {
            false
        } else {
            match meta.deadband_mode {
                DeadbandMode::None => true,
                DeadbandMode::Absolute => {
                    match (
                        TagValue::bits_as_f64(write.data_type, write.value_bits),
                        TagValue::bits_as_f64(write.data_type, *last_bits),
                    ) {
                        (Some(new_v), Some(old_v)) => {
                            (new_v - old_v).abs() >= f64::from(meta.deadband_value)
                        }
                        _ => true,
                    }
                }
                DeadbandMode::Percent => {
                    match (
                        TagValue::bits_as_f64(write.data_type, write.value_bits),
                        TagValue::bits_as_f64(write.data_type, *last_bits),
                    ) {
                        (Some(new_v), Some(old_v)) => {
                            if old_v == 0.0 {
                                new_v != 0.0
                            } else {
                                (new_v - old_v).abs()
                                    >= old_v.abs() * (f64::from(meta.deadband_value) / 100.0)
                            }
                        }
                        _ => true,
                    }
                }
            }
        };

        if should_emit {
            *last_bits = write.value_bits;
            *last_q = write.quality;
            Ok(Some(CovEvent {
                value_bits: write.value_bits,
                timestamp_ns: write.timestamp_ns,
                tag_id: write.tag_id,
                quality: write.quality,
                data_type: write.data_type,
                _reserved: 0,
            }))
        } else {
            Ok(None)
        }
    }

    fn read_vtq(&self, tag_id: TagId) -> Option<Vtq> {
        let local_idx = tag_id.local_index();
        let slot = self.slots.get(local_idx)?;
        let value = if slot.data_type == DataType::Str {
            self.strings
                .get(&tag_id.raw())
                .cloned()
                .map(TagValue::Str)
                .unwrap_or(TagValue::Null)
        } else {
            TagValue::from_scalar_bits(slot.data_type, slot.value_bits)
        };
        Some(Vtq {
            tag_id,
            value,
            timestamp_ns: slot.timestamp_ns,
            quality: slot.quality,
            version: slot.version,
        })
    }
}

thread_local! {
    static SHARD_SCRATCH: RefCell<[Vec<TagWrite>; NUM_SHARDS]> =
        RefCell::new(std::array::from_fn(|_| Vec::with_capacity(64)));
}

/// Core 64-shard real-time Tag Engine.
pub struct TagEngine {
    arena: RwLock<PathArena>,
    shards: [RwLock<TagShard>; NUM_SHARDS],
    cov_sinks: RwLock<Vec<Sender<Vec<CovEvent>>>>,
    total_writes: AtomicU64,
    total_cov: AtomicU64,
}

impl TagEngine {
    /// Pre-allocate the engine for `expected_tags` (e.g., 1_000_000) to avoid resize spikes.
    pub fn with_capacity(expected_tags: usize, avg_path_bytes: usize) -> Self {
        let per_shard = (expected_tags / NUM_SHARDS).saturating_add(16);
        Self {
            arena: RwLock::new(PathArena::with_capacity(expected_tags, avg_path_bytes)),
            shards: std::array::from_fn(|_| RwLock::new(TagShard::with_capacity(per_shard))),
            cov_sinks: RwLock::new(Vec::new()),
            total_writes: AtomicU64::new(0),
            total_cov: AtomicU64::new(0),
        }
    }

    pub fn new() -> Self {
        Self::with_capacity(1024, 48)
    }

    /// Attach a downstream batch COV subscriber (Historian / Alarm / WS Fanout).
    pub fn add_cov_sink(&self, tx: Sender<Vec<CovEvent>>) {
        self.cov_sinks.write().push(tx);
    }

    /// Detach and drop all registered COV subscribers (unblocks background COV bridge threads on shutdown).
    pub fn clear_cov_sinks(&self) {
        self.cov_sinks.write().clear();
    }

    /// Total number of registered tags.
    pub fn tag_count(&self) -> usize {
        self.arena.read().len()
    }

    /// Cumulative writes processed across all threads.
    pub fn total_writes(&self) -> u64 {
        self.total_writes.load(Ordering::Relaxed)
    }

    /// Cumulative COV events emitted after RBE deadband filtering.
    pub fn total_cov(&self) -> u64 {
        self.total_cov.load(Ordering::Relaxed)
    }

    /// Register a single tag (idempotent if path already exists).
    pub fn register_tag(&self, reg: &TagRegistration) -> Result<TagId, TagEngineError> {
        let mut arena = self.arena.write();
        let (id, is_new) = arena.intern(&reg.path)?;
        if is_new {
            let mut flags = 0u8;
            if reg.history_enabled {
                flags |= TagSlot::FLAG_HISTORY_ENABLED;
            }
            if reg.is_expression {
                flags |= TagSlot::FLAG_EXPRESSION;
            }
            let meta = TagMeta::new(
                reg.data_type,
                reg.deadband_mode,
                reg.deadband_value,
                flags,
                reg.scan_class_id,
            );
            let mut shard = self.shards[id.shard_index()].write();
            let pushed_local = shard.push_slot(meta);
            debug_assert_eq!(pushed_local, id.local_index());
        }
        Ok(id)
    }

    /// Dynamically register (or upsert metadata for) a virtual script Memory Tag at runtime.
    ///
    /// Safe to invoke concurrently alongside active PLC drivers and WS subscribers.
    /// Returns `(TagId, is_new)`.
    pub fn register_memory_tag(
        &self,
        path: impl AsRef<str>,
        data_type: DataType,
        history_enabled: bool,
    ) -> Result<(TagId, bool), TagEngineError> {
        self.register_virtual_tag(path.as_ref(), data_type, history_enabled, false)
    }

    /// Dynamically register (or upsert metadata for) a derived secondary-config tag at runtime.
    ///
    /// Sets both `FLAG_MEMORY` and `FLAG_DERIVED`. Returns `(TagId, is_new)`.
    pub fn register_derived_tag(
        &self,
        path: impl AsRef<str>,
        data_type: DataType,
        history_enabled: bool,
    ) -> Result<(TagId, bool), TagEngineError> {
        self.register_virtual_tag(path.as_ref(), data_type, history_enabled, true)
    }

    fn register_virtual_tag(
        &self,
        path: &str,
        data_type: DataType,
        history_enabled: bool,
        is_derived: bool,
    ) -> Result<(TagId, bool), TagEngineError> {
        let mut arena = self.arena.write();
        let (id, is_new) = arena.intern(path)?;
        let mut flags = TagSlot::FLAG_MEMORY;
        if is_derived {
            flags |= TagSlot::FLAG_DERIVED;
        }
        if history_enabled {
            flags |= TagSlot::FLAG_HISTORY_ENABLED;
        }

        let mut shard = self.shards[id.shard_index()].write();
        if is_new {
            let meta = TagMeta::new(data_type, DeadbandMode::None, 0.0, flags, 0);
            let pushed_local = shard.push_slot(meta);
            debug_assert_eq!(pushed_local, id.local_index());
        } else {
            let local_idx = id.local_index();
            let s = &mut *shard;
            if let (Some(slot), Some(meta)) =
                (s.slots.get_mut(local_idx), s.meta.get_mut(local_idx))
            {
                meta.data_type = data_type;
                meta.flags |= TagSlot::FLAG_MEMORY;
                slot.flags |= TagSlot::FLAG_MEMORY;
                if is_derived {
                    meta.flags |= TagSlot::FLAG_DERIVED;
                    slot.flags |= TagSlot::FLAG_DERIVED;
                }
                if history_enabled {
                    meta.flags |= TagSlot::FLAG_HISTORY_ENABLED;
                    slot.flags |= TagSlot::FLAG_HISTORY_ENABLED;
                } else {
                    meta.flags &= !TagSlot::FLAG_HISTORY_ENABLED;
                    slot.flags &= !TagSlot::FLAG_HISTORY_ENABLED;
                }
                if !slot.is_initialized() {
                    slot.data_type = data_type;
                }
            }
        }
        Ok((id, is_new))
    }

    /// Hot-update deadband or historian settings on an existing tag without restarting drivers.
    pub fn update_tag_meta(
        &self,
        tag_id: TagId,
        deadband_mode: Option<DeadbandMode>,
        deadband_value: Option<f32>,
        history_enabled: Option<bool>,
    ) -> Result<(), TagEngineError> {
        let mut shard = self.shards[tag_id.shard_index()].write();
        let local_idx = tag_id.local_index();
        if local_idx >= shard.slots.len() {
            return Err(TagEngineError::InvalidTagId(tag_id.raw()));
        }
        if let Some(mode) = deadband_mode {
            shard.meta[local_idx].deadband_mode = mode;
        }
        if let Some(val) = deadband_value {
            shard.meta[local_idx].deadband_value = val;
        }
        if let Some(hist) = history_enabled {
            if hist {
                shard.meta[local_idx].flags |= TagSlot::FLAG_HISTORY_ENABLED;
                shard.slots[local_idx].flags |= TagSlot::FLAG_HISTORY_ENABLED;
            } else {
                shard.meta[local_idx].flags &= !TagSlot::FLAG_HISTORY_ENABLED;
                shard.slots[local_idx].flags &= !TagSlot::FLAG_HISTORY_ENABLED;
            }
        }
        Ok(())
    }

    /// Return all currently registered `TagId`s (`0..tag_count`).
    pub fn all_tag_ids(&self) -> Vec<TagId> {
        let n = self.tag_count();
        (0..n as u32).map(TagId::new).collect()
    }

    /// Read compact slot flags (`FLAG_INITIALIZED`, `FLAG_HISTORY_ENABLED`, `FLAG_MEMORY`, `FLAG_DERIVED`).
    #[inline]
    pub fn tag_flags(&self, tag_id: TagId) -> Option<u8> {
        let shard = self.shards[tag_id.shard_index()].read();
        shard.slots.get(tag_id.local_index()).map(|s| s.flags)
    }

    /// Read the declared [`DataType`] registered in tag metadata.
    #[inline]
    pub fn tag_data_type(&self, tag_id: TagId) -> Option<DataType> {
        let shard = self.shards[tag_id.shard_index()].read();
        shard.meta.get(tag_id.local_index()).map(|m| m.data_type)
    }

    /// Check whether a tag currently has history recording enabled.
    #[inline]
    pub fn is_history_enabled(&self, tag_id: TagId) -> bool {
        self.tag_flags(tag_id)
            .map(|f| (f & TagSlot::FLAG_HISTORY_ENABLED) != 0)
            .unwrap_or(false)
    }

    /// Check whether a tag has received at least one initial value write.
    #[inline]
    pub fn is_initialized(&self, tag_id: TagId) -> bool {
        self.tag_flags(tag_id)
            .map(|f| (f & TagSlot::FLAG_INITIALIZED) != 0)
            .unwrap_or(false)
    }

    /// Ergonomic single-tag write handling both scalar types (with COV sink emission) and strings.
    pub fn write_value(
        &self,
        tag_id: TagId,
        value: &TagValue,
        timestamp_ns: i64,
        quality: Quality,
    ) -> Result<bool, TagEngineError> {
        match value {
            TagValue::Str(s) => self.write_string(tag_id, Arc::clone(s), timestamp_ns, quality),
            other => {
                let (dt, bits) = other.to_scalar_bits().unwrap_or((DataType::Null, 0));
                let tw = TagWrite::new_raw(tag_id, dt, bits, timestamp_ns, quality);
                let stats = self.write_batch(&[tw]);
                if stats.invalid_ids > 0 {
                    return Err(TagEngineError::InvalidTagId(tag_id.raw()));
                }
                Ok(stats.cov_emitted > 0)
            }
        }
    }

    /// High-speed bulk tag registration (ideal for loading 1,000,000 tags at startup).
    pub fn register_batch(&self, regs: &[TagRegistration]) -> Result<Vec<TagId>, TagEngineError> {
        let mut arena = self.arena.write();
        let mut ids = Vec::with_capacity(regs.len());
        let mut pending: [Vec<TagMeta>; NUM_SHARDS] = std::array::from_fn(|_| Vec::new());

        for reg in regs {
            let (id, is_new) = arena.intern(&reg.path)?;
            if is_new {
                let mut flags = 0u8;
                if reg.history_enabled {
                    flags |= TagSlot::FLAG_HISTORY_ENABLED;
                }
                if reg.is_expression {
                    flags |= TagSlot::FLAG_EXPRESSION;
                }
                pending[id.shard_index()].push(TagMeta::new(
                    reg.data_type,
                    reg.deadband_mode,
                    reg.deadband_value,
                    flags,
                    reg.scan_class_id,
                ));
            }
            ids.push(id);
        }

        for (shard_idx, metas) in pending.into_iter().enumerate() {
            if metas.is_empty() {
                continue;
            }
            let mut shard = self.shards[shard_idx].write();
            shard.slots.reserve(metas.len());
            shard.meta.reserve(metas.len());
            shard.last_emitted_bits.reserve(metas.len());
            shard.last_emitted_quality.reserve(metas.len());
            for meta in metas {
                shard.push_slot(meta);
            }
        }

        Ok(ids)
    }

    #[inline]
    pub fn lookup(&self, path: &str) -> Option<TagId> {
        self.arena.read().lookup(path)
    }

    #[inline]
    pub fn resolve(&self, id: TagId) -> Option<String> {
        self.arena.read().resolve(id).map(str::to_owned)
    }

    pub fn browse_prefix(&self, prefix: &str, limit: usize) -> Vec<(TagId, String)> {
        self.arena.read().browse_prefix(prefix, limit)
    }

    /// Write a string tag value (stored in per-shard side table to keep hot slots 24B).
    ///
    /// Emits a `CovEvent` (`data_type = DataType::Str`) to attached `cov_sinks` whenever the
    /// string content or quality changes so derived-tag JSON extractors and historians react
    /// in real time.
    pub fn write_string(
        &self,
        tag_id: TagId,
        value: Arc<str>,
        timestamp_ns: i64,
        quality: Quality,
    ) -> Result<bool, TagEngineError> {
        let (emitted, version) = {
            let mut shard = self.shards[tag_id.shard_index()].write();
            let local_idx = tag_id.local_index();
            if local_idx >= shard.slots.len() {
                return Err(TagEngineError::InvalidTagId(tag_id.raw()));
            }
            let changed = shard
                .strings
                .get(&tag_id.raw())
                .map(|old| old.as_ref() != value.as_ref())
                .unwrap_or(true);

            let slot = &mut shard.slots[local_idx];
            let q_changed = !slot.is_initialized() || slot.quality != quality;
            slot.data_type = DataType::Str;
            slot.timestamp_ns = timestamp_ns;
            slot.quality = quality;
            slot.flags |= TagSlot::FLAG_INITIALIZED;
            slot.version = slot.version.wrapping_add(1);
            let ver = slot.version;

            if changed {
                shard.strings.insert(tag_id.raw(), value);
            }
            (changed || q_changed, ver)
        };

        self.total_writes.fetch_add(1, Ordering::Relaxed);
        if emitted {
            self.total_cov.fetch_add(1, Ordering::Relaxed);
            let sinks = self.cov_sinks.read();
            if !sinks.is_empty() {
                let cov_buf = vec![CovEvent {
                    value_bits: u64::from(version),
                    timestamp_ns,
                    tag_id,
                    quality,
                    data_type: DataType::Str,
                    _reserved: 0,
                }];
                if sinks.len() == 1 {
                    let _ = sinks[0].try_send(cov_buf);
                } else {
                    for tx in sinks.iter() {
                        let _ = tx.try_send(cov_buf.clone());
                    }
                }
            }
        }
        Ok(emitted)
    }

    /// Zero-allocation hot-path batch write across arbitrary shards.
    pub fn write_batch(&self, writes: &[TagWrite]) -> BatchWriteStats {
        if writes.is_empty() {
            return BatchWriteStats::default();
        }

        let has_sinks = !self.cov_sinks.read().is_empty();
        let mut cov_buf = if has_sinks {
            Vec::with_capacity(writes.len())
        } else {
            Vec::new()
        };

        let mut stats = BatchWriteStats::default();

        if writes.len() <= 16 {
            for w in writes {
                let mut shard = self.shards[w.tag_id.shard_index()].write();
                match shard.apply_scalar_write(w) {
                    Ok(Some(ev)) => {
                        stats.processed += 1;
                        stats.cov_emitted += 1;
                        if has_sinks {
                            cov_buf.push(ev);
                        }
                    }
                    Ok(None) => {
                        stats.processed += 1;
                        stats.filtered_by_deadband += 1;
                    }
                    Err(()) => stats.invalid_ids += 1,
                }
            }
        } else {
            SHARD_SCRATCH.with(|cell| {
                let mut buckets = cell.borrow_mut();
                for w in writes {
                    buckets[w.tag_id.shard_index()].push(*w);
                }

                for (shard_idx, bucket) in buckets.iter_mut().enumerate() {
                    if bucket.is_empty() {
                        continue;
                    }
                    let mut shard = self.shards[shard_idx].write();
                    for w in bucket.iter() {
                        match shard.apply_scalar_write(w) {
                            Ok(Some(ev)) => {
                                stats.processed += 1;
                                stats.cov_emitted += 1;
                                if has_sinks {
                                    cov_buf.push(ev);
                                }
                            }
                            Ok(None) => {
                                stats.processed += 1;
                                stats.filtered_by_deadband += 1;
                            }
                            Err(()) => stats.invalid_ids += 1,
                        }
                    }
                    bucket.clear();
                }
            });
        }

        self.total_writes
            .fetch_add(stats.processed, Ordering::Relaxed);
        self.total_cov
            .fetch_add(stats.cov_emitted, Ordering::Relaxed);

        if has_sinks && !cov_buf.is_empty() {
            let sinks = self.cov_sinks.read();
            if sinks.len() == 1 {
                let _ = sinks[0].try_send(cov_buf);
            } else {
                for tx in sinks.iter() {
                    let _ = tx.try_send(cov_buf.clone());
                }
            }
        }

        stats
    }

    /// Ultra-fast direct batch write when caller has already partitioned writes for a single shard.
    pub fn write_shard_batch(&self, shard_idx: usize, writes: &[TagWrite]) -> BatchWriteStats {
        debug_assert!(shard_idx < NUM_SHARDS);
        if writes.is_empty() {
            return BatchWriteStats::default();
        }
        let has_sinks = !self.cov_sinks.read().is_empty();
        let mut cov_buf = if has_sinks {
            Vec::with_capacity(writes.len())
        } else {
            Vec::new()
        };
        let mut stats = BatchWriteStats::default();

        {
            let mut shard = self.shards[shard_idx].write();
            for w in writes {
                match shard.apply_scalar_write(w) {
                    Ok(Some(ev)) => {
                        stats.processed += 1;
                        stats.cov_emitted += 1;
                        if has_sinks {
                            cov_buf.push(ev);
                        }
                    }
                    Ok(None) => {
                        stats.processed += 1;
                        stats.filtered_by_deadband += 1;
                    }
                    Err(()) => stats.invalid_ids += 1,
                }
            }
        }

        self.total_writes
            .fetch_add(stats.processed, Ordering::Relaxed);
        self.total_cov
            .fetch_add(stats.cov_emitted, Ordering::Relaxed);

        if has_sinks && !cov_buf.is_empty() {
            let sinks = self.cov_sinks.read();
            if sinks.len() == 1 {
                let _ = sinks[0].try_send(cov_buf);
            } else {
                for tx in sinks.iter() {
                    let _ = tx.try_send(cov_buf.clone());
                }
            }
        }

        stats
    }

    #[inline]
    pub fn read(&self, tag_id: TagId) -> Option<Vtq> {
        let shard = self.shards[tag_id.shard_index()].read();
        shard.read_vtq(tag_id)
    }

    pub fn read_by_path(&self, path: &str) -> Option<Vtq> {
        let id = self.lookup(path)?;
        self.read(id)
    }

    pub fn read_many(&self, ids: &[TagId]) -> Vec<Option<Vtq>> {
        ids.iter().map(|&id| self.read(id)).collect()
    }

    /// Compute exact heap memory usage across arena and all 64 shards.
    pub fn memory_stats(&self) -> EngineMemoryStats {
        let arena_guard = self.arena.read();
        let tag_count = arena_guard.len();
        let arena_bytes = arena_guard.memory_bytes();
        drop(arena_guard);

        let mut hot_slots_bytes = 0usize;
        let mut meta_and_rbe_bytes = 0usize;
        let mut strings_count = 0usize;

        for shard_lock in &self.shards {
            let shard = shard_lock.read();
            hot_slots_bytes += shard.slots.capacity() * std::mem::size_of::<TagSlot>();
            meta_and_rbe_bytes += shard.meta.capacity() * std::mem::size_of::<TagMeta>()
                + shard.last_emitted_bits.capacity() * std::mem::size_of::<u64>()
                + shard.last_emitted_quality.capacity() * std::mem::size_of::<Quality>();
            strings_count += shard.strings.len();
        }

        EngineMemoryStats {
            tag_count,
            arena_bytes,
            hot_slots_bytes,
            meta_and_rbe_bytes,
            strings_count,
        }
    }
}

impl Default for TagEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadband_and_quality_change_behavior() {
        let engine = TagEngine::new();
        let id = engine
            .register_tag(&TagRegistration {
                path: "Plant/Weld/L1/Rob01/Current".into(),
                data_type: DataType::F64,
                deadband_mode: DeadbandMode::Absolute,
                deadband_value: 0.5,
                history_enabled: true,
                is_expression: false,
                scan_class_id: 0,
            })
            .unwrap();

        let (tx, rx) = crossbeam_channel::bounded(16);
        engine.add_cov_sink(tx);

        // Initial write always emits COV
        let s1 = engine.write_batch(&[TagWrite::f64(id, 100.0, 1000, Quality::GOOD)]);
        assert_eq!(s1.cov_emitted, 1);

        // Within deadband (0.3 < 0.5) -> filtered
        let s2 = engine.write_batch(&[TagWrite::f64(id, 100.3, 2000, Quality::GOOD)]);
        assert_eq!(s2.cov_emitted, 0);
        assert_eq!(s2.filtered_by_deadband, 1);

        // Exceeds deadband (0.6 >= 0.5) -> emitted
        let s3 = engine.write_batch(&[TagWrite::f64(id, 100.6, 3000, Quality::GOOD)]);
        assert_eq!(s3.cov_emitted, 1);

        // Same value but quality drop -> always emitted
        let s4 = engine.write_batch(&[TagWrite::f64(id, 100.6, 4000, Quality::BAD_COMM_FAILURE)]);
        assert_eq!(s4.cov_emitted, 1);

        let vtq = engine.read(id).unwrap();
        assert_eq!(vtq.value, TagValue::F64(100.6));
        assert_eq!(vtq.quality, Quality::BAD_COMM_FAILURE);
        assert_eq!(vtq.version, 4);

        let mut received = 0;
        while let Ok(batch) = rx.try_recv() {
            received += batch.len();
        }
        assert_eq!(received, 3);
    }

    #[test]
    fn string_tag_write_and_read() {
        let engine = TagEngine::new();
        let id = engine
            .register_tag(&TagRegistration::simple(
                "Plant/Assembly/Line1/Station01/VIN",
                DataType::Str,
            ))
            .unwrap();

        assert!(engine
            .write_string(id, Arc::from("LW433B120R1000001"), 12345, Quality::GOOD)
            .unwrap());
        assert!(!engine
            .write_string(id, Arc::from("LW433B120R1000001"), 12346, Quality::GOOD)
            .unwrap());

        let vtq = engine
            .read_by_path("Plant/Assembly/Line1/Station01/VIN")
            .unwrap();
        assert_eq!(vtq.value, TagValue::Str(Arc::from("LW433B120R1000001")));
    }

    #[test]
    fn runtime_dynamic_memory_and_derived_tag_registration() {
        let engine = TagEngine::new();
        let dev_id = engine
            .register_tag(&TagRegistration::simple(
                "Plant/Paint/Oven/Zone1/ActTemp",
                DataType::F64,
            ))
            .unwrap();
        assert_eq!(engine.tag_flags(dev_id).unwrap() & TagSlot::FLAG_MEMORY, 0);

        let (tx, rx) = crossbeam_channel::bounded(16);
        engine.add_cov_sink(tx);

        // Dynamically add a memory tag at runtime alongside existing device tags
        let (mem_id, is_new) = engine
            .register_memory_tag("Virtual/KPI/Oven/TempDelta", DataType::F64, true)
            .unwrap();
        assert!(is_new);
        assert_ne!(
            engine.tag_flags(mem_id).unwrap() & TagSlot::FLAG_MEMORY,
            0
        );
        assert!(engine.is_history_enabled(mem_id));

        // Idempotent re-registration returns same TagId with is_new=false
        let (mem_id2, is_new2) = engine
            .register_memory_tag("Virtual/KPI/Oven/TempDelta", DataType::F64, false)
            .unwrap();
        assert_eq!(mem_id, mem_id2);
        assert!(!is_new2);
        assert!(!engine.is_history_enabled(mem_id));

        // Register derived tag and write via write_value
        let (der_id, der_new) = engine
            .register_derived_tag("Virtual/Paint/Oven/Zone1/ActTempF", DataType::F64, true)
            .unwrap();
        assert!(der_new);
        assert_ne!(
            engine.tag_flags(der_id).unwrap() & TagSlot::FLAG_DERIVED,
            0
        );

        assert!(engine
            .write_value(der_id, &TagValue::F64(212.0), 5000, Quality::GOOD)
            .unwrap());
        let batch = rx.try_recv().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].tag_id, der_id);

        // Hot-update deadband metadata on device tag
        engine
            .update_tag_meta(dev_id, Some(DeadbandMode::Absolute), Some(0.5), Some(true))
            .unwrap();
        assert!(engine.is_history_enabled(dev_id));
        assert!(engine
            .write_value(dev_id, &TagValue::F64(180.0), 6000, Quality::GOOD)
            .unwrap());
        assert!(!engine
            .write_value(dev_id, &TagValue::F64(180.2), 7000, Quality::GOOD)
            .unwrap());
        assert!(engine
            .write_value(dev_id, &TagValue::F64(180.6), 8000, Quality::GOOD)
            .unwrap());

        // String tag writes also emit CovEvent so JSON-path derived tags trigger live
        let (json_id, _) = engine
            .register_memory_tag("Plant/Paint/Oven/Zone1/RawJson", DataType::Str, false)
            .unwrap();
        assert!(engine
            .write_value(
                json_id,
                &TagValue::Str(Arc::from(r#"{"temp":188.4567}"#)),
                9000,
                Quality::GOOD,
            )
            .unwrap());
        let mut saw_str_cov = false;
        while let Ok(batch) = rx.try_recv() {
            for ev in batch {
                if ev.tag_id == json_id && ev.data_type == DataType::Str {
                    saw_str_cov = true;
                }
            }
        }
        assert!(saw_str_cov, "string write must emit COV event to sinks");
    }
}
