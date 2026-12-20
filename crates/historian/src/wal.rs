//! Local segmented Disk Write-Ahead Log (Store-and-Forward) with IEEE CRC32 checksums,
//! automatic segment rotation, atomic checkpoint persistence, torn-tail crash recovery,
//! and garbage collection of fully acknowledged segments.

use crate::error::{HistorianError, Result};
use crate::point::HistoryPoint;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use suremimi_core_types::{Quality, TagId, TagValue};
use tracing::warn;

const FRAME_MAGIC: [u8; 4] = *b"SAWL";
const FRAME_HEADER_LEN: usize = 4 + 8 + 4 + 4; // magic(4) + seq(8) + payload_len(4) + crc32(4)

/// Default total disk budget across all WAL segments (1 GiB).
pub const DEFAULT_WAL_MAX_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;

/// Configuration for [`DiskWal`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WalConfig {
    /// Directory holding `seg-*.wal` files and `checkpoint.json`.
    pub dir: PathBuf,
    /// Rotate to a new segment file once the active segment reaches this byte size.
    pub max_segment_bytes: u64,
    /// Maximum total bytes retained across all WAL segments (`0` = unlimited).
    /// When exceeded during prolonged TSDB outages, oldest sealed segments are evicted in FIFO
    /// order so the edge IPC disk is never exhausted.
    #[serde(default = "default_wal_max_total_bytes")]
    pub max_total_bytes: u64,
    /// Call `sync_data()` on every `append()` for strict fsync durability.
    pub sync_on_write: bool,
}

fn default_wal_max_total_bytes() -> u64 {
    DEFAULT_WAL_MAX_TOTAL_BYTES
}

impl WalConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            max_segment_bytes: 16 * 1024 * 1024, // 16 MiB
            max_total_bytes: DEFAULT_WAL_MAX_TOTAL_BYTES,
            sync_on_write: false,
        }
    }
}

/// One decoded WAL frame returned by [`DiskWal::read_unacked`].
#[derive(Clone, Debug, PartialEq)]
pub struct WalRecord {
    pub seq: u64,
    pub points: Vec<HistoryPoint>,
}

/// Operational statistics of the local Disk WAL.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct WalStats {
    pub segment_count: usize,
    pub total_bytes: u64,
    pub max_total_bytes: u64,
    pub acked_seq: u64,
    pub last_seq: u64,
    pub pending_frames: u64,
    pub evicted_segments: u64,
    pub evicted_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CheckpointFile {
    acked_seq: u64,
}

#[derive(Clone, Debug)]
struct SegmentMeta {
    path: PathBuf,
    size_bytes: u64,
    max_seq: u64,
}

struct WalInner {
    config: WalConfig,
    segments: BTreeMap<u64, SegmentMeta>,
    active_segment_id: u64,
    active_file: File,
    active_size: u64,
    next_seq: u64,
    acked_seq: u64,
    evicted_segments: u64,
    evicted_bytes: u64,
}

/// Thread-safe segmented Disk WAL supporting store-and-forward buffering during sink outages.
pub struct DiskWal {
    inner: Mutex<WalInner>,
}

impl DiskWal {
    /// Open or create a Disk WAL in `config.dir`, verifying all existing segments and safely
    /// truncating any torn/corrupted tail frames left by a prior crash.
    pub fn open(config: WalConfig) -> Result<Self> {
        if config.max_segment_bytes < 128 {
            return Err(HistorianError::InvalidConfig(
                "max_segment_bytes must be at least 128 bytes".to_string(),
            ));
        }

        fs::create_dir_all(&config.dir)?;

        let acked_seq = load_checkpoint(&config.dir)?;
        let mut segment_ids = discover_segment_ids(&config.dir)?;
        segment_ids.sort_unstable();

        let mut segments = BTreeMap::new();
        let mut highest_seq = acked_seq;

        for seg_id in segment_ids {
            let path = segment_path(&config.dir, seg_id);
            let (valid_len, seg_max_seq) = scan_and_repair_segment(seg_id, &path)?;
            highest_seq = highest_seq.max(seg_max_seq);
            segments.insert(
                seg_id,
                SegmentMeta {
                    path,
                    size_bytes: valid_len,
                    max_seq: seg_max_seq,
                },
            );
        }

        let (active_segment_id, active_file, active_size) =
            if let Some((&last_id, meta)) = segments.iter().next_back() {
                let mut file = OpenOptions::new().read(true).write(true).open(&meta.path)?;
                file.seek(SeekFrom::End(0))?;
                (last_id, file, meta.size_bytes)
            } else {
                let seg_id = 1u64;
                let path = segment_path(&config.dir, seg_id);
                let file = OpenOptions::new()
                    .create(true)
                    .read(true)
                    .write(true)
                    .truncate(false)
                    .open(&path)?;
                segments.insert(
                    seg_id,
                    SegmentMeta {
                        path,
                        size_bytes: 0,
                        max_seq: 0,
                    },
                );
                (seg_id, file, 0)
            };

        let mut inner = WalInner {
            config,
            segments,
            active_segment_id,
            active_file,
            active_size,
            next_seq: highest_seq + 1,
            acked_seq,
            evicted_segments: 0,
            evicted_bytes: 0,
        };
        enforce_disk_quota(&mut inner)?;

        Ok(Self {
            inner: Mutex::new(inner),
        })
    }

    /// Append a batch of [`HistoryPoint`]s as a single CRC32-protected WAL frame.
    /// Returns the assigned monotonic sequence number.
    pub fn append(&self, points: &[HistoryPoint]) -> Result<u64> {
        if points.is_empty() {
            return Ok(self.inner.lock().next_seq.saturating_sub(1));
        }

        let payload = encode_points(points)?;
        let payload_len = u32::try_from(payload.len())
            .map_err(|_| HistorianError::Serialization("WAL frame exceeds 4 GiB".to_string()))?;

        let mut guard = self.inner.lock();
        let frame_total_len = (FRAME_HEADER_LEN + payload.len()) as u64;

        // Rotate before writing if the current segment is non-empty and would exceed max_segment_bytes.
        if guard.active_size > 0
            && guard.active_size + frame_total_len > guard.config.max_segment_bytes
        {
            rotate_segment(&mut guard)?;
        }

        let seq = guard.next_seq;
        let frame = build_frame(seq, payload_len, &payload);

        guard.active_file.write_all(&frame)?;
        if guard.config.sync_on_write {
            guard.active_file.sync_data()?;
        }

        guard.active_size += frame_total_len;
        guard.next_seq += 1;

        let active_id = guard.active_segment_id;
        let active_size = guard.active_size;
        if let Some(meta) = guard.segments.get_mut(&active_id) {
            meta.size_bytes = active_size;
            meta.max_seq = seq;
        }

        enforce_disk_quota(&mut guard)?;

        Ok(seq)
    }

    /// Flush OS buffers of the active WAL segment to disk.
    pub fn sync(&self) -> Result<()> {
        let guard = self.inner.lock();
        guard.active_file.sync_data()?;
        Ok(())
    }

    /// Read unacknowledged WAL records (`seq > acked_seq`) in strict sequence order until
    /// `max_points` points have been collected (always returns at least 1 record if any exist).
    pub fn read_unacked(&self, max_points: usize) -> Result<Vec<WalRecord>> {
        let (acked_seq, candidate_segments): (u64, Vec<(u64, PathBuf)>) = {
            let guard = self.inner.lock();
            let list = guard
                .segments
                .iter()
                .filter(|(_, meta)| meta.max_seq > guard.acked_seq)
                .map(|(&id, meta)| (id, meta.path.clone()))
                .collect();
            (guard.acked_seq, list)
        };

        let mut records = Vec::new();
        let mut collected_points = 0usize;

        for (seg_id, path) in candidate_segments {
            let mut file = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let mut offset = 0u64;
            loop {
                match read_next_frame(&mut file, seg_id, offset)? {
                    Some((seq, payload, next_offset)) => {
                        offset = next_offset;
                        if seq <= acked_seq {
                            continue;
                        }
                        let points = decode_points(&payload)?;
                        let n = points.len();
                        if !records.is_empty() && collected_points + n > max_points {
                            return Ok(records);
                        }
                        collected_points += n;
                        records.push(WalRecord { seq, points });
                        if collected_points >= max_points {
                            return Ok(records);
                        }
                    }
                    None => break,
                }
            }
        }

        Ok(records)
    }

    /// Read all valid frames across existing WAL segments in strict sequence order whose
    /// sequence number is `<= acked_seq`. Used on startup to hydrate an in-memory query sink
    /// without duplicating unacknowledged frames that the background flush worker will deliver.
    pub fn read_acked_points(&self) -> Result<Vec<HistoryPoint>> {
        let (acked_seq, segments): (u64, Vec<(u64, PathBuf)>) = {
            let guard = self.inner.lock();
            let list = guard
                .segments
                .iter()
                .map(|(&id, meta)| (id, meta.path.clone()))
                .collect();
            (guard.acked_seq, list)
        };

        if acked_seq == 0 {
            return Ok(Vec::new());
        }

        let mut points = Vec::new();
        for (seg_id, path) in segments {
            let mut file = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let mut offset = 0u64;
            loop {
                match read_next_frame(&mut file, seg_id, offset)? {
                    Some((seq, payload, next_offset)) => {
                        offset = next_offset;
                        if seq > acked_seq {
                            return Ok(points);
                        }
                        points.extend(decode_points(&payload)?);
                    }
                    None => break,
                }
            }
        }

        Ok(points)
    }

    /// Read every valid point across all existing WAL segments in strict sequence order.
    pub fn read_all_points(&self) -> Result<Vec<HistoryPoint>> {
        let segments: Vec<(u64, PathBuf)> = {
            let guard = self.inner.lock();
            guard
                .segments
                .iter()
                .map(|(&id, meta)| (id, meta.path.clone()))
                .collect()
        };

        let mut points = Vec::new();
        for (seg_id, path) in segments {
            let mut file = match File::open(&path) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            let mut offset = 0u64;
            loop {
                match read_next_frame(&mut file, seg_id, offset)? {
                    Some((_seq, payload, next_offset)) => {
                        offset = next_offset;
                        points.extend(decode_points(&payload)?);
                    }
                    None => break,
                }
            }
        }

        Ok(points)
    }

    /// Persist checkpoint up to `seq` (atomically) and delete sealed segments whose frames are
    /// all `<= acked_seq`. Returns the number of garbage-collected segment files.
    pub fn ack(&self, seq: u64) -> Result<usize> {
        let mut guard = self.inner.lock();
        if seq <= guard.acked_seq {
            return Ok(0);
        }

        let max_written = guard.next_seq.saturating_sub(1);
        let new_acked = seq.min(max_written);
        save_checkpoint_atomic(&guard.config.dir, new_acked)?;
        guard.acked_seq = new_acked;

        let active_id = guard.active_segment_id;
        let removable: Vec<u64> = guard
            .segments
            .iter()
            .filter(|(&id, meta)| id < active_id && meta.max_seq <= new_acked)
            .map(|(&id, _)| id)
            .collect();

        let mut removed = 0usize;
        for id in removable {
            if let Some(meta) = guard.segments.remove(&id) {
                if let Err(e) = fs::remove_file(&meta.path) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        return Err(e.into());
                    }
                }
                removed += 1;
            }
        }

        Ok(removed)
    }

    /// Snapshot current WAL statistics.
    pub fn stats(&self) -> WalStats {
        let guard = self.inner.lock();
        let last_seq = guard.next_seq.saturating_sub(1);
        let total_bytes = guard.segments.values().map(|m| m.size_bytes).sum();
        WalStats {
            segment_count: guard.segments.len(),
            total_bytes,
            max_total_bytes: guard.config.max_total_bytes,
            acked_seq: guard.acked_seq,
            last_seq,
            pending_frames: last_seq.saturating_sub(guard.acked_seq),
            evicted_segments: guard.evicted_segments,
            evicted_bytes: guard.evicted_bytes,
        }
    }
}

/// Evict oldest sealed WAL segments in FIFO order whenever `total_bytes > max_total_bytes`.
/// Always preserves the active segment so writes never deadlock, and advances `acked_seq`
/// atomically past any evicted frames so `read_unacked` and recovery remain consistent.
fn enforce_disk_quota(guard: &mut WalInner) -> Result<()> {
    let limit = guard.config.max_total_bytes;
    if limit == 0 {
        return Ok(());
    }

    let mut total_bytes: u64 = guard.segments.values().map(|m| m.size_bytes).sum();
    if total_bytes <= limit {
        return Ok(());
    }

    let active_id = guard.active_segment_id;
    let sealed_ids: Vec<u64> = guard
        .segments
        .keys()
        .copied()
        .filter(|&id| id < active_id)
        .collect();

    let mut new_acked = guard.acked_seq;
    let mut evicted_any = false;

    for seg_id in sealed_ids {
        if total_bytes <= limit {
            break;
        }
        if let Some(meta) = guard.segments.remove(&seg_id) {
            if let Err(e) = fs::remove_file(&meta.path) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        segment_id = seg_id,
                        path = %meta.path.display(),
                        error = %e,
                        "failed to remove evicted WAL segment"
                    );
                }
            }
            total_bytes = total_bytes.saturating_sub(meta.size_bytes);
            guard.evicted_segments = guard.evicted_segments.saturating_add(1);
            guard.evicted_bytes = guard.evicted_bytes.saturating_add(meta.size_bytes);
            if meta.max_seq > new_acked {
                new_acked = meta.max_seq;
            }
            evicted_any = true;
            warn!(
                segment_id = seg_id,
                evicted_bytes = meta.size_bytes,
                remaining_bytes = total_bytes,
                max_total_bytes = limit,
                "Disk WAL exceeded max_total_bytes quota; evicted oldest sealed segment"
            );
        }
    }

    if evicted_any && new_acked > guard.acked_seq {
        save_checkpoint_atomic(&guard.config.dir, new_acked)?;
        guard.acked_seq = new_acked;
    }

    Ok(())
}

fn rotate_segment(guard: &mut WalInner) -> Result<()> {
    guard.active_file.sync_data()?;
    let new_id = guard.active_segment_id + 1;
    let new_path = segment_path(&guard.config.dir, new_id);
    let new_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&new_path)?;

    guard.segments.insert(
        new_id,
        SegmentMeta {
            path: new_path,
            size_bytes: 0,
            max_seq: 0,
        },
    );
    guard.active_segment_id = new_id;
    guard.active_file = new_file;
    guard.active_size = 0;
    Ok(())
}

fn segment_path(dir: &Path, seg_id: u64) -> PathBuf {
    dir.join(format!("seg-{seg_id:016}.wal"))
}

fn checkpoint_path(dir: &Path) -> PathBuf {
    dir.join("checkpoint.json")
}

fn discover_segment_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(stem) = name_str
            .strip_prefix("seg-")
            .and_then(|s| s.strip_suffix(".wal"))
        {
            if let Ok(id) = stem.parse::<u64>() {
                ids.push(id);
            }
        }
    }
    Ok(ids)
}

fn load_checkpoint(dir: &Path) -> Result<u64> {
    let path = checkpoint_path(dir);
    if !path.exists() {
        return Ok(0);
    }
    let data = fs::read_to_string(&path)?;
    let cp: CheckpointFile = serde_json::from_str(&data)
        .map_err(|e| HistorianError::Serialization(format!("invalid checkpoint.json: {e}")))?;
    Ok(cp.acked_seq)
}

fn save_checkpoint_atomic(dir: &Path, acked_seq: u64) -> Result<()> {
    let cp = CheckpointFile { acked_seq };
    let serialized = serde_json::to_vec(&cp)
        .map_err(|e| HistorianError::Serialization(e.to_string()))?;
    let tmp_path = dir.join("checkpoint.json.tmp");
    let final_path = checkpoint_path(dir);
    {
        let mut tmp = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        tmp.write_all(&serialized)?;
        tmp.sync_data()?;
    }
    fs::rename(&tmp_path, &final_path)?;
    Ok(())
}

fn compute_frame_crc(seq: u64, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&seq.to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

fn build_frame(seq: u64, payload_len: u32, payload: &[u8]) -> Vec<u8> {
    let crc = compute_frame_crc(seq, payload);
    let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    buf.extend_from_slice(&FRAME_MAGIC);
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&payload_len.to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn read_next_frame(
    file: &mut File,
    segment_id: u64,
    offset: u64,
) -> Result<Option<(u64, Vec<u8>, u64)>> {
    let mut header = [0u8; FRAME_HEADER_LEN];
    let n = read_exact_or_eof(file, &mut header)?;
    if n == 0 {
        return Ok(None);
    }
    if n < FRAME_HEADER_LEN {
        return Err(HistorianError::CorruptWalFrame {
            segment_id,
            offset,
            reason: format!("truncated frame header ({n} of {FRAME_HEADER_LEN} bytes)"),
        });
    }

    if header[0..4] != FRAME_MAGIC {
        return Err(HistorianError::CorruptWalFrame {
            segment_id,
            offset,
            reason: "invalid frame magic".to_string(),
        });
    }

    let seq = u64::from_le_bytes(header[4..12].try_into().unwrap());
    let payload_len = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
    let expected_crc = u32::from_le_bytes(header[16..20].try_into().unwrap());

    let mut payload = vec![0u8; payload_len];
    let read_payload = read_exact_or_eof(file, &mut payload)?;
    if read_payload < payload_len {
        return Err(HistorianError::CorruptWalFrame {
            segment_id,
            offset,
            reason: format!("truncated payload ({read_payload} of {payload_len} bytes)"),
        });
    }

    let actual_crc = compute_frame_crc(seq, &payload);
    if actual_crc != expected_crc {
        return Err(HistorianError::CorruptWalFrame {
            segment_id,
            offset,
            reason: format!("CRC32 mismatch: expected 0x{expected_crc:08X}, got 0x{actual_crc:08X}"),
        });
    }

    let next_offset = offset + (FRAME_HEADER_LEN + payload_len) as u64;
    Ok(Some((seq, payload, next_offset)))
}

fn read_exact_or_eof(file: &mut File, mut buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0usize;
    while !buf.is_empty() {
        match file.read(buf) {
            Ok(0) => break,
            Ok(n) => {
                total += n;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

/// Scans a segment from start to end, truncating any torn or CRC-corrupt tail frame cleanly.
fn scan_and_repair_segment(segment_id: u64, path: &Path) -> Result<(u64, u64)> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    let mut valid_offset = 0u64;
    let mut max_seq = 0u64;

    loop {
        match read_next_frame(&mut file, segment_id, valid_offset) {
            Ok(Some((seq, payload, next_offset))) => {
                // Verify payload decodes cleanly as well
                if let Err(err) = decode_points(&payload) {
                    warn!(
                        segment_id,
                        offset = valid_offset,
                        %err,
                        "truncating WAL segment at undecodable payload"
                    );
                    file.set_len(valid_offset)?;
                    file.sync_data()?;
                    break;
                }
                max_seq = max_seq.max(seq);
                valid_offset = next_offset;
            }
            Ok(None) => break,
            Err(HistorianError::CorruptWalFrame { reason, .. }) => {
                warn!(
                    segment_id,
                    offset = valid_offset,
                    file_len,
                    %reason,
                    "recovering WAL segment by truncating torn/corrupt tail"
                );
                file.set_len(valid_offset)?;
                file.sync_data()?;
                break;
            }
            Err(e) => return Err(e),
        }
    }

    Ok((valid_offset, max_seq))
}

// Compact typed binary encoder/decoder preserving exact TagValue variants without JSON widening.

fn encode_points(points: &[HistoryPoint]) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(points.len() * 48 + 4);
    let count = u32::try_from(points.len())
        .map_err(|_| HistorianError::Serialization("too many points in batch".to_string()))?;
    buf.extend_from_slice(&count.to_le_bytes());

    for pt in points {
        buf.extend_from_slice(&pt.tag_id.raw().to_le_bytes());
        buf.extend_from_slice(&pt.timestamp_ns.to_le_bytes());
        buf.extend_from_slice(&pt.quality.code().to_le_bytes());

        let path_bytes = pt.tag_path.as_bytes();
        let path_len = u16::try_from(path_bytes.len())
            .map_err(|_| HistorianError::Serialization("tag_path exceeds 64 KiB".to_string()))?;
        buf.extend_from_slice(&path_len.to_le_bytes());
        buf.extend_from_slice(path_bytes);

        match &pt.value {
            TagValue::Null => buf.push(0),
            TagValue::Bool(b) => {
                buf.push(1);
                buf.push(u8::from(*b));
            }
            TagValue::I32(v) => {
                buf.push(2);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            TagValue::I64(v) => {
                buf.push(3);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            TagValue::F32(v) => {
                buf.push(4);
                buf.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            TagValue::F64(v) => {
                buf.push(5);
                buf.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            TagValue::Str(s) => {
                buf.push(6);
                let sb = s.as_bytes();
                let slen = u32::try_from(sb.len())
                    .map_err(|_| HistorianError::Serialization("string too large".to_string()))?;
                buf.extend_from_slice(&slen.to_le_bytes());
                buf.extend_from_slice(sb);
            }
        }
    }

    Ok(buf)
}

fn decode_points(data: &[u8]) -> Result<Vec<HistoryPoint>> {
    let mut cursor = 0usize;

    let read_bytes = |cursor: &mut usize, n: usize| -> Result<&[u8]> {
        if *cursor + n > data.len() {
            return Err(HistorianError::Serialization(
                "unexpected EOF while decoding WAL points".to_string(),
            ));
        }
        let slice = &data[*cursor..*cursor + n];
        *cursor += n;
        Ok(slice)
    };

    let count = u32::from_le_bytes(read_bytes(&mut cursor, 4)?.try_into().unwrap()) as usize;
    let mut points = Vec::with_capacity(count.min(4096));

    for _ in 0..count {
        let tag_id = TagId::new(u32::from_le_bytes(
            read_bytes(&mut cursor, 4)?.try_into().unwrap(),
        ));
        let timestamp_ns = i64::from_le_bytes(read_bytes(&mut cursor, 8)?.try_into().unwrap());
        let quality = Quality(u16::from_le_bytes(
            read_bytes(&mut cursor, 2)?.try_into().unwrap(),
        ));
        let path_len =
            u16::from_le_bytes(read_bytes(&mut cursor, 2)?.try_into().unwrap()) as usize;
        let path_bytes = read_bytes(&mut cursor, path_len)?;
        let tag_path = std::str::from_utf8(path_bytes)
            .map_err(|e| HistorianError::Serialization(format!("invalid UTF-8 tag_path: {e}")))?
            .to_string();

        let tag_disc = read_bytes(&mut cursor, 1)?[0];
        let value = match tag_disc {
            0 => TagValue::Null,
            1 => TagValue::Bool(read_bytes(&mut cursor, 1)?[0] != 0),
            2 => TagValue::I32(i32::from_le_bytes(
                read_bytes(&mut cursor, 4)?.try_into().unwrap(),
            )),
            3 => TagValue::I64(i64::from_le_bytes(
                read_bytes(&mut cursor, 8)?.try_into().unwrap(),
            )),
            4 => TagValue::F32(f32::from_bits(u32::from_le_bytes(
                read_bytes(&mut cursor, 4)?.try_into().unwrap(),
            ))),
            5 => TagValue::F64(f64::from_bits(u64::from_le_bytes(
                read_bytes(&mut cursor, 8)?.try_into().unwrap(),
            ))),
            6 => {
                let slen =
                    u32::from_le_bytes(read_bytes(&mut cursor, 4)?.try_into().unwrap()) as usize;
                let sbytes = read_bytes(&mut cursor, slen)?;
                let s = std::str::from_utf8(sbytes).map_err(|e| {
                    HistorianError::Serialization(format!("invalid UTF-8 string value: {e}"))
                })?;
                TagValue::Str(Arc::from(s))
            }
            other => {
                return Err(HistorianError::Serialization(format!(
                    "unknown TagValue discriminant {other}"
                )));
            }
        };

        points.push(HistoryPoint {
            tag_id,
            tag_path,
            value,
            timestamp_ns,
            quality,
        });
    }

    if cursor != data.len() {
        return Err(HistorianError::Serialization(
            "trailing garbage bytes in WAL payload".to_string(),
        ));
    }

    Ok(points)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_wal_dir(label: &str) -> PathBuf {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "suremimi-wal-test-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn sample_point(i: u32) -> HistoryPoint {
        HistoryPoint::new(
            TagId::new(i % 16),
            format!("plant/line1/tag_{i}"),
            TagValue::F64(100.0 + i as f64 * 0.25),
            1_700_000_000_000_000_000 + (i as i64) * 1_000_000,
            Quality::GOOD,
        )
    }

    #[test]
    fn wal_write_rotate_reopen_and_gc() {
        let dir = temp_wal_dir("rotate-gc");
        let cfg = WalConfig {
            dir: dir.clone(),
            max_segment_bytes: 512,
            max_total_bytes: 0,
            sync_on_write: false,
        };

        let wal = DiskWal::open(cfg.clone()).unwrap();
        let mut seqs = Vec::new();
        for i in 0..40u32 {
            let seq = wal.append(&[sample_point(i)]).unwrap();
            seqs.push(seq);
        }
        wal.sync().unwrap();

        let stats_before = wal.stats();
        assert!(
            stats_before.segment_count >= 3,
            "expected multiple rotated segments, got {}",
            stats_before.segment_count
        );
        assert_eq!(stats_before.last_seq, 40);
        assert_eq!(stats_before.pending_frames, 40);
        drop(wal);

        // Simulate process restart / reopen
        let wal2 = DiskWal::open(cfg).unwrap();
        let records = wal2.read_unacked(100).unwrap();
        assert_eq!(records.len(), 40);
        assert_eq!(records[0].seq, 1);
        assert_eq!(records[39].seq, 40);
        assert_eq!(records[17].points[0], sample_point(17));

        // Ack all 40 frames -> all sealed older segments must be GC'd, leaving only active segment
        let gc_count = wal2.ack(40).unwrap();
        assert!(gc_count >= 2, "expected GC of sealed segments, got {gc_count}");
        assert_eq!(wal2.stats().segment_count, 1);
        assert_eq!(wal2.stats().pending_frames, 0);
        assert!(wal2.read_unacked(100).unwrap().is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_recovers_cleanly_from_torn_and_corrupted_tail() {
        let dir = temp_wal_dir("torn-tail");
        let cfg = WalConfig {
            dir: dir.clone(),
            max_segment_bytes: 64 * 1024,
            max_total_bytes: 0,
            sync_on_write: true,
        };

        {
            let wal = DiskWal::open(cfg.clone()).unwrap();
            for i in 0..10u32 {
                wal.append(&[sample_point(i)]).unwrap();
            }
        }

        // Append simulated torn frame bytes (valid magic + header claiming 200 bytes, only 12 bytes written)
        let seg1 = segment_path(&dir, 1);
        {
            let mut f = OpenOptions::new().append(true).open(&seg1).unwrap();
            f.write_all(&FRAME_MAGIC).unwrap();
            f.write_all(&11u64.to_le_bytes()).unwrap();
            f.write_all(&200u32.to_le_bytes()).unwrap();
            f.write_all(&0xDEAD_BEEFu32.to_le_bytes()).unwrap();
            f.write_all(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]).unwrap();
            f.sync_data().unwrap();
        }

        // Reopen must recover all 10 valid frames and truncate the torn tail
        let wal = DiskWal::open(cfg).unwrap();
        assert_eq!(wal.stats().last_seq, 10);
        let recs = wal.read_unacked(100).unwrap();
        assert_eq!(recs.len(), 10);
        assert_eq!(recs[9].seq, 10);

        // Subsequent appends must seamlessly continue at seq 11
        let next_seq = wal.append(&[sample_point(10)]).unwrap();
        assert_eq!(next_seq, 11);
        let recs2 = wal.read_unacked(100).unwrap();
        assert_eq!(recs2.len(), 11);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_enforces_max_total_bytes_quota_with_fifo_eviction() {
        let dir = temp_wal_dir("quota-evict");
        let cfg = WalConfig {
            dir: dir.clone(),
            max_segment_bytes: 512,
            max_total_bytes: 1_200,
            sync_on_write: false,
        };

        let wal = DiskWal::open(cfg.clone()).unwrap();
        for i in 0..60u32 {
            wal.append(&[sample_point(i)]).unwrap();
        }
        let stats = wal.stats();
        assert!(
            stats.evicted_segments >= 1,
            "expected oldest sealed segments to be evicted under 1200B quota, got {stats:?}"
        );
        assert!(stats.evicted_bytes > 0);
        assert!(
            stats.total_bytes <= 1_200,
            "WAL total_bytes ({}) must stay within max_total_bytes (1200)",
            stats.total_bytes
        );
        assert!(
            stats.acked_seq > 0,
            "eviction must advance acked_seq past evicted segments"
        );

        // Unacked reads must start strictly after evicted acked_seq and remain readable across reopen
        let unacked = wal.read_unacked(200).unwrap();
        assert!(!unacked.is_empty());
        assert!(unacked.iter().all(|r| r.seq > stats.acked_seq));
        drop(wal);

        let wal2 = DiskWal::open(cfg).unwrap();
        assert_eq!(wal2.stats().acked_seq, stats.acked_seq);
        assert_eq!(wal2.stats().last_seq, 60);

        let _ = fs::remove_dir_all(&dir);
    }
}
