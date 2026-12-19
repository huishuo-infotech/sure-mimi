//! Zero-bloat Binary WebSocket Delta Frame encoder & decoder.
//!
//! 100% wire-compatible with SureAugen, SureCore, and the SureMimi Python SDK.
//!
//! Wire format (Big-Endian):
//! - Header (8 bytes):
//!   - `[0..2]`: Magic bytes `[0x53, 0x41]` (`"SA"`)
//!   - `[2]`:    Protocol version (`1`)
//!   - `[3]`:    Frame type (`1 = TagDeltaBatch`, `2 = TagStringDeltaBatch`)
//!   - `[4..8]`: Entry count (`u32` BE)
//! - FrameType 1 Entry (23 bytes fixed per scalar `CovEvent`):
//!   - `[0..4]`:   `tag_id: u32` (BE)
//!   - `[4]`:      `data_type: u8`
//!   - `[5..13]`:  `value_bits: u64` (BE)
//!   - `[13..15]`: `quality: u16` (BE)
//!   - `[15..23]`: `timestamp_ns: i64` (BE)
//! - FrameType 2 Entry (`18 + str_len` bytes variable per [`StringDeltaEntry`]):
//!   - `[0..4]`:           `tag_id: u32` (BE)
//!   - `[4..6]`:           `quality: u16` (BE)
//!   - `[6..14]`:          `timestamp_ns: i64` (BE)
//!   - `[14..18]`:         `str_len: u32` (BE, `<= 16 MiB`)
//!   - `[18..18+str_len]`: UTF-8 string bytes

use bytes::{BufMut, Bytes, BytesMut};
use std::sync::Arc;
use suremimi_core_types::{CovEvent, DataType, Quality, TagId};
use thiserror::Error;

pub const MAGIC: [u8; 2] = [0x53, 0x41];
pub const PROTOCOL_VERSION: u8 = 1;
pub const FRAME_TYPE_TAG_DELTA_BATCH: u8 = 1;
pub const FRAME_TYPE_TAG_STRING_DELTA_BATCH: u8 = 2;
pub const HEADER_LEN: usize = 8;
pub const ENTRY_LEN: usize = 4 + 1 + 8 + 2 + 8; // 23 bytes fixed per scalar entry
pub const STRING_ENTRY_HEADER_LEN: usize = 4 + 2 + 8 + 4; // 18 bytes + utf8_bytes
pub const MAX_STRING_VALUE_LEN: usize = 16 * 1024 * 1024; // 16 MiB per entry guard

/// Variable-length UTF-8 string Change-of-Value entry encoded in `FrameType = 2`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringDeltaEntry {
    pub tag_id: TagId,
    pub value: Arc<str>,
    pub quality: Quality,
    pub timestamp_ns: i64,
}

/// Errors returned when decoding a binary delta frame.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BinaryProtoError {
    #[error("frame too short: expected at least {expected} bytes, got {actual}")]
    TooShort { expected: usize, actual: usize },

    #[error("invalid magic bytes: expected [0x53, 0x41], got [{0:#04x}, {1:#04x}]")]
    InvalidMagic(u8, u8),

    #[error("unsupported protocol version: {0}")]
    UnsupportedVersion(u8),

    #[error("unsupported frame type: {0}")]
    UnsupportedFrameType(u8),

    #[error("frame length mismatch: expected {expected} bytes for {count} entries, got {actual}")]
    LengthMismatch {
        count: u32,
        expected: usize,
        actual: usize,
    },

    #[error("truncated entry #{index}: needed {needed} bytes, only {remaining} bytes remaining")]
    TruncatedEntry {
        index: u32,
        needed: usize,
        remaining: usize,
    },

    #[error("string entry #{index} exceeds max length ({len} > {max} bytes)")]
    StringTooLarge {
        index: u32,
        len: usize,
        max: usize,
    },

    #[error("string entry #{index} contains invalid UTF-8")]
    InvalidUtf8 { index: u32 },
}

/// Encode a slice of [`CovEvent`] deltas into a single compact binary WebSocket frame.
pub fn encode_delta_batch(events: &[CovEvent]) -> Bytes {
    let count = u32::try_from(events.len()).unwrap_or(u32::MAX);
    let total_len = HEADER_LEN + (count as usize) * ENTRY_LEN;
    let mut buf = BytesMut::with_capacity(total_len);

    buf.put_slice(&MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(FRAME_TYPE_TAG_DELTA_BATCH);
    buf.put_u32(count);

    for ev in events.iter().take(count as usize) {
        buf.put_u32(ev.tag_id.raw());
        buf.put_u8(ev.data_type as u8);
        buf.put_u64(ev.value_bits);
        buf.put_u16(ev.quality.code());
        buf.put_i64(ev.timestamp_ns);
    }

    buf.freeze()
}

/// Decode a compact binary WebSocket delta frame back into a `Vec<CovEvent>`.
pub fn decode_delta_batch(buf: &[u8]) -> Result<Vec<CovEvent>, BinaryProtoError> {
    if buf.len() < HEADER_LEN {
        return Err(BinaryProtoError::TooShort {
            expected: HEADER_LEN,
            actual: buf.len(),
        });
    }
    if buf[0] != MAGIC[0] || buf[1] != MAGIC[1] {
        return Err(BinaryProtoError::InvalidMagic(buf[0], buf[1]));
    }
    if buf[2] != PROTOCOL_VERSION {
        return Err(BinaryProtoError::UnsupportedVersion(buf[2]));
    }
    if buf[3] != FRAME_TYPE_TAG_DELTA_BATCH {
        return Err(BinaryProtoError::UnsupportedFrameType(buf[3]));
    }

    let count = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let expected = HEADER_LEN + (count as usize) * ENTRY_LEN;
    if buf.len() != expected {
        return Err(BinaryProtoError::LengthMismatch {
            count,
            expected,
            actual: buf.len(),
        });
    }

    let mut out = Vec::with_capacity(count as usize);
    let mut offset = HEADER_LEN;
    for _ in 0..count {
        let tag_id = TagId::new(u32::from_be_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]));
        let data_type = DataType::from_u8(buf[offset + 4]);
        let value_bits = u64::from_be_bytes([
            buf[offset + 5],
            buf[offset + 6],
            buf[offset + 7],
            buf[offset + 8],
            buf[offset + 9],
            buf[offset + 10],
            buf[offset + 11],
            buf[offset + 12],
        ]);
        let quality = Quality(u16::from_be_bytes([buf[offset + 13], buf[offset + 14]]));
        let timestamp_ns = i64::from_be_bytes([
            buf[offset + 15],
            buf[offset + 16],
            buf[offset + 17],
            buf[offset + 18],
            buf[offset + 19],
            buf[offset + 20],
            buf[offset + 21],
            buf[offset + 22],
        ]);
        offset += ENTRY_LEN;

        out.push(CovEvent {
            value_bits,
            timestamp_ns,
            tag_id,
            quality,
            data_type,
            _reserved: 0,
        });
    }

    Ok(out)
}

/// Truncate `s` to at most `max_bytes` bytes while preserving a valid UTF-8 char boundary.
fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &[u8] {
    let bytes = s.as_bytes();
    if bytes.len() <= max_bytes {
        return bytes;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &bytes[..end]
}

/// Encode a slice of [`StringDeltaEntry`] deltas into a variable-length `FrameType = 2` binary frame.
pub fn encode_string_delta_batch(entries: &[StringDeltaEntry]) -> Bytes {
    let count = u32::try_from(entries.len()).unwrap_or(u32::MAX);
    let take_n = count as usize;
    let payload_len: usize = entries
        .iter()
        .take(take_n)
        .map(|e| STRING_ENTRY_HEADER_LEN + e.value.len().min(MAX_STRING_VALUE_LEN))
        .sum();
    let mut buf = BytesMut::with_capacity(HEADER_LEN + payload_len);

    buf.put_slice(&MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(FRAME_TYPE_TAG_STRING_DELTA_BATCH);
    buf.put_u32(count);

    for entry in entries.iter().take(take_n) {
        let utf8 = truncate_utf8_bytes(&entry.value, MAX_STRING_VALUE_LEN);
        buf.put_u32(entry.tag_id.raw());
        buf.put_u16(entry.quality.code());
        buf.put_i64(entry.timestamp_ns);
        buf.put_u32(utf8.len() as u32);
        buf.put_slice(utf8);
    }

    buf.freeze()
}

/// Decode a variable-length `FrameType = 2` binary string delta frame back into `Vec<StringDeltaEntry>`.
pub fn decode_string_delta_batch(buf: &[u8]) -> Result<Vec<StringDeltaEntry>, BinaryProtoError> {
    if buf.len() < HEADER_LEN {
        return Err(BinaryProtoError::TooShort {
            expected: HEADER_LEN,
            actual: buf.len(),
        });
    }
    if buf[0] != MAGIC[0] || buf[1] != MAGIC[1] {
        return Err(BinaryProtoError::InvalidMagic(buf[0], buf[1]));
    }
    if buf[2] != PROTOCOL_VERSION {
        return Err(BinaryProtoError::UnsupportedVersion(buf[2]));
    }
    if buf[3] != FRAME_TYPE_TAG_STRING_DELTA_BATCH {
        return Err(BinaryProtoError::UnsupportedFrameType(buf[3]));
    }

    let count = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let max_possible = buf.len().saturating_sub(HEADER_LEN) / STRING_ENTRY_HEADER_LEN;
    let mut out = Vec::with_capacity((count as usize).min(max_possible));
    let mut offset = HEADER_LEN;

    for index in 0..count {
        let remaining = buf.len().saturating_sub(offset);
        if remaining < STRING_ENTRY_HEADER_LEN {
            return Err(BinaryProtoError::TruncatedEntry {
                index,
                needed: STRING_ENTRY_HEADER_LEN,
                remaining,
            });
        }

        let tag_id = TagId::new(u32::from_be_bytes([
            buf[offset],
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
        ]));
        let quality = Quality(u16::from_be_bytes([buf[offset + 4], buf[offset + 5]]));
        let timestamp_ns = i64::from_be_bytes([
            buf[offset + 6],
            buf[offset + 7],
            buf[offset + 8],
            buf[offset + 9],
            buf[offset + 10],
            buf[offset + 11],
            buf[offset + 12],
            buf[offset + 13],
        ]);
        let str_len = u32::from_be_bytes([
            buf[offset + 14],
            buf[offset + 15],
            buf[offset + 16],
            buf[offset + 17],
        ]) as usize;
        offset += STRING_ENTRY_HEADER_LEN;

        if str_len > MAX_STRING_VALUE_LEN {
            return Err(BinaryProtoError::StringTooLarge {
                index,
                len: str_len,
                max: MAX_STRING_VALUE_LEN,
            });
        }

        let remaining_str = buf.len().saturating_sub(offset);
        if remaining_str < str_len {
            return Err(BinaryProtoError::TruncatedEntry {
                index,
                needed: str_len,
                remaining: remaining_str,
            });
        }

        let text = std::str::from_utf8(&buf[offset..offset + str_len])
            .map_err(|_| BinaryProtoError::InvalidUtf8 { index })?;
        offset += str_len;

        out.push(StringDeltaEntry {
            tag_id,
            value: Arc::from(text),
            quality,
            timestamp_ns,
        });
    }

    if offset != buf.len() {
        return Err(BinaryProtoError::LengthMismatch {
            count,
            expected: offset,
            actual: buf.len(),
        });
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::TagValue;

    #[test]
    fn binary_delta_frame_roundtrip_is_exact() {
        let events = vec![
            CovEvent {
                value_bits: 185.25f64.to_bits(),
                timestamp_ns: 1_765_000_000_123_456_789,
                tag_id: TagId::new(1),
                quality: Quality::GOOD,
                data_type: DataType::F64,
                _reserved: 0,
            },
            CovEvent {
                value_bits: u64::from(42.5f32.to_bits()),
                timestamp_ns: 1_765_000_000_223_456_789,
                tag_id: TagId::new(4096),
                quality: Quality::UNCERTAIN_LAST_USABLE,
                data_type: DataType::F32,
                _reserved: 0,
            },
            CovEvent {
                value_bits: (-1234i32 as u32) as u64,
                timestamp_ns: 1_765_000_000_323_456_789,
                tag_id: TagId::new(999_999),
                quality: Quality::BAD_COMM_FAILURE,
                data_type: DataType::I32,
                _reserved: 0,
            },
            CovEvent {
                value_bits: 1,
                timestamp_ns: 1_765_000_000_423_456_789,
                tag_id: TagId::new(7),
                quality: Quality::GOOD_LOCAL_OVERRIDE,
                data_type: DataType::Bool,
                _reserved: 0,
            },
        ];

        let encoded = encode_delta_batch(&events);
        assert_eq!(&encoded[0..2], b"SA");
        assert_eq!(encoded[2], 1);
        assert_eq!(encoded[3], 1);
        assert_eq!(encoded.len(), HEADER_LEN + events.len() * ENTRY_LEN);

        let decoded = decode_delta_batch(&encoded).unwrap();
        assert_eq!(decoded.len(), events.len());
        for (orig, dec) in events.iter().zip(decoded.iter()) {
            assert_eq!(orig.tag_id, dec.tag_id);
            assert_eq!(orig.data_type, dec.data_type);
            assert_eq!(orig.value_bits, dec.value_bits);
            assert_eq!(orig.quality, dec.quality);
            assert_eq!(orig.timestamp_ns, dec.timestamp_ns);
            assert_eq!(
                TagValue::from_scalar_bits(orig.data_type, orig.value_bits),
                TagValue::from_scalar_bits(dec.data_type, dec.value_bits)
            );
        }
    }

    #[test]
    fn rejects_corrupted_frames() {
        assert!(matches!(
            decode_delta_batch(&[0x53, 0x41]),
            Err(BinaryProtoError::TooShort { .. })
        ));
        assert!(matches!(
            decode_delta_batch(&[0x00, 0x00, 1, 1, 0, 0, 0, 0]),
            Err(BinaryProtoError::InvalidMagic(0, 0))
        ));
        assert!(matches!(
            decode_delta_batch(&[0x53, 0x41, 2, 1, 0, 0, 0, 0]),
            Err(BinaryProtoError::UnsupportedVersion(2))
        ));
        assert!(matches!(
            decode_delta_batch(&[0x53, 0x41, 1, 1, 0, 0, 0, 1]),
            Err(BinaryProtoError::LengthMismatch { count: 1, .. })
        ));
    }

    #[test]
    fn string_delta_frame_roundtrip_handles_ascii_utf8_json_and_empty() {
        let entries = vec![
            StringDeltaEntry {
                tag_id: TagId::new(10),
                value: Arc::from("RUNNING"),
                quality: Quality::GOOD,
                timestamp_ns: 1_765_000_001_000_000_000,
            },
            StringDeltaEntry {
                tag_id: TagId::new(20),
                value: Arc::from(r#"{"vin":"LSVAA123456","status":"涂装烘房1区合格"}"#),
                quality: Quality::GOOD_LOCAL_OVERRIDE,
                timestamp_ns: 1_765_000_002_000_000_000,
            },
            StringDeltaEntry {
                tag_id: TagId::new(30),
                value: Arc::from(""),
                quality: Quality::UNCERTAIN_LAST_USABLE,
                timestamp_ns: 0,
            },
        ];

        let encoded = encode_string_delta_batch(&entries);
        assert_eq!(&encoded[0..2], b"SA");
        assert_eq!(encoded[2], 1);
        assert_eq!(encoded[3], FRAME_TYPE_TAG_STRING_DELTA_BATCH);
        let expected_len = HEADER_LEN
            + entries
                .iter()
                .map(|e| STRING_ENTRY_HEADER_LEN + e.value.len())
                .sum::<usize>();
        assert_eq!(encoded.len(), expected_len);

        // Verify FrameType=1 decoder rejects FrameType=2 cleanly
        assert!(matches!(
            decode_delta_batch(&encoded),
            Err(BinaryProtoError::UnsupportedFrameType(2))
        ));

        let decoded = decode_string_delta_batch(&encoded).unwrap();
        assert_eq!(decoded, entries);
    }

    #[test]
    fn string_delta_decoder_rejects_truncated_oversized_and_invalid_utf8() {
        // Truncated header inside entry
        let mut trunc_hdr = vec![0x53, 0x41, 1, 2, 0, 0, 0, 1];
        trunc_hdr.extend_from_slice(&[0u8; 10]);
        assert!(matches!(
            decode_string_delta_batch(&trunc_hdr),
            Err(BinaryProtoError::TruncatedEntry { index: 0, .. })
        ));

        // Truncated string bytes
        let mut trunc_str = BytesMut::new();
        trunc_str.put_slice(&MAGIC);
        trunc_str.put_u8(PROTOCOL_VERSION);
        trunc_str.put_u8(FRAME_TYPE_TAG_STRING_DELTA_BATCH);
        trunc_str.put_u32(1);
        trunc_str.put_u32(5);
        trunc_str.put_u16(Quality::GOOD.code());
        trunc_str.put_i64(123);
        trunc_str.put_u32(10); // claims 10 bytes
        trunc_str.put_slice(b"abc"); // only 3 bytes
        assert!(matches!(
            decode_string_delta_batch(&trunc_str),
            Err(BinaryProtoError::TruncatedEntry {
                index: 0,
                needed: 10,
                remaining: 3
            })
        ));

        // Oversized str_len > 16 MiB
        let mut oversized = BytesMut::new();
        oversized.put_slice(&MAGIC);
        oversized.put_u8(PROTOCOL_VERSION);
        oversized.put_u8(FRAME_TYPE_TAG_STRING_DELTA_BATCH);
        oversized.put_u32(1);
        oversized.put_u32(5);
        oversized.put_u16(Quality::GOOD.code());
        oversized.put_i64(123);
        oversized.put_u32((MAX_STRING_VALUE_LEN as u32) + 1);
        assert!(matches!(
            decode_string_delta_batch(&oversized),
            Err(BinaryProtoError::StringTooLarge { index: 0, .. })
        ));

        // Invalid UTF-8
        let mut bad_utf8 = BytesMut::new();
        bad_utf8.put_slice(&MAGIC);
        bad_utf8.put_u8(PROTOCOL_VERSION);
        bad_utf8.put_u8(FRAME_TYPE_TAG_STRING_DELTA_BATCH);
        bad_utf8.put_u32(1);
        bad_utf8.put_u32(5);
        bad_utf8.put_u16(Quality::GOOD.code());
        bad_utf8.put_i64(123);
        bad_utf8.put_u32(2);
        bad_utf8.put_slice(&[0xFF, 0xFE]);
        assert_eq!(
            decode_string_delta_batch(&bad_utf8),
            Err(BinaryProtoError::InvalidUtf8 { index: 0 })
        );

        // Trailing garbage after valid entries
        let mut valid = BytesMut::from(
            encode_string_delta_batch(&[StringDeltaEntry {
                tag_id: TagId::new(1),
                value: Arc::from("OK"),
                quality: Quality::GOOD,
                timestamp_ns: 1,
            }])
            .as_ref(),
        );
        valid.put_u8(0xAA);
        assert!(matches!(
            decode_string_delta_batch(&valid),
            Err(BinaryProtoError::LengthMismatch { count: 1, .. })
        ));
    }
}
