//! Data-oriented tag identifiers, fixed-size 24-byte hot slots, and value encodings.

use crate::Quality;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

/// Fixed 64-way sharding for the core tag engine.
pub const NUM_SHARDS: usize = 64;
pub const SHARD_MASK: u32 = (NUM_SHARDS as u32) - 1;
pub const SHARD_SHIFT: u32 = 6;

/// Interned 32-bit identifier for a UNS tag path.
///
/// Sequential allocation distributes tags round-robin across 64 shards (`id & 63`)
/// while maintaining dense contiguous local indices (`id >> 6`) inside each shard.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[repr(transparent)]
pub struct TagId(pub u32);

impl TagId {
    pub const INVALID: Self = Self(u32::MAX);

    #[inline(always)]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    #[inline(always)]
    pub const fn raw(self) -> u32 {
        self.0
    }

    #[inline(always)]
    pub const fn shard_index(self) -> usize {
        (self.0 & SHARD_MASK) as usize
    }

    #[inline(always)]
    pub const fn local_index(self) -> usize {
        (self.0 >> SHARD_SHIFT) as usize
    }
}

impl fmt::Debug for TagId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TagId({})", self.0)
    }
}

impl fmt::Display for TagId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Tag primitive data type stored in 1 byte.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum DataType {
    #[serde(alias = "Null", alias = "NULL")]
    Null = 0,
    #[serde(alias = "Bool", alias = "BOOL", alias = "Boolean", alias = "boolean")]
    Bool = 1,
    #[serde(alias = "I32", alias = "Int32", alias = "int32", alias = "Int16", alias = "int16")]
    I32 = 2,
    #[serde(alias = "I64", alias = "Int64", alias = "int64", alias = "Int", alias = "int")]
    I64 = 3,
    #[serde(alias = "F32", alias = "Float32", alias = "float32")]
    F32 = 4,
    #[serde(alias = "F64", alias = "Float64", alias = "float64", alias = "Float", alias = "float")]
    F64 = 5,
    #[serde(alias = "Str", alias = "STR", alias = "String", alias = "string")]
    Str = 6,
}

impl DataType {
    #[inline(always)]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Bool,
            2 => Self::I32,
            3 => Self::I64,
            4 => Self::F32,
            5 => Self::F64,
            6 => Self::Str,
            _ => Self::Null,
        }
    }

    #[inline(always)]
    pub const fn is_numeric(self) -> bool {
        matches!(self, Self::I32 | Self::I64 | Self::F32 | Self::F64)
    }
}

/// Ergonomic runtime value for APIs, expressions, and config defaults.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TagValue {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    F64(f64),
    F32(f32),
    Str(Arc<str>),
}

impl TagValue {
    #[inline(always)]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Bool(_) => DataType::Bool,
            Self::I32(_) => DataType::I32,
            Self::I64(_) => DataType::I64,
            Self::F32(_) => DataType::F32,
            Self::F64(_) => DataType::F64,
            Self::Str(_) => DataType::Str,
        }
    }

    /// Encode scalar types into 64 raw bits for zero-allocation hot storage.
    #[inline(always)]
    pub fn to_scalar_bits(&self) -> Option<(DataType, u64)> {
        match self {
            Self::Null => Some((DataType::Null, 0)),
            Self::Bool(b) => Some((DataType::Bool, u64::from(*b))),
            Self::I32(v) => Some((DataType::I32, (*v as u32) as u64)),
            Self::I64(v) => Some((DataType::I64, *v as u64)),
            Self::F32(v) => Some((DataType::F32, u64::from(v.to_bits()))),
            Self::F64(v) => Some((DataType::F64, v.to_bits())),
            Self::Str(_) => None,
        }
    }

    /// Decode scalar types from raw 64 bits.
    #[inline(always)]
    pub fn from_scalar_bits(data_type: DataType, bits: u64) -> Self {
        match data_type {
            DataType::Null => Self::Null,
            DataType::Bool => Self::Bool(bits != 0),
            DataType::I32 => Self::I32((bits as u32) as i32),
            DataType::I64 => Self::I64(bits as i64),
            DataType::F32 => Self::F32(f32::from_bits(bits as u32)),
            DataType::F64 => Self::F64(f64::from_bits(bits)),
            DataType::Str => Self::Null,
        }
    }

    /// Convert numeric scalar bits to `f64` for fast deadband comparison.
    #[inline(always)]
    pub fn bits_as_f64(data_type: DataType, bits: u64) -> Option<f64> {
        match data_type {
            DataType::I32 => Some(((bits as u32) as i32) as f64),
            DataType::I64 => Some((bits as i64) as f64),
            DataType::F32 => Some(f32::from_bits(bits as u32) as f64),
            DataType::F64 => Some(f64::from_bits(bits)),
            _ => None,
        }
    }

    #[inline(always)]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::I32(v) => Some(*v as f64),
            Self::I64(v) => Some(*v as f64),
            Self::F32(v) => Some(*v as f64),
            Self::F64(v) => Some(*v),
            _ => None,
        }
    }
}

/// Compact 24-byte hot tag state stored in SoA shard arrays.
///
/// 1,000,000 active tags occupy exactly 24 MB of contiguous hot memory (~2.67 slots/cacheline).
#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct TagSlot {
    pub value_bits: u64,
    pub timestamp_ns: i64,
    pub version: u32,
    pub quality: Quality,
    pub data_type: DataType,
    pub flags: u8,
}

impl TagSlot {
    pub const FLAG_INITIALIZED: u8 = 0b0000_0001;
    pub const FLAG_HISTORY_ENABLED: u8 = 0b0000_0010;
    pub const FLAG_EXPRESSION: u8 = 0b0000_0100;
    pub const FLAG_MEMORY: u8 = 0b0000_1000;
    pub const FLAG_DERIVED: u8 = 0b0001_0000;

    #[inline(always)]
    pub const fn new(data_type: DataType, flags: u8) -> Self {
        Self {
            value_bits: 0,
            timestamp_ns: 0,
            version: 0,
            quality: Quality::UNCERTAIN_INITIAL,
            data_type,
            flags,
        }
    }

    #[inline(always)]
    pub const fn is_initialized(&self) -> bool {
        (self.flags & Self::FLAG_INITIALIZED) != 0
    }

    #[inline(always)]
    pub const fn is_history_enabled(&self) -> bool {
        (self.flags & Self::FLAG_HISTORY_ENABLED) != 0
    }

    #[inline(always)]
    pub const fn is_memory(&self) -> bool {
        (self.flags & Self::FLAG_MEMORY) != 0
    }

    #[inline(always)]
    pub const fn is_derived(&self) -> bool {
        (self.flags & Self::FLAG_DERIVED) != 0
    }
}

/// Zero-allocation scalar update payload passed from drivers into `TagEngine::write_batch`.
#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct TagWrite {
    pub value_bits: u64,
    pub timestamp_ns: i64,
    pub tag_id: TagId,
    pub quality: Quality,
    pub data_type: DataType,
    pub _reserved: u8,
}

impl TagWrite {
    #[inline(always)]
    pub const fn new_raw(
        tag_id: TagId,
        data_type: DataType,
        value_bits: u64,
        timestamp_ns: i64,
        quality: Quality,
    ) -> Self {
        Self {
            value_bits,
            timestamp_ns,
            tag_id,
            quality,
            data_type,
            _reserved: 0,
        }
    }

    #[inline(always)]
    pub const fn bool(tag_id: TagId, v: bool, timestamp_ns: i64, quality: Quality) -> Self {
        Self::new_raw(tag_id, DataType::Bool, v as u64, timestamp_ns, quality)
    }

    #[inline(always)]
    pub const fn i32(tag_id: TagId, v: i32, timestamp_ns: i64, quality: Quality) -> Self {
        Self::new_raw(
            tag_id,
            DataType::I32,
            (v as u32) as u64,
            timestamp_ns,
            quality,
        )
    }

    #[inline(always)]
    pub const fn i64(tag_id: TagId, v: i64, timestamp_ns: i64, quality: Quality) -> Self {
        Self::new_raw(tag_id, DataType::I64, v as u64, timestamp_ns, quality)
    }

    #[inline(always)]
    pub fn f32(tag_id: TagId, v: f32, timestamp_ns: i64, quality: Quality) -> Self {
        Self::new_raw(
            tag_id,
            DataType::F32,
            u64::from(v.to_bits()),
            timestamp_ns,
            quality,
        )
    }

    #[inline(always)]
    pub fn f64(tag_id: TagId, v: f64, timestamp_ns: i64, quality: Quality) -> Self {
        Self::new_raw(tag_id, DataType::F64, v.to_bits(), timestamp_ns, quality)
    }
}

/// Zero-allocation Change-Of-Value event emitted after RBE/deadband filtering.
#[derive(Copy, Clone, Debug)]
#[repr(C)]
pub struct CovEvent {
    pub value_bits: u64,
    pub timestamp_ns: i64,
    pub tag_id: TagId,
    pub quality: Quality,
    pub data_type: DataType,
    pub _reserved: u8,
}

/// Full Value-Timestamp-Quality snapshot returned to external APIs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Vtq {
    pub tag_id: TagId,
    pub value: TagValue,
    pub timestamp_ns: i64,
    pub quality: Quality,
    pub version: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::size_of;

    #[test]
    fn hot_structs_stay_compact() {
        assert_eq!(size_of::<TagId>(), 4);
        assert_eq!(size_of::<Quality>(), 2);
        assert_eq!(size_of::<TagSlot>(), 24);
        assert_eq!(size_of::<TagWrite>(), 24);
        assert_eq!(size_of::<CovEvent>(), 24);
    }

    #[test]
    fn scalar_roundtrip() {
        let cases = [
            TagValue::Bool(true),
            TagValue::I32(-42),
            TagValue::I64(9_000_000_000_123),
            TagValue::F32(3.125),
            TagValue::F64(-12345.6789),
        ];
        for v in cases {
            let (dt, bits) = v.to_scalar_bits().unwrap();
            assert_eq!(TagValue::from_scalar_bits(dt, bits), v);
        }
    }

    #[test]
    fn shard_distribution_is_contiguous() {
        for raw in 0u32..1024 {
            let id = TagId::new(raw);
            assert_eq!(id.shard_index(), (raw as usize) % NUM_SHARDS);
            assert_eq!(id.local_index(), (raw as usize) / NUM_SHARDS);
        }
    }
}
