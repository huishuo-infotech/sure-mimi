//! Core zero-allocation industrial types and declarative configuration schemas for SureMimi.

pub mod config;
pub mod quality;
pub mod tag;

pub use config::{
    DeadbandMode, DeviceConfig, ProjectConfig, ScanClassConfig, TagDefinition, UdtDefinition,
    UdtInstanceConfig, UdtMember,
};
pub use quality::Quality;
pub use tag::{
    CovEvent, DataType, TagId, TagSlot, TagValue, TagWrite, Vtq, NUM_SHARDS, SHARD_MASK,
    SHARD_SHIFT,
};
