//! Core zero-allocation industrial types and declarative configuration schemas for SureMimi.

pub mod config;
pub mod quality;
pub mod runtime;
pub mod tag;

pub use config::{
    DeadbandMode, DeviceConfig, OntologyActionConfig, OntologyObjectTypeConfig,
    OntologyPropertyConfig, ProjectConfig, ScanClassConfig, TagDefinition, UdtDefinition,
    UdtInstanceConfig, UdtMember,
};
pub use quality::Quality;
pub use runtime::{
    ClickHouseRuntimeConfig, DeviceOverride, DirtyDataAction, DirtyDataPolicyConfig,
    DirtyQualityPolicy, HistorianRuntimeConfig, HistoryCleanupPolicyConfig, HistoryDeadbandMode,
    HistoryGroupConfig, HistoryPolicyOverride, HistoryRouteRule, HistoryStorageMode,
    InfluxDbRuntimeConfig, MqttRuntimeConfig, NarrowValueSchema, NodeRuntimeConfig,
    ProfileOverlayConfig, QuestDbRuntimeConfig, RuntimeConfig, ServerRuntimeConfig,
    SuperTableMode, TagOverride, TdengineRuntimeConfig, TdengineSuperTableSpec,
    UdtInstanceOverride, UpstreamRuntimeConfig, WideColumnSpec,
};
pub use tag::{
    CovEvent, DataType, TagId, TagSlot, TagValue, TagWrite, Vtq, NUM_SHARDS, SHARD_MASK,
    SHARD_SHIFT,
};
