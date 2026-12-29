//! SureMimi Edge Historian pipeline.
//!
//! Combines per-tag Swinging Door Trending ([`SdtCompressor`] / [`SdtBank`]), a segmented
//! CRC32-protected local Disk WAL ([`DiskWal`]), server-side downsampling ([`downsample`]),
//! and pluggable time-series database sinks ([`TdengineSink`], [`QuestDbSink`],
//! [`InfluxDbSink`], [`ClickHouseSink`], [`MemorySink`]) via [`HistorianPipeline`].

pub mod downsample;
pub mod error;
pub mod pipeline;
pub mod point;
pub mod policy;
pub mod router;
pub mod sdt;
pub mod sink;
pub mod wal;

pub use downsample::{downsample_points, DownsampleMode, HistoryQueryRequest};
pub use error::{HistorianError, Result};
pub use pipeline::{HistorianMetrics, HistorianPipeline, HistorianPipelineConfig};
pub use point::HistoryPoint;
pub use policy::{
    resolve_tag_history_policy, HistoryCleanupReport, HistoryCleanupRequest, HistoryEvaluatorBank,
    ResolvedDirtyDataPolicy, ResolvedTagHistoryPolicy, SanitizerCounters,
};
pub use router::{glob_matches, resolve_super_table_specs, HistoryRouter, ResolvedRoute, TagHistoryMeta};
pub use sdt::{SdtBank, SdtCompressor, SdtConfig};
pub use sink::{
    encode_ilp_lines, encode_ilp_lines_with_router, CachedHistorySink, ClickHouseConfig,
    ClickHouseSink, HistorySink, InfluxDbConfig, InfluxDbSink, MemorySink, QuestDbConfig,
    QuestDbSink, QuestDbTransport, SinkHealth, TdengineConfig, TdengineSink,
    DEFAULT_MAX_POINTS_PER_TAG,
};
pub use wal::{DiskWal, WalConfig, WalRecord, WalStats, DEFAULT_WAL_MAX_TOTAL_BYTES};
