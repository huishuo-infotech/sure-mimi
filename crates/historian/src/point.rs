//! Historical telemetry data point types aligned with `suremimi-core-types`.

use serde::{Deserialize, Serialize};
use suremimi_core_types::{CovEvent, Quality, TagId, TagValue, Vtq};

/// Single timestamped industrial telemetry point flowing through SDT, WAL, and time-series sinks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub tag_id: TagId,
    pub tag_path: String,
    pub value: TagValue,
    pub timestamp_ns: i64,
    pub quality: Quality,
}

impl HistoryPoint {
    /// Construct a new historical point.
    pub fn new(
        tag_id: TagId,
        tag_path: impl Into<String>,
        value: TagValue,
        timestamp_ns: i64,
        quality: Quality,
    ) -> Self {
        Self {
            tag_id,
            tag_path: tag_path.into(),
            value,
            timestamp_ns,
            quality,
        }
    }

    /// Build a [`HistoryPoint`] from a core [`Vtq`] snapshot.
    pub fn from_vtq(vtq: &Vtq, tag_path: impl Into<String>) -> Self {
        Self {
            tag_id: vtq.tag_id,
            tag_path: tag_path.into(),
            value: vtq.value.clone(),
            timestamp_ns: vtq.timestamp_ns,
            quality: vtq.quality,
        }
    }

    /// Build a [`HistoryPoint`] from a zero-allocation [`CovEvent`].
    pub fn from_cov(cov: &CovEvent, tag_path: impl Into<String>) -> Self {
        Self {
            tag_id: cov.tag_id,
            tag_path: tag_path.into(),
            value: TagValue::from_scalar_bits(cov.data_type, cov.value_bits),
            timestamp_ns: cov.timestamp_ns,
            quality: cov.quality,
        }
    }
}
