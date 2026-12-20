//! Error types for the SureMimi edge historian pipeline.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum HistorianError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("corrupt WAL frame at offset {offset} in segment {segment_id}: {reason}")]
    CorruptWalFrame {
        segment_id: u64,
        offset: u64,
        reason: String,
    },

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("sink `{sink}` write failed: {reason}")]
    SinkWrite { sink: String, reason: String },

    #[error("sink `{sink}` query failed: {reason}")]
    SinkQuery { sink: String, reason: String },

    #[error("invalid historian configuration: {0}")]
    InvalidConfig(String),

    #[error("drain timed out after {timeout_ms} ms with {pending_frames} WAL frames still pending")]
    DrainTimeout {
        timeout_ms: u64,
        pending_frames: u64,
    },
}

pub type Result<T> = std::result::Result<T, HistorianError>;
