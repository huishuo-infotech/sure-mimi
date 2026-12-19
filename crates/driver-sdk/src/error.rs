//! Error types for industrial southbound drivers.

use thiserror::Error;

/// Unified error type returned by all [`crate::IndustrialDriver`] implementations.
#[derive(Debug, Error)]
pub enum DriverError {
    #[error("invalid driver configuration: {0}")]
    InvalidConfig(String),

    #[error("driver is not connected to endpoint `{0}`")]
    NotConnected(String),

    #[error("connection failed to `{endpoint}`: {reason}")]
    ConnectionFailed { endpoint: String, reason: String },

    #[error("operation timed out after {timeout_ms} ms: {operation}")]
    Timeout { operation: String, timeout_ms: u64 },

    #[error("node not found: {0}")]
    NodeNotFound(String),

    #[error("invalid node identifier `{node_id}`: {reason}")]
    InvalidNodeId { node_id: String, reason: String },

    #[error("node `{0}` is not writable")]
    NotWritable(String),

    #[error("type conversion error for node `{node_id}`: {reason}")]
    TypeConversion { node_id: String, reason: String },

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("subscription error: {0}")]
    Subscription(String),

    #[error("operation not supported by driver: {0}")]
    Unsupported(String),
}

pub type Result<T> = std::result::Result<T, DriverError>;
