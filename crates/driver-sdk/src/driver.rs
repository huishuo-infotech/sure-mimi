//! Core async trait implemented by every southbound industrial protocol driver.

use crate::error::Result;
use crate::model::{
    AddressNode, DataValueSnapshot, DriverHealth, NodeInspectorSnapshot, ProtocolKind,
};
use async_trait::async_trait;
use tokio::sync::mpsc;

/// Universal industrial driver interface modeled around OPC UA hierarchical address spaces,
/// rich attribute/reference inspection, batch reads/writes, and RBE subscriptions.
#[async_trait]
pub trait IndustrialDriver: Send + Sync {
    /// Protocol family implemented by this driver.
    fn protocol(&self) -> ProtocolKind;

    /// Establish a session / transport connection to the configured endpoint.
    async fn connect(&mut self) -> Result<()>;

    /// Gracefully close active subscriptions and terminate the underlying connection.
    async fn disconnect(&mut self) -> Result<()>;

    /// Snapshot of current driver connection state, RTT latency, and subscription counts.
    fn health(&self) -> DriverHealth;

    /// Browse immediate children of `parent_node_id` (or the protocol root such as OPC UA
    /// `ObjectsFolder` `i=85` when `None`).
    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>>;

    /// Read full attributes, references, type definition, and current value of a node.
    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot>;

    /// Batch read current values for the specified node IDs.
    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>>;

    /// Write a JSON-encoded value to a writable node, converting to the node's native data type.
    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()>;

    /// Create an RBE (Report-By-Exception) subscription for the given nodes at the requested
    /// publishing interval in milliseconds.
    async fn subscribe(
        &self,
        node_ids: &[String],
        publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>>;
}
