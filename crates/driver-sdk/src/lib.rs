//! SureMimi industrial driver SDK.
//!
//! Defines the universal [`IndustrialDriver`] trait and OPC UA-grade address space, node
//! inspection, and RBE data-value models shared across OPC UA, S7CommPlus, Modbus TCP, and
//! simulated drivers.

pub mod driver;
pub mod error;
pub mod model;
pub mod sim;

pub use driver::IndustrialDriver;
pub use error::{DriverError, Result};
pub use model::{
    opcua_status_code_to_quality, quality_to_opcua_status_code, AddressNode, DataValueSnapshot,
    DriverAuth, DriverEndpointConfig, DriverHealth, NodeClass, NodeInspectorSnapshot,
    NodeReference, ProtocolKind,
};
pub use sim::{SimulatedOpcUaDriver, OBJECTS_FOLDER_ID};
