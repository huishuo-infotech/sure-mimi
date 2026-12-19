//! Universal OPC UA (`opc.tcp://`) primary driver for SureMimi built on `async-opcua`.
//!
//! # Real-Server Smoke Test
//! To exercise [`OpcUaDriver`] against a live OPC UA server (such as Siemens S7-1500,
//! Prosys OPC UA Simulation Server, or `open62541` on `opc.tcp://127.0.0.1:4840`):
//! ```bash
//! OPCUA_TEST_ENDPOINT=opc.tcp://127.0.0.1:4840 \
//!   cargo test -p suremimi-driver-opcua --test live_smoke -- --ignored --nocapture
//! ```

pub mod config;
pub mod convert;
pub mod driver;

pub use config::{parse_security_mode, parse_security_policy, OpcUaConfig};
pub use convert::{
    data_type_node_id_to_name, data_value_to_snapshot, format_access_level, json_to_variant,
    map_node_class, parse_node_id, reference_type_node_id_to_name, status_code_to_quality,
    variant_to_json, variant_to_tag_value, variant_type_name,
};
pub use driver::OpcUaDriver;
