//! Siemens S7CommPlus (`S7-1200` / `S7-1500` / `S7-PLCSIM`) southbound industrial driver for SureMimi.
//!
//! Bridges the pure-Rust `s7commplus-rs` protocol stack (TLS 1.3/1.2, Non-TLS V3 CSI SessionKey,
//! Plain V1, Legacy/New/V1 password legitimation, online global symbolic browsing) into
//! [`suremimi_driver_sdk::IndustrialDriver`].

pub mod config;
pub mod convert;
pub mod driver;

pub use config::{
    default_scan_classes, S7PlusConfig, S7SubscriptionMode, S7TlsMode, S7TransportMode,
};
pub use convert::{
    chunk_by_limit, json_to_pvalue, json_to_s7_tag_value, parse_area_node_id,
    parse_datablock_node_id, parse_s7_node_id, partition_by_scan_class, pvalue_to_json,
    pvalue_to_tag_value, s7_tag_value_to_json, soft_datatype_name, tag_value_to_pvalue,
    S7NodeAddress, S7TargetRef, ScanClassBucket,
};
pub use driver::S7PlusDriver;
