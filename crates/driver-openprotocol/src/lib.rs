//! Pure-Rust asynchronous Atlas Copco Open Protocol (TCP/IP 4545) tightening controller driver
//! for SureMimi, powered by [`openprotocol_rs`].
//!
//! Exposes a hierarchical OPC UA-grade address space (`Status/*`, `Result/*`, `Curve/*`,
//! `Alarm/*`, and writable `Control/*`) with real-time push RBE subscriptions, automatic
//! `MID 0062`/`0072` acknowledgements, `MID 0900` binary trace curve JSON streaming, and
//! physical command writeback (`MID 0018`, `0019`, `0038`, `0042`, `0043`, `0050`, `0082`, `0127`, `0150`).

pub mod config;
pub mod driver;
pub mod nodes;

pub use config::OpenProtocolDriverConfig;
pub use driver::OpenProtocolDriver;
pub use nodes::{all_node_specs, NodeSpec};
