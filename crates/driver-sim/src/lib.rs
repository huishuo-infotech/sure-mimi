//! Automotive-scale (1,000,000+ tag) simulator and M0 benchmark harness for SureMimi.

pub mod bench;
pub mod topology;

pub use bench::{run_benchmark, BenchConfig, BenchReport, GateVerdict};
pub use topology::{populate_automotive_plant, TopologyStats};
