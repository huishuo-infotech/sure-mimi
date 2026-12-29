//! Pure-Rust asynchronous Siemens S7 Classic (RFC1006 / ISO-on-TCP / Put-Get) driver for SureMimi.
//!
//! Designed for legacy and mixed Siemens fleets where S7CommPlus is unavailable:
//! - **S7-300 / S7-400 / ET200S (IM151-8 PN/DP)**
//! - **S7-1200 / S7-1500** with non-optimized Data Blocks and Put/Get enabled
//!
//! Implements TPKT (RFC1006) + COTP (ISO 8073) + S7Comm PDU negotiation, ReadVar (`0x04`),
//! WriteVar (`0x05`), contiguous DB byte coalescing, and full [`suremimi_driver_sdk::IndustrialDriver`]
//! RBE subscription support with zero C/C++ dependencies.

pub mod address;
pub mod config;
pub mod driver;
pub mod protocol;

pub use address::{
    decode_s7_value, encode_s7_value, parse_s7_classic_address, S7Area, S7ClassicAddress,
    S7ClassicDataType,
};
pub use config::{S7ClassicConfig, S7ConnectionType};
pub use driver::S7ClassicDriver;
pub use protocol::S7ClassicClient;
