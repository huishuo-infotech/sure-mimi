//! Pure-Rust asynchronous Modbus TCP southbound industrial driver for SureMimi.
//!
//! Features direct `tokio::net::TcpStream` MBAP + PDU framing (FC01–FC06, FC16),
//! rich register data types (`u16`, `i16`, `u32`, `i32`, `f32`, `f32_cdab`, `bool`),
//! a contiguous register coalescing planner (`coalesce_read_plans`) to minimize network
//! round-trips, and a full [`suremimi_driver_sdk::IndustrialDriver`] implementation.

pub mod address;
pub mod config;
pub mod driver;
pub mod planner;
pub mod protocol;

pub use address::{
    decode_registers, encode_bit, encode_registers, parse_modbus_address, ModbusAddress,
    ModbusDataType, RegisterArea,
};
pub use config::{ModbusRegisterEntry, ModbusTcpConfig, ModbusTransportMode};
pub use driver::ModbusTcpDriver;
pub use planner::{coalesce_read_plans, CoalesceOptions, CoalescedReadPlan, PlannedItem};
pub use protocol::{crc16_modbus, encode_rtu_frame, ModbusFunctionCode, ModbusTcpClient};
