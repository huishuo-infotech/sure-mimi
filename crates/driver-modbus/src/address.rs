//! Modbus address notation parser and register endianness encoder/decoder.

use serde::{Deserialize, Serialize};
use std::fmt;
use suremimi_driver_sdk::{DriverError, Result};

/// Standard Modbus 4-table register area.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegisterArea {
    HoldingRegister,
    InputRegister,
    Coil,
    DiscreteInput,
}

impl RegisterArea {
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::HoldingRegister => "hr",
            Self::InputRegister => "ir",
            Self::Coil => "co",
            Self::DiscreteInput => "di",
        }
    }

    pub const fn folder_name(self) -> &'static str {
        match self {
            Self::HoldingRegister => "HoldingRegisters",
            Self::InputRegister => "InputRegisters",
            Self::Coil => "Coils",
            Self::DiscreteInput => "DiscreteInputs",
        }
    }

    pub const fn is_writable(self) -> bool {
        matches!(self, Self::HoldingRegister | Self::Coil)
    }

    pub const fn is_bit_area(self) -> bool {
        matches!(self, Self::Coil | Self::DiscreteInput)
    }

    pub fn from_folder_name(name: &str) -> Option<Self> {
        match name {
            "HoldingRegisters" => Some(Self::HoldingRegister),
            "InputRegisters" => Some(Self::InputRegister),
            "Coils" => Some(Self::Coil),
            "DiscreteInputs" => Some(Self::DiscreteInput),
            _ => None,
        }
    }
}

impl fmt::Display for RegisterArea {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.folder_name())
    }
}

/// Supported Modbus point value encodings.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModbusDataType {
    U16,
    I16,
    U32,
    I32,
    /// IEEE-754 32-bit float, big-endian word order (AB CD).
    F32,
    /// IEEE-754 32-bit float, word-swapped (CD AB).
    F32Cdab,
    Bool,
}

impl ModbusDataType {
    /// Number of 16-bit registers (or 1 bit for `Bool`) occupied by this type.
    pub const fn quantity(self) -> u16 {
        match self {
            Self::U16 | Self::I16 | Self::Bool => 1,
            Self::U32 | Self::I32 | Self::F32 | Self::F32Cdab => 2,
        }
    }

    /// Canonical type label placed into [`suremimi_driver_sdk::DataValueSnapshot::data_type`].
    pub const fn canonical_name(self) -> &'static str {
        match self {
            Self::U16 => "UInt16",
            Self::I16 => "Int16",
            Self::U32 => "UInt32",
            Self::I32 => "Int32",
            Self::F32 => "Float",
            Self::F32Cdab => "Float",
            Self::Bool => "Boolean",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "u16" | "uint16" | "word" => Some(Self::U16),
            "i16" | "int16" | "int" => Some(Self::I16),
            "u32" | "uint32" | "dword" => Some(Self::U32),
            "i32" | "int32" | "dint" => Some(Self::I32),
            "f32" | "float" | "float32" | "f32_abcd" | "real" => Some(Self::F32),
            "f32_cdab" | "float_cdab" | "f32_swap" => Some(Self::F32Cdab),
            "bool" | "boolean" => Some(Self::Bool),
            _ => None,
        }
    }
}

/// Parsed Modbus point address.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct ModbusAddress {
    pub unit_id: u8,
    pub area: RegisterArea,
    pub address: u16,
    pub data_type: ModbusDataType,
}

impl ModbusAddress {
    /// End address (exclusive) in register/bit units.
    pub fn end_address(&self) -> u32 {
        u32::from(self.address) + u32::from(self.data_type.quantity())
    }
}

/// Parse a Modbus node identifier into a [`ModbusAddress`].
///
/// Supported syntax:
/// - `hr:<addr>[:<type>]` (Holding Register, default type `u16`)
/// - `ir:<addr>[:<type>]` (Input Register, default type `u16`)
/// - `co:<addr>[:bool]` (Coil, type `bool`)
/// - `di:<addr>[:bool]` (Discrete Input, type `bool`)
/// - Optional unit-ID prefix: `u<unit_id>:hr:<addr>[:<type>]` (e.g. `u2:hr:100:f32_cdab`)
pub fn parse_modbus_address(node_id: &str, default_unit_id: u8) -> Result<ModbusAddress> {
    let trimmed = node_id.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "Modbus node_id must not be empty".to_string(),
        });
    }

    let parts: Vec<&str> = trimmed.split(':').collect();
    let (unit_id, rest) = if let Some(first) = parts.first() {
        if let Some(u_str) = first
            .strip_prefix('u')
            .or_else(|| first.strip_prefix('U'))
            .filter(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
        {
            let uid = u_str.parse::<u8>().map_err(|_| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("invalid Modbus unit_id `{u_str}`"),
            })?;
            (uid, &parts[1..])
        } else {
            (default_unit_id, &parts[..])
        }
    } else {
        (default_unit_id, &parts[..])
    };

    if rest.len() < 2 || rest.len() > 3 {
        return Err(DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "expected `[u<id>:]<hr|ir|co|di>:<addr>[:<type>]`".to_string(),
        });
    }

    let area = match rest[0].to_ascii_lowercase().as_str() {
        "hr" => RegisterArea::HoldingRegister,
        "ir" => RegisterArea::InputRegister,
        "co" => RegisterArea::Coil,
        "di" => RegisterArea::DiscreteInput,
        other => {
            return Err(DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("unknown Modbus register area `{other}` (expected hr, ir, co, di)"),
            });
        }
    };

    let address = parse_u16_flex(rest[1]).ok_or_else(|| DriverError::InvalidNodeId {
        node_id: node_id.to_string(),
        reason: format!("invalid register address `{}`", rest[1]),
    })?;

    let data_type = match (area, rest.get(2).copied()) {
        (RegisterArea::Coil | RegisterArea::DiscreteInput, None) => ModbusDataType::Bool,
        (RegisterArea::Coil | RegisterArea::DiscreteInput, Some(ty)) => {
            let parsed = ModbusDataType::parse(ty).ok_or_else(|| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("unsupported Modbus type `{ty}`"),
            })?;
            if parsed != ModbusDataType::Bool {
                return Err(DriverError::InvalidNodeId {
                    node_id: node_id.to_string(),
                    reason: format!("bit area `{}` only supports `bool`, got `{ty}`", area.prefix()),
                });
            }
            parsed
        }
        (RegisterArea::HoldingRegister | RegisterArea::InputRegister, None) => ModbusDataType::U16,
        (RegisterArea::HoldingRegister | RegisterArea::InputRegister, Some(ty)) => {
            ModbusDataType::parse(ty).ok_or_else(|| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("unsupported Modbus register type `{ty}`"),
            })?
        }
    };

    // Guard against u16 address wraparound for 2-register types.
    if u32::from(address) + u32::from(data_type.quantity()) > 65_536 {
        return Err(DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "register address + width exceeds 16-bit Modbus address space".to_string(),
        });
    }

    Ok(ModbusAddress {
        unit_id,
        area,
        address,
        data_type,
    })
}

fn parse_u16_flex(s: &str) -> Option<u16> {
    let t = s.trim();
    if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        u16::from_str_radix(hex, 16).ok()
    } else {
        t.parse::<u16>().ok()
    }
}

/// Decode 1 or 2 big-endian 16-bit Modbus registers into a [`serde_json::Value`].
pub fn decode_registers(regs: &[u16], dt: ModbusDataType) -> Result<serde_json::Value> {
    let needed = dt.quantity() as usize;
    if regs.len() < needed {
        return Err(DriverError::Protocol(format!(
            "expected at least {needed} register(s) for {dt:?}, got {}",
            regs.len()
        )));
    }
    match dt {
        ModbusDataType::U16 => Ok(serde_json::json!(regs[0])),
        ModbusDataType::I16 => Ok(serde_json::json!(regs[0] as i16)),
        ModbusDataType::Bool => Ok(serde_json::json!(regs[0] != 0)),
        ModbusDataType::U32 => {
            let v = (u32::from(regs[0]) << 16) | u32::from(regs[1]);
            Ok(serde_json::json!(v))
        }
        ModbusDataType::I32 => {
            let v = ((u32::from(regs[0]) << 16) | u32::from(regs[1])) as i32;
            Ok(serde_json::json!(v))
        }
        ModbusDataType::F32 => {
            // Big-endian ABCD: regs[0] = AB (high word), regs[1] = CD (low word)
            let bits = (u32::from(regs[0]) << 16) | u32::from(regs[1]);
            let f = f32::from_bits(bits);
            Ok(serde_json::json!(f))
        }
        ModbusDataType::F32Cdab => {
            // Word-swapped CDAB: regs[0] = CD (low word), regs[1] = AB (high word)
            let bits = (u32::from(regs[1]) << 16) | u32::from(regs[0]);
            let f = f32::from_bits(bits);
            Ok(serde_json::json!(f))
        }
    }
}

/// Encode a [`serde_json::Value`] into 1 or 2 16-bit Modbus registers for writing.
pub fn encode_registers(
    node_id: &str,
    value: &serde_json::Value,
    dt: ModbusDataType,
) -> Result<Vec<u16>> {
    let err = |reason: &str| DriverError::TypeConversion {
        node_id: node_id.to_string(),
        reason: reason.to_string(),
    };

    let as_exact_i64 = || -> Option<i64> {
        value
            .as_i64()
            .or_else(|| value.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| {
                value.as_f64().and_then(|f| {
                    if f.is_finite()
                        && f.fract() == 0.0
                        && f >= (i64::MIN as f64)
                        && f < (i64::MAX as f64)
                    {
                        Some(f as i64)
                    } else {
                        None
                    }
                })
            })
    };
    let as_exact_u64 = || -> Option<u64> {
        value
            .as_u64()
            .or_else(|| value.as_i64().and_then(|i| u64::try_from(i).ok()))
            .or_else(|| {
                value.as_f64().and_then(|f| {
                    if f.is_finite() && f.fract() == 0.0 && f >= 0.0 && f < (u64::MAX as f64) {
                        Some(f as u64)
                    } else {
                        None
                    }
                })
            })
    };

    match dt {
        ModbusDataType::U16 => {
            let n = as_exact_u64()
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| err("expected u16 (0..=65535)"))?;
            Ok(vec![n])
        }
        ModbusDataType::I16 => {
            let n = as_exact_i64()
                .and_then(|v| i16::try_from(v).ok())
                .ok_or_else(|| err("expected i16 (-32768..=32767)"))?;
            Ok(vec![n as u16])
        }
        ModbusDataType::Bool => {
            let b = encode_bit(node_id, value)?;
            Ok(vec![u16::from(b)])
        }
        ModbusDataType::U32 => {
            let n = as_exact_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| err("expected u32"))?;
            Ok(vec![(n >> 16) as u16, (n & 0xFFFF) as u16])
        }
        ModbusDataType::I32 => {
            let n = as_exact_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| err("expected i32"))?;
            let bits = n as u32;
            Ok(vec![(bits >> 16) as u16, (bits & 0xFFFF) as u16])
        }
        ModbusDataType::F32 => {
            let f = value
                .as_f64()
                .ok_or_else(|| err("expected finite float for f32"))? as f32;
            let bits = f.to_bits();
            Ok(vec![(bits >> 16) as u16, (bits & 0xFFFF) as u16])
        }
        ModbusDataType::F32Cdab => {
            let f = value
                .as_f64()
                .ok_or_else(|| err("expected finite float for f32_cdab"))? as f32;
            let bits = f.to_bits();
            // Word-swapped CD AB
            Ok(vec![(bits & 0xFFFF) as u16, (bits >> 16) as u16])
        }
    }
}

/// Convert a JSON value to a Modbus coil boolean.
pub fn encode_bit(node_id: &str, value: &serde_json::Value) -> Result<bool> {
    if let Some(b) = value.as_bool() {
        return Ok(b);
    }
    if let Some(i) = value.as_i64() {
        return Ok(i != 0);
    }
    Err(DriverError::TypeConversion {
        node_id: node_id.to_string(),
        reason: "expected boolean (or integer 0/1) for coil write".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_modbus_address_forms() {
        let a = parse_modbus_address("hr:100", 1).unwrap();
        assert_eq!(a.unit_id, 1);
        assert_eq!(a.area, RegisterArea::HoldingRegister);
        assert_eq!(a.address, 100);
        assert_eq!(a.data_type, ModbusDataType::U16);

        let b = parse_modbus_address("u5:hr:200:f32_cdab", 1).unwrap();
        assert_eq!(b.unit_id, 5);
        assert_eq!(b.area, RegisterArea::HoldingRegister);
        assert_eq!(b.address, 200);
        assert_eq!(b.data_type, ModbusDataType::F32Cdab);

        let c = parse_modbus_address("ir:40:i32", 1).unwrap();
        assert_eq!(c.area, RegisterArea::InputRegister);
        assert_eq!(c.data_type, ModbusDataType::I32);

        let d = parse_modbus_address("co:12", 1).unwrap();
        assert_eq!(d.area, RegisterArea::Coil);
        assert_eq!(d.data_type, ModbusDataType::Bool);

        let e = parse_modbus_address("di:0x0010", 3).unwrap();
        assert_eq!(e.unit_id, 3);
        assert_eq!(e.area, RegisterArea::DiscreteInput);
        assert_eq!(e.address, 16);

        assert!(parse_modbus_address("co:10:f32", 1).is_err());
        assert!(parse_modbus_address("xx:10", 1).is_err());
    }

    #[test]
    fn decodes_and_encodes_endianness_and_word_swapped_floats() {
        // i16 negative
        let regs = encode_registers("hr:0:i16", &serde_json::json!(-250), ModbusDataType::I16).unwrap();
        assert_eq!(regs, vec![(-250i16) as u16]);
        assert_eq!(
            decode_registers(&regs, ModbusDataType::I16).unwrap(),
            serde_json::json!(-250)
        );

        // u32 big-endian ABCD
        let u32_regs = encode_registers("hr:1:u32", &serde_json::json!(0x1234_5678u32), ModbusDataType::U32).unwrap();
        assert_eq!(u32_regs, vec![0x1234, 0x5678]);
        assert_eq!(
            decode_registers(&u32_regs, ModbusDataType::U32).unwrap(),
            serde_json::json!(0x1234_5678u32)
        );

        // f32 ABCD: 12.5f32 = 0x4148_0000
        let f32_abcd = encode_registers("hr:10:f32", &serde_json::json!(12.5), ModbusDataType::F32).unwrap();
        assert_eq!(f32_abcd, vec![0x4148, 0x0000]);
        let decoded_abcd = decode_registers(&f32_abcd, ModbusDataType::F32)
            .unwrap()
            .as_f64()
            .unwrap();
        assert!((decoded_abcd - 12.5).abs() < 1e-6);

        // f32 CDAB (word-swapped): 12.5f32 = [0x0000, 0x4148]
        let f32_cdab =
            encode_registers("hr:12:f32_cdab", &serde_json::json!(12.5), ModbusDataType::F32Cdab)
                .unwrap();
        assert_eq!(f32_cdab, vec![0x0000, 0x4148]);
        let decoded_cdab = decode_registers(&f32_cdab, ModbusDataType::F32Cdab)
            .unwrap()
            .as_f64()
            .unwrap();
        assert!((decoded_cdab - 12.5).abs() < 1e-6);
    }
}
