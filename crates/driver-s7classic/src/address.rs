//! Siemens S7 Classic address parser and big-endian value encoder/decoder.
//!
//! Supported address formats (case-insensitive):
//! - **Data Blocks (`0x84`)**:
//!   - `DB1100.DBX0.0` (Boolean bit at byte 0, bit 0)
//!   - `DB1100.DBB2580` (Unsigned Byte / `u8`)
//!   - `DB1100.DBW2684` (Signed `Int16` big-endian; optional `:u16` / `:i16`)
//!   - `DB1100.DBD2670` (Signed `Int32` big-endian; optional `:f32` / `:u32` / `:i32`)
//!   - `DB1100.REAL2670` or `DB1100.F32.2670` (IEEE-754 `Float32` big-endian)
//!   - `DB1100.CHAR2638.20` (Fixed-length ASCII string, 20 bytes, NUL/space trimmed)
//!   - `DB1100.STRING2638.20` (Siemens S7 `STRING[20]` with 2-byte max/cur length header)
//!   - `DB1100.BYTES2638.45` or `db:1100:bytes:2638:45` (Raw byte slice encoded as uppercase hex string)
//! - **Merker / Inputs / Outputs (`0x83` / `0x81` / `0x82`)**:
//!   - `MX0.0`, `MB10`, `MW12`, `MD16`, `MD20:f32`
//!   - `IX2.0` / `E2.0`, `IB2` / `EB2`, `IW2`, `ID4`
//!   - `QX2.0` / `A2.0`, `QB2` / `AB2`, `QW2`, `QD4`

use serde::{Deserialize, Serialize};
use suremimi_driver_sdk::{DriverError, Result};

/// S7 Classic memory area codes (ISO S7Comm specification).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum S7Area {
    /// Process inputs (`I` / `E`) — `0x81`
    Inputs = 0x81,
    /// Process outputs (`Q` / `A`) — `0x82`
    Outputs = 0x82,
    /// Flags / Merkers (`M`) — `0x83`
    Markers = 0x83,
    /// Data Block (`DB`) — `0x84`
    DataBlock = 0x84,
}

impl S7Area {
    pub fn code(self) -> u8 {
        self as u8
    }
}

/// Wire data type decoded/encoded for an S7 Classic address.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum S7ClassicDataType {
    Bool,
    UInt8,
    Int16,
    UInt16,
    Int32,
    UInt32,
    Float32,
    /// Fixed-length ASCII character array (`ARRAY[0..N-1] OF CHAR`).
    AsciiChars(u16),
    /// Standard Siemens `STRING[N]` (byte 0 = max_len, byte 1 = cur_len, bytes 2..2+cur_len = chars).
    S7String(u16),
    /// Raw byte array represented as uppercase hex string (e.g. `"010A00FF"`).
    RawBytes(u16),
}

impl S7ClassicDataType {
    /// Number of bytes occupied in PLC memory.
    pub fn byte_len(self) -> u16 {
        match self {
            Self::Bool | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 => 4,
            Self::AsciiChars(n) | Self::RawBytes(n) => n,
            Self::S7String(n) => n.saturating_add(2),
        }
    }

    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::Bool => "Boolean",
            Self::UInt8 => "Byte",
            Self::Int16 => "Int16",
            Self::UInt16 => "UInt16",
            Self::Int32 => "Int32",
            Self::UInt32 => "UInt32",
            Self::Float32 => "Float",
            Self::AsciiChars(_) | Self::S7String(_) | Self::RawBytes(_) => "String",
        }
    }
}

/// Parsed S7 Classic tag address.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct S7ClassicAddress {
    pub area: S7Area,
    pub db_number: u16,
    pub byte_offset: u32,
    pub bit_offset: u8,
    pub data_type: S7ClassicDataType,
}

impl S7ClassicAddress {
    /// Total byte span in PLC memory starting from `byte_offset`.
    pub fn byte_len(&self) -> u16 {
        self.data_type.byte_len()
    }
}

/// Parse an S7 Classic address string into [`S7ClassicAddress`].
pub fn parse_s7_classic_address(raw: &str) -> Result<S7ClassicAddress> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidNodeId {
            node_id: raw.to_string(),
            reason: "S7 classic address cannot be empty".into(),
        });
    }

    // 1. Support SureMimi-compatible `db:<num>:bytes:<offset>:<len>` syntax
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("db:") {
        let parts: Vec<&str> = lower.split(':').collect();
        if parts.len() == 5 && parts[2] == "bytes" {
            let db_number = parts[1].parse::<u16>().map_err(|_| bad_addr(raw))?;
            let byte_offset = parts[3].parse::<u32>().map_err(|_| bad_addr(raw))?;
            let len = parts[4].parse::<u16>().map_err(|_| bad_addr(raw))?;
            if len == 0 || len > 512 {
                return Err(DriverError::InvalidNodeId {
                    node_id: raw.to_string(),
                    reason: format!("S7 classic byte slice length `{len}` out of range (1..=512)"),
                });
            }
            return Ok(S7ClassicAddress {
                area: S7Area::DataBlock,
                db_number,
                byte_offset,
                bit_offset: 0,
                data_type: S7ClassicDataType::RawBytes(len),
            });
        }
        return Err(bad_addr(raw));
    }

    // Optional explicit type suffix `:f32`, `:u16`, `:i16`, `:u32`, `:i32`, `:u8`, `:bool`
    let (addr_part, type_hint) = match trimmed.split_once(':') {
        Some((a, t)) => (a.trim(), Some(t.trim().to_ascii_lowercase())),
        None => (trimmed, None),
    };
    let upper = addr_part.to_ascii_uppercase();

    // 2. Data block syntax: DB<n>.<spec>
    if let Some(rest) = upper.strip_prefix("DB") {
        let (db_str, member) = rest.split_once('.').ok_or_else(|| bad_addr(raw))?;
        let db_number = db_str.parse::<u16>().map_err(|_| bad_addr(raw))?;
        return parse_db_member(raw, db_number, member, type_hint.as_deref());
    }

    // 3. Merker / Inputs / Outputs syntax: MX0.0, MB10, MW12, MD16, E2.0, A2.0, IX2.0, QX2.0
    parse_io_or_marker(raw, &upper, type_hint.as_deref())
}

fn parse_db_member(
    raw: &str,
    db_number: u16,
    member: &str,
    type_hint: Option<&str>,
) -> Result<S7ClassicAddress> {
    if let Some(rest) = member.strip_prefix("DBX").or_else(|| member.strip_prefix('X')) {
        let (byte_s, bit_s) = rest.split_once('.').ok_or_else(|| bad_addr(raw))?;
        let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let bit_offset = bit_s.parse::<u8>().map_err(|_| bad_addr(raw))?;
        if bit_offset > 7 {
            return Err(DriverError::InvalidNodeId {
                node_id: raw.to_string(),
                reason: format!("S7 bit offset `{bit_offset}` out of range (0..=7)"),
            });
        }
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset,
            data_type: S7ClassicDataType::Bool,
        });
    }

    if let Some(rest) = member.strip_prefix("DBB").or_else(|| member.strip_prefix('B')) {
        if !member.starts_with("BYTES") {
            let byte_offset = rest.parse::<u32>().map_err(|_| bad_addr(raw))?;
            return Ok(S7ClassicAddress {
                area: S7Area::DataBlock,
                db_number,
                byte_offset,
                bit_offset: 0,
                data_type: S7ClassicDataType::UInt8,
            });
        }
    }

    if let Some(rest) = member.strip_prefix("DBW").or_else(|| member.strip_prefix('W')) {
        let byte_offset = rest.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let data_type = match type_hint {
            Some("u16" | "uint16" | "word") => S7ClassicDataType::UInt16,
            Some("i16" | "int16" | "int") | None => S7ClassicDataType::Int16,
            Some(other) => {
                return Err(DriverError::InvalidNodeId {
                    node_id: raw.to_string(),
                    reason: format!("unsupported type hint `{other}` for DBW"),
                })
            }
        };
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type,
        });
    }

    if let Some(rest) = member.strip_prefix("DBD").or_else(|| member.strip_prefix('D')) {
        let byte_offset = rest.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let data_type = match type_hint {
            Some("f32" | "float" | "real") => S7ClassicDataType::Float32,
            Some("u32" | "uint32" | "dword") => S7ClassicDataType::UInt32,
            Some("i32" | "int32" | "dint") | None => S7ClassicDataType::Int32,
            Some(other) => {
                return Err(DriverError::InvalidNodeId {
                    node_id: raw.to_string(),
                    reason: format!("unsupported type hint `{other}` for DBD"),
                })
            }
        };
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type,
        });
    }

    if let Some(rest) = member
        .strip_prefix("REAL")
        .or_else(|| member.strip_prefix("F32."))
        .or_else(|| member.strip_prefix("FLOAT"))
    {
        let byte_offset = rest.trim_start_matches('.').parse::<u32>().map_err(|_| bad_addr(raw))?;
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type: S7ClassicDataType::Float32,
        });
    }

    if let Some(rest) = member.strip_prefix("CHAR") {
        let (byte_s, len_s) = rest.trim_start_matches('.').split_once('.').ok_or_else(|| bad_addr(raw))?;
        let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let len = len_s.parse::<u16>().map_err(|_| bad_addr(raw))?;
        if len == 0 || len > 256 {
            return Err(bad_addr(raw));
        }
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type: S7ClassicDataType::AsciiChars(len),
        });
    }

    if let Some(rest) = member.strip_prefix("STRING") {
        let (byte_s, len_s) = rest.trim_start_matches('.').split_once('.').ok_or_else(|| bad_addr(raw))?;
        let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let len = len_s.parse::<u16>().map_err(|_| bad_addr(raw))?;
        if len == 0 || len > 254 {
            return Err(bad_addr(raw));
        }
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type: S7ClassicDataType::S7String(len),
        });
    }

    if let Some(rest) = member.strip_prefix("BYTES") {
        let (byte_s, len_s) = rest.trim_start_matches('.').split_once('.').ok_or_else(|| bad_addr(raw))?;
        let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let len = len_s.parse::<u16>().map_err(|_| bad_addr(raw))?;
        if len == 0 || len > 512 {
            return Err(bad_addr(raw));
        }
        return Ok(S7ClassicAddress {
            area: S7Area::DataBlock,
            db_number,
            byte_offset,
            bit_offset: 0,
            data_type: S7ClassicDataType::RawBytes(len),
        });
    }

    Err(bad_addr(raw))
}

fn parse_io_or_marker(
    raw: &str,
    upper: &str,
    type_hint: Option<&str>,
) -> Result<S7ClassicAddress> {
    let mut chars = upper.chars();
    let area_ch = chars.next().ok_or_else(|| bad_addr(raw))?;
    let area = match area_ch {
        'I' | 'E' => S7Area::Inputs,
        'Q' | 'A' => S7Area::Outputs,
        'M' => S7Area::Markers,
        _ => return Err(bad_addr(raw)),
    };
    let rest = &upper[1..];

    // Shorthand German/IEC bit address: `E2.0`, `A3.1`, `I2.0`, `Q3.1`, `M10.5`
    if rest.contains('.') && !rest.starts_with('X') {
        let (byte_s, bit_s) = rest.split_once('.').ok_or_else(|| bad_addr(raw))?;
        let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
        let bit_offset = bit_s.parse::<u8>().map_err(|_| bad_addr(raw))?;
        if bit_offset > 7 {
            return Err(bad_addr(raw));
        }
        return Ok(S7ClassicAddress {
            area,
            db_number: 0,
            byte_offset,
            bit_offset,
            data_type: S7ClassicDataType::Bool,
        });
    }

    let size_ch = rest.chars().next().ok_or_else(|| bad_addr(raw))?;
    let tail = &rest[1..];
    match size_ch {
        'X' => {
            let (byte_s, bit_s) = tail.split_once('.').ok_or_else(|| bad_addr(raw))?;
            let byte_offset = byte_s.parse::<u32>().map_err(|_| bad_addr(raw))?;
            let bit_offset = bit_s.parse::<u8>().map_err(|_| bad_addr(raw))?;
            if bit_offset > 7 {
                return Err(bad_addr(raw));
            }
            Ok(S7ClassicAddress {
                area,
                db_number: 0,
                byte_offset,
                bit_offset,
                data_type: S7ClassicDataType::Bool,
            })
        }
        'B' => Ok(S7ClassicAddress {
            area,
            db_number: 0,
            byte_offset: tail.parse::<u32>().map_err(|_| bad_addr(raw))?,
            bit_offset: 0,
            data_type: S7ClassicDataType::UInt8,
        }),
        'W' => {
            let dt = match type_hint {
                Some("u16" | "uint16" | "word") => S7ClassicDataType::UInt16,
                _ => S7ClassicDataType::Int16,
            };
            Ok(S7ClassicAddress {
                area,
                db_number: 0,
                byte_offset: tail.parse::<u32>().map_err(|_| bad_addr(raw))?,
                bit_offset: 0,
                data_type: dt,
            })
        }
        'D' => {
            let dt = match type_hint {
                Some("f32" | "float" | "real") => S7ClassicDataType::Float32,
                Some("u32" | "uint32" | "dword") => S7ClassicDataType::UInt32,
                _ => S7ClassicDataType::Int32,
            };
            Ok(S7ClassicAddress {
                area,
                db_number: 0,
                byte_offset: tail.parse::<u32>().map_err(|_| bad_addr(raw))?,
                bit_offset: 0,
                data_type: dt,
            })
        }
        _ => Err(bad_addr(raw)),
    }
}

fn bad_addr(raw: &str) -> DriverError {
    DriverError::InvalidNodeId {
        node_id: raw.to_string(),
        reason: "invalid S7 classic address (examples: DB1100.DBX0.0, DB1100.DBW2684, DB1100.DBD2670:f32, DB1100.CHAR2638.20, E2.0)".into(),
    }
}

/// Decode big-endian S7 bytes into a JSON value.
pub fn decode_s7_value(bytes: &[u8], addr: &S7ClassicAddress) -> Result<serde_json::Value> {
    let need = addr.byte_len() as usize;
    if bytes.len() < need {
        return Err(DriverError::Protocol(format!(
            "S7 classic decode short buffer: need {need} bytes, got {}",
            bytes.len()
        )));
    }
    Ok(match addr.data_type {
        S7ClassicDataType::Bool => {
            let bit = (bytes[0] & (1u8 << addr.bit_offset)) != 0;
            serde_json::Value::Bool(bit)
        }
        S7ClassicDataType::UInt8 => serde_json::json!(bytes[0]),
        S7ClassicDataType::Int16 => {
            serde_json::json!(i16::from_be_bytes([bytes[0], bytes[1]]))
        }
        S7ClassicDataType::UInt16 => {
            serde_json::json!(u16::from_be_bytes([bytes[0], bytes[1]]))
        }
        S7ClassicDataType::Int32 => {
            serde_json::json!(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        }
        S7ClassicDataType::UInt32 => {
            serde_json::json!(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
        }
        S7ClassicDataType::Float32 => {
            let v = f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            if v.is_finite() {
                serde_json::json!(v)
            } else {
                serde_json::Value::Null
            }
        }
        S7ClassicDataType::AsciiChars(n) => {
            let slice = &bytes[..n as usize];
            let end = slice.iter().position(|&b| b == 0).unwrap_or(slice.len());
            let s = String::from_utf8_lossy(&slice[..end]).trim_end().to_string();
            serde_json::Value::String(s)
        }
        S7ClassicDataType::S7String(max_n) => {
            let cur = (bytes[1] as usize).min(max_n as usize).min(bytes.len().saturating_sub(2));
            let s = String::from_utf8_lossy(&bytes[2..2 + cur]).to_string();
            serde_json::Value::String(s)
        }
        S7ClassicDataType::RawBytes(n) => {
            let mut hex = String::with_capacity((n as usize) * 2);
            for &b in &bytes[..n as usize] {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{b:02X}");
            }
            serde_json::Value::String(hex)
        }
    })
}

/// Encode a JSON value into big-endian S7 wire bytes for `WriteVar`.
pub fn encode_s7_value(value: &serde_json::Value, addr: &S7ClassicAddress) -> Result<Vec<u8>> {
    match addr.data_type {
        S7ClassicDataType::Bool => {
            let b = match value {
                serde_json::Value::Bool(v) => *v,
                serde_json::Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
                serde_json::Value::String(s) => {
                    matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on")
                }
                _ => {
                    return Err(DriverError::InvalidConfig(format!(
                        "cannot coerce `{value}` to Bool"
                    )))
                }
            };
            Ok(vec![if b { 1 } else { 0 }])
        }
        S7ClassicDataType::UInt8 => {
            let v = as_i64(value)?;
            let b = u8::try_from(v).map_err(|_| DriverError::InvalidConfig(format!("Byte out of range: {v}")))?;
            Ok(vec![b])
        }
        S7ClassicDataType::Int16 => {
            let v = as_i64(value)?;
            let n = i16::try_from(v).map_err(|_| DriverError::InvalidConfig(format!("Int16 out of range: {v}")))?;
            Ok(n.to_be_bytes().to_vec())
        }
        S7ClassicDataType::UInt16 => {
            let v = as_i64(value)?;
            let n = u16::try_from(v).map_err(|_| DriverError::InvalidConfig(format!("UInt16 out of range: {v}")))?;
            Ok(n.to_be_bytes().to_vec())
        }
        S7ClassicDataType::Int32 => {
            let v = as_i64(value)?;
            let n = i32::try_from(v).map_err(|_| DriverError::InvalidConfig(format!("Int32 out of range: {v}")))?;
            Ok(n.to_be_bytes().to_vec())
        }
        S7ClassicDataType::UInt32 => {
            let v = as_i64(value)?;
            let n = u32::try_from(v).map_err(|_| DriverError::InvalidConfig(format!("UInt32 out of range: {v}")))?;
            Ok(n.to_be_bytes().to_vec())
        }
        S7ClassicDataType::Float32 => {
            let v = match value {
                serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0) as f32,
                serde_json::Value::String(s) => s.trim().parse::<f32>().map_err(|_| {
                    DriverError::InvalidConfig(format!("invalid Float32 `{s}`"))
                })?,
                _ => {
                    return Err(DriverError::InvalidConfig(format!(
                        "cannot coerce `{value}` to Float32"
                    )))
                }
            };
            Ok(v.to_be_bytes().to_vec())
        }
        S7ClassicDataType::AsciiChars(n) => {
            let s = value.as_str().ok_or_else(|| {
                DriverError::InvalidConfig(format!("expected string for CHAR[{n}], got `{value}`"))
            })?;
            let mut buf = vec![0u8; n as usize];
            let src = s.as_bytes();
            let copy_len = src.len().min(buf.len());
            buf[..copy_len].copy_from_slice(&src[..copy_len]);
            Ok(buf)
        }
        S7ClassicDataType::S7String(max_n) => {
            let s = value.as_str().ok_or_else(|| {
                DriverError::InvalidConfig(format!("expected string for STRING[{max_n}], got `{value}`"))
            })?;
            let src = s.as_bytes();
            let copy_len = src.len().min(max_n as usize);
            let mut buf = vec![0u8; (max_n as usize) + 2];
            buf[0] = max_n as u8;
            buf[1] = copy_len as u8;
            buf[2..2 + copy_len].copy_from_slice(&src[..copy_len]);
            Ok(buf)
        }
        S7ClassicDataType::RawBytes(n) => {
            let s = value.as_str().ok_or_else(|| {
                DriverError::InvalidConfig(format!("expected hex string for BYTES[{n}]"))
            })?;
            let cleaned: String = s.chars().filter(|c| !c.is_whitespace() && *c != ':').collect();
            if cleaned.len() != (n as usize) * 2 {
                return Err(DriverError::InvalidConfig(format!(
                    "hex payload length mismatch for BYTES[{n}]: expected {} hex chars, got {}",
                    (n as usize) * 2,
                    cleaned.len()
                )));
            }
            let mut out = Vec::with_capacity(n as usize);
            for idx in (0..cleaned.len()).step_by(2) {
                let b = u8::from_str_radix(&cleaned[idx..idx + 2], 16).map_err(|_| {
                    DriverError::InvalidConfig(format!("invalid hex in `{s}`"))
                })?;
                out.push(b);
            }
            Ok(out)
        }
    }
}

fn as_i64(value: &serde_json::Value) -> Result<i64> {
    match value {
        serde_json::Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().map(|f| f as i64))
            .ok_or_else(|| DriverError::InvalidConfig(format!("invalid integer `{value}`"))),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| DriverError::InvalidConfig(format!("invalid integer `{s}`"))),
        serde_json::Value::Bool(b) => Ok(if *b { 1 } else { 0 }),
        _ => Err(DriverError::InvalidConfig(format!(
            "cannot coerce `{value}` to integer"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_classic_formats() {
        let b = parse_s7_classic_address("DB1100.DBX2572.1").unwrap();
        assert_eq!(b.area, S7Area::DataBlock);
        assert_eq!(b.db_number, 1100);
        assert_eq!(b.byte_offset, 2572);
        assert_eq!(b.bit_offset, 1);
        assert_eq!(b.data_type, S7ClassicDataType::Bool);

        let f = parse_s7_classic_address("DB1100.DBD2670:f32").unwrap();
        assert_eq!(f.data_type, S7ClassicDataType::Float32);

        let c = parse_s7_classic_address("DB1100.CHAR2638.20").unwrap();
        assert_eq!(c.data_type, S7ClassicDataType::AsciiChars(20));

        let raw = parse_s7_classic_address("db:1120:bytes:0:20").unwrap();
        assert_eq!(raw.db_number, 1120);
        assert_eq!(raw.data_type, S7ClassicDataType::RawBytes(20));

        let din = parse_s7_classic_address("E2.3").unwrap();
        assert_eq!(din.area, S7Area::Inputs);
        assert_eq!(din.byte_offset, 2);
        assert_eq!(din.bit_offset, 3);
    }

    #[test]
    fn roundtrips_float_and_chars() {
        let f_addr = parse_s7_classic_address("DB1130.REAL4").unwrap();
        let bytes = encode_s7_value(&serde_json::json!(12.75), &f_addr).unwrap();
        let decoded = decode_s7_value(&bytes, &f_addr).unwrap();
        assert!((decoded.as_f64().unwrap() - 12.75).abs() < 1e-5);

        let c_addr = parse_s7_classic_address("DB1100.CHAR2638.10").unwrap();
        let c_bytes = encode_s7_value(&serde_json::json!("SN-00412"), &c_addr).unwrap();
        assert_eq!(decode_s7_value(&c_bytes, &c_addr).unwrap(), serde_json::json!("SN-00412"));
    }
}
