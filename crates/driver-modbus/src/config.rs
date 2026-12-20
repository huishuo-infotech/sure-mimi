//! Validated Modbus TCP endpoint and register-map configuration.

use crate::planner::CoalesceOptions;
use serde::{Deserialize, Serialize};
use suremimi_driver_sdk::{DriverEndpointConfig, DriverError, Result};

pub const DEFAULT_MODBUS_PORT: u16 = 502;
pub const DEFAULT_UNIT_ID: u8 = 1;

/// Optional declarative register metadata exposed via `IndustrialDriver::browse`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusRegisterEntry {
    pub node_id: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub unit: Option<String>,
}

/// Transport & framing mode for the Modbus driver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ModbusTransportMode {
    /// Standard Modbus TCP (MBAP 7-byte header + PDU over TCP).
    Tcp,
    /// Modbus RTU-over-TCP (RS-485 industrial serial-to-Ethernet gateways: `[unit][fc][pdu][crc16]`).
    RtuOverTcp,
    /// Direct Modbus RTU over an OS serial device (e.g. `/dev/ttyUSB0` on Linux/Unix).
    RtuSerial {
        device_path: String,
        baud_rate: u32,
        /// Parity: `'N'` (None), `'E'` (Even), or `'O'` (Odd).
        parity: char,
        /// Stop bits: `1` or `2`.
        stop_bits: u8,
    },
}

/// Validated Modbus TCP / RTU-over-TCP / RTU Serial driver configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusTcpConfig {
    pub transport: ModbusTransportMode,
    pub host: String,
    pub port: u16,
    pub unit_id: u8,
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    pub max_gap: u16,
    pub max_registers_per_pdu: u16,
    pub max_coils_per_pdu: u16,
    #[serde(default)]
    pub register_map: Vec<ModbusRegisterEntry>,
}

impl ModbusTcpConfig {
    /// Parse and validate a [`ModbusTcpConfig`] from a unified [`DriverEndpointConfig`].
    ///
    /// Supported `endpoint_url` schemes:
    /// - Standard Modbus TCP: `modbus://127.0.0.1:502`, `modbus+tcp://10.0.0.5:5020`, `10.10.10.20:502`
    /// - Modbus RTU-over-TCP: `modbus+rtu-tcp://10.0.0.5:4001`, `rtu-tcp://10.0.0.5:4001`
    /// - Modbus RTU Serial (Unix): `modbus+rtu:///dev/ttyUSB0?baud=9600&parity=N&stop_bits=1`
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let raw = cfg.endpoint_url.trim();
        if raw.is_empty() {
            return Err(DriverError::InvalidConfig(
                "Modbus endpoint_url must not be empty".to_string(),
            ));
        }

        let (transport, host, port) = if let Some(rest) = raw
            .strip_prefix("modbus+rtu-tcp://")
            .or_else(|| raw.strip_prefix("rtu-tcp://"))
        {
            let authority = rest.split('/').next().unwrap_or("").trim();
            if authority.is_empty() {
                return Err(DriverError::InvalidConfig(format!(
                    "missing host in Modbus RTU-over-TCP endpoint_url `{raw}`"
                )));
            }
            let (h, p) = parse_host_port(authority, DEFAULT_MODBUS_PORT)?;
            (ModbusTransportMode::RtuOverTcp, h, p)
        } else if let Some(rest) = raw
            .strip_prefix("modbus+rtu://")
            .or_else(|| raw.strip_prefix("rtu://"))
        {
            let (path_part, query_part) = match rest.split_once('?') {
                Some((p, q)) => (p.trim(), Some(q)),
                None => (rest.trim(), None),
            };
            if path_part.is_empty() {
                return Err(DriverError::InvalidConfig(format!(
                    "missing serial device path in `{raw}`"
                )));
            }
            let mut baud_rate: u32 = cfg
                .extra
                .get("baud_rate")
                .or_else(|| cfg.extra.get("baud"))
                .and_then(|v| v.as_u64())
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(9_600);
            let mut parity: char = cfg
                .extra
                .get("parity")
                .and_then(|v| v.as_str())
                .and_then(|s| s.trim().chars().next())
                .map(|c| c.to_ascii_uppercase())
                .unwrap_or('N');
            let mut stop_bits: u8 = cfg
                .extra
                .get("stop_bits")
                .and_then(|v| v.as_u64())
                .and_then(|v| u8::try_from(v).ok())
                .unwrap_or(1);

            if let Some(q) = query_part {
                for pair in q.split('&') {
                    if let Some((k, v)) = pair.split_once('=') {
                        match k.trim().to_ascii_lowercase().as_str() {
                            "baud" | "baud_rate" => {
                                baud_rate = v.trim().parse::<u32>().map_err(|_| {
                                    DriverError::InvalidConfig(format!(
                                        "invalid baud rate `{v}` in `{raw}`"
                                    ))
                                })?;
                            }
                            "parity" => {
                                parity = v
                                    .trim()
                                    .chars()
                                    .next()
                                    .map(|c| c.to_ascii_uppercase())
                                    .ok_or_else(|| {
                                        DriverError::InvalidConfig(format!(
                                            "invalid parity `{v}` in `{raw}`"
                                        ))
                                    })?;
                            }
                            "stop_bits" | "stop" => {
                                stop_bits = v.trim().parse::<u8>().map_err(|_| {
                                    DriverError::InvalidConfig(format!(
                                        "invalid stop_bits `{v}` in `{raw}`"
                                    ))
                                })?;
                            }
                            _ => {}
                        }
                    }
                }
            }
            if !matches!(parity, 'N' | 'E' | 'O') {
                return Err(DriverError::InvalidConfig(format!(
                    "unsupported Modbus RTU parity `{parity}` (expected N, E, or O)"
                )));
            }
            if !matches!(stop_bits, 1 | 2) {
                return Err(DriverError::InvalidConfig(format!(
                    "unsupported Modbus RTU stop_bits `{stop_bits}` (expected 1 or 2)"
                )));
            }
            (
                ModbusTransportMode::RtuSerial {
                    device_path: path_part.to_string(),
                    baud_rate,
                    parity,
                    stop_bits,
                },
                path_part.to_string(),
                0,
            )
        } else {
            let stripped = raw
                .strip_prefix("modbus+tcp://")
                .or_else(|| raw.strip_prefix("modbus://"))
                .or_else(|| raw.strip_prefix("tcp://"))
                .unwrap_or(raw);
            let authority = stripped.split('/').next().unwrap_or("").trim();
            if authority.is_empty() {
                return Err(DriverError::InvalidConfig(format!(
                    "missing host in Modbus TCP endpoint_url `{raw}`"
                )));
            }
            let (h, p) = parse_host_port(authority, DEFAULT_MODBUS_PORT)?;
            let framing_override = cfg
                .extra
                .get("framing")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase());
            let mode = match framing_override.as_deref() {
                Some("rtu") | Some("rtu_over_tcp") | Some("rtu-tcp") => {
                    ModbusTransportMode::RtuOverTcp
                }
                _ => ModbusTransportMode::Tcp,
            };
            (mode, h, p)
        };

        let unit_id = cfg
            .extra
            .get("unit_id")
            .and_then(|v| v.as_u64())
            .map(|n| {
                u8::try_from(n).map_err(|_| {
                    DriverError::InvalidConfig(format!("unit_id `{n}` out of range 0..=255"))
                })
            })
            .transpose()?
            .unwrap_or(DEFAULT_UNIT_ID);

        let connect_timeout_ms = cfg
            .extra
            .get("connect_timeout_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or_else(|| cfg.timeout_ms.max(500))
            .max(100);

        let io_timeout_ms = cfg
            .extra
            .get("io_timeout_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or_else(|| cfg.timeout_ms.max(500))
            .max(100);

        let defaults = CoalesceOptions::default();
        let max_gap = cfg
            .extra
            .get("max_gap")
            .and_then(|v| v.as_u64())
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or(defaults.max_gap);

        let max_registers_per_pdu = cfg
            .extra
            .get("max_registers_per_pdu")
            .and_then(|v| v.as_u64())
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or(defaults.max_registers_per_pdu)
            .clamp(1, 125);

        let max_coils_per_pdu = cfg
            .extra
            .get("max_coils_per_pdu")
            .and_then(|v| v.as_u64())
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or(defaults.max_coils_per_pdu)
            .clamp(1, 2000);

        let register_map = match cfg.extra.get("register_map") {
            Some(v) => serde_json::from_value::<Vec<ModbusRegisterEntry>>(v.clone()).map_err(
                |e| DriverError::InvalidConfig(format!("invalid register_map: {e}")),
            )?,
            None => Vec::new(),
        };

        Ok(Self {
            transport,
            host,
            port,
            unit_id,
            connect_timeout_ms,
            io_timeout_ms,
            max_gap,
            max_registers_per_pdu,
            max_coils_per_pdu,
            register_map,
        })
    }

    pub fn socket_addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    pub fn coalesce_options(&self) -> CoalesceOptions {
        CoalesceOptions {
            max_gap: self.max_gap,
            max_registers_per_pdu: self.max_registers_per_pdu,
            max_coils_per_pdu: self.max_coils_per_pdu,
        }
    }
}

fn parse_host_port(authority: &str, default_port: u16) -> Result<(String, u16)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, tail)) = rest.split_once(']') else {
            return Err(DriverError::InvalidConfig(format!(
                "unterminated IPv6 host in `{authority}`"
            )));
        };
        if tail.is_empty() {
            return Ok((host.to_string(), default_port));
        }
        let port_str = tail.strip_prefix(':').ok_or_else(|| {
            DriverError::InvalidConfig(format!("invalid port suffix in `{authority}`"))
        })?;
        let port = port_str.parse::<u16>().map_err(|_| {
            DriverError::InvalidConfig(format!("invalid port `{port_str}` in `{authority}`"))
        })?;
        return Ok((host.to_string(), port));
    }

    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.is_empty() {
            return Err(DriverError::InvalidConfig(format!(
                "missing host in `{authority}`"
            )));
        }
        let port = port_str.parse::<u16>().map_err(|_| {
            DriverError::InvalidConfig(format!("invalid port `{port_str}` in `{authority}`"))
        })?;
        Ok((host.to_string(), port))
    } else {
        Ok((authority.to_string(), default_port))
    }
}
