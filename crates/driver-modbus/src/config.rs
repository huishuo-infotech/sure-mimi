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

/// Validated Modbus TCP driver configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModbusTcpConfig {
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
    /// Accepts `endpoint_url` such as `modbus://127.0.0.1:502`, `modbus+tcp://10.0.0.5:5020`,
    /// or `10.10.10.20:502`.
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let raw = cfg.endpoint_url.trim();
        if raw.is_empty() {
            return Err(DriverError::InvalidConfig(
                "Modbus TCP endpoint_url must not be empty".to_string(),
            ));
        }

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

        let (host, port) = parse_host_port(authority, DEFAULT_MODBUS_PORT)?;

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
