//! Validated configuration for [`crate::S7ClassicDriver`].

use serde::{Deserialize, Serialize};
use std::time::Duration;
use suremimi_driver_sdk::{DriverEndpointConfig, DriverError, Result};

/// Default Siemens ISO-on-TCP port (RFC1006).
pub const DEFAULT_S7_CLASSIC_PORT: u16 = 102;
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_IO_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_REQUESTED_PDU_SIZE: u16 = 480;

/// S7 Classic COTP connection type encoded in the high byte of Remote TSAP.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S7ConnectionType {
    /// PG (Programming Device) — `0x01`
    Pg = 1,
    /// OP (Operator Panel / HMI) — `0x02` (recommended default)
    #[default]
    Op = 2,
    /// S7 Basic — `0x03`
    Basic = 3,
}

impl S7ConnectionType {
    pub fn from_str_opt(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pg" | "1" => Ok(Self::Pg),
            "op" | "hmi" | "2" => Ok(Self::Op),
            "basic" | "s7basic" | "3" => Ok(Self::Basic),
            other => Err(DriverError::InvalidConfig(format!(
                "invalid S7 classic connection_type `{other}` (expected pg | op | basic)"
            ))),
        }
    }
}

/// Validated S7 Classic connection configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S7ClassicConfig {
    pub host: String,
    pub port: u16,
    pub rack: u8,
    pub slot: u8,
    pub connection_type: S7ConnectionType,
    pub local_tsap: u16,
    pub remote_tsap: u16,
    pub requested_pdu_size: u16,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_gap_bytes: u16,
}

impl S7ClassicConfig {
    /// Parse and validate from a generic [`DriverEndpointConfig`].
    ///
    /// Accepts endpoints like:
    /// - `198.51.100.11`
    /// - `198.51.100.11:102`
    /// - `s7classic://198.51.100.11:102`
    /// - `s7://198.51.100.11:102`
    ///
    /// Supported `extra` keys:
    /// - `rack` (u8, default `0`)
    /// - `slot` (u8, default `2` — standard for S7-300 / ET200S IM151-8; use `1` for S7-1200/1500)
    /// - `connection_type` (`"pg" | "op" | "basic"`, default `"op"`)
    /// - `local_tsap` / `remote_tsap` (hex string `"0x0100"` or decimal integer)
    /// - `pdu_size` (u16, default `480`, clamped `240..=960`)
    /// - `io_timeout_ms` (u64, default `timeout_ms` or `5000`)
    /// - `max_gap_bytes` (u16, default `16` — max gap bytes when coalescing contiguous DB reads)
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let (host, port) = parse_host_port(&cfg.endpoint_url)?;

        let rack = extra_u64(&cfg.extra, "rack").unwrap_or(0);
        if rack > 7 {
            return Err(DriverError::InvalidConfig(format!(
                "S7 classic rack `{rack}` out of range (0..=7)"
            )));
        }
        let slot = extra_u64(&cfg.extra, "slot").unwrap_or(2);
        if slot > 31 {
            return Err(DriverError::InvalidConfig(format!(
                "S7 classic slot `{slot}` out of range (0..=31)"
            )));
        }

        let connection_type = match cfg.extra.get("connection_type") {
            Some(serde_json::Value::String(s)) => S7ConnectionType::from_str_opt(s)?,
            Some(serde_json::Value::Number(n)) => {
                S7ConnectionType::from_str_opt(&n.to_string())?
            }
            None => S7ConnectionType::Op,
            Some(other) => {
                return Err(DriverError::InvalidConfig(format!(
                    "invalid connection_type value `{other}`"
                )))
            }
        };

        let default_local_tsap: u16 = 0x0100;
        let default_remote_tsap: u16 =
            ((connection_type as u16) << 8) | (((rack as u16) << 5) | (slot as u16));

        let local_tsap = extra_u16_hex(&cfg.extra, "local_tsap")?.unwrap_or(default_local_tsap);
        let remote_tsap = extra_u16_hex(&cfg.extra, "remote_tsap")?.unwrap_or(default_remote_tsap);

        let requested_pdu_size = extra_u64(&cfg.extra, "pdu_size")
            .unwrap_or(DEFAULT_REQUESTED_PDU_SIZE as u64)
            .clamp(240, 960) as u16;

        let connect_ms = cfg.timeout_ms.max(200);
        let io_ms = extra_u64(&cfg.extra, "io_timeout_ms")
            .unwrap_or(connect_ms.max(DEFAULT_IO_TIMEOUT_MS))
            .max(200);

        let max_gap_bytes = extra_u64(&cfg.extra, "max_gap_bytes")
            .unwrap_or(16)
            .min(128) as u16;

        Ok(Self {
            host,
            port,
            rack: rack as u8,
            slot: slot as u8,
            connection_type,
            local_tsap,
            remote_tsap,
            requested_pdu_size,
            connect_timeout: Duration::from_millis(connect_ms),
            io_timeout: Duration::from_millis(io_ms),
            max_gap_bytes,
        })
    }

    pub fn socket_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

fn parse_host_port(raw: &str) -> Result<(String, u16)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidConfig(
            "S7 classic endpoint_url cannot be empty".into(),
        ));
    }
    let without_scheme = trimmed
        .strip_prefix("s7classic://")
        .or_else(|| trimmed.strip_prefix("s7-classic://"))
        .or_else(|| trimmed.strip_prefix("s7://"))
        .or_else(|| trimmed.strip_prefix("tcp://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or("").trim();
    if authority.is_empty() {
        return Err(DriverError::InvalidConfig(format!(
            "invalid S7 classic endpoint `{raw}`"
        )));
    }

    if let Some((h, p)) = authority.rsplit_once(':') {
        if !h.is_empty() && !h.contains(':') {
            let port: u16 = p.parse().map_err(|_| {
                DriverError::InvalidConfig(format!("invalid port `{p}` in endpoint `{raw}`"))
            })?;
            return Ok((h.to_string(), port));
        }
    }
    Ok((authority.to_string(), DEFAULT_S7_CLASSIC_PORT))
}

fn extra_u64(
    map: &std::collections::BTreeMap<String, serde_json::Value>,
    key: &str,
) -> Option<u64> {
    map.get(key).and_then(|v| match v {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    })
}

fn extra_u16_hex(
    map: &std::collections::BTreeMap<String, serde_json::Value>,
    key: &str,
) -> Result<Option<u16>> {
    let Some(val) = map.get(key) else {
        return Ok(None);
    };
    match val {
        serde_json::Value::Number(n) => {
            let raw = n.as_u64().ok_or_else(|| {
                DriverError::InvalidConfig(format!("invalid `{key}` number: {n}"))
            })?;
            u16::try_from(raw)
                .map(Some)
                .map_err(|_| DriverError::InvalidConfig(format!("`{key}` out of u16 range: {raw}")))
        }
        serde_json::Value::String(s) => {
            let t = s.trim();
            let parsed = if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
                u16::from_str_radix(hex, 16)
            } else {
                t.parse::<u16>()
            };
            parsed.map(Some).map_err(|_| {
                DriverError::InvalidConfig(format!("invalid `{key}` value `{s}`"))
            })
        }
        other => Err(DriverError::InvalidConfig(format!(
            "invalid `{key}` value `{other}`"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_driver_sdk::ProtocolKind;

    #[test]
    fn parses_et200s_defaults_and_tsap() {
        let cfg = DriverEndpointConfig::new("plc-st01", "ST010", ProtocolKind::S7Classic, "198.51.100.11");
        let parsed = S7ClassicConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(parsed.host, "198.51.100.11");
        assert_eq!(parsed.port, 102);
        assert_eq!(parsed.rack, 0);
        assert_eq!(parsed.slot, 2);
        assert_eq!(parsed.remote_tsap, 0x0202); // OP(2) << 8 | Rack(0) << 5 | Slot(2)
    }

    #[test]
    fn parses_scheme_and_custom_slot() {
        let mut cfg = DriverEndpointConfig::new(
            "plc-st02",
            "ST020",
            ProtocolKind::S7Classic,
            "s7classic://10.10.0.42:1102",
        );
        cfg.extra.insert("rack".into(), serde_json::json!(0));
        cfg.extra.insert("slot".into(), serde_json::json!(1));
        cfg.extra
            .insert("connection_type".into(), serde_json::json!("pg"));
        let parsed = S7ClassicConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(parsed.port, 1102);
        assert_eq!(parsed.slot, 1);
        assert_eq!(parsed.remote_tsap, 0x0101);
    }
}
