//! Validated configuration parser for [`crate::OpenProtocolDriver`].

use openprotocol_rs::{ConnectOptions, TraceEndianness, TraceType};
use std::time::Duration;
use suremimi_driver_sdk::{DriverEndpointConfig, DriverError, Result};

/// Default Open Protocol TCP port.
pub const DEFAULT_OPENPROTOCOL_PORT: u16 = 4545;
/// Default keep-alive interval (`MID 9999`) in milliseconds.
pub const DEFAULT_KEEP_ALIVE_MS: u64 = 8_000;

/// Validated runtime configuration derived from a [`DriverEndpointConfig`].
#[derive(Debug, Clone)]
pub struct OpenProtocolDriverConfig {
    /// Target TCP socket address (`host:port`).
    pub target_addr: String,
    /// Underlying `openprotocol-rs` client options.
    pub connect_options: ConnectOptions,
    /// Preferred `MID 0060/0061` tightening result revision (`1..=6`, default `5`).
    pub result_revision: u16,
    /// Subscribe to `MID 0900` trace curves on connect (default `false`).
    pub subscribe_curves: bool,
    /// Wanted `MID 0900` revision (`1` or `2`, default `1`).
    pub curve_revision: u16,
    /// Trace curve channels requested when `subscribe_curves` is enabled.
    pub curve_types: Vec<TraceType>,
    /// Subscribe to `MID 0070/0071` controller alarms on connect (default `true`).
    pub subscribe_alarms: bool,
    /// Wanted `MID 0070` alarm revision (`1..=3`, default `3`).
    pub alarm_revision: u16,
    /// Subscribe to `MID 0051/0052` VIN updates on connect (default `false`).
    pub subscribe_vin: bool,
    /// Send `MID 0043` enable tool automatically after connecting (useful for IR IC12D/M v2.5.03+).
    pub enable_tool_on_connect: bool,
    /// Periodic `MID 9999` keep-alive interval.
    pub keep_alive_interval: Duration,
}

impl OpenProtocolDriverConfig {
    /// Parse and validate from SureMimi's protocol-agnostic [`DriverEndpointConfig`].
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let target_addr = parse_target_addr(&cfg.endpoint_url)?;
        let timeout = Duration::from_millis(cfg.timeout_ms.max(500));

        let preferred_comm_revision = extra_u64(&cfg.extra, "preferred_comm_revision")
            .unwrap_or(6)
            .clamp(1, 6) as u16;
        let fallback_to_rev1 = extra_bool(&cfg.extra, "fallback_to_rev1").unwrap_or(true);
        let auto_ack = extra_bool(&cfg.extra, "auto_ack").unwrap_or(true);
        let trace_endianness = match extra_str(&cfg.extra, "trace_endianness")
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("little" | "le" | "little_endian") => TraceEndianness::LittleEndian,
            _ => TraceEndianness::BigEndian,
        };
        let station_id = extra_u64(&cfg.extra, "station_id").map(|v| v.min(99) as u8);
        let spindle_id = extra_u64(&cfg.extra, "spindle_id").map(|v| v.min(99) as u8);

        let connect_options = ConnectOptions {
            preferred_comm_revision,
            fallback_to_rev1,
            command_timeout: timeout,
            connect_timeout: timeout,
            auto_ack,
            trace_endianness,
            station_id,
            spindle_id,
        };

        let result_revision = extra_u64(&cfg.extra, "result_revision")
            .unwrap_or(5)
            .clamp(1, 6) as u16;
        let subscribe_curves = extra_bool(&cfg.extra, "subscribe_curves").unwrap_or(false);
        let curve_revision = extra_u64(&cfg.extra, "curve_revision")
            .unwrap_or(1)
            .clamp(1, 2) as u16;
        let curve_types = parse_curve_types(cfg.extra.get("curve_types"));
        let subscribe_alarms = extra_bool(&cfg.extra, "subscribe_alarms").unwrap_or(true);
        let alarm_revision = extra_u64(&cfg.extra, "alarm_revision")
            .unwrap_or(3)
            .clamp(1, 3) as u16;
        let subscribe_vin = extra_bool(&cfg.extra, "subscribe_vin").unwrap_or(false);
        let enable_tool_on_connect =
            extra_bool(&cfg.extra, "enable_tool_on_connect").unwrap_or(false);
        let keep_alive_ms = extra_u64(&cfg.extra, "keep_alive_ms")
            .unwrap_or(DEFAULT_KEEP_ALIVE_MS)
            .clamp(1_000, 60_000);

        Ok(Self {
            target_addr,
            connect_options,
            result_revision,
            subscribe_curves,
            curve_revision,
            curve_types,
            subscribe_alarms,
            alarm_revision,
            subscribe_vin,
            enable_tool_on_connect,
            keep_alive_interval: Duration::from_millis(keep_alive_ms),
        })
    }
}

fn parse_target_addr(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidConfig(
            "OpenProtocol endpoint_url cannot be empty".to_string(),
        ));
    }
    let stripped = trimmed
        .strip_prefix("openprotocol://")
        .or_else(|| trimmed.strip_prefix("open-protocol://"))
        .or_else(|| trimmed.strip_prefix("atlas://"))
        .or_else(|| trimmed.strip_prefix("tcp://"))
        .unwrap_or(trimmed);
    let host_port = stripped.split('/').next().unwrap_or(stripped).trim();
    if host_port.is_empty() {
        return Err(DriverError::InvalidConfig(format!(
            "invalid OpenProtocol endpoint_url: {raw}"
        )));
    }
    // Check if port is already present (handles IPv4/hostname and bracketed IPv6).
    let has_port = if host_port.starts_with('[') {
        host_port.contains("]:")
    } else {
        host_port.contains(':')
    };
    if has_port {
        Ok(host_port.to_string())
    } else {
        Ok(format!("{host_port}:{DEFAULT_OPENPROTOCOL_PORT}"))
    }
}

fn parse_curve_types(val: Option<&serde_json::Value>) -> Vec<TraceType> {
    let mut out = Vec::new();
    match val {
        Some(serde_json::Value::Array(arr)) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    if let Some(tt) = parse_single_trace_type(s) {
                        out.push(tt);
                    }
                } else if let Some(n) = item.as_u64() {
                    if let Some(tt) = TraceType::from_code(n as u8) {
                        out.push(tt);
                    }
                }
            }
        }
        Some(serde_json::Value::String(s)) => {
            for token in s.split([',', ';', ' ']) {
                if let Some(tt) = parse_single_trace_type(token) {
                    out.push(tt);
                }
            }
        }
        _ => {}
    }
    if out.is_empty() {
        out.push(TraceType::Torque);
        out.push(TraceType::Angle);
    }
    out
}

fn parse_single_trace_type(raw: &str) -> Option<TraceType> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "angle" => Some(TraceType::Angle),
        "2" | "torque" => Some(TraceType::Torque),
        "3" | "current" => Some(TraceType::Current),
        "4" | "gradient" => Some(TraceType::Gradient),
        "5" | "stroke" => Some(TraceType::Stroke),
        "6" | "force" => Some(TraceType::Force),
        _ => None,
    }
}

fn extra_u64(map: &std::collections::BTreeMap<String, serde_json::Value>, key: &str) -> Option<u64> {
    map.get(key).and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
    })
}

fn extra_bool(
    map: &std::collections::BTreeMap<String, serde_json::Value>,
    key: &str,
) -> Option<bool> {
    map.get(key).and_then(|v| {
        v.as_bool().or_else(|| match v.as_str()?.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        })
    })
}

fn extra_str(
    map: &std::collections::BTreeMap<String, serde_json::Value>,
    key: &str,
) -> Option<String> {
    map.get(key).and_then(|v| v.as_str().map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_driver_sdk::ProtocolKind;

    #[test]
    fn parses_endpoint_and_extra_params() {
        let mut cfg = DriverEndpointConfig::new(
            "atlas-01",
            "PF6000-01",
            ProtocolKind::OpenProtocol,
            "openprotocol://10.10.10.20",
        );
        cfg.extra
            .insert("subscribe_curves".into(), serde_json::json!(true));
        cfg.extra
            .insert("curve_types".into(), serde_json::json!("torque,angle"));
        cfg.extra
            .insert("trace_endianness".into(), serde_json::json!("little"));
        cfg.extra
            .insert("enable_tool_on_connect".into(), serde_json::json!(true));

        let parsed = OpenProtocolDriverConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(parsed.target_addr, "10.10.10.20:4545");
        assert!(parsed.subscribe_curves);
        assert_eq!(parsed.curve_types, vec![TraceType::Torque, TraceType::Angle]);
        assert_eq!(
            parsed.connect_options.trace_endianness,
            TraceEndianness::LittleEndian
        );
        assert!(parsed.enable_tool_on_connect);
    }
}
