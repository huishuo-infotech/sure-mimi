//! Pure-Rust Northbound MQTT 3.1.1 & Eclipse Sparkplug B v1.0 Publisher.
//!
//! Zero external crate dependencies: implements an async Tokio MQTT 3.1.1 client (CONNECT with
//! LWT, username/password, KeepAlive PINGREQ/PINGRESP, QoS 0/1 PUBLISH/PUBACK, SUBSCRIBE/SUBACK,
//! DISCONNECT, and exponential-backoff auto-reconnect) plus wire-exact **Eclipse Sparkplug B v1.0**
//! Protobuf encoding (`NBIRTH`, `NDATA`, `NDEATH`, and incoming `NCMD` `Node Control/Rebirth`).
//!
//! Supports two payload formats over the same live `SubscriptionHub` COV stream (covering Device
//! Tags, Memory Tags, and Derived Tags uniformly):
//! - **`MqttPayloadFormat::Json`**: Publishes structured JSON telemetry per tag to
//!   `{topic_prefix}/{tag_path}` plus retained online/offline status at
//!   `{topic_prefix}/_status/{instance_id}`.
//! - **`MqttPayloadFormat::SparkplugB`**: Publishes binary Protobuf payloads to
//!   `spBv1.0/{group_id}/NBIRTH/{edge_node_id}`, `spBv1.0/{group_id}/NDATA/{edge_node_id}`,
//!   registers `spBv1.0/{group_id}/NDEATH/{edge_node_id}` as MQTT LWT with `bdSeq`, and listens on
//!   `spBv1.0/{group_id}/NCMD/{edge_node_id}` for `Node Control/Rebirth` commands.

use crate::binary_proto::{
    decode_delta_batch, decode_string_delta_batch, FRAME_TYPE_TAG_DELTA_BATCH,
    FRAME_TYPE_TAG_STRING_DELTA_BATCH, HEADER_LEN,
};
use crate::state::CollectorState;
use bytes::Bytes;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use suremimi_core_types::{DataType, Quality, TagId, TagValue};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tracing::{debug, info, warn};

/// Default MQTT broker port.
pub const DEFAULT_MQTT_PORT: u16 = 1883;
/// Default MQTT keepalive interval in seconds.
pub const DEFAULT_MQTT_KEEPALIVE_SECS: u16 = 30;
/// Default minimum reconnect backoff (1s).
pub const DEFAULT_MQTT_RECONNECT_MIN_MS: u64 = 1_000;
/// Default maximum reconnect backoff (30s).
pub const DEFAULT_MQTT_RECONNECT_MAX_MS: u64 = 30_000;
/// Sparkplug B namespace prefix per Eclipse Sparkplug Specification v3.0.
pub const SPARKPLUG_NAMESPACE: &str = "spBv1.0";

/// Northbound MQTT serialization format.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MqttPayloadFormat {
    /// Standard JSON per tag under `{topic_prefix}/{tag_path}`.
    #[default]
    Json,
    /// Eclipse Sparkplug B v1.0 binary Protobuf (`NBIRTH` / `NDATA` / `NDEATH` / `NCMD`).
    SparkplugB,
}

impl MqttPayloadFormat {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "json" | "uns" | "uns_json" => Ok(Self::Json),
            "sparkplug_b" | "sparkplugb" | "sparkplug" | "spb" | "spbv1.0" => Ok(Self::SparkplugB),
            other => Err(format!(
                "unsupported MQTT format `{other}` (expected `json` or `sparkplug_b`)"
            )),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::SparkplugB => "sparkplug_b",
        }
    }
}

/// Configuration for the northbound MQTT / Sparkplug B bridge.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttBridgeConfig {
    /// Broker address: `mqtt://[user:pass@]host[:port]`, `tcp://host:port`, or `host[:port]`.
    pub broker_url: String,
    #[serde(default)]
    pub format: MqttPayloadFormat,
    /// MQTT client identifier (defaults to `suremimi-{instance_id}`).
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    /// Root topic prefix for JSON mode (defaults to `suremimi/{site}`).
    #[serde(default)]
    pub topic_prefix: String,
    /// Sparkplug B `group_id` (defaults to `{site}`).
    #[serde(default)]
    pub group_id: String,
    /// Sparkplug B `edge_node_id` (defaults to `{instance_id}`).
    #[serde(default)]
    pub edge_node_id: String,
    /// MQTT publish QoS (`0` or `1`; values > 1 clamped to `1`).
    #[serde(default)]
    pub qos: u8,
    /// Retain flag for JSON tag publications (ignored for Sparkplug B per spec).
    #[serde(default)]
    pub retain: bool,
    #[serde(default = "default_keep_alive_secs")]
    pub keep_alive_secs: u16,
    #[serde(default = "default_reconnect_min_ms")]
    pub reconnect_min_ms: u64,
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
}

fn default_keep_alive_secs() -> u16 {
    DEFAULT_MQTT_KEEPALIVE_SECS
}

fn default_reconnect_min_ms() -> u64 {
    DEFAULT_MQTT_RECONNECT_MIN_MS
}

fn default_reconnect_max_ms() -> u64 {
    DEFAULT_MQTT_RECONNECT_MAX_MS
}

impl MqttBridgeConfig {
    pub fn new(broker_url: impl Into<String>) -> Self {
        Self {
            broker_url: broker_url.into(),
            format: MqttPayloadFormat::Json,
            client_id: String::new(),
            username: None,
            password: None,
            topic_prefix: String::new(),
            group_id: String::new(),
            edge_node_id: String::new(),
            qos: 0,
            retain: false,
            keep_alive_secs: DEFAULT_MQTT_KEEPALIVE_SECS,
            reconnect_min_ms: DEFAULT_MQTT_RECONNECT_MIN_MS,
            reconnect_max_ms: DEFAULT_MQTT_RECONNECT_MAX_MS,
        }
    }
}

/// Live northbound MQTT / Sparkplug B bridge health exposed via `GET /api/v1/instance` & `/metrics`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttBridgeStatus {
    pub connected: bool,
    pub broker_url: String,
    pub format: String,
    pub client_id: String,
    pub topic_root: String,
    pub messages_published: u64,
    pub metrics_published: u64,
    pub publish_errors: u64,
    pub births_sent: u64,
    pub bd_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Parsed MQTT TCP broker endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedBrokerUrl {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub sanitized_url: String,
}

/// Parse `mqtt://[user:pass@]host[:port]`, `tcp://host[:port]`, or `host[:port]`.
pub fn parse_mqtt_broker_url(raw: &str) -> Result<ParsedBrokerUrl, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("MQTT broker URL must not be empty".to_string());
    }
    if trimmed.starts_with("mqtts://") || trimmed.starts_with("ssl://") {
        return Err(
            "mqtts:// TLS is not enabled in this build; use mqtt:// over a trusted LAN/VPN or local TLS proxy"
                .to_string(),
        );
    }
    let rest = trimmed
        .strip_prefix("mqtt://")
        .or_else(|| trimmed.strip_prefix("tcp://"))
        .unwrap_or(trimmed);

    let authority = rest.split('/').next().unwrap_or("").trim();
    if authority.is_empty() {
        return Err(format!("missing host in MQTT broker URL `{raw}`"));
    }

    let (creds, host_port) = match authority.rsplit_once('@') {
        Some((c, hp)) => (Some(c), hp),
        None => (None, authority),
    };

    let (username, password) = match creds {
        Some(c) => match c.split_once(':') {
            Some((u, p)) => (
                (!u.is_empty()).then(|| u.to_string()),
                (!p.is_empty()).then(|| p.to_string()),
            ),
            None => ((!c.is_empty()).then(|| c.to_string()), None),
        },
        None => (None, None),
    };

    let (host, port) = if let Some(bracketed) = host_port.strip_prefix('[') {
        let Some((h, after)) = bracketed.split_once(']') else {
            return Err(format!("unclosed IPv6 bracket in `{raw}`"));
        };
        let port = if let Some(p_str) = after.strip_prefix(':') {
            p_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port `{p_str}` in `{raw}`"))?
        } else {
            DEFAULT_MQTT_PORT
        };
        (h.to_string(), port)
    } else if let Some((h, p_str)) = host_port.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port `{p_str}` in `{raw}`"))?;
        (h.to_string(), port)
    } else {
        (host_port.to_string(), DEFAULT_MQTT_PORT)
    };

    if host.is_empty() {
        return Err(format!("missing host in MQTT broker URL `{raw}`"));
    }

    let sanitized_url = if host.contains(':') {
        format!("mqtt://[{host}]:{port}")
    } else {
        format!("mqtt://{host}:{port}")
    };

    Ok(ParsedBrokerUrl {
        host,
        port,
        username,
        password,
        sanitized_url,
    })
}

fn sanitize_topic_segment(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|c| match c {
            '/' | '+' | '#' | '\0' => '_',
            other => other,
        })
        .collect();
    if cleaned.is_empty() {
        fallback.to_string()
    } else {
        cleaned
    }
}

// ---------------------------------------------------------------------------
// Eclipse Sparkplug B v1.0 Protobuf Wire Encoder / Minimal Decoder
// ---------------------------------------------------------------------------

/// Official Eclipse Sparkplug B v1.0 `DataType` enum values.
pub mod spb_datatype {
    pub const INT32: u32 = 3;
    pub const INT64: u32 = 4;
    pub const UINT64: u32 = 8;
    pub const FLOAT: u32 = 9;
    pub const DOUBLE: u32 = 10;
    pub const BOOLEAN: u32 = 11;
    pub const STRING: u32 = 12;
}

/// Structured Sparkplug B metric value ready for Protobuf encoding.
#[derive(Clone, Debug, PartialEq)]
pub enum SpbValue {
    Null,
    Int32(i32),
    Int64(i64),
    UInt64(u64),
    Float(f32),
    Double(f64),
    Boolean(bool),
    String(String),
}

impl SpbValue {
    pub fn from_tag_value(val: &TagValue, hint_dt: DataType) -> (u32, Self) {
        match val {
            TagValue::Null => {
                let dt = match hint_dt {
                    DataType::Bool => spb_datatype::BOOLEAN,
                    DataType::I32 => spb_datatype::INT32,
                    DataType::I64 => spb_datatype::INT64,
                    DataType::F32 => spb_datatype::FLOAT,
                    DataType::Str => spb_datatype::STRING,
                    DataType::F64 | DataType::Null => spb_datatype::DOUBLE,
                };
                (dt, Self::Null)
            }
            TagValue::Bool(b) => (spb_datatype::BOOLEAN, Self::Boolean(*b)),
            TagValue::I32(v) => (spb_datatype::INT32, Self::Int32(*v)),
            TagValue::I64(v) => (spb_datatype::INT64, Self::Int64(*v)),
            TagValue::F32(v) => (spb_datatype::FLOAT, Self::Float(*v)),
            TagValue::F64(v) => (spb_datatype::DOUBLE, Self::Double(*v)),
            TagValue::Str(s) => (spb_datatype::STRING, Self::String(s.as_ref().to_string())),
        }
    }
}

/// One Eclipse Sparkplug B `Payload.Metric`.
#[derive(Clone, Debug, PartialEq)]
pub struct SpbMetric {
    pub name: Option<String>,
    pub alias: Option<u64>,
    pub timestamp_ms: Option<u64>,
    pub datatype: u32,
    pub value: SpbValue,
}

/// One Eclipse Sparkplug B `Payload`.
#[derive(Clone, Debug, PartialEq)]
pub struct SpbPayload {
    pub timestamp_ms: u64,
    pub seq: Option<u64>,
    pub metrics: Vec<SpbMetric>,
}

fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push(((val as u8) & 0x7F) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

fn push_pb_tag(buf: &mut Vec<u8>, field_number: u32, wire_type: u8) {
    push_varint(buf, ((field_number as u64) << 3) | u64::from(wire_type));
}

fn push_pb_string(buf: &mut Vec<u8>, field_number: u32, s: &str) {
    push_pb_tag(buf, field_number, 2);
    push_varint(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

fn push_pb_bytes(buf: &mut Vec<u8>, field_number: u32, data: &[u8]) {
    push_pb_tag(buf, field_number, 2);
    push_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

/// Encode a single [`SpbMetric`] to Sparkplug B Protobuf bytes.
fn encode_spb_metric(m: &SpbMetric) -> Vec<u8> {
    let mut buf = Vec::with_capacity(48);
    if let Some(name) = &m.name {
        push_pb_string(&mut buf, 1, name);
    }
    if let Some(alias) = m.alias {
        push_pb_tag(&mut buf, 2, 0);
        push_varint(&mut buf, alias);
    }
    if let Some(ts) = m.timestamp_ms {
        push_pb_tag(&mut buf, 3, 0);
        push_varint(&mut buf, ts);
    }
    push_pb_tag(&mut buf, 4, 0);
    push_varint(&mut buf, u64::from(m.datatype));

    match &m.value {
        SpbValue::Null => {
            push_pb_tag(&mut buf, 7, 0);
            push_varint(&mut buf, 1);
        }
        SpbValue::Int32(v) => {
            push_pb_tag(&mut buf, 10, 0);
            push_varint(&mut buf, u64::from(*v as u32));
        }
        SpbValue::Int64(v) => {
            push_pb_tag(&mut buf, 11, 0);
            push_varint(&mut buf, *v as u64);
        }
        SpbValue::UInt64(v) => {
            push_pb_tag(&mut buf, 11, 0);
            push_varint(&mut buf, *v);
        }
        SpbValue::Float(v) => {
            push_pb_tag(&mut buf, 12, 5);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        SpbValue::Double(v) => {
            push_pb_tag(&mut buf, 13, 1);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        SpbValue::Boolean(b) => {
            push_pb_tag(&mut buf, 14, 0);
            push_varint(&mut buf, u64::from(*b));
        }
        SpbValue::String(s) => {
            push_pb_string(&mut buf, 15, s);
        }
    }
    buf
}

/// Encode an [`SpbPayload`] into wire-exact Eclipse Sparkplug B v1.0 Protobuf bytes.
pub fn encode_spb_payload(payload: &SpbPayload) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + payload.metrics.len() * 48);
    // field 1: uint64 timestamp
    push_pb_tag(&mut buf, 1, 0);
    push_varint(&mut buf, payload.timestamp_ms);
    // field 2: repeated Metric metrics
    for metric in &payload.metrics {
        let encoded_metric = encode_spb_metric(metric);
        push_pb_bytes(&mut buf, 2, &encoded_metric);
    }
    // field 3: uint64 seq (present on NBIRTH/NDATA, omitted on NDEATH)
    if let Some(seq) = payload.seq {
        push_pb_tag(&mut buf, 3, 0);
        push_varint(&mut buf, seq);
    }
    buf
}

fn read_pb_varint(slice: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut result = 0u64;
    let mut shift = 0u32;
    while *pos < slice.len() {
        let byte = slice[*pos];
        *pos += 1;
        result |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err("protobuf varint overflow".to_string());
        }
    }
    Err("truncated protobuf varint".to_string())
}

fn skip_pb_field(slice: &[u8], pos: &mut usize, wire_type: u8) -> Result<(), String> {
    match wire_type {
        0 => {
            let _ = read_pb_varint(slice, pos)?;
            Ok(())
        }
        1 => {
            if *pos + 8 > slice.len() {
                return Err("truncated fixed64".to_string());
            }
            *pos += 8;
            Ok(())
        }
        2 => {
            let len = read_pb_varint(slice, pos)? as usize;
            if *pos + len > slice.len() {
                return Err("truncated length-delimited field".to_string());
            }
            *pos += len;
            Ok(())
        }
        5 => {
            if *pos + 4 > slice.len() {
                return Err("truncated fixed32".to_string());
            }
            *pos += 4;
            Ok(())
        }
        other => Err(format!("unsupported protobuf wire type {other}")),
    }
}

fn decode_spb_metric(slice: &[u8]) -> Result<SpbMetric, String> {
    let mut pos = 0;
    let mut name = None;
    let mut alias = None;
    let mut timestamp_ms = None;
    let mut datatype = 0u32;
    let mut is_null = false;
    let mut int_val: Option<u32> = None;
    let mut long_val: Option<u64> = None;
    let mut float_val: Option<f32> = None;
    let mut double_val: Option<f64> = None;
    let mut bool_val: Option<bool> = None;
    let mut str_val: Option<String> = None;

    while pos < slice.len() {
        let tag = read_pb_varint(slice, &mut pos)?;
        let field = (tag >> 3) as u32;
        let wire = (tag & 0x07) as u8;
        match (field, wire) {
            (1, 2) => {
                let len = read_pb_varint(slice, &mut pos)? as usize;
                if pos + len > slice.len() {
                    return Err("truncated metric name".to_string());
                }
                name = Some(
                    std::str::from_utf8(&slice[pos..pos + len])
                        .map_err(|e| e.to_string())?
                        .to_string(),
                );
                pos += len;
            }
            (2, 0) => alias = Some(read_pb_varint(slice, &mut pos)?),
            (3, 0) => timestamp_ms = Some(read_pb_varint(slice, &mut pos)?),
            (4, 0) => datatype = read_pb_varint(slice, &mut pos)? as u32,
            (7, 0) => is_null = read_pb_varint(slice, &mut pos)? != 0,
            (10, 0) => int_val = Some(read_pb_varint(slice, &mut pos)? as u32),
            (11, 0) => long_val = Some(read_pb_varint(slice, &mut pos)?),
            (12, 5) => {
                if pos + 4 > slice.len() {
                    return Err("truncated float_value".to_string());
                }
                float_val = Some(f32::from_le_bytes(
                    slice[pos..pos + 4].try_into().unwrap(),
                ));
                pos += 4;
            }
            (13, 1) => {
                if pos + 8 > slice.len() {
                    return Err("truncated double_value".to_string());
                }
                double_val = Some(f64::from_le_bytes(
                    slice[pos..pos + 8].try_into().unwrap(),
                ));
                pos += 8;
            }
            (14, 0) => bool_val = Some(read_pb_varint(slice, &mut pos)? != 0),
            (15, 2) => {
                let len = read_pb_varint(slice, &mut pos)? as usize;
                if pos + len > slice.len() {
                    return Err("truncated string_value".to_string());
                }
                str_val = Some(
                    std::str::from_utf8(&slice[pos..pos + len])
                        .map_err(|e| e.to_string())?
                        .to_string(),
                );
                pos += len;
            }
            _ => skip_pb_field(slice, &mut pos, wire)?,
        }
    }

    let value = if is_null {
        SpbValue::Null
    } else if let Some(v) = bool_val {
        SpbValue::Boolean(v)
    } else if let Some(v) = double_val {
        SpbValue::Double(v)
    } else if let Some(v) = float_val {
        SpbValue::Float(v)
    } else if let Some(v) = str_val {
        SpbValue::String(v)
    } else if let Some(v) = int_val {
        SpbValue::Int32(v as i32)
    } else if let Some(v) = long_val {
        if datatype == spb_datatype::UINT64 {
            SpbValue::UInt64(v)
        } else {
            SpbValue::Int64(v as i64)
        }
    } else {
        SpbValue::Null
    };

    Ok(SpbMetric {
        name,
        alias,
        timestamp_ms,
        datatype,
        value,
    })
}

/// Decode an Eclipse Sparkplug B v1.0 Protobuf payload (used for `NCMD` handling & verification).
pub fn decode_spb_payload(slice: &[u8]) -> Result<SpbPayload, String> {
    let mut pos = 0;
    let mut timestamp_ms = 0u64;
    let mut seq = None;
    let mut metrics = Vec::new();

    while pos < slice.len() {
        let tag = read_pb_varint(slice, &mut pos)?;
        let field = (tag >> 3) as u32;
        let wire = (tag & 0x07) as u8;
        match (field, wire) {
            (1, 0) => timestamp_ms = read_pb_varint(slice, &mut pos)?,
            (2, 2) => {
                let len = read_pb_varint(slice, &mut pos)? as usize;
                if pos + len > slice.len() {
                    return Err("truncated metric bytes".to_string());
                }
                metrics.push(decode_spb_metric(&slice[pos..pos + len])?);
                pos += len;
            }
            (3, 0) => seq = Some(read_pb_varint(slice, &mut pos)?),
            _ => skip_pb_field(slice, &mut pos, wire)?,
        }
    }

    Ok(SpbPayload {
        timestamp_ms,
        seq,
        metrics,
    })
}

/// Build an Eclipse Sparkplug B `NDEATH` payload carrying the mandatory `bdSeq` metric.
pub fn build_spb_ndeath_payload(bd_seq: u64, now_ms: u64) -> Vec<u8> {
    encode_spb_payload(&SpbPayload {
        timestamp_ms: now_ms,
        seq: None,
        metrics: vec![SpbMetric {
            name: Some("bdSeq".to_string()),
            alias: None,
            timestamp_ms: Some(now_ms),
            datatype: spb_datatype::UINT64,
            value: SpbValue::UInt64(bd_seq),
        }],
    })
}

/// Build an Eclipse Sparkplug B `NBIRTH` payload (`seq = 0`) containing `bdSeq`,
/// `Node Control/Rebirth`, and all active tags in `state`.
pub fn build_spb_nbirth_payload(state: &CollectorState, bd_seq: u64, now_ms: u64) -> (Vec<u8>, usize) {
    let scan_limit = state.tag_engine.tag_count().max(1);
    let all_tags = state.tag_engine.browse_prefix("", scan_limit);
    let mut metrics = Vec::with_capacity(all_tags.len() + 2);

    metrics.push(SpbMetric {
        name: Some("bdSeq".to_string()),
        alias: None,
        timestamp_ms: Some(now_ms),
        datatype: spb_datatype::UINT64,
        value: SpbValue::UInt64(bd_seq),
    });
    metrics.push(SpbMetric {
        name: Some("Node Control/Rebirth".to_string()),
        alias: None,
        timestamp_ms: Some(now_ms),
        datatype: spb_datatype::BOOLEAN,
        value: SpbValue::Boolean(false),
    });

    for (tag_id, path) in all_tags {
        let mem_meta = state.memory_tags.get_by_id(tag_id);
        if mem_meta.as_ref().map(|m| m.disabled).unwrap_or(false) {
            continue;
        }
        let hint_dt = mem_meta
            .as_ref()
            .map(|m| m.data_type)
            .or_else(|| state.tag_engine.tag_data_type(tag_id))
            .unwrap_or(DataType::F64);
        let (val, ts_ms) = match state.tag_engine.read(tag_id) {
            Some(vtq) => (
                vtq.value,
                if vtq.timestamp_ns > 0 {
                    (vtq.timestamp_ns / 1_000_000) as u64
                } else {
                    now_ms
                },
            ),
            None => (TagValue::Null, now_ms),
        };
        let (datatype, spb_val) = SpbValue::from_tag_value(&val, hint_dt);
        metrics.push(SpbMetric {
            name: Some(path),
            alias: Some(u64::from(tag_id.raw())),
            timestamp_ms: Some(ts_ms),
            datatype,
            value: spb_val,
        });
    }

    let count = metrics.len();
    let bytes = encode_spb_payload(&SpbPayload {
        timestamp_ms: now_ms,
        seq: Some(0),
        metrics,
    });
    (bytes, count)
}

fn ncmd_requests_rebirth(payload_bytes: &[u8]) -> bool {
    let Ok(payload) = decode_spb_payload(payload_bytes) else {
        return false;
    };
    payload.metrics.iter().any(|m| {
        m.name
            .as_deref()
            .is_some_and(|n| n.eq_ignore_ascii_case("Node Control/Rebirth"))
            && matches!(m.value, SpbValue::Boolean(true))
    })
}

// ---------------------------------------------------------------------------
// Minimal Zero-Dep Async MQTT 3.1.1 Packet Codec
// ---------------------------------------------------------------------------

fn encode_mqtt_remaining_len(buf: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if len == 0 {
            break;
        }
    }
}

fn push_mqtt_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    let len = data.len().min(u16::MAX as usize) as u16;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&data[..usize::from(len)]);
}

fn push_mqtt_str(buf: &mut Vec<u8>, s: &str) {
    push_mqtt_bytes(buf, s.as_bytes());
}

struct MqttConnectPacket<'a> {
    client_id: &'a str,
    keep_alive_secs: u16,
    username: Option<&'a str>,
    password: Option<&'a str>,
    will: Option<(&'a str, &'a [u8], u8, bool)>,
}

fn encode_mqtt_connect(pkt: &MqttConnectPacket<'_>) -> Vec<u8> {
    let mut body = Vec::with_capacity(128);
    push_mqtt_str(&mut body, "MQTT");
    body.push(4); // MQTT 3.1.1 protocol level

    let mut flags = 0x02u8; // CleanSession = 1
    if let Some((_, _, will_qos, will_retain)) = pkt.will {
        flags |= 0x04; // Will Flag
        flags |= (will_qos.min(1) & 0x03) << 3;
        if will_retain {
            flags |= 0x20;
        }
    }
    if pkt.username.is_some() {
        flags |= 0x80;
    }
    if pkt.password.is_some() {
        flags |= 0x40;
    }
    body.push(flags);
    body.extend_from_slice(&pkt.keep_alive_secs.to_be_bytes());

    push_mqtt_str(&mut body, pkt.client_id);
    if let Some((will_topic, will_payload, _, _)) = pkt.will {
        push_mqtt_str(&mut body, will_topic);
        push_mqtt_bytes(&mut body, will_payload);
    }
    if let Some(u) = pkt.username {
        push_mqtt_str(&mut body, u);
    }
    if let Some(p) = pkt.password {
        push_mqtt_str(&mut body, p);
    }

    let mut out = Vec::with_capacity(5 + body.len());
    out.push(0x10); // CONNECT
    encode_mqtt_remaining_len(&mut out, body.len());
    out.extend_from_slice(&body);
    out
}

fn encode_mqtt_publish(
    topic: &str,
    payload: &[u8],
    qos: u8,
    retain: bool,
    packet_id: Option<u16>,
) -> Vec<u8> {
    let qos = qos.min(1);
    let mut header_flags = 0x30u8 | (qos << 1);
    if retain {
        header_flags |= 0x01;
    }

    let mut body = Vec::with_capacity(2 + topic.len() + 2 + payload.len());
    push_mqtt_str(&mut body, topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.unwrap_or(1).to_be_bytes());
    }
    body.extend_from_slice(payload);

    let mut out = Vec::with_capacity(5 + body.len());
    out.push(header_flags);
    encode_mqtt_remaining_len(&mut out, body.len());
    out.extend_from_slice(&body);
    out
}

fn encode_mqtt_subscribe(packet_id: u16, topic_filter: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(2 + 2 + topic_filter.len() + 1);
    body.extend_from_slice(&packet_id.to_be_bytes());
    push_mqtt_str(&mut body, topic_filter);
    body.push(qos.min(1));

    let mut out = Vec::with_capacity(5 + body.len());
    out.push(0x82); // SUBSCRIBE (required flags 0010)
    encode_mqtt_remaining_len(&mut out, body.len());
    out.extend_from_slice(&body);
    out
}

fn encode_mqtt_puback(packet_id: u16) -> [u8; 4] {
    let id = packet_id.to_be_bytes();
    [0x40, 0x02, id[0], id[1]]
}

#[derive(Debug)]
enum MqttIncoming {
    ConnAck { return_code: u8 },
    Publish {
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        packet_id: Option<u16>,
    },
    PubAck { packet_id: u16 },
    SubAck { packet_id: u16 },
    PingResp,
    Other,
}

async fn read_mqtt_packet<R: AsyncRead + Unpin>(reader: &mut R) -> Result<MqttIncoming, String> {
    let mut first = [0u8; 1];
    reader
        .read_exact(&mut first)
        .await
        .map_err(|e| format!("mqtt read header failed: {e}"))?;
    let packet_type = first[0] >> 4;
    let flags = first[0] & 0x0F;

    let mut multiplier = 1usize;
    let mut remaining_len = 0usize;
    let mut digits = 0usize;
    loop {
        let mut b = [0u8; 1];
        reader
            .read_exact(&mut b)
            .await
            .map_err(|e| format!("mqtt read remaining length failed: {e}"))?;
        remaining_len += usize::from(b[0] & 0x7F) * multiplier;
        digits += 1;
        if b[0] & 0x80 == 0 {
            break;
        }
        if digits >= 4 {
            return Err("malformed MQTT remaining length (>4 bytes)".to_string());
        }
        multiplier *= 128;
    }

    if remaining_len > 8 * 1024 * 1024 {
        return Err(format!("MQTT packet too large ({remaining_len} bytes)"));
    }
    let mut body = vec![0u8; remaining_len];
    if remaining_len > 0 {
        reader
            .read_exact(&mut body)
            .await
            .map_err(|e| format!("mqtt read body failed: {e}"))?;
    }

    match packet_type {
        2 => {
            if body.len() < 2 {
                return Err("truncated CONNACK".to_string());
            }
            Ok(MqttIncoming::ConnAck {
                return_code: body[1],
            })
        }
        3 => {
            if body.len() < 2 {
                return Err("truncated PUBLISH".to_string());
            }
            let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
            if 2 + topic_len > body.len() {
                return Err("truncated PUBLISH topic".to_string());
            }
            let topic = std::str::from_utf8(&body[2..2 + topic_len])
                .map_err(|e| format!("invalid UTF-8 PUBLISH topic: {e}"))?
                .to_string();
            let qos = (flags >> 1) & 0x03;
            let mut cursor = 2 + topic_len;
            let packet_id = if qos > 0 {
                if cursor + 2 > body.len() {
                    return Err("truncated PUBLISH packet_id".to_string());
                }
                let id = u16::from_be_bytes([body[cursor], body[cursor + 1]]);
                cursor += 2;
                Some(id)
            } else {
                None
            };
            Ok(MqttIncoming::Publish {
                topic,
                payload: body[cursor..].to_vec(),
                qos,
                packet_id,
            })
        }
        4 => {
            if body.len() < 2 {
                return Err("truncated PUBACK".to_string());
            }
            Ok(MqttIncoming::PubAck {
                packet_id: u16::from_be_bytes([body[0], body[1]]),
            })
        }
        9 => {
            if body.len() < 2 {
                return Err("truncated SUBACK".to_string());
            }
            Ok(MqttIncoming::SubAck {
                packet_id: u16::from_be_bytes([body[0], body[1]]),
            })
        }
        13 => Ok(MqttIncoming::PingResp),
        _ => Ok(MqttIncoming::Other),
    }
}

struct DecodedDeltaItem {
    tag_id: TagId,
    path: String,
    data_type: DataType,
    value: TagValue,
    quality: Quality,
    timestamp_ms: u64,
}

fn decode_hub_frame(state: &CollectorState, frame: &Bytes) -> Vec<DecodedDeltaItem> {
    if frame.len() < HEADER_LEN {
        return Vec::new();
    }
    let frame_type = frame[3];
    let mut items = Vec::new();

    match frame_type {
        FRAME_TYPE_TAG_DELTA_BATCH => {
            if let Ok(events) = decode_delta_batch(frame) {
                for ev in events {
                    let Some(path) = state.tag_engine.resolve(ev.tag_id) else {
                        continue;
                    };
                    if state
                        .memory_tags
                        .get_by_id(ev.tag_id)
                        .is_some_and(|m| m.disabled)
                    {
                        continue;
                    }
                    let val = match ev.data_type {
                        DataType::Null => TagValue::Null,
                        DataType::Bool => TagValue::Bool(ev.value_bits != 0),
                        DataType::I32 => TagValue::I32(ev.value_bits as i32),
                        DataType::I64 => TagValue::I64(ev.value_bits as i64),
                        DataType::F32 => TagValue::F32(f32::from_bits(ev.value_bits as u32)),
                        DataType::F64 => TagValue::F64(f64::from_bits(ev.value_bits)),
                        DataType::Str => continue,
                    };
                    items.push(DecodedDeltaItem {
                        tag_id: ev.tag_id,
                        path,
                        data_type: ev.data_type,
                        value: val,
                        quality: ev.quality,
                        timestamp_ms: if ev.timestamp_ns > 0 {
                            (ev.timestamp_ns / 1_000_000) as u64
                        } else {
                            Utc::now().timestamp_millis().max(0) as u64
                        },
                    });
                }
            }
        }
        FRAME_TYPE_TAG_STRING_DELTA_BATCH => {
            if let Ok(entries) = decode_string_delta_batch(frame) {
                for entry in entries {
                    let Some(path) = state.tag_engine.resolve(entry.tag_id) else {
                        continue;
                    };
                    if state
                        .memory_tags
                        .get_by_id(entry.tag_id)
                        .is_some_and(|m| m.disabled)
                    {
                        continue;
                    }
                    items.push(DecodedDeltaItem {
                        tag_id: entry.tag_id,
                        path,
                        data_type: DataType::Str,
                        value: TagValue::Str(entry.value),
                        quality: entry.quality,
                        timestamp_ms: if entry.timestamp_ns > 0 {
                            (entry.timestamp_ns / 1_000_000) as u64
                        } else {
                            Utc::now().timestamp_millis().max(0) as u64
                        },
                    });
                }
            }
        }
        _ => {}
    }

    items
}

fn tag_value_to_json(val: &TagValue) -> serde_json::Value {
    match val {
        TagValue::Null => serde_json::Value::Null,
        TagValue::Bool(b) => serde_json::json!(b),
        TagValue::I32(v) => serde_json::json!(v),
        TagValue::I64(v) => serde_json::json!(v),
        TagValue::F32(v) => serde_json::json!(v),
        TagValue::F64(v) => serde_json::json!(v),
        TagValue::Str(s) => serde_json::json!(s.as_ref()),
    }
}

fn data_type_label(dt: DataType) -> &'static str {
    match dt {
        DataType::Null => "null",
        DataType::Bool => "bool",
        DataType::I32 => "i32",
        DataType::I64 => "i64",
        DataType::F32 => "f32",
        DataType::F64 => "f64",
        DataType::Str => "str",
    }
}

/// Spawn the resilient background northbound MQTT / Sparkplug B publisher task.
pub fn spawn_mqtt_bridge(
    state: CollectorState,
    config: MqttBridgeConfig,
) -> tokio::task::JoinHandle<()> {
    let parsed = match parse_mqtt_broker_url(&config.broker_url) {
        Ok(p) => p,
        Err(err) => {
            warn!(broker = %config.broker_url, %err, "invalid MQTT broker configuration");
            *state.mqtt_bridge_status.write() = Some(MqttBridgeStatus {
                connected: false,
                broker_url: config.broker_url.clone(),
                format: config.format.as_str().to_string(),
                client_id: config.client_id.clone(),
                topic_root: String::new(),
                messages_published: 0,
                metrics_published: 0,
                publish_errors: 1,
                births_sent: 0,
                bd_seq: 0,
                last_error: Some(err),
            });
            return tokio::spawn(async {});
        }
    };

    let client_id = if config.client_id.trim().is_empty() {
        format!(
            "suremimi-{}",
            sanitize_topic_segment(&state.identity.instance_id, "edge")
        )
    } else {
        config.client_id.trim().to_string()
    };

    let site_seg = sanitize_topic_segment(&state.identity.site, "default");
    let node_seg = sanitize_topic_segment(&state.identity.instance_id, "mimi-edge-01");

    let topic_prefix = if config.topic_prefix.trim().is_empty() {
        format!("suremimi/{site_seg}")
    } else {
        config.topic_prefix.trim().trim_end_matches('/').to_string()
    };

    let group_id = if config.group_id.trim().is_empty() {
        site_seg
    } else {
        sanitize_topic_segment(&config.group_id, "default")
    };
    let edge_node_id = if config.edge_node_id.trim().is_empty() {
        node_seg
    } else {
        sanitize_topic_segment(&config.edge_node_id, "mimi-edge-01")
    };

    let topic_root = match config.format {
        MqttPayloadFormat::Json => topic_prefix.clone(),
        MqttPayloadFormat::SparkplugB => {
            format!("{SPARKPLUG_NAMESPACE}/{group_id}/+/{edge_node_id}")
        }
    };

    let username = config.username.clone().or_else(|| parsed.username.clone());
    let password = config.password.clone().or_else(|| parsed.password.clone());
    let qos = config.qos.min(1);
    let retain = config.retain;
    let keep_alive_secs = config.keep_alive_secs.max(5);
    let min_backoff = config.reconnect_min_ms.max(200);
    let max_backoff = config.reconnect_max_ms.max(min_backoff);

    *state.mqtt_bridge_status.write() = Some(MqttBridgeStatus {
        connected: false,
        broker_url: parsed.sanitized_url.clone(),
        format: config.format.as_str().to_string(),
        client_id: client_id.clone(),
        topic_root: topic_root.clone(),
        messages_published: 0,
        metrics_published: 0,
        publish_errors: 0,
        births_sent: 0,
        bd_seq: 0,
        last_error: None,
    });

    tokio::spawn(async move {
        let mut backoff_ms = min_backoff;
        let mut bd_seq: u64 = 0;

        loop {
            let addr = if parsed.host.contains(':') {
                format!("[{}]:{}", parsed.host, parsed.port)
            } else {
                format!("{}:{}", parsed.host, parsed.port)
            };

            let connect_res = timeout(Duration::from_secs(10), TcpStream::connect(&addr)).await;
            let mut stream = match connect_res {
                Ok(Ok(s)) => {
                    let _ = s.set_nodelay(true);
                    s
                }
                Ok(Err(err)) => {
                    let msg = format!("TCP connect to {addr} failed: {err}");
                    update_mqtt_error(&state, msg);
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
                    continue;
                }
                Err(_) => {
                    let msg = format!("TCP connect to {addr} timed out");
                    update_mqtt_error(&state, msg);
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
                    continue;
                }
            };

            let session_res = run_mqtt_session(
                &state,
                &mut stream,
                &client_id,
                username.as_deref(),
                password.as_deref(),
                config.format,
                &topic_prefix,
                &group_id,
                &edge_node_id,
                qos,
                retain,
                keep_alive_secs,
                &mut bd_seq,
            )
            .await;

            match session_res {
                Ok(()) => {
                    backoff_ms = min_backoff;
                }
                Err(err) => {
                    warn!(broker = %parsed.sanitized_url, %err, "northbound MQTT session disconnected");
                    update_mqtt_error(&state, err);
                }
            }

            if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                st.connected = false;
            }
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = (backoff_ms.saturating_mul(2)).min(max_backoff);
        }
    })
}

fn update_mqtt_error(state: &CollectorState, msg: String) {
    if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
        st.connected = false;
        st.publish_errors = st.publish_errors.saturating_add(1);
        st.last_error = Some(msg);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_mqtt_session<S: AsyncRead + AsyncWrite + Unpin>(
    state: &CollectorState,
    stream: &mut S,
    client_id: &str,
    username: Option<&str>,
    password: Option<&str>,
    format: MqttPayloadFormat,
    topic_prefix: &str,
    group_id: &str,
    edge_node_id: &str,
    qos: u8,
    retain: bool,
    keep_alive_secs: u16,
    bd_seq: &mut u64,
) -> Result<(), String> {
    let now_ms = Utc::now().timestamp_millis().max(0) as u64;
    let current_bd_seq = *bd_seq;
    *bd_seq = bd_seq.wrapping_add(1) & 0xFF;

    let (will_topic, will_payload, will_retain) = match format {
        MqttPayloadFormat::Json => (
            format!("{topic_prefix}/_status/{edge_node_id}"),
            serde_json::json!({
                "online": false,
                "instance_id": state.identity.instance_id,
                "site": state.identity.site,
                "timestamp_ms": now_ms,
            })
            .to_string()
            .into_bytes(),
            true,
        ),
        MqttPayloadFormat::SparkplugB => (
            format!("{SPARKPLUG_NAMESPACE}/{group_id}/NDEATH/{edge_node_id}"),
            build_spb_ndeath_payload(current_bd_seq, now_ms),
            false,
        ),
    };

    // 1. MQTT CONNECT
    let connect_pkt = encode_mqtt_connect(&MqttConnectPacket {
        client_id,
        keep_alive_secs,
        username,
        password,
        will: Some((&will_topic, &will_payload, 0, will_retain)),
    });
    stream
        .write_all(&connect_pkt)
        .await
        .map_err(|e| format!("failed to send CONNECT: {e}"))?;

    let connack = timeout(Duration::from_secs(10), read_mqtt_packet(stream))
        .await
        .map_err(|_| "CONNACK timed out".to_string())??;
    match connack {
        MqttIncoming::ConnAck { return_code: 0 } => {}
        MqttIncoming::ConnAck { return_code } => {
            return Err(format!("broker refused CONNECT (CONNACK code {return_code})"));
        }
        other => {
            return Err(format!("expected CONNACK, got {other:?}"));
        }
    }

    let mut next_packet_id: u16 = 1;
    let mut alloc_pkt_id = || {
        let id = next_packet_id;
        next_packet_id = if next_packet_id == u16::MAX {
            1
        } else {
            next_packet_id + 1
        };
        id
    };

    // 2. Register live all-tag subscriber on SubscriptionHub BEFORE sending birth so no COV is missed
    let (hub_client_id, mut hub_rx) = state.subscription_hub.register_client(256);
    state.subscription_hub.subscribe_all(hub_client_id);

    struct HubGuard<'a> {
        state: &'a CollectorState,
        client_id: u64,
    }
    impl Drop for HubGuard<'_> {
        fn drop(&mut self) {
            self.state.subscription_hub.unregister_client(self.client_id);
        }
    }
    let _hub_guard = HubGuard {
        state,
        client_id: hub_client_id,
    };

    let mut spb_seq: u64 = 1;

    // 3. Publish Birth / Online Status (and subscribe to NCMD Rebirth in Sparkplug B mode)
    match format {
        MqttPayloadFormat::Json => {
            let status_topic = format!("{topic_prefix}/_status/{edge_node_id}");
            let status_body = serde_json::json!({
                "online": true,
                "instance_id": state.identity.instance_id,
                "display_name": state.identity.display_name,
                "site": state.identity.site,
                "workshop": state.identity.workshop,
                "version": env!("CARGO_PKG_VERSION"),
                "timestamp_ms": now_ms,
            })
            .to_string();
            let pkt = encode_mqtt_publish(&status_topic, status_body.as_bytes(), 0, true, None);
            stream
                .write_all(&pkt)
                .await
                .map_err(|e| format!("failed to send online status: {e}"))?;

            // Publish initial snapshot of existing initialized tags
            let scan_limit = state.tag_engine.tag_count().max(1);
            let mut init_count = 0u64;
            for (tag_id, path) in state.tag_engine.browse_prefix("", scan_limit) {
                if let Some(vtq) = state.tag_engine.read(tag_id) {
                    if matches!(vtq.value, TagValue::Null) {
                        continue;
                    }
                    let topic = format!("{topic_prefix}/{path}");
                    let payload = serde_json::json!({
                        "path": path,
                        "value": tag_value_to_json(&vtq.value),
                        "data_type": data_type_label(vtq.value.data_type()),
                        "quality": vtq.quality.code(),
                        "quality_good": vtq.quality.is_good(),
                        "timestamp_ms": if vtq.timestamp_ns > 0 { (vtq.timestamp_ns / 1_000_000) as u64 } else { now_ms },
                        "instance_id": state.identity.instance_id,
                    })
                    .to_string();
                    let pkt_id = (qos > 0).then(&mut alloc_pkt_id);
                    let pub_pkt = encode_mqtt_publish(&topic, payload.as_bytes(), qos, retain, pkt_id);
                    stream
                        .write_all(&pub_pkt)
                        .await
                        .map_err(|e| format!("failed to publish initial JSON tag: {e}"))?;
                    init_count += 1;
                }
            }
            if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                st.connected = true;
                st.births_sent = st.births_sent.saturating_add(1);
                st.messages_published = st.messages_published.saturating_add(1 + init_count);
                st.metrics_published = st.metrics_published.saturating_add(init_count);
                st.last_error = None;
            }
        }
        MqttPayloadFormat::SparkplugB => {
            // Subscribe to NCMD so primary SCADA hosts can request Node Control/Rebirth
            let ncmd_topic = format!("{SPARKPLUG_NAMESPACE}/{group_id}/NCMD/{edge_node_id}");
            let sub_id = alloc_pkt_id();
            let sub_pkt = encode_mqtt_subscribe(sub_id, &ncmd_topic, 0);
            stream
                .write_all(&sub_pkt)
                .await
                .map_err(|e| format!("failed to send NCMD SUBSCRIBE: {e}"))?;

            // Publish NBIRTH (seq = 0)
            let nbirth_topic = format!("{SPARKPLUG_NAMESPACE}/{group_id}/NBIRTH/{edge_node_id}");
            let (nbirth_bytes, metric_count) =
                build_spb_nbirth_payload(state, current_bd_seq, now_ms);
            let pkt_id = (qos > 0).then(&mut alloc_pkt_id);
            let pub_pkt = encode_mqtt_publish(&nbirth_topic, &nbirth_bytes, qos, false, pkt_id);
            stream
                .write_all(&pub_pkt)
                .await
                .map_err(|e| format!("failed to send NBIRTH: {e}"))?;
            spb_seq = 1;

            if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                st.connected = true;
                st.births_sent = st.births_sent.saturating_add(1);
                st.bd_seq = current_bd_seq;
                st.messages_published = st.messages_published.saturating_add(1);
                st.metrics_published = st.metrics_published.saturating_add(metric_count as u64);
                st.last_error = None;
            }
        }
    }

    info!(
        format = format.as_str(),
        client_id,
        "northbound MQTT bridge connected"
    );

    // 4. Live streaming loop (HUB COV frames + Broker keepalive PINGREQ + Incoming NCMD)
    let mut ping_interval = tokio::time::interval(Duration::from_secs(
        u64::from((keep_alive_secs / 2).max(3)),
    ));
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await; // consume immediate tick

    let (mut reader, mut writer) = tokio::io::split(stream);

    loop {
        tokio::select! {
            maybe_frame = hub_rx.recv() => {
                let Some(frame) = maybe_frame else {
                    return Ok(());
                };
                let deltas = decode_hub_frame(state, &frame);
                if deltas.is_empty() {
                    continue;
                }

                match format {
                    MqttPayloadFormat::Json => {
                        let count = deltas.len() as u64;
                        for item in deltas {
                            let topic = format!("{topic_prefix}/{}", item.path);
                            let payload = serde_json::json!({
                                "path": item.path,
                                "value": tag_value_to_json(&item.value),
                                "data_type": data_type_label(item.data_type),
                                "quality": item.quality.code(),
                                "quality_good": item.quality.is_good(),
                                "timestamp_ms": item.timestamp_ms,
                                "instance_id": state.identity.instance_id,
                            })
                            .to_string();
                            let pkt_id = (qos > 0).then(&mut alloc_pkt_id);
                            let pub_pkt = encode_mqtt_publish(&topic, payload.as_bytes(), qos, retain, pkt_id);
                            writer
                                .write_all(&pub_pkt)
                                .await
                                .map_err(|e| format!("failed to publish JSON tag delta: {e}"))?;
                        }
                        if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                            st.messages_published = st.messages_published.saturating_add(count);
                            st.metrics_published = st.metrics_published.saturating_add(count);
                        }
                    }
                    MqttPayloadFormat::SparkplugB => {
                        let batch_ts = Utc::now().timestamp_millis().max(0) as u64;
                        let mut metrics = Vec::with_capacity(deltas.len());
                        for item in deltas {
                            let (datatype, spb_val) = SpbValue::from_tag_value(&item.value, item.data_type);
                            metrics.push(SpbMetric {
                                name: Some(item.path),
                                alias: Some(u64::from(item.tag_id.raw())),
                                timestamp_ms: Some(item.timestamp_ms),
                                datatype,
                                value: spb_val,
                            });
                        }
                        let metric_count = metrics.len() as u64;
                        let payload_bytes = encode_spb_payload(&SpbPayload {
                            timestamp_ms: batch_ts,
                            seq: Some(spb_seq),
                            metrics,
                        });
                        spb_seq = (spb_seq + 1) & 0xFF;

                        let ndata_topic = format!("{SPARKPLUG_NAMESPACE}/{group_id}/NDATA/{edge_node_id}");
                        let pkt_id = (qos > 0).then(&mut alloc_pkt_id);
                        let pub_pkt = encode_mqtt_publish(&ndata_topic, &payload_bytes, qos, false, pkt_id);
                        writer
                            .write_all(&pub_pkt)
                            .await
                            .map_err(|e| format!("failed to publish Sparkplug B NDATA: {e}"))?;

                        if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                            st.messages_published = st.messages_published.saturating_add(1);
                            st.metrics_published = st.metrics_published.saturating_add(metric_count);
                        }
                    }
                }
            }

            _ = ping_interval.tick() => {
                writer
                    .write_all(&[0xC0, 0x00]) // PINGREQ
                    .await
                    .map_err(|e| format!("failed to send PINGREQ: {e}"))?;
            }

            pkt_res = read_mqtt_packet(&mut reader) => {
                match pkt_res? {
                    MqttIncoming::Publish { topic, payload, qos: in_qos, packet_id } => {
                        if in_qos == 1 {
                            if let Some(pid) = packet_id {
                                let _ = writer.write_all(&encode_mqtt_puback(pid)).await;
                            }
                        }
                        if format == MqttPayloadFormat::SparkplugB
                            && topic.contains("/NCMD/")
                            && ncmd_requests_rebirth(&payload)
                        {
                            let rebirth_ts = Utc::now().timestamp_millis().max(0) as u64;
                            let rebirth_bd_seq = *bd_seq;
                            *bd_seq = bd_seq.wrapping_add(1) & 0xFF;
                            let nbirth_topic = format!("{SPARKPLUG_NAMESPACE}/{group_id}/NBIRTH/{edge_node_id}");
                            let (nbirth_bytes, metric_count) = build_spb_nbirth_payload(state, rebirth_bd_seq, rebirth_ts);
                            let pkt_id = (qos > 0).then(&mut alloc_pkt_id);
                            let pub_pkt = encode_mqtt_publish(&nbirth_topic, &nbirth_bytes, qos, false, pkt_id);
                            writer
                                .write_all(&pub_pkt)
                                .await
                                .map_err(|e| format!("failed to publish NCMD Rebirth NBIRTH: {e}"))?;
                            spb_seq = 1;
                            if let Some(st) = state.mqtt_bridge_status.write().as_mut() {
                                st.births_sent = st.births_sent.saturating_add(1);
                                st.bd_seq = rebirth_bd_seq;
                                st.messages_published = st.messages_published.saturating_add(1);
                                st.metrics_published = st.metrics_published.saturating_add(metric_count as u64);
                            }
                            info!(bd_seq = rebirth_bd_seq, "processed Sparkplug B NCMD Rebirth");
                        }
                    }
                    MqttIncoming::PubAck { packet_id } => {
                        debug!(packet_id, "received MQTT PUBACK");
                    }
                    MqttIncoming::SubAck { packet_id } => {
                        debug!(packet_id, "received MQTT SUBACK");
                    }
                    MqttIncoming::PingResp | MqttIncoming::Other | MqttIncoming::ConnAck { .. } => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mqtt_broker_urls_and_sanitizes_credentials() {
        let p = parse_mqtt_broker_url("mqtt://alice:secret@10.10.10.50:1884").unwrap();
        assert_eq!(p.host, "10.10.10.50");
        assert_eq!(p.port, 1884);
        assert_eq!(p.username.as_deref(), Some("alice"));
        assert_eq!(p.password.as_deref(), Some("secret"));
        assert_eq!(p.sanitized_url, "mqtt://10.10.10.50:1884");

        let p2 = parse_mqtt_broker_url("127.0.0.1").unwrap();
        assert_eq!(p2.host, "127.0.0.1");
        assert_eq!(p2.port, 1883);
        assert!(p2.username.is_none());

        assert!(parse_mqtt_broker_url("mqtts://broker.example.com:8883").is_err());
    }

    #[test]
    fn sparkplug_b_protobuf_roundtrip_is_exact() {
        let payload = SpbPayload {
            timestamp_ms: 1_766_160_000_123,
            seq: Some(42),
            metrics: vec![
                SpbMetric {
                    name: Some("bdSeq".to_string()),
                    alias: None,
                    timestamp_ms: Some(1_766_160_000_123),
                    datatype: spb_datatype::UINT64,
                    value: SpbValue::UInt64(7),
                },
                SpbMetric {
                    name: Some("Plant/Oven/Zone1/ActTemp".to_string()),
                    alias: Some(101),
                    timestamp_ms: Some(1_766_160_000_123),
                    datatype: spb_datatype::DOUBLE,
                    value: SpbValue::Double(185.75),
                },
                SpbMetric {
                    name: Some("Plant/Conveyor/Running".to_string()),
                    alias: Some(102),
                    timestamp_ms: Some(1_766_160_000_123),
                    datatype: spb_datatype::BOOLEAN,
                    value: SpbValue::Boolean(true),
                },
                SpbMetric {
                    name: Some("Plant/Conveyor/Mode".to_string()),
                    alias: Some(103),
                    timestamp_ms: Some(1_766_160_000_123),
                    datatype: spb_datatype::STRING,
                    value: SpbValue::String("AUTO".to_string()),
                },
                SpbMetric {
                    name: Some("Plant/Counter".to_string()),
                    alias: Some(104),
                    timestamp_ms: Some(1_766_160_000_123),
                    datatype: spb_datatype::INT32,
                    value: SpbValue::Int32(-12),
                },
            ],
        };

        let wire = encode_spb_payload(&payload);
        let decoded = decode_spb_payload(&wire).unwrap();
        assert_eq!(decoded, payload);

        // Rebirth command detection
        let ncmd = encode_spb_payload(&SpbPayload {
            timestamp_ms: 1_766_160_001_000,
            seq: None,
            metrics: vec![SpbMetric {
                name: Some("Node Control/Rebirth".to_string()),
                alias: None,
                timestamp_ms: None,
                datatype: spb_datatype::BOOLEAN,
                value: SpbValue::Boolean(true),
            }],
        });
        assert!(ncmd_requests_rebirth(&ncmd));
    }
}
