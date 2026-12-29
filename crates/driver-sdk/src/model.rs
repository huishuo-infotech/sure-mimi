//! Protocol-agnostic industrial address space, inspection, and data-value models.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use suremimi_core_types::{DataType, Quality, TagId, TagValue, Vtq};

/// Supported southbound industrial protocol families.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtocolKind {
    OpcUa,
    S7CommPlus,
    S7Classic,
    ModbusTcp,
    OpenProtocol,
    Simulator,
}

impl fmt::Display for ProtocolKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OpcUa => f.write_str("opc_ua"),
            Self::S7CommPlus => f.write_str("s7_comm_plus"),
            Self::S7Classic => f.write_str("s7_classic"),
            Self::ModbusTcp => f.write_str("modbus_tcp"),
            Self::OpenProtocol => f.write_str("open_protocol"),
            Self::Simulator => f.write_str("simulator"),
        }
    }
}

/// Authentication configuration for an industrial endpoint.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DriverAuth {
    #[default]
    Anonymous,
    UsernamePassword {
        username: String,
        password: String,
    },
    X509Certificate {
        cert_path: String,
        key_path: String,
    },
}

/// Unified connection configuration shared across all SureMimi drivers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DriverEndpointConfig {
    pub id: String,
    pub name: String,
    pub protocol: ProtocolKind,
    pub endpoint_url: String,
    #[serde(default)]
    pub auth: DriverAuth,
    #[serde(default)]
    pub security_policy: Option<String>,
    #[serde(default)]
    pub security_mode: Option<String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

fn default_timeout_ms() -> u64 {
    5_000
}

impl DriverEndpointConfig {
    /// Construct a minimal anonymous endpoint configuration.
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        protocol: ProtocolKind,
        endpoint_url: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            protocol,
            endpoint_url: endpoint_url.into(),
            auth: DriverAuth::Anonymous,
            security_policy: None,
            security_mode: None,
            timeout_ms: default_timeout_ms(),
            extra: BTreeMap::new(),
        }
    }
}

/// Node classification aligned with OPC UA NodeClass plus PLC container semantics.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum NodeClass {
    Object,
    Variable,
    Method,
    ObjectType,
    VariableType,
    DataType,
    Folder,
    DataBlock,
    Struct,
    Unknown,
}

impl fmt::Display for NodeClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Lightweight node entry returned by hierarchical address space browsing.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AddressNode {
    pub node_id: String,
    pub browse_name: String,
    pub display_name: String,
    pub node_class: NodeClass,
    pub data_type: Option<String>,
    pub has_children: bool,
    pub access_level: Option<String>,
}

/// Directed reference linking two nodes in an industrial address space.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NodeReference {
    pub reference_type: String,
    pub is_forward: bool,
    pub target_node_id: String,
    pub target_browse_name: String,
    pub target_node_class: NodeClass,
}

/// Point-in-time read or RBE subscription update for a single node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DataValueSnapshot {
    pub node_id: String,
    pub value: serde_json::Value,
    pub data_type: String,
    pub quality: String,
    pub status_code: u32,
    pub source_timestamp_ms: i64,
    pub server_timestamp_ms: i64,
}

impl DataValueSnapshot {
    /// Convert this snapshot into a core [`TagValue`].
    pub fn to_tag_value(&self) -> TagValue {
        let dt_lower = self.data_type.to_ascii_lowercase();
        match &self.value {
            serde_json::Value::Null => TagValue::Null,
            serde_json::Value::Bool(b) => TagValue::Bool(*b),
            serde_json::Value::Number(n) => {
                if dt_lower.contains("float") || dt_lower == "f32" {
                    n.as_f64()
                        .map(|v| TagValue::F32(v as f32))
                        .unwrap_or(TagValue::Null)
                } else if dt_lower.contains("double") || dt_lower == "f64" {
                    n.as_f64().map(TagValue::F64).unwrap_or(TagValue::Null)
                } else if dt_lower.contains("int64")
                    || dt_lower.contains("uint64")
                    || dt_lower == "i64"
                {
                    n.as_i64()
                        .or_else(|| n.as_u64().map(|u| u as i64))
                        .or_else(|| n.as_f64().map(|f| f as i64))
                        .map(TagValue::I64)
                        .unwrap_or(TagValue::Null)
                } else if dt_lower.contains("int")
                    || dt_lower.contains("byte")
                    || dt_lower.contains("word")
                    || dt_lower == "i32"
                {
                    if let Some(i) = n.as_i64() {
                        if let Ok(i32_val) = i32::try_from(i) {
                            TagValue::I32(i32_val)
                        } else {
                            TagValue::I64(i)
                        }
                    } else if let Some(u) = n.as_u64() {
                        if let Ok(i32_val) = i32::try_from(u) {
                            TagValue::I32(i32_val)
                        } else {
                            TagValue::I64(u as i64)
                        }
                    } else {
                        n.as_f64().map(TagValue::F64).unwrap_or(TagValue::Null)
                    }
                } else if let Some(i) = n.as_i64() {
                    if let Ok(i32_val) = i32::try_from(i) {
                        TagValue::I32(i32_val)
                    } else {
                        TagValue::I64(i)
                    }
                } else if let Some(f) = n.as_f64() {
                    TagValue::F64(f)
                } else {
                    TagValue::Null
                }
            }
            serde_json::Value::String(s) => TagValue::Str(Arc::from(s.as_str())),
            other => TagValue::Str(Arc::from(other.to_string())),
        }
    }

    /// Map OPC UA 32-bit status code (or quality text) into core [`Quality`].
    pub fn to_quality(&self) -> Quality {
        opcua_status_code_to_quality(self.status_code)
    }

    /// Convert to a core [`Vtq`] snapshot.
    pub fn to_vtq(&self, tag_id: TagId, version: u32) -> Vtq {
        Vtq {
            tag_id,
            value: self.to_tag_value(),
            timestamp_ns: self.source_timestamp_ms.saturating_mul(1_000_000),
            quality: self.to_quality(),
            version,
        }
    }

    /// Build a snapshot from a core [`TagValue`] and [`Quality`].
    pub fn from_tag_value(
        node_id: impl Into<String>,
        value: &TagValue,
        quality: Quality,
        timestamp_ms: i64,
    ) -> Self {
        let (json_val, data_type) = match value {
            TagValue::Null => (serde_json::Value::Null, "Null"),
            TagValue::Bool(b) => (serde_json::Value::Bool(*b), "Boolean"),
            TagValue::I32(v) => (serde_json::json!(v), "Int32"),
            TagValue::I64(v) => (serde_json::json!(v), "Int64"),
            TagValue::F32(v) => (serde_json::json!(v), "Float"),
            TagValue::F64(v) => (serde_json::json!(v), "Double"),
            TagValue::Str(s) => (serde_json::Value::String(s.to_string()), "String"),
        };
        let status_code = quality_to_opcua_status_code(quality);
        Self {
            node_id: node_id.into(),
            value: json_val,
            data_type: data_type.to_string(),
            quality: quality.to_string(),
            status_code,
            source_timestamp_ms: timestamp_ms,
            server_timestamp_ms: timestamp_ms,
        }
    }

    /// Map the snapshot's data type name to a core [`DataType`].
    pub fn core_data_type(&self) -> DataType {
        self.to_tag_value().data_type()
    }
}

/// Convert an OPC UA 32-bit status code into a compact [`Quality`].
///
/// OPC UA top 2 severity bits:
/// - `0x0000_0000` => Good
/// - `0x4000_0000` => Uncertain
/// - `0x8000_0000` => Bad
pub fn opcua_status_code_to_quality(status_code: u32) -> Quality {
    const SEVERITY_MASK: u32 = 0xC000_0000;
    const UNCERTAIN_MASK: u32 = 0x4000_0000;
    const BAD_MASK: u32 = 0x8000_0000;

    match status_code & SEVERITY_MASK {
        0 => Quality::GOOD,
        UNCERTAIN_MASK => {
            // 0x4092_0000 = UncertainInitialValue
            if (status_code & 0xFFFF_0000) == 0x4092_0000 {
                Quality::UNCERTAIN_INITIAL
            } else if (status_code & 0xFFFF_0000) == 0x4090_0000 {
                Quality::UNCERTAIN_LAST_USABLE
            } else {
                Quality::UNCERTAIN
            }
        }
        BAD_MASK => {
            // 0x8031_0000 = BadNoCommunication, 0x800A_0000 = BadTimeout
            let hi = status_code & 0xFFFF_0000;
            if hi == 0x8031_0000 || hi == 0x800A_0000 || hi == 0x8005_0000 {
                Quality::BAD_COMM_FAILURE
            } else if hi == 0x8074_0000 {
                Quality::BAD_TYPE_MISMATCH
            } else if hi == 0x8089_0000 {
                Quality::BAD_CONFIG_ERROR
            } else {
                Quality::BAD
            }
        }
        _ => Quality::BAD,
    }
}

/// Convert a core [`Quality`] to a canonical OPC UA 32-bit status code.
pub fn quality_to_opcua_status_code(quality: Quality) -> u32 {
    if quality.is_good() {
        0x0000_0000
    } else if quality.is_uncertain() {
        match quality {
            Quality::UNCERTAIN_INITIAL => 0x4092_0000,
            Quality::UNCERTAIN_LAST_USABLE => 0x4090_0000,
            _ => 0x4000_0000,
        }
    } else {
        match quality {
            Quality::BAD_COMM_FAILURE => 0x8031_0000,
            Quality::BAD_TYPE_MISMATCH => 0x8074_0000,
            Quality::BAD_CONFIG_ERROR => 0x8089_0000,
            _ => 0x8000_0000,
        }
    }
}

/// Detailed OPC UA-grade inspection snapshot for a single node (Attributes + References + Value).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NodeInspectorSnapshot {
    pub node_id: String,
    pub browse_name: String,
    pub display_name: String,
    pub node_class: NodeClass,
    pub data_type: Option<String>,
    pub access_level: Option<String>,
    pub type_definition: Option<String>,
    pub browse_path: String,
    pub current_value: Option<DataValueSnapshot>,
    pub attributes: Vec<(String, String)>,
    pub references: Vec<NodeReference>,
}

/// Live health and telemetry status of a southbound driver instance.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DriverHealth {
    pub connected: bool,
    pub protocol: ProtocolKind,
    pub endpoint_url: String,
    pub latency_ms: Option<u64>,
    pub active_subscriptions: usize,
    pub last_error: Option<String>,
}
