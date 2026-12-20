//! Declarative Git-first configuration schemas for SureMimi projects, UDTs, tags, and devices.

use crate::{DataType, RuntimeConfig, TagOverride, TagValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Deadband mode applied by RBE filtering in the tag engine.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum DeadbandMode {
    /// Emit on any change of value or quality.
    #[default]
    None = 0,
    /// Emit when `|new - last_emitted| >= deadband_value`.
    Absolute = 1,
    /// Emit when `|new - last_emitted| >= |last_emitted| * (deadband_value / 100.0)`.
    Percent = 2,
}

impl DeadbandMode {
    #[inline(always)]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Absolute,
            2 => Self::Percent,
            _ => Self::None,
        }
    }
}

/// Polling / subscription scan class definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScanClassConfig {
    pub name: String,
    pub interval_ms: u32,
    #[serde(default = "default_scan_mode")]
    pub mode: String,
}

fn default_scan_mode() -> String {
    "subscription_or_poll".to_string()
}

/// Southbound device / PLC connection definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeviceConfig {
    pub name: String,
    /// Driver key: `s7plus` | `opcua` | `modbus` | `sim`
    pub driver: String,
    pub endpoint: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

fn default_true() -> bool {
    true
}

/// Member field inside a User-Defined Type (UDT).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UdtMember {
    pub name: String,
    pub data_type: DataType,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub deadband_mode: DeadbandMode,
    #[serde(default)]
    pub deadband_value: f32,
    #[serde(default = "default_scan_class")]
    pub scan_class: String,
    #[serde(default)]
    pub source_address_template: Option<String>,
    #[serde(default)]
    pub expression: Option<String>,
    #[serde(default)]
    pub writable: bool,
    #[serde(default)]
    pub history_enabled: bool,
    /// Optional explicit historian destination (TDengine super-table or QuestDB/InfluxDB measurement).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    /// Optional per-member metadata tags attached when archiving to time-series sinks.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
}

fn default_scan_class() -> String {
    "default_1000ms".to_string()
}

/// Reusable User-Defined Type template (e.g. `WeldRobot`, `TorqueSpindle`, `PressMachine`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UdtDefinition {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub parameters: Vec<String>,
    /// Optional default historian target inherited by all members of this UDT.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    /// Optional default metadata tags inherited by all instances/members of this UDT.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
    pub members: Vec<UdtMember>,
}

/// Concrete instantiation of a UDT at a UNS base path.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UdtInstanceConfig {
    pub base_path: String,
    pub udt_name: String,
    #[serde(default)]
    pub device: Option<String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, String>,
    /// Optional per-instance historian target overriding the UDT default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    /// Optional per-instance metadata tags (merged over UDT tags; supports `{{param}}` templates).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
}

/// Standalone or expanded concrete tag definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TagDefinition {
    pub path: String,
    pub data_type: DataType,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub deadband_mode: DeadbandMode,
    #[serde(default)]
    pub deadband_value: f32,
    #[serde(default = "default_scan_class")]
    pub scan_class: String,
    #[serde(default)]
    pub device: Option<String>,
    #[serde(default)]
    pub source_address: Option<String>,
    #[serde(default)]
    pub expression: Option<String>,
    #[serde(default)]
    pub writable: bool,
    #[serde(default)]
    pub history_enabled: bool,
    /// Optional explicit historian target (TDengine super-table or QuestDB/InfluxDB measurement).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    /// Optional metadata tags forwarded to time-series sinks (TDengine `TAGS` / ILP tags).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
    /// Populated during UDT expansion: parent entity UNS base path (used for wide super-table sub-tables).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_path: Option<String>,
    /// Populated during UDT expansion: UDT member field name (used as wide super-table column key).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member_name: Option<String>,
    /// Populated during UDT expansion: originating UDT type name (used for `match_udt` routing).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub udt_name: Option<String>,
    #[serde(default)]
    pub initial_value: Option<TagValue>,
}

/// Root declarative SureMimi project configuration (Git-YAML & SQLite bidirectional model).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProjectConfig {
    pub name: String,
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default)]
    pub description: Option<String>,
    /// Optional active profile names applied while loading this effective project.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_profiles: Vec<String>,
    /// Declarative runtime configuration (`runtime.yaml` or embedded in `project.yaml`).
    #[serde(default, skip_serializing_if = "RuntimeConfig::is_empty")]
    pub runtime: RuntimeConfig,
    #[serde(default)]
    pub scan_classes: Vec<ScanClassConfig>,
    #[serde(default)]
    pub devices: Vec<DeviceConfig>,
    #[serde(default)]
    pub udts: Vec<UdtDefinition>,
    #[serde(default)]
    pub udt_instances: Vec<UdtInstanceConfig>,
    #[serde(default)]
    pub tags: Vec<TagDefinition>,
    /// Optional post-expansion tag overrides injected by active profiles (`tags_override`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tag_overrides: BTreeMap<String, TagOverride>,
}

fn default_version() -> String {
    "0.1.0".to_string()
}

impl Default for ProjectConfig {
    fn default() -> Self {
        Self {
            name: "suremimi-project".to_string(),
            version: default_version(),
            description: None,
            active_profiles: Vec::new(),
            runtime: RuntimeConfig::default(),
            scan_classes: vec![
                ScanClassConfig {
                    name: "fast_100ms".to_string(),
                    interval_ms: 100,
                    mode: default_scan_mode(),
                },
                ScanClassConfig {
                    name: "default_1000ms".to_string(),
                    interval_ms: 1000,
                    mode: default_scan_mode(),
                },
                ScanClassConfig {
                    name: "slow_5000ms".to_string(),
                    interval_ms: 5000,
                    mode: default_scan_mode(),
                },
            ],
            devices: Vec::new(),
            udts: Vec::new(),
            udt_instances: Vec::new(),
            tags: Vec::new(),
            tag_overrides: BTreeMap::new(),
        }
    }
}
