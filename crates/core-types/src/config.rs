//! Declarative Git-first configuration schemas for SureMimi projects, UDTs, tags, and devices.

use crate::{DataType, HistoryPolicyOverride, RuntimeConfig, TagOverride, TagValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Deadband mode applied by RBE filtering in the tag engine.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum DeadbandMode {
    /// Emit on any change of value or quality.
    #[default]
    #[serde(alias = "None", alias = "NONE")]
    None = 0,
    /// Emit when `|new - last_emitted| >= deadband_value`.
    #[serde(alias = "Absolute", alias = "ABSOLUTE")]
    Absolute = 1,
    /// Emit when `|new - last_emitted| >= |last_emitted| * (deadband_value / 100.0)`.
    #[serde(alias = "Percent", alias = "PERCENT")]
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
    /// Optional named historical storage group (`historian.groups[].name`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_group: Option<String>,
    /// Optional per-member historian policy override (mode, frequency, deadband, min_change, max_gap, dirty_data).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_policy: Option<HistoryPolicyOverride>,
    /// Optional initial value seeded on startup when expanded into a `TagDefinition`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_value: Option<TagValue>,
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
    /// Optional default historical storage group inherited by all members of this UDT.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_group: Option<String>,
    /// Optional default historian policy override inherited by all members of this UDT.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_policy: Option<HistoryPolicyOverride>,
    pub members: Vec<UdtMember>,
}

/// Concrete instantiation of a unified Ontology ObjectType at a UNS base path.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UdtInstanceConfig {
    pub base_path: String,
    #[serde(rename = "ontology_type", alias = "udt_name", alias = "ontologyType")]
    pub udt_name: String,
    #[serde(default)]
    pub device: Option<String>,
    #[serde(default)]
    pub parameters: BTreeMap<String, String>,
    /// Optional per-instance historian target overriding the UDT/Ontology default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    /// Optional per-instance metadata tags (merged over UDT/Ontology tags; supports `{{param}}` templates).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
    /// Optional per-instance historical storage group overriding the UDT/Ontology default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_group: Option<String>,
    /// Optional per-instance historian policy override merged over the UDT/Ontology default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_policy: Option<HistoryPolicyOverride>,
}

/// Property definition inside a unified `*.ontology.yaml` (`sureaugen.ontology/v1` `ObjectType`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyPropertyConfig {
    pub key: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(alias = "data_type")]
    pub data_type: DataType,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub writable: bool,
    #[serde(default, alias = "source_address_template")]
    pub source_address_template: Option<String>,
    #[serde(default)]
    pub expression: Option<String>,
    #[serde(default, alias = "deadband_mode")]
    pub deadband_mode: DeadbandMode,
    #[serde(default, alias = "deadband_value")]
    pub deadband_value: f32,
    #[serde(default = "default_scan_class", alias = "scan_class")]
    pub scan_class: String,
    #[serde(default = "default_true", alias = "history_enabled")]
    pub history_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_target")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", alias = "history_tags")]
    pub history_tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_group")]
    pub history_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_policy")]
    pub history_policy: Option<HistoryPolicyOverride>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "initial_value")]
    pub initial_value: Option<TagValue>,
}

/// Governed control action inside a unified `*.ontology.yaml` (`ObjectType`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyActionConfig {
    pub key: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default = "default_action_control_type", alias = "control_type")]
    pub control_type: String,
    #[serde(default)]
    pub unit: Option<String>,
    #[serde(default, alias = "high_risk")]
    pub high_risk: bool,
    #[serde(default, alias = "source_address_template")]
    pub source_address_template: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
}

fn default_action_control_type() -> String {
    "pulse".to_string()
}

/// Unified Equipment Ontology OT data contract (`apiVersion: sureaugen.ontology/v1`, `kind: ObjectType`).
///
/// SureMimi is a strictly headless OT edge collector: it consumes ONLY the data contract
/// (`properties`, `actions`, `parameters`, historian routing) from shared `*.ontology.yaml`
/// files so UDTs derive directly from the unified plant ontology. Any presentation fields
/// (`symbol`, `drawer`, `detail`, `links`) are ignored automatically by serde.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OntologyObjectTypeConfig {
    #[serde(default = "default_ontology_api_version")]
    pub api_version: String,
    #[serde(default = "default_ontology_kind")]
    pub kind: String,
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub parameters: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_target")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", alias = "history_tags")]
    pub history_tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_group")]
    pub history_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "history_policy")]
    pub history_policy: Option<HistoryPolicyOverride>,
    #[serde(default)]
    pub properties: Vec<OntologyPropertyConfig>,
    #[serde(default)]
    pub actions: Vec<OntologyActionConfig>,
}

fn default_ontology_api_version() -> String {
    "sureaugen.ontology/v1".to_string()
}

fn default_ontology_kind() -> String {
    "ObjectType".to_string()
}

impl OntologyObjectTypeConfig {
    /// Elevate a legacy `UdtDefinition` (from read-only backward-compat `udts.yaml`) into the
    /// canonical unified Equipment Ontology `ObjectType` (`sureaugen.ontology/v1`).
    pub fn from_legacy_udt(udt: &UdtDefinition) -> Self {
        let mut properties = Vec::with_capacity(udt.members.len());
        for m in &udt.members {
            properties.push(OntologyPropertyConfig {
                key: m.name.clone(),
                label: None,
                path: Some(m.name.clone()),
                data_type: m.data_type,
                unit: m.unit.clone(),
                role: None,
                writable: m.writable,
                source_address_template: m.source_address_template.clone(),
                expression: m.expression.clone(),
                deadband_mode: m.deadband_mode,
                deadband_value: m.deadband_value,
                scan_class: m.scan_class.clone(),
                history_enabled: m.history_enabled,
                history_target: m.history_target.clone(),
                history_tags: m.history_tags.clone(),
                history_group: m.history_group.clone(),
                history_policy: m.history_policy.clone(),
                fallback: None,
                initial_value: m.initial_value.clone(),
            });
        }
        Self {
            api_version: default_ontology_api_version(),
            kind: default_ontology_kind(),
            id: udt.name.clone(),
            name: Some(udt.name.clone()),
            group: None,
            description: udt.description.clone(),
            parameters: udt.parameters.clone(),
            history_target: udt.history_target.clone(),
            history_tags: udt.history_tags.clone(),
            history_group: udt.history_group.clone(),
            history_policy: udt.history_policy.clone(),
            properties,
            actions: Vec::new(),
        }
    }

    /// Convert this unified Ontology ObjectType's OT data contract (`properties` + `actions`)
    /// into a standard SureMimi [`UdtDefinition`] for tag expansion and historian super-table routing.
    pub fn into_udt_definition(&self) -> UdtDefinition {
        let mut members = Vec::with_capacity(self.properties.len() + self.actions.len());
        let mut seen = std::collections::BTreeSet::new();

        for p in &self.properties {
            let member_name = p
                .path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&p.key)
                .trim_start_matches('/')
                .to_string();
            seen.insert(member_name.clone());
            members.push(UdtMember {
                name: member_name,
                data_type: p.data_type,
                unit: p.unit.clone(),
                deadband_mode: p.deadband_mode,
                deadband_value: p.deadband_value,
                scan_class: if p.scan_class.trim().is_empty() {
                    default_scan_class()
                } else {
                    p.scan_class.clone()
                },
                source_address_template: p.source_address_template.clone(),
                expression: p.expression.clone(),
                writable: p.writable,
                history_enabled: p.history_enabled,
                history_target: p.history_target.clone(),
                history_tags: p.history_tags.clone(),
                history_group: p.history_group.clone(),
                history_policy: p.history_policy.clone(),
                initial_value: p.initial_value.clone(),
            });
        }

        for a in &self.actions {
            let member_name = a
                .path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&a.key)
                .trim_start_matches('/')
                .to_string();
            if seen.contains(&member_name) {
                continue;
            }
            seen.insert(member_name.clone());
            let dt = match a.control_type.to_lowercase().as_str() {
                "pulse" | "toggle" => DataType::Bool,
                "text_input" => DataType::Str,
                _ => DataType::F32,
            };
            members.push(UdtMember {
                name: member_name,
                data_type: dt,
                unit: a.unit.clone(),
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: default_scan_class(),
                source_address_template: a.source_address_template.clone(),
                expression: None,
                writable: true,
                history_enabled: false,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                initial_value: None,
            });
        }

        UdtDefinition {
            name: self.id.clone(),
            description: self.description.clone().or_else(|| self.name.clone()),
            parameters: self.parameters.clone(),
            history_target: self.history_target.clone(),
            history_tags: self.history_tags.clone(),
            history_group: self.history_group.clone(),
            history_policy: self.history_policy.clone(),
            members,
        }
    }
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
    /// Optional named historical storage group (`historian.groups[].name`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_group: Option<String>,
    /// Optional per-tag historian policy override (mode, frequency, deadband, min_change, max_gap, dirty_data).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_policy: Option<HistoryPolicyOverride>,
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
    /// Unified Equipment Ontology types (`ontology/*.ontology.yaml`), auto-compiled into `udts`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ontology_types: Vec<OntologyObjectTypeConfig>,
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
            ontology_types: Vec::new(),
            udt_instances: Vec::new(),
            tags: Vec::new(),
            tag_overrides: BTreeMap::new(),
        }
    }
}
