//! Declarative runtime, multi-profile overlay, and multi-supertable historian configuration schemas.
//!
//! All CLI / environment parameters previously passed externally to `suremimi serve` can be stored
//! in `runtime.yaml` (or embedded under `runtime:` in `project.yaml`) and layered with one or more
//! profiles (`profiles/<name>.yaml`) via `--profile prod,line-b` or `SUREMIMI_PROFILES`.

use crate::{DataType, DeadbandMode, DeviceConfig, ScanClassConfig, TagDefinition, TagValue, UdtDefinition, UdtInstanceConfig};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Node identity settings for a SureMimi instance.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workshop: Option<String>,
}

impl NodeRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.instance_id.is_none()
            && self.display_name.is_none()
            && self.site.is_none()
            && self.workshop.is_none()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.instance_id.is_some() {
            self.instance_id = other.instance_id.clone();
        }
        if other.display_name.is_some() {
            self.display_name = other.display_name.clone();
        }
        if other.site.is_some() {
            self.site = other.site.clone();
        }
        if other.workshop.is_some() {
            self.workshop = other.workshop.clone();
        }
    }
}

/// HTTP/WS server, security, simulator, and managed Python worker settings.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ServerRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_anonymous_lan: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub python_bin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_python_worker: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_sim: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sim_interval_ms: Option<u64>,
    /// Optional PEM certificate chain path to enable native HTTPS / WSS TLS termination.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_cert: Option<String>,
    /// Optional PEM private key path paired with `tls_cert`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls_key: Option<String>,
}

impl ServerRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.bind.is_none()
            && self.api_token.is_none()
            && self.allow_anonymous_lan.is_none()
            && self.read_only.is_none()
            && self.wal_dir.is_none()
            && self.python_bin.is_none()
            && self.disable_python_worker.is_none()
            && self.no_sim.is_none()
            && self.sim_interval_ms.is_none()
            && self.tls_cert.is_none()
            && self.tls_key.is_none()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.bind.is_some() {
            self.bind = other.bind.clone();
        }
        if other.api_token.is_some() {
            self.api_token = other.api_token.clone();
        }
        if other.allow_anonymous_lan.is_some() {
            self.allow_anonymous_lan = other.allow_anonymous_lan;
        }
        if other.read_only.is_some() {
            self.read_only = other.read_only;
        }
        if other.wal_dir.is_some() {
            self.wal_dir = other.wal_dir.clone();
        }
        if other.python_bin.is_some() {
            self.python_bin = other.python_bin.clone();
        }
        if other.disable_python_worker.is_some() {
            self.disable_python_worker = other.disable_python_worker;
        }
        if other.no_sim.is_some() {
            self.no_sim = other.no_sim;
        }
        if other.sim_interval_ms.is_some() {
            self.sim_interval_ms = other.sim_interval_ms;
        }
        if other.tls_cert.is_some() {
            self.tls_cert = other.tls_cert.clone();
        }
        if other.tls_key.is_some() {
            self.tls_key = other.tls_key.clone();
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.api_token.as_deref().is_some_and(|s| !s.is_empty()) {
            out.api_token = Some("***".to_string());
        }
        out
    }
}

/// TDengine super-table layout mode.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SuperTableMode {
    /// One sub-table per tag path (single value column + quality).
    #[default]
    Narrow,
    /// One sub-table per equipment / UDT instance (multiple typed member columns aligned in time).
    Wide,
}

/// Value column layout for `narrow` TDengine super-tables.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NarrowValueSchema {
    /// `(ts TIMESTAMP, val DOUBLE, str_val NCHAR(1024), quality INT UNSIGNED)` — backward-compatible default.
    #[default]
    Universal,
    /// `(ts TIMESTAMP, val DOUBLE, quality INT UNSIGNED)` — compact numeric telemetry.
    Numeric,
    /// `(ts TIMESTAMP, val BOOL, quality INT UNSIGNED)` — discrete states & interlocks.
    Bool,
    /// `(ts TIMESTAMP, str_val NCHAR(1024), quality INT UNSIGNED)` — RFID/JSON/string events.
    String,
}

/// One typed data column inside a `wide` (UDT / equipment multi-column) TDengine super-table.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WideColumnSpec {
    /// SQL column name in TDengine (sanitized to lowercase identifier).
    pub name: String,
    /// Corresponding UDT member / suffix name (defaults to `name` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
    /// Data type mapped to TDengine column type (`BOOL`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `NCHAR(1024)`).
    pub data_type: DataType,
}

/// Declaration of a TDengine super-table (supports multiple super-tables and optional per-STable database).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TdengineSuperTableSpec {
    /// Super-table name (e.g. `st_analog`, `st_discrete`, `st_oven_zone`).
    pub name: String,
    /// Optional TDengine database override (enables separate `KEEP` / `DURATION` retention policies).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// `narrow` (per-tag sub-table, default) or `wide` (per-UDT/equipment multi-column sub-table).
    #[serde(default)]
    pub mode: SuperTableMode,
    /// Column schema specialization when `mode == narrow`.
    #[serde(default, alias = "schema")]
    pub value_schema: NarrowValueSchema,
    /// Optional UDT name for `wide` mode: auto-derives columns from UDT members when `columns` is empty
    /// and automatically routes instances of this UDT unless overridden.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub udt_name: Option<String>,
    /// Explicit wide-table column definitions (optional if `udt_name` is set).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<WideColumnSpec>,
    /// Timestamp bucketing window in milliseconds for `wide` row alignment (default `1000`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub align_window_ms: Option<u64>,
    /// When `true` (default), carry forward last-known member values for partial COV updates in `wide` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carry_forward: Option<bool>,
    /// Additional TDengine `TAGS` metadata columns (e.g. `["workshop", "device", "unit", "zone"]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_tags: Vec<String>,
}

/// Declarative routing rule mapping tags to a target super-table (TDengine) or measurement (QuestDB/InfluxDB).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryRouteRule {
    /// Optional exact UDT name match (e.g. `OvenZone`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_udt: Option<String>,
    /// Optional UNS glob pattern supporting `*` (single segment) and `**` (recursive segments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_path: Option<String>,
    /// Optional data-type filter (matches if the point's type is in this list).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub match_data_type: Vec<DataType>,
    /// Target super-table name (TDengine) or measurement/table name (QuestDB / InfluxDB).
    pub target: String,
    /// Optional extra static metadata tags attached when this rule matches.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra_tags: BTreeMap<String, String>,
}

/// TDengine runtime & multi-supertable configuration block inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TdengineRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// Default fallback super-table name (also accepts alias `default_super_table`).
    #[serde(
        default,
        alias = "default_super_table",
        skip_serializing_if = "Option::is_none"
    )]
    pub super_table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_create_schema: Option<bool>,
    /// Multiple named super-table definitions (narrow specialized and/or UDT wide tables).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub super_tables: Vec<TdengineSuperTableSpec>,
    /// Optional TDengine-specific routing rules (evaluated before shared `historian.routing`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<HistoryRouteRule>,
}

impl TdengineRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.endpoint_url.is_none()
            && self.database.is_none()
            && self.super_table.is_none()
            && self.username.is_none()
            && self.password.is_none()
            && self.timeout_ms.is_none()
            && self.auto_create_schema.is_none()
            && self.super_tables.is_empty()
            && self.routing.is_empty()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.endpoint_url.is_some() {
            self.endpoint_url = other.endpoint_url.clone();
        }
        if other.database.is_some() {
            self.database = other.database.clone();
        }
        if other.super_table.is_some() {
            self.super_table = other.super_table.clone();
        }
        if other.username.is_some() {
            self.username = other.username.clone();
        }
        if other.password.is_some() {
            self.password = other.password.clone();
        }
        if other.timeout_ms.is_some() {
            self.timeout_ms = other.timeout_ms;
        }
        if other.auto_create_schema.is_some() {
            self.auto_create_schema = other.auto_create_schema;
        }
        // Upsert super_tables by name so profiles can override or add specific super-tables cleanly
        for st in &other.super_tables {
            if let Some(existing) = self.super_tables.iter_mut().find(|s| s.name == st.name) {
                *existing = st.clone();
            } else {
                self.super_tables.push(st.clone());
            }
        }
        if !other.routing.is_empty() {
            // Profile routing rules take precedence before base rules
            let mut merged = other.routing.clone();
            merged.extend(self.routing.iter().cloned());
            self.routing = merged;
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.password.as_deref().is_some_and(|s| !s.is_empty()) {
            out.password = Some("***".to_string());
        }
        out
    }
}

/// QuestDB runtime configuration block inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QuestDbRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurement: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<HistoryRouteRule>,
}

impl QuestDbRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.url.is_none()
            && self.token.is_none()
            && self.measurement.is_none()
            && self.timeout_ms.is_none()
            && self.routing.is_empty()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.url.is_some() {
            self.url = other.url.clone();
        }
        if other.token.is_some() {
            self.token = other.token.clone();
        }
        if other.measurement.is_some() {
            self.measurement = other.measurement.clone();
        }
        if other.timeout_ms.is_some() {
            self.timeout_ms = other.timeout_ms;
        }
        if !other.routing.is_empty() {
            let mut merged = other.routing.clone();
            merged.extend(self.routing.iter().cloned());
            self.routing = merged;
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.token.as_deref().is_some_and(|s| !s.is_empty()) {
            out.token = Some("***".to_string());
        }
        out
    }
}

/// InfluxDB v2/v3 runtime configuration block inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InfluxDbRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurement: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<HistoryRouteRule>,
}

impl InfluxDbRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.url.is_none()
            && self.org.is_none()
            && self.bucket.is_none()
            && self.token.is_none()
            && self.measurement.is_none()
            && self.timeout_ms.is_none()
            && self.routing.is_empty()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.url.is_some() {
            self.url = other.url.clone();
        }
        if other.org.is_some() {
            self.org = other.org.clone();
        }
        if other.bucket.is_some() {
            self.bucket = other.bucket.clone();
        }
        if other.token.is_some() {
            self.token = other.token.clone();
        }
        if other.measurement.is_some() {
            self.measurement = other.measurement.clone();
        }
        if other.timeout_ms.is_some() {
            self.timeout_ms = other.timeout_ms;
        }
        if !other.routing.is_empty() {
            let mut merged = other.routing.clone();
            merged.extend(self.routing.iter().cloned());
            self.routing = merged;
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.token.as_deref().is_some_and(|s| !s.is_empty()) {
            out.token = Some("***".to_string());
        }
        out
    }
}

/// ClickHouse HTTP historian sink settings inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ClickHouseRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_create_table: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<HistoryRouteRule>,
}

impl ClickHouseRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.url.is_none()
            && self.database.is_none()
            && self.table.is_none()
            && self.username.is_none()
            && self.password.is_none()
            && self.auto_create_table.is_none()
            && self.timeout_ms.is_none()
            && self.routing.is_empty()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.url.is_some() {
            self.url = other.url.clone();
        }
        if other.database.is_some() {
            self.database = other.database.clone();
        }
        if other.table.is_some() {
            self.table = other.table.clone();
        }
        if other.username.is_some() {
            self.username = other.username.clone();
        }
        if other.password.is_some() {
            self.password = other.password.clone();
        }
        if other.auto_create_table.is_some() {
            self.auto_create_table = other.auto_create_table;
        }
        if other.timeout_ms.is_some() {
            self.timeout_ms = other.timeout_ms;
        }
        if !other.routing.is_empty() {
            let mut merged = other.routing.clone();
            merged.extend(self.routing.iter().cloned());
            self.routing = merged;
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.password.as_deref().is_some_and(|s| !s.is_empty()) {
            out.password = Some("***".to_string());
        }
        out
    }
}

/// Historian pipeline & pluggable time-series sink configuration block inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HistorianRuntimeConfig {
    /// Active sink backend: `memory` | `tdengine` | `questdb` | `influxdb` | `clickhouse`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_dir: Option<String>,
    /// Maximum total bytes across all Disk WAL segments before oldest segments are evicted (`0` = unlimited).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_max_total_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_sdt: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdt_deviation: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdt_max_interval_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush_batch_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush_interval_ms: Option<u64>,
    /// Shared cross-sink routing rules (TDengine super-table / QuestDB, InfluxDB & ClickHouse table).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<HistoryRouteRule>,
    #[serde(default, skip_serializing_if = "TdengineRuntimeConfig::is_empty")]
    pub tdengine: TdengineRuntimeConfig,
    #[serde(default, skip_serializing_if = "QuestDbRuntimeConfig::is_empty")]
    pub questdb: QuestDbRuntimeConfig,
    #[serde(default, skip_serializing_if = "InfluxDbRuntimeConfig::is_empty")]
    pub influxdb: InfluxDbRuntimeConfig,
    #[serde(default, skip_serializing_if = "ClickHouseRuntimeConfig::is_empty")]
    pub clickhouse: ClickHouseRuntimeConfig,
}

impl HistorianRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.sink.is_none()
            && self.wal_dir.is_none()
            && self.wal_max_total_bytes.is_none()
            && self.enable_sdt.is_none()
            && self.sdt_deviation.is_none()
            && self.sdt_max_interval_ms.is_none()
            && self.flush_batch_size.is_none()
            && self.flush_interval_ms.is_none()
            && self.routing.is_empty()
            && self.tdengine.is_empty()
            && self.questdb.is_empty()
            && self.influxdb.is_empty()
            && self.clickhouse.is_empty()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.sink.is_some() {
            self.sink = other.sink.clone();
        }
        if other.wal_dir.is_some() {
            self.wal_dir = other.wal_dir.clone();
        }
        if other.wal_max_total_bytes.is_some() {
            self.wal_max_total_bytes = other.wal_max_total_bytes;
        }
        if other.enable_sdt.is_some() {
            self.enable_sdt = other.enable_sdt;
        }
        if other.sdt_deviation.is_some() {
            self.sdt_deviation = other.sdt_deviation;
        }
        if other.sdt_max_interval_ms.is_some() {
            self.sdt_max_interval_ms = other.sdt_max_interval_ms;
        }
        if other.flush_batch_size.is_some() {
            self.flush_batch_size = other.flush_batch_size;
        }
        if other.flush_interval_ms.is_some() {
            self.flush_interval_ms = other.flush_interval_ms;
        }
        if !other.routing.is_empty() {
            let mut merged = other.routing.clone();
            merged.extend(self.routing.iter().cloned());
            self.routing = merged;
        }
        self.tdengine.merge_from(&other.tdengine);
        self.questdb.merge_from(&other.questdb);
        self.influxdb.merge_from(&other.influxdb);
        self.clickhouse.merge_from(&other.clickhouse);
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.tdengine = out.tdengine.redacted();
        out.questdb = out.questdb.redacted();
        out.influxdb = out.influxdb.redacted();
        out.clickhouse = out.clickhouse.redacted();
        out
    }
}

/// Northbound MQTT 3.1.1 & Eclipse Sparkplug B v1.0 settings inside `runtime.yaml`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MqttRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos: Option<u8>,
    /// Optional custom CA PEM bundle for `mqtts://` TLS verification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<String>,
    /// Allow self-signed TLS certificates on isolated LAN brokers (default: `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insecure_skip_verify: Option<bool>,
    /// Opt-in Sparkplug B `NCMD`/`DCMD` write-back into SureMimi tags/PLCs (default: `false`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_write_back: Option<bool>,
}

impl MqttRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.url.is_none()
            && self.format.is_none()
            && self.topic_prefix.is_none()
            && self.group_id.is_none()
            && self.node_id.is_none()
            && self.username.is_none()
            && self.password.is_none()
            && self.qos.is_none()
            && self.ca_cert_path.is_none()
            && self.insecure_skip_verify.is_none()
            && self.allow_write_back.is_none()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.url.is_some() {
            self.url = other.url.clone();
        }
        if other.format.is_some() {
            self.format = other.format.clone();
        }
        if other.topic_prefix.is_some() {
            self.topic_prefix = other.topic_prefix.clone();
        }
        if other.group_id.is_some() {
            self.group_id = other.group_id.clone();
        }
        if other.node_id.is_some() {
            self.node_id = other.node_id.clone();
        }
        if other.username.is_some() {
            self.username = other.username.clone();
        }
        if other.password.is_some() {
            self.password = other.password.clone();
        }
        if other.qos.is_some() {
            self.qos = other.qos;
        }
        if other.ca_cert_path.is_some() {
            self.ca_cert_path = other.ca_cert_path.clone();
        }
        if other.insecure_skip_verify.is_some() {
            self.insecure_skip_verify = other.insecure_skip_verify;
        }
        if other.allow_write_back.is_some() {
            self.allow_write_back = other.allow_write_back;
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.password.as_deref().is_some_and(|s| !s.is_empty()) {
            out.password = Some("***".to_string());
        }
        out
    }
}

/// Optional ecosystem upstream links (SureCore Control Plane heartbeat & SureAugen GAN tunnels).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UpstreamRuntimeConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub augen_url: Option<String>,
    /// Optional multiple SureAugen gateway URLs for Dual-Homed / Active-Active HA GAN tunnels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub augen_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gan_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gan_tag_prefix: Option<String>,
}

impl UpstreamRuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.core_url.is_none()
            && self.augen_url.is_none()
            && self.augen_urls.is_empty()
            && self.gan_token.is_none()
            && self.gan_tag_prefix.is_none()
    }

    pub fn merge_from(&mut self, other: &Self) {
        if other.core_url.is_some() {
            self.core_url = other.core_url.clone();
        }
        if other.augen_url.is_some() {
            self.augen_url = other.augen_url.clone();
        }
        if !other.augen_urls.is_empty() {
            self.augen_urls = other.augen_urls.clone();
        }
        if other.gan_token.is_some() {
            self.gan_token = other.gan_token.clone();
        }
        if other.gan_tag_prefix.is_some() {
            self.gan_tag_prefix = other.gan_tag_prefix.clone();
        }
    }

    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if out.gan_token.as_deref().is_some_and(|s| !s.is_empty()) {
            out.gan_token = Some("***".to_string());
        }
        out
    }
}

/// Unified declarative runtime configuration (`runtime.yaml` or `project.yaml: runtime:`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default, skip_serializing_if = "NodeRuntimeConfig::is_empty")]
    pub node: NodeRuntimeConfig,
    #[serde(default, skip_serializing_if = "ServerRuntimeConfig::is_empty")]
    pub server: ServerRuntimeConfig,
    #[serde(default, skip_serializing_if = "HistorianRuntimeConfig::is_empty")]
    pub historian: HistorianRuntimeConfig,
    #[serde(default, skip_serializing_if = "MqttRuntimeConfig::is_empty")]
    pub mqtt: MqttRuntimeConfig,
    #[serde(default, skip_serializing_if = "UpstreamRuntimeConfig::is_empty")]
    pub upstream: UpstreamRuntimeConfig,
}

impl RuntimeConfig {
    pub fn is_empty(&self) -> bool {
        self.node.is_empty()
            && self.server.is_empty()
            && self.historian.is_empty()
            && self.mqtt.is_empty()
            && self.upstream.is_empty()
    }

    /// Deep-merge `other` onto `self` (every populated field in `other` overrides `self`).
    pub fn merge_from(&mut self, other: &Self) {
        self.node.merge_from(&other.node);
        self.server.merge_from(&other.server);
        self.historian.merge_from(&other.historian);
        self.mqtt.merge_from(&other.mqtt);
        self.upstream.merge_from(&other.upstream);
    }

    /// Return a secret-redacted copy safe for printing in logs or `config validate --print-effective`.
    pub fn redacted(&self) -> Self {
        Self {
            node: self.node.clone(),
            server: self.server.redacted(),
            historian: self.historian.redacted(),
            mqtt: self.mqtt.redacted(),
            upstream: self.upstream.redacted(),
        }
    }
}

/// Partial per-device override applied by a profile (`devices_override.<device_name>`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DeviceOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, String>,
}

/// Partial per-UDT-instance override applied by a profile (`instances_override.<base_path>`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UdtInstanceOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
}

/// Partial per-tag override applied by a profile (`tags_override.<tag_path>`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TagOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadband_mode: Option<DeadbandMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadband_value: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_value: Option<TagValue>,
}

/// Profile overlay file loaded from `profiles/<name>.yaml`.
///
/// Accepts runtime sections either at the top level (`node:`, `server:`, `historian:`, `mqtt:`,
/// `upstream:`) or nested under `runtime:`, plus targeted `devices_override`, `instances_override`,
/// `tags_override`, and additive topology entries.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ProfileOverlayConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<RuntimeConfig>,
    #[serde(default, skip_serializing_if = "NodeRuntimeConfig::is_empty")]
    pub node: NodeRuntimeConfig,
    #[serde(default, skip_serializing_if = "ServerRuntimeConfig::is_empty")]
    pub server: ServerRuntimeConfig,
    #[serde(default, skip_serializing_if = "HistorianRuntimeConfig::is_empty")]
    pub historian: HistorianRuntimeConfig,
    #[serde(default, skip_serializing_if = "MqttRuntimeConfig::is_empty")]
    pub mqtt: MqttRuntimeConfig,
    #[serde(default, skip_serializing_if = "UpstreamRuntimeConfig::is_empty")]
    pub upstream: UpstreamRuntimeConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub devices_override: BTreeMap<String, DeviceOverride>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub instances_override: BTreeMap<String, UdtInstanceOverride>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags_override: BTreeMap<String, TagOverride>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scan_classes: Vec<ScanClassConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub devices: Vec<DeviceConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub udts: Vec<UdtDefinition>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub udt_instances: Vec<UdtInstanceConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<TagDefinition>,
}

impl ProfileOverlayConfig {
    /// Consolidate both nested `runtime:` and top-level `node`/`server`/`historian`/`mqtt`/`upstream`
    /// sections into a single [`RuntimeConfig`] overlay (top-level sections override nested `runtime:`).
    pub fn effective_runtime(&self) -> RuntimeConfig {
        let mut out = self.runtime.clone().unwrap_or_default();
        out.node.merge_from(&self.node);
        out.server.merge_from(&self.server);
        out.historian.merge_from(&self.historian);
        out.mqtt.merge_from(&self.mqtt);
        out.upstream.merge_from(&self.upstream);
        out
    }
}
