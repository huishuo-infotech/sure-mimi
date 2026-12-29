//! Dynamic Runtime Configuration Engine, Hot-Reconfiguration Orchestrator, Online Connection
//! Probes, TCP Protocol YAML Registry, and Optional SureCore Config Server Pull for SureMimi.
//!
//! Enables full visual / remote management of every SureMimi parameter except the bootstrap GAN
//! WebSocket tunnel target (`augen_url` / `gan_token`):
//! - Live hot-swap of [`HistorianPipeline`] across TDengine / QuestDB / InfluxDB / ClickHouse / Memory
//!   with zero Disk WAL loss and automatic re-application of per-tag SDT & routing overrides
//! - Live hot-swap of northbound MQTT / Sparkplug B bridge via graceful shutdown channel
//! - Live toggle of node metadata (`display_name` / `site` / `workshop`), `read_only`, `api_token`,
//!   `allow_anonymous_lan`, Python sidecar worker, and built-in simulator hook
//! - Visual & YAML management of multi-framing TCP protocol channels (`tcp_protocols.yaml`)
//! - Global `scan_classes` and per-tag runtime history/deadband overrides (`PATCH /api/v1/tags/config`)
//! - Optional 30s background pull from SureCore Config Server (`/api/v1/platform/config/runtime?service=suremimi`)
//!   with strict Pure-OT independence (zero errors when SureCore is absent or unreachable)

use crate::drivers::DynamicDriverSpec;
use crate::mqtt_bridge::{
    spawn_mqtt_bridge_with_shutdown, test_mqtt_connection, MqttBridgeConfig, MqttBridgeStatus,
    MqttPayloadFormat, MqttTestResult,
};
use crate::state::CollectorState;
use crate::state_store::{RuntimeControlPolicy, TagRuntimePatch};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_core_types::{
    DataType, DeadbandMode, DirtyDataPolicyConfig, HistorianRuntimeConfig,
    HistoryCleanupPolicyConfig, HistoryDeadbandMode, HistoryGroupConfig, HistoryPolicyOverride,
    HistoryRouteRule, HistoryStorageMode, MqttRuntimeConfig, NodeRuntimeConfig,
    OntologyObjectTypeConfig, RuntimeConfig, ScanClassConfig, ServerRuntimeConfig, SuperTableMode,
    TagDefinition, TagId, TdengineSuperTableSpec, UdtDefinition, WideColumnSpec,
};
use suremimi_historian::{
    resolve_tag_history_policy, CachedHistorySink, ClickHouseConfig, ClickHouseSink,
    HistorianPipeline, HistorianPipelineConfig, HistoryRouter, HistorySink, InfluxDbConfig,
    InfluxDbSink, MemorySink, QuestDbConfig, QuestDbSink, QuestDbTransport,
    ResolvedTagHistoryPolicy, SdtConfig, TdengineConfig, TdengineSink, WalConfig,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// Default SureCore Config Server polling interval (30 seconds, matching SureAugen).
pub const DEFAULT_CORE_CONFIG_SYNC_INTERVAL: Duration = Duration::from_secs(30);

/// Handle to a live background northbound MQTT bridge task that can be stopped cleanly.
pub struct RunningMqttHandle {
    pub shutdown_tx: watch::Sender<bool>,
    pub join_handle: JoinHandle<()>,
}

impl RunningMqttHandle {
    pub async fn stop(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), self.join_handle).await;
    }
}

/// Optional callback injected by `suremimi-cli` so runtime changes to `server.no_sim` /
/// `server.sim_interval_ms` can hot-start or hot-stop the built-in workshop simulator.
pub type SimulatorControlFn = Arc<dyn Fn(bool, u64) + Send + Sync>;

/// Live telemetry of the optional SureCore Config Server background sync loop.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreConfigSyncStatus {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_success_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Read-only bootstrap parameters displayed in the visual console so engineers understand
/// which fields are static startup anchors vs. hot-configurable runtime parameters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapRuntimeInfo {
    pub instance_id: String,
    pub bind_addr: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub augen_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_dir: Option<String>,
}

/// Summary of secrets currently populated (without ever leaking raw secret values over GET).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretsPresence {
    pub api_token: bool,
    pub tdengine_password: bool,
    pub questdb_token: bool,
    pub influxdb_token: bool,
    pub clickhouse_password: bool,
    pub mqtt_password: bool,
    pub gan_token: bool,
}

/// Lightweight UDT summary returned inside `GET /api/v1/runtime/config` so visual UIs can offer
/// dropdown auto-completion when configuring Wide UDT super-tables.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeUdtSummary {
    pub name: String,
    pub member_count: usize,
    pub members: Vec<String>,
}

/// Current active historian runtime summary.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveHistorianSummary {
    pub sink: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_target: Option<String>,
    pub running: bool,
}

/// Complete redacted runtime configuration snapshot returned by `GET /api/v1/runtime/config`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuntimeConfigView {
    pub effective: RuntimeConfig,
    pub override_config: RuntimeConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_config: Option<RuntimeConfig>,
    pub policy: RuntimeControlPolicy,
    pub secrets_present: SecretsPresence,
    pub core_sync: CoreConfigSyncStatus,
    pub available_udts: Vec<RuntimeUdtSummary>,
    pub active_historian: ActiveHistorianSummary,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_mqtt: Option<MqttBridgeStatus>,
    pub bootstrap: BootstrapRuntimeInfo,
}

/// Request payload accepted by `PUT /api/v1/runtime/config`.
///
/// Any omitted section leaves the current override untouched. For password/token fields, passing
/// `None`, `""`, or `"***"` preserves the existing persisted secret; pass `"__CLEAR__"` only when
/// explicitly clearing a secret.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpdateRuntimeConfigRequest {
    #[serde(default)]
    pub node: Option<NodeRuntimeConfig>,
    #[serde(default)]
    pub server: Option<ServerRuntimeConfig>,
    #[serde(default)]
    pub historian: Option<HistorianRuntimeConfig>,
    #[serde(default)]
    pub mqtt: Option<MqttRuntimeConfig>,
    #[serde(default)]
    pub upstream_gan_tag_prefix: Option<String>,
    #[serde(default)]
    pub policy: Option<RuntimeControlPolicy>,
    /// When `true`, resets node-local overrides back to startup/Core defaults before applying any
    /// newly supplied fields in this request.
    #[serde(default)]
    pub clear_override: bool,
}

/// Response returned by `PUT /api/v1/runtime/config`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpdateRuntimeConfigResponse {
    pub ok: bool,
    pub applied_sections: Vec<String>,
    pub restart_required_fields: Vec<String>,
    pub historian_restarted: bool,
    pub mqtt_restarted: bool,
    pub view: RuntimeConfigView,
}

/// Request payload accepted by `POST /api/v1/historian/test`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HistorianTestRequest {
    #[serde(default)]
    pub historian: Option<HistorianRuntimeConfig>,
}

/// Diagnostic result returned by `POST /api/v1/historian/test`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistorianTestResult {
    pub ok: bool,
    pub sink: String,
    pub target: String,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_version: Option<String>,
    pub message: String,
}

/// Request payload accepted by `POST /api/v1/mqtt/test`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MqttTestRequest {
    #[serde(default)]
    pub mqtt: Option<MqttRuntimeConfig>,
}

/// Response returned by `GET /api/v1/tcp-protocols` and `PUT /api/v1/tcp-protocols`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TcpProtocolsView {
    pub yaml: String,
    pub channels: serde_json::Value,
    pub channel_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
    pub worker_restarted: bool,
}

/// Request payload accepted by `PUT /api/v1/tcp-protocols`.
/// Accepts either raw `yaml` or structured `channels` (converted cleanly to YAML).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpdateTcpProtocolsRequest {
    #[serde(default)]
    pub yaml: Option<String>,
    #[serde(default)]
    pub channels: Option<serde_json::Value>,
    #[serde(default = "default_true_bool")]
    pub restart_worker: bool,
}

fn default_true_bool() -> bool {
    true
}

/// Single tag runtime override entry inside `PATCH /api/v1/tags/config`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TagConfigPatchItem {
    pub path: String,
    #[serde(default)]
    pub history_enabled: Option<bool>,
    #[serde(default)]
    pub history_target: Option<String>,
    #[serde(default)]
    pub history_tags: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub history_group: Option<String>,
    #[serde(default)]
    pub history_policy: Option<HistoryPolicyOverride>,
    #[serde(default)]
    pub sdt_deviation: Option<f64>,
    #[serde(default)]
    pub deadband_mode: Option<DeadbandMode>,
    #[serde(default)]
    pub deadband_value: Option<f32>,
    #[serde(default)]
    pub writable: Option<bool>,
}

/// Request payload accepted by `PATCH /api/v1/tags/config`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PatchTagsConfigRequest {
    #[serde(default)]
    pub patches: Vec<TagConfigPatchItem>,
    /// Shorthand single-tag fields when caller posts a flat object instead of `patches: [...]`.
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub history_enabled: Option<bool>,
    #[serde(default)]
    pub history_target: Option<String>,
    #[serde(default)]
    pub history_tags: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub history_group: Option<String>,
    #[serde(default)]
    pub history_policy: Option<HistoryPolicyOverride>,
    #[serde(default)]
    pub sdt_deviation: Option<f64>,
    #[serde(default)]
    pub deadband_mode: Option<DeadbandMode>,
    #[serde(default)]
    pub deadband_value: Option<f32>,
    #[serde(default)]
    pub writable: Option<bool>,
}

/// Historian storage groups, dirty-data defaults, and scheduled cleanup snapshot
/// returned by `GET /api/v1/historian/groups` and `PUT /api/v1/historian/groups`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistorianGroupsView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_group: Option<String>,
    #[serde(default)]
    pub groups: Vec<HistoryGroupConfig>,
    #[serde(default)]
    pub dirty_data: DirtyDataPolicyConfig,
    #[serde(default)]
    pub cleanup: HistoryCleanupPolicyConfig,
    #[serde(default)]
    pub active_periodic_buckets: BTreeMap<u64, usize>,
}

/// Request payload accepted by `PUT /api/v1/historian/groups`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpdateHistorianGroupsRequest {
    #[serde(default)]
    pub default_group: Option<String>,
    #[serde(default)]
    pub clear_default_group: bool,
    #[serde(default)]
    pub groups: Option<Vec<HistoryGroupConfig>>,
    #[serde(default)]
    pub dirty_data: Option<DirtyDataPolicyConfig>,
    #[serde(default)]
    pub cleanup: Option<HistoryCleanupPolicyConfig>,
}

/// Response returned by `PATCH /api/v1/tags/config`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PatchTagsConfigResponse {
    pub ok: bool,
    pub updated: usize,
    pub missing: Vec<String>,
    pub router_rebuilt: bool,
}

/// Response returned by `GET /api/v1/scan-classes` and `PUT /api/v1/scan-classes`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScanClassesResponse {
    pub scan_classes: Vec<ScanClassConfig>,
}

/// Request payload accepted by `PUT /api/v1/scan-classes`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UpdateScanClassesRequest {
    pub scan_classes: Vec<ScanClassConfig>,
}

/// Exported GitOps YAML snapshot returned by `GET /api/v1/config/export`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExportConfigResponse {
    pub instance_id: String,
    pub exported_at_ms: i64,
    pub runtime_yaml: String,
    pub tcp_protocols_yaml: String,
    pub scan_classes_yaml: String,
}

/// Fully constructed Historian pipeline components ready to install into [`CollectorState`].
pub struct WiredHistorian {
    pub pipeline: Arc<HistorianPipeline>,
    pub memory_cache: Arc<MemorySink>,
    pub history_reader: Option<Arc<CachedHistorySink>>,
    pub sink_name: String,
    pub sink_target: Option<String>,
    pub replayed_wal_points: usize,
}

/// Internal runtime configuration store embedded inside [`CollectorState`].
#[derive(Clone, Debug, Default)]
pub struct RuntimeConfigStore {
    pub base_runtime: RuntimeConfig,
    pub core_runtime: Option<RuntimeConfig>,
    pub override_runtime: RuntimeConfig,
    pub policy: RuntimeControlPolicy,
    pub core_sync: CoreConfigSyncStatus,
    pub bootstrap: BootstrapRuntimeInfo,
    pub wal_dir: Option<PathBuf>,
    pub project_udts: Vec<UdtDefinition>,
    pub project_tags: Vec<TagDefinition>,
}

impl RuntimeConfigStore {
    /// Compute the effective runtime configuration by layering:
    /// `base_runtime` -> optional `core_runtime` (subject to inheritance policy) -> `override_runtime`.
    ///
    /// Notice the smart split for Historian/MQTT when inheritance is enabled:
    /// - When `policy.inherit_core_historian` is `true` and `core_runtime` provides a Historian
    ///   backend, Core supplies the factory-wide TSDB connection/credentials while preserving any
    ///   node-local super-table definitions, routing rules, and SDT/WAL tuning from `override_runtime`!
    pub fn effective(&self) -> RuntimeConfig {
        let mut out = self.base_runtime.clone();

        if let Some(core) = &self.core_runtime {
            // Node site metadata defaults from Core if not explicitly set locally
            if out.node.site.is_none() && core.node.site.is_some() {
                out.node.site = core.node.site.clone();
            }
            if self.policy.inherit_core_historian && !core.historian.is_empty() {
                out.historian.merge_from(&core.historian);
            }
            if self.policy.inherit_core_mqtt && !core.mqtt.is_empty() {
                out.mqtt.merge_from(&core.mqtt);
            }
        }

        // Apply node-local overrides
        out.node.merge_from(&self.override_runtime.node);
        out.server.merge_from(&self.override_runtime.server);
        out.upstream.merge_from(&self.override_runtime.upstream);

        if self.policy.inherit_core_historian
            && self
                .core_runtime
                .as_ref()
                .is_some_and(|c| !c.historian.is_empty())
        {
            // Keep Core connection parameters, overlay node-local tuning / super_tables / routing
            let ov = &self.override_runtime.historian;
            if ov.wal_dir.is_some() {
                out.historian.wal_dir = ov.wal_dir.clone();
            }
            if ov.wal_max_total_bytes.is_some() {
                out.historian.wal_max_total_bytes = ov.wal_max_total_bytes;
            }
            if ov.enable_sdt.is_some() {
                out.historian.enable_sdt = ov.enable_sdt;
            }
            if ov.sdt_deviation.is_some() {
                out.historian.sdt_deviation = ov.sdt_deviation;
            }
            if ov.sdt_min_interval_ms.is_some() {
                out.historian.sdt_min_interval_ms = ov.sdt_min_interval_ms;
            }
            if ov.sdt_max_interval_ms.is_some() {
                out.historian.sdt_max_interval_ms = ov.sdt_max_interval_ms;
            }
            if ov.default_group.is_some() {
                out.historian.default_group = ov.default_group.clone();
            }
            if !ov.groups.is_empty() {
                out.historian.groups = ov.groups.clone();
            }
            if !ov.dirty_data.is_empty() {
                out.historian.dirty_data.merge_from(&ov.dirty_data);
            }
            if !ov.cleanup.is_empty() {
                out.historian.cleanup.merge_from(&ov.cleanup);
            }
            if ov.flush_batch_size.is_some() {
                out.historian.flush_batch_size = ov.flush_batch_size;
            }
            if ov.flush_interval_ms.is_some() {
                out.historian.flush_interval_ms = ov.flush_interval_ms;
            }
            if !ov.routing.is_empty() {
                out.historian.routing = ov.routing.clone();
            }
            if !ov.tdengine.super_tables.is_empty() {
                out.historian.tdengine.super_tables = ov.tdengine.super_tables.clone();
            }
            if !ov.tdengine.routing.is_empty() {
                out.historian.tdengine.routing = ov.tdengine.routing.clone();
            }
            if ov.tdengine.super_table.is_some() {
                out.historian.tdengine.super_table = ov.tdengine.super_table.clone();
            }
            if ov.tdengine.auto_create_schema.is_some() {
                out.historian.tdengine.auto_create_schema = ov.tdengine.auto_create_schema;
            }
        } else {
            out.historian.merge_from(&self.override_runtime.historian);
        }

        if !(self.policy.inherit_core_mqtt
            && self
                .core_runtime
                .as_ref()
                .is_some_and(|c| !c.mqtt.is_empty()))
        {
            out.mqtt.merge_from(&self.override_runtime.mqtt);
        } else {
            // Allow local format / topic_prefix / group_id / node_id / qos / write-back customization on top of Core broker URL
            let ov = &self.override_runtime.mqtt;
            if ov.format.is_some() {
                out.mqtt.format = ov.format.clone();
            }
            if ov.topic_prefix.is_some() {
                out.mqtt.topic_prefix = ov.topic_prefix.clone();
            }
            if ov.group_id.is_some() {
                out.mqtt.group_id = ov.group_id.clone();
            }
            if ov.node_id.is_some() {
                out.mqtt.node_id = ov.node_id.clone();
            }
            if ov.qos.is_some() {
                out.mqtt.qos = ov.qos;
            }
            if ov.allow_write_back.is_some() {
                out.mqtt.allow_write_back = ov.allow_write_back;
            }
        }

        out
    }

    pub fn secrets_presence(&self) -> SecretsPresence {
        let eff = self.effective();
        SecretsPresence {
            api_token: eff
                .server
                .api_token
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
            tdengine_password: eff
                .historian
                .tdengine
                .password
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            questdb_token: eff
                .historian
                .questdb
                .token
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            influxdb_token: eff
                .historian
                .influxdb
                .token
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            clickhouse_password: eff
                .historian
                .clickhouse
                .password
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            mqtt_password: eff
                .mqtt
                .password
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
            gan_token: eff
                .upstream
                .gan_token
                .as_deref()
                .is_some_and(|s| !s.is_empty()),
        }
    }
}

/// Preserve an existing secret when an incoming update leaves it empty or redacted (`"***"`).
fn merge_secret(incoming: Option<String>, existing: Option<&str>) -> Option<String> {
    match incoming {
        Some(ref s) if s == "__CLEAR__" => None,
        Some(ref s) if s.trim().is_empty() || s.trim() == "***" => {
            existing.map(ToString::to_string)
        }
        Some(s) => Some(s),
        None => existing.map(ToString::to_string),
    }
}

/// Resolve TDengine super-table specifications, auto-deriving typed columns for `wide` UDT tables
/// whenever `udt_name` is set and `columns` is left empty.
pub fn resolve_super_table_specs(
    raw_specs: &[TdengineSuperTableSpec],
    udts: &[UdtDefinition],
) -> Vec<TdengineSuperTableSpec> {
    let mut out = Vec::with_capacity(raw_specs.len());
    for spec in raw_specs {
        let mut resolved = spec.clone();
        if resolved.mode == SuperTableMode::Wide && resolved.columns.is_empty() {
            if let Some(udt_name) = resolved.udt_name.as_deref() {
                if let Some(udt) = udts.iter().find(|u| u.name == udt_name) {
                    resolved.columns = udt
                        .members
                        .iter()
                        .map(|m| WideColumnSpec {
                            name: m.name.to_ascii_lowercase(),
                            member: Some(m.name.clone()),
                            data_type: m.data_type,
                        })
                        .collect();
                }
            }
        }
        out.push(resolved);
    }
    out
}

/// Parse QuestDB transport URL (`http://...`, `https://...`, `tcp://host:9009`, `ilp://host:9009`).
pub fn parse_questdb_transport(raw_url: &str) -> Result<(QuestDbTransport, String), String> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return Err("QuestDB URL cannot be empty".to_string());
    }
    if let Some(rest) = trimmed
        .strip_prefix("tcp://")
        .or_else(|| trimmed.strip_prefix("ilp://"))
    {
        let addr = rest.trim_end_matches('/').to_string();
        if addr.is_empty() {
            return Err(format!("invalid QuestDB TCP URL `{raw_url}`"));
        }
        Ok((
            QuestDbTransport::Tcp { addr: addr.clone() },
            format!("tcp://{addr}"),
        ))
    } else {
        Ok((
            QuestDbTransport::Http {
                url: trimmed.to_string(),
                auth_token: None,
            },
            trimmed.to_string(),
        ))
    }
}

/// Collect all known UDT definitions from both YAML project definitions and dynamically synced
/// unified ontology contracts (`state.ontology_types`).
pub fn collect_all_udts(state: &CollectorState) -> Vec<UdtDefinition> {
    let mut by_name: BTreeMap<String, UdtDefinition> = BTreeMap::new();
    {
        let cfg = state.runtime_store.read();
        for u in &cfg.project_udts {
            by_name.insert(u.name.clone(), u.clone());
        }
    }
    {
        let ont = state.ontology_types.read();
        for yaml in ont.values() {
            if let Ok(ot) = serde_yaml::from_str::<OntologyObjectTypeConfig>(yaml) {
                let udt = ot.into_udt_definition();
                by_name.insert(udt.name.clone(), udt);
            }
        }
    }
    by_name.into_values().collect()
}

/// Build the effective [`HistoryRouter`] combining static project tags, dynamic driver tag specs,
/// runtime per-tag overrides (`PATCH /api/v1/tags/config`), UDT wide auto-routes, and routing rules.
pub fn build_effective_history_router(
    historian: &HistorianRuntimeConfig,
    sink_kind: &str,
    default_target: &str,
    udts: &[UdtDefinition],
    project_tags: &[TagDefinition],
    driver_specs: &[DynamicDriverSpec],
    tag_overrides: &BTreeMap<String, TagRuntimePatch>,
    site: &str,
    workshop: &str,
) -> (Arc<HistoryRouter>, Vec<TdengineSuperTableSpec>) {
    let resolved_stables = resolve_super_table_specs(&historian.tdengine.super_tables, udts);
    let mut rules: Vec<HistoryRouteRule> = match sink_kind {
        "tdengine" => historian.tdengine.routing.clone(),
        "questdb" => historian.questdb.routing.clone(),
        "influxdb" | "influx" | "influxdb2" | "influxdb3" => historian.influxdb.routing.clone(),
        "clickhouse" | "ch" => historian.clickhouse.routing.clone(),
        _ => historian.tdengine.routing.clone(),
    };
    rules.extend(historian.routing.iter().cloned());

    let mut auto_map: HashMap<String, String> = HashMap::new();
    if sink_kind == "tdengine" || sink_kind == "memory" || sink_kind == "mem" {
        for st in &resolved_stables {
            if st.mode == SuperTableMode::Wide {
                if let Some(udt_name) = &st.udt_name {
                    auto_map.insert(udt_name.clone(), st.name.clone());
                }
            }
        }
    }

    // Merge project tags + dynamic driver tags + runtime per-tag overrides into a unified tag slice
    let mut merged_tags: BTreeMap<String, TagDefinition> = BTreeMap::new();
    for t in project_tags {
        merged_tags.insert(t.path.clone(), t.clone());
    }
    for drv in driver_specs {
        for dt in &drv.tags {
            let entry = merged_tags
                .entry(dt.path.clone())
                .or_insert_with(|| TagDefinition {
                    path: dt.path.clone(),
                    data_type: dt.data_type,
                    unit: if dt.unit.is_empty() {
                        None
                    } else {
                        Some(dt.unit.clone())
                    },
                    deadband_mode: dt.deadband_mode.unwrap_or(DeadbandMode::None),
                    deadband_value: dt.deadband_value.unwrap_or(0.0),
                    scan_class: dt
                        .scan_class
                        .clone()
                        .unwrap_or_else(|| "default_1000ms".to_string()),
                    device: Some(drv.id.clone()),
                    source_address: Some(dt.address.clone()),
                    expression: None,
                    writable: dt.writable,
                    history_enabled: dt.history_enabled,
                    history_target: dt.history_target.clone(),
                    history_tags: dt.history_tags.clone(),
                    history_group: dt.history_group.clone(),
                    history_policy: dt.history_policy.clone(),
                    entity_path: None,
                    member_name: None,
                    udt_name: None,
                    initial_value: None,
                });
            if dt.history_target.is_some() {
                entry.history_target = dt.history_target.clone();
            }
            if dt.history_group.is_some() {
                entry.history_group = dt.history_group.clone();
            }
            if dt.history_policy.is_some() {
                entry.history_policy = dt.history_policy.clone();
            }
            for (k, v) in &dt.history_tags {
                entry.history_tags.insert(k.clone(), v.clone());
            }
        }
    }
    for (path, patch) in tag_overrides {
        let entry = merged_tags
            .entry(path.clone())
            .or_insert_with(|| TagDefinition {
                path: path.clone(),
                data_type: DataType::F64,
                unit: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".to_string(),
                device: None,
                source_address: None,
                expression: None,
                writable: patch.writable.unwrap_or(false),
                history_enabled: patch.history_enabled.unwrap_or(true),
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: patch.history_group.clone(),
                history_policy: patch.history_policy.clone(),
                entity_path: None,
                member_name: None,
                udt_name: None,
                initial_value: None,
            });
        if let Some(he) = patch.history_enabled {
            entry.history_enabled = he;
        }
        if let Some(hg) = &patch.history_group {
            let clean = hg.trim();
            entry.history_group = if clean.is_empty() {
                None
            } else {
                Some(clean.to_string())
            };
        }
        if let Some(hp) = &patch.history_policy {
            entry.history_policy = Some(hp.clone());
        }
        if let Some(ht) = &patch.history_target {
            let clean = ht.trim();
            entry.history_target = if clean.is_empty() {
                None
            } else {
                Some(clean.to_string())
            };
        }
        for (k, v) in &patch.history_tags {
            entry.history_tags.insert(k.clone(), v.clone());
        }
    }

    let mut default_meta = BTreeMap::new();
    default_meta.insert("site".to_string(), site.to_string());
    default_meta.insert("workshop".to_string(), workshop.to_string());

    let tags_vec: Vec<TagDefinition> = merged_tags.into_values().collect();
    let router = Arc::new(HistoryRouter::from_expanded_tags(
        default_target.to_string(),
        rules,
        &tags_vec,
        auto_map,
        default_meta,
    ));
    (router, resolved_stables)
}

/// Construct a complete [`WiredHistorian`] pipeline from a declarative [`RuntimeConfig`].
/// Shared between initial CLI boot and live runtime hot-swaps so both paths stay 100% identical.
#[allow(clippy::too_many_arguments)]
pub fn build_wired_historian_from_runtime(
    effective: &RuntimeConfig,
    wal_dir: &Path,
    udts: &[UdtDefinition],
    project_tags: &[TagDefinition],
    driver_specs: &[DynamicDriverSpec],
    tag_overrides: &BTreeMap<String, TagRuntimePatch>,
    site: &str,
    workshop: &str,
) -> Result<WiredHistorian, String> {
    let h = &effective.historian;
    let sink_kind = h
        .sink
        .as_deref()
        .unwrap_or("memory")
        .trim()
        .to_ascii_lowercase();

    let mut wal_cfg = WalConfig::new(wal_dir.to_path_buf());
    if let Some(max_bytes) = h.wal_max_total_bytes {
        wal_cfg.max_total_bytes = max_bytes;
    }
    let mut hist_cfg = HistorianPipelineConfig::new(wal_cfg);
    hist_cfg.enable_sdt = h.enable_sdt.unwrap_or(true);
    hist_cfg.default_sdt = SdtConfig {
        comp_dev: h.sdt_deviation.unwrap_or(0.15),
        comp_max_interval_ns: h
            .sdt_max_interval_ms
            .unwrap_or(10_000)
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
        comp_min_interval_ns: h
            .sdt_min_interval_ms
            .unwrap_or(0)
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
    };
    hist_cfg.default_policy = Some(resolve_tag_history_policy(
        h,
        hist_cfg.enable_sdt,
        hist_cfg.default_sdt,
        None,
        None,
    ));
    if let Some(bs) = h.flush_batch_size {
        hist_cfg.flush_batch_size = bs.max(1);
    }
    hist_cfg.flush_interval_ms = h.flush_interval_ms.unwrap_or(200).max(5);

    let memory_cache = Arc::new(MemorySink::with_max_points_per_tag(20_000));

    match sink_kind.as_str() {
        "" | "memory" | "mem" => {
            let (pipeline_raw, replayed_wal_points) =
                HistorianPipeline::start_with_memory_sink_replay(hist_cfg, memory_cache.clone())
                    .map_err(|e| format!("failed to start memory HistorianPipeline: {e}"))?;
            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: None,
                sink_name: "memory".to_string(),
                sink_target: None,
                replayed_wal_points,
            })
        }
        "tdengine" => {
            let defaults = TdengineConfig::default();
            let td = &h.tdengine;
            let endpoint_url = td
                .endpoint_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .to_string();
            let database = td
                .database
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.database)
                .to_string();
            let super_table = td
                .super_table
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.super_table)
                .to_string();
            let username = td
                .username
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.username)
                .to_string();
            let password = td
                .password
                .clone()
                .unwrap_or_else(|| defaults.password.clone());
            let timeout_ms = td.timeout_ms.unwrap_or(defaults.timeout_ms);
            let auto_create_schema = td
                .auto_create_schema
                .unwrap_or(defaults.auto_create_schema);

            let (router, resolved_stables) = build_effective_history_router(
                h,
                "tdengine",
                &super_table,
                udts,
                project_tags,
                driver_specs,
                tag_overrides,
                site,
                workshop,
            );
            let target_display = if resolved_stables.is_empty() {
                format!("{}/{}", endpoint_url.trim_end_matches('/'), database)
            } else {
                format!(
                    "{}/{} ({} super-tables)",
                    endpoint_url.trim_end_matches('/'),
                    database,
                    resolved_stables.len()
                )
            };

            let td_sink = TdengineSink::new(TdengineConfig {
                endpoint_url,
                database,
                super_table,
                username,
                password,
                timeout_ms,
                auto_create_schema,
                super_tables: resolved_stables,
                routing: td.routing.clone(),
            })
            .map_err(|e| format!("failed to initialize TDengine sink: {e}"))?
            .with_router(router);

            let primary: Arc<dyn HistorySink> = Arc::new(td_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw = HistorianPipeline::start(
                hist_cfg,
                Arc::clone(&cached_sink) as Arc<dyn HistorySink>,
            )
            .map_err(|e| format!("failed to start TDengine HistorianPipeline: {e}"))?;

            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: Some(cached_sink),
                sink_name: "tdengine".to_string(),
                sink_target: Some(target_display),
                replayed_wal_points: 0,
            })
        }
        "questdb" => {
            let defaults = QuestDbConfig::default();
            let qdb = &h.questdb;
            let raw_url = qdb
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("http://127.0.0.1:9000/write");
            let measurement = qdb
                .measurement
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.measurement)
                .to_string();
            let timeout_ms = qdb.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (mut transport, target_display) = parse_questdb_transport(raw_url)?;
            if let QuestDbTransport::Http { auth_token, .. } = &mut transport {
                *auth_token = qdb.token.clone();
            }
            let (router, _) = build_effective_history_router(
                h,
                "questdb",
                &measurement,
                udts,
                project_tags,
                driver_specs,
                tag_overrides,
                site,
                workshop,
            );
            let qdb_sink = QuestDbSink::new(QuestDbConfig {
                transport,
                measurement,
                timeout_ms,
            })
            .map_err(|e| format!("failed to initialize QuestDB sink: {e}"))?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(qdb_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw = HistorianPipeline::start(
                hist_cfg,
                Arc::clone(&cached_sink) as Arc<dyn HistorySink>,
            )
            .map_err(|e| format!("failed to start QuestDB HistorianPipeline: {e}"))?;

            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: Some(cached_sink),
                sink_name: "questdb".to_string(),
                sink_target: Some(target_display),
                replayed_wal_points: 0,
            })
        }
        "influxdb" | "influx" | "influxdb2" | "influxdb3" => {
            let defaults = InfluxDbConfig::default();
            let inf = &h.influxdb;
            let endpoint_url = inf
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .to_string();
            let org = inf
                .org
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.org)
                .to_string();
            let bucket = inf
                .bucket
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.bucket)
                .to_string();
            let token = inf.token.clone();
            let measurement = inf
                .measurement
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.measurement)
                .to_string();
            let timeout_ms = inf.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (router, _) = build_effective_history_router(
                h,
                "influxdb",
                &measurement,
                udts,
                project_tags,
                driver_specs,
                tag_overrides,
                site,
                workshop,
            );
            let target_display = format!(
                "{} (org={}, bucket={})",
                endpoint_url.trim_end_matches('/'),
                org,
                bucket
            );
            let influx_sink = InfluxDbSink::new(InfluxDbConfig {
                endpoint_url,
                org,
                bucket,
                token,
                measurement,
                timeout_ms,
            })
            .map_err(|e| format!("failed to initialize InfluxDB sink: {e}"))?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(influx_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw = HistorianPipeline::start(
                hist_cfg,
                Arc::clone(&cached_sink) as Arc<dyn HistorySink>,
            )
            .map_err(|e| format!("failed to start InfluxDB HistorianPipeline: {e}"))?;

            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: Some(cached_sink),
                sink_name: "influxdb".to_string(),
                sink_target: Some(target_display),
                replayed_wal_points: 0,
            })
        }
        "clickhouse" | "ch" => {
            let defaults = ClickHouseConfig::default();
            let ch = &h.clickhouse;
            let endpoint_url = ch
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .to_string();
            let database = ch
                .database
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.database)
                .to_string();
            let table = ch
                .table
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.table)
                .to_string();
            let username = ch
                .username
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.username)
                .to_string();
            let password = ch
                .password
                .clone()
                .unwrap_or_else(|| defaults.password.clone());
            let auto_create_table = ch.auto_create_table.unwrap_or(defaults.auto_create_table);
            let timeout_ms = ch.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (router, _) = build_effective_history_router(
                h,
                "clickhouse",
                &table,
                udts,
                project_tags,
                driver_specs,
                tag_overrides,
                site,
                workshop,
            );
            let target_display = format!(
                "{}/{}.{}",
                endpoint_url.trim_end_matches('/'),
                database,
                table
            );
            let ch_sink = ClickHouseSink::new(ClickHouseConfig {
                endpoint_url,
                database,
                table,
                username,
                password,
                auto_create_table,
                timeout_ms,
                routing: ch.routing.clone(),
            })
            .map_err(|e| format!("failed to initialize ClickHouse sink: {e}"))?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(ch_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw = HistorianPipeline::start(
                hist_cfg,
                Arc::clone(&cached_sink) as Arc<dyn HistorySink>,
            )
            .map_err(|e| format!("failed to start ClickHouse HistorianPipeline: {e}"))?;

            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: Some(cached_sink),
                sink_name: "clickhouse".to_string(),
                sink_target: Some(target_display),
                replayed_wal_points: 0,
            })
        }
        other => Err(format!(
            "unsupported historian sink `{other}` (expected memory | tdengine | questdb | influxdb | clickhouse)"
        )),
    }
}

/// Build an [`MqttBridgeConfig`] from an effective [`RuntimeConfig`], returning `None` when
/// northbound MQTT is disabled (`mqtt.url` empty or unset).
pub fn build_mqtt_bridge_config_from_runtime(
    effective: &RuntimeConfig,
) -> Result<Option<MqttBridgeConfig>, String> {
    let Some(url) = effective
        .mqtt
        .url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    let format = MqttPayloadFormat::parse(effective.mqtt.format.as_deref().unwrap_or("json"))?;
    let mut cfg = MqttBridgeConfig::new(url.to_string());
    cfg.format = format;
    cfg.username = effective.mqtt.username.clone().filter(|s| !s.trim().is_empty());
    cfg.password = effective.mqtt.password.clone().filter(|s| !s.is_empty());
    if let Some(p) = effective.mqtt.topic_prefix.as_deref().map(str::trim) {
        if !p.is_empty() {
            cfg.topic_prefix = p.to_string();
        }
    }
    if let Some(g) = effective.mqtt.group_id.as_deref().map(str::trim) {
        if !g.is_empty() {
            cfg.group_id = g.to_string();
        }
    }
    if let Some(n) = effective.mqtt.node_id.as_deref().map(str::trim) {
        if !n.is_empty() {
            cfg.edge_node_id = n.to_string();
        }
    }
    if let Some(qos) = effective.mqtt.qos {
        cfg.qos = qos.min(1);
    }
    cfg.ca_cert_path = effective
        .mqtt
        .ca_cert_path
        .clone()
        .filter(|s| !s.trim().is_empty());
    cfg.insecure_skip_verify = effective.mqtt.insecure_skip_verify.unwrap_or(false);
    cfg.allow_write_back = effective.mqtt.allow_write_back.unwrap_or(false);
    Ok(Some(cfg))
}

/// Build the redacted [`RuntimeConfigView`] exposed by `GET /api/v1/runtime/config`.
pub fn build_runtime_config_view(state: &CollectorState) -> RuntimeConfigView {
    let udts: Vec<RuntimeUdtSummary> = collect_all_udts(state)
        .into_iter()
        .map(|u| RuntimeUdtSummary {
            name: u.name,
            member_count: u.members.len(),
            members: u.members.into_iter().map(|m| m.name).collect(),
        })
        .collect();

    let (sink_name, sink_target) = state.historian_sink_meta();
    let hist_running = state.active_historian().is_some();
    let active_mqtt = state.mqtt_bridge_status.read().clone();

    let store = state.runtime_store.read();
    let effective = store.effective();
    let secrets_present = store.secrets_presence();

    RuntimeConfigView {
        effective: effective.redacted(),
        override_config: store.override_runtime.redacted(),
        core_config: store.core_runtime.as_ref().map(RuntimeConfig::redacted),
        policy: store.policy.clone(),
        secrets_present,
        core_sync: store.core_sync.clone(),
        available_udts: udts,
        active_historian: ActiveHistorianSummary {
            sink: sink_name,
            sink_target,
            running: hist_running,
        },
        active_mqtt,
        bootstrap: store.bootstrap.clone(),
    }
}

/// Synchronize the live [`HistorianPipeline`] default policy and all per-tag resolved storage
/// policies (storage mode, periodic group frequency, decoupled deadband, min_change, max_gap,
/// and dirty-data sanitization rules) across project tags, dynamic drivers, memory tags, and
/// runtime overrides — without restarting the WAL or TSDB sink.
pub fn sync_historian_tag_policies(state: &CollectorState) {
    let Some(hist) = state.active_historian() else {
        return;
    };

    let (eff_hist, project_tags) = {
        let store = state.runtime_store.read();
        (store.effective().historian, store.project_tags.clone())
    };
    let current_default = hist.default_policy();
    let enable_sdt = eff_hist
        .enable_sdt
        .unwrap_or(current_default.deadband_mode == HistoryDeadbandMode::Sdt);
    let default_sdt = SdtConfig {
        comp_dev: eff_hist
            .sdt_deviation
            .unwrap_or(current_default.deadband_value),
        comp_max_interval_ns: eff_hist
            .sdt_max_interval_ms
            .map(|ms| ms.saturating_mul(1_000_000).min(i64::MAX as u64) as i64)
            .unwrap_or(current_default.max_gap_ns),
        comp_min_interval_ns: eff_hist
            .sdt_min_interval_ms
            .map(|ms| ms.saturating_mul(1_000_000).min(i64::MAX as u64) as i64)
            .unwrap_or(current_default.min_interval_ns),
    };

    let default_policy =
        resolve_tag_history_policy(&eff_hist, enable_sdt, default_sdt, None, None);
    hist.set_default_policy(default_policy);

    let mut per_path: HashMap<String, (Option<String>, Option<HistoryPolicyOverride>)> =
        HashMap::new();

    for t in &project_tags {
        if t.history_group.is_some() || t.history_policy.is_some() {
            per_path.insert(
                t.path.clone(),
                (t.history_group.clone(), t.history_policy.clone()),
            );
        }
    }

    for drv in state.driver_manager.list_specs() {
        for dt in drv.tags {
            if dt.history_group.is_some() || dt.history_policy.is_some() {
                let entry = per_path.entry(dt.path).or_insert((None, None));
                if dt.history_group.is_some() {
                    entry.0 = dt.history_group;
                }
                if let Some(hp) = dt.history_policy {
                    match &mut entry.1 {
                        Some(existing) => existing.merge_from(&hp),
                        None => entry.1 = Some(hp),
                    }
                }
            }
        }
    }

    for mt in state.memory_tags.list_active(None) {
        if let Some(dev) = mt.sdt_deviation {
            let entry = per_path.entry(mt.path).or_insert((None, None));
            let ov = entry.1.get_or_insert_with(HistoryPolicyOverride::default);
            if ov.deadband_value.is_none() {
                ov.deadband_mode.get_or_insert(HistoryDeadbandMode::Sdt);
                ov.deadband_value = Some(dev);
            }
        }
    }

    let overrides_map = state.tag_config_overrides.read().clone();
    for (path, patch) in overrides_map {
        if patch.history_group.is_none()
            && patch.history_policy.is_none()
            && patch.sdt_deviation.is_none()
        {
            continue;
        }
        let entry = per_path.entry(path).or_insert((None, None));
        if let Some(hg) = patch.history_group {
            let clean = hg.trim();
            entry.0 = if clean.is_empty() {
                None
            } else {
                Some(clean.to_string())
            };
        }
        if let Some(hp) = patch.history_policy {
            match &mut entry.1 {
                Some(existing) => existing.merge_from(&hp),
                None => entry.1 = Some(hp),
            }
        }
        if let Some(dev) = patch.sdt_deviation {
            let ov = entry.1.get_or_insert_with(HistoryPolicyOverride::default);
            if ov.deadband_value.is_none() {
                ov.deadband_mode.get_or_insert(HistoryDeadbandMode::Sdt);
                ov.deadband_value = Some(dev);
            }
        }
    }

    let mut resolved_overrides: HashMap<TagId, ResolvedTagHistoryPolicy> =
        HashMap::with_capacity(per_path.len());
    for (path, (group, policy_ov)) in per_path {
        if let Some(tag_id) = state.tag_engine.lookup(&path) {
            let resolved = resolve_tag_history_policy(
                &eff_hist,
                enable_sdt,
                default_sdt,
                group.as_deref(),
                policy_ov.as_ref(),
            );
            resolved_overrides.insert(tag_id, resolved);
        }
    }
    hist.replace_tag_policies(resolved_overrides);
}

/// Re-apply all per-tag SDT & historian storage policies onto the currently active [`HistorianPipeline`].
pub fn reapply_tag_sdt_configs(state: &CollectorState) {
    sync_historian_tag_policies(state);
}

/// Return current Historian storage groups, dirty-data defaults, scheduled cleanup policy, and
/// active periodic bucket counts (`GET /api/v1/historian/groups`).
pub fn get_historian_groups(state: &CollectorState) -> HistorianGroupsView {
    let eff_hist = state.runtime_store.read().effective().historian;
    let mut active_periodic_buckets = BTreeMap::new();
    if let Some(hist) = state.active_historian() {
        let def_pol = hist.default_policy();
        let buckets = if matches!(
            def_pol.mode,
            HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid
        ) {
            let history_ids: Vec<TagId> = state
                .tag_engine
                .all_tag_ids()
                .into_iter()
                .filter(|&id| state.tag_engine.is_history_enabled(id))
                .collect();
            hist.periodic_schedule_buckets_for(&history_ids)
        } else {
            hist.periodic_schedule_buckets()
        };
        for (interval_ms, ids) in buckets {
            active_periodic_buckets.insert(interval_ms, ids.len());
        }
    }

    HistorianGroupsView {
        default_group: eff_hist.default_group,
        groups: eff_hist.groups,
        dirty_data: eff_hist.dirty_data,
        cleanup: eff_hist.cleanup,
        active_periodic_buckets,
    }
}

/// Validate and hot-apply Historian storage groups, dirty-data defaults, and scheduled cleanup
/// rules in place without tearing down the active Disk WAL or TSDB sink (`PUT /api/v1/historian/groups`).
pub async fn update_historian_groups(
    state: &CollectorState,
    req: UpdateHistorianGroupsRequest,
) -> Result<HistorianGroupsView, String> {
    let _reconfig_guard = state.runtime_reconfig_lock.lock().await;

    {
        let mut store = state.runtime_store.write();
        let prev_hist = store.override_runtime.historian.clone();

        if req.clear_default_group {
            store.override_runtime.historian.default_group = None;
        } else if let Some(dg) = req.default_group {
            let clean = dg.trim();
            store.override_runtime.historian.default_group = if clean.is_empty() {
                None
            } else {
                Some(clean.to_string())
            };
        }
        if let Some(groups) = req.groups {
            store.override_runtime.historian.groups = groups;
        }
        if let Some(dirty) = req.dirty_data {
            store.override_runtime.historian.dirty_data = dirty;
        }
        if let Some(cleanup) = req.cleanup {
            store.override_runtime.historian.cleanup = cleanup;
        }

        let eff = store.effective();
        if let Err(err) = validate_historian_runtime(&eff.historian) {
            store.override_runtime.historian = prev_hist;
            return Err(err);
        }
    }

    sync_historian_tag_policies(state);
    state.schedule_persist_state();
    Ok(get_historian_groups(state))
}

/// Atomically hot-swap [`CollectorState`]'s active [`HistorianPipeline`] according to `effective`.
pub async fn hot_swap_historian(
    state: &CollectorState,
    effective: &RuntimeConfig,
) -> Result<(), String> {
    let wal_dir = {
        let store = state.runtime_store.read();
        if let Some(dir) = effective
            .historian
            .wal_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            PathBuf::from(dir)
        } else if let Some(d) = &store.wal_dir {
            d.clone()
        } else if let Some(ss) = &state.state_store {
            ss.path()
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("./.suremimi-wal"))
        } else {
            PathBuf::from("./.suremimi-wal")
        }
    };

    let udts = collect_all_udts(state);
    let (project_tags, site, workshop) = {
        let store = state.runtime_store.read();
        let ident = state.identity_snapshot();
        (store.project_tags.clone(), ident.site, ident.workshop)
    };
    let driver_specs = state.driver_manager.list_specs();
    let tag_overrides = state.tag_config_overrides.read().clone();

    // Pre-validate sink configuration BEFORE stopping the running pipeline so invalid payloads
    // never disrupt live acquisition!
    validate_historian_runtime(&effective.historian)?;

    // Stop previous pipeline cleanly so its DiskWal handle flushes & releases cleanly
    let old_pipeline = state.active_historian();
    if let Some(old) = old_pipeline {
        if let Err(err) = old.stop().await {
            warn!(%err, "non-fatal error stopping previous HistorianPipeline during hot-swap");
        }
    }

    let wired = build_wired_historian_from_runtime(
        effective,
        &wal_dir,
        &udts,
        &project_tags,
        &driver_specs,
        &tag_overrides,
        &site,
        &workshop,
    )?;

    state.install_wired_historian(wired);
    reapply_tag_sdt_configs(state);
    Ok(())
}

/// Atomically hot-swap [`CollectorState`]'s northbound MQTT / Sparkplug B bridge according to `effective`.
pub async fn hot_swap_mqtt(
    state: &CollectorState,
    effective: &RuntimeConfig,
) -> Result<(), String> {
    let maybe_cfg = build_mqtt_bridge_config_from_runtime(effective)?;
    let mut guard = state.mqtt_handle.lock().await;
    if let Some(old) = guard.take() {
        old.stop().await;
    }
    if let Some(cfg) = maybe_cfg {
        let (tx, rx) = watch::channel(false);
        let join_handle = spawn_mqtt_bridge_with_shutdown(state.clone(), cfg, rx);
        *guard = Some(RunningMqttHandle {
            shutdown_tx: tx,
            join_handle,
        });
    } else {
        *state.mqtt_bridge_status.write() = None;
    }
    Ok(())
}

/// Basic pre-flight validation of [`HistorianRuntimeConfig`] before tearing down an active pipeline.
pub fn validate_historian_runtime(h: &HistorianRuntimeConfig) -> Result<(), String> {
    let mut seen_groups = std::collections::HashSet::new();
    for grp in &h.groups {
        let name = grp.name.trim();
        if name.is_empty() {
            return Err("historian group `name` cannot be empty".into());
        }
        if !seen_groups.insert(name.to_string()) {
            return Err(format!("duplicate historian group name `{name}`"));
        }
        if matches!(
            grp.mode,
            HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid
        ) {
            if let Some(ms) = grp.sample_interval_ms {
                if ms < 50 {
                    return Err(format!(
                        "historian group `{name}` sample_interval_ms must be >= 50ms"
                    ));
                }
            }
        }
    }
    if let Some(dg) = h
        .default_group
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !h.groups.is_empty() && !seen_groups.contains(dg) {
            return Err(format!(
                "historian default_group `{dg}` does not match any defined group"
            ));
        }
    }

    let sink = h
        .sink
        .as_deref()
        .unwrap_or("memory")
        .trim()
        .to_ascii_lowercase();
    match sink.as_str() {
        "" | "memory" | "mem" => Ok(()),
        "tdengine" => {
            if let Some(url) = h.tdengine.endpoint_url.as_deref().map(str::trim) {
                if !url.is_empty() && !url.starts_with("http://") && !url.starts_with("https://") {
                    return Err("TDengine endpoint_url must start with http:// or https://".into());
                }
            }
            Ok(())
        }
        "questdb" => {
            if let Some(url) = h.questdb.url.as_deref().map(str::trim) {
                if !url.is_empty() {
                    let _ = parse_questdb_transport(url)?;
                }
            }
            Ok(())
        }
        "influxdb" | "influx" | "influxdb2" | "influxdb3" => {
            if let Some(url) = h.influxdb.url.as_deref().map(str::trim) {
                if !url.is_empty() && !url.starts_with("http://") && !url.starts_with("https://") {
                    return Err("InfluxDB url must start with http:// or https://".into());
                }
            }
            Ok(())
        }
        "clickhouse" | "ch" => {
            if let Some(url) = h.clickhouse.url.as_deref().map(str::trim) {
                if !url.is_empty() && !url.starts_with("http://") && !url.starts_with("https://") {
                    return Err("ClickHouse url must start with http:// or https://".into());
                }
            }
            Ok(())
        }
        other => Err(format!(
            "unsupported historian sink `{other}` (expected memory | tdengine | questdb | influxdb | clickhouse)"
        )),
    }
}

/// Apply a user/API runtime configuration update (`PUT /api/v1/runtime/config`), hot-reloading all
/// affected subsystems and persisting the new overrides atomically to `mimi-state.json`.
pub async fn apply_runtime_config_update(
    state: &CollectorState,
    req: UpdateRuntimeConfigRequest,
) -> Result<UpdateRuntimeConfigResponse, String> {
    let _reconfig_guard = state.runtime_reconfig_lock.lock().await;

    let (prev_effective, next_effective, applied_sections, restart_required_fields) = {
        let mut store = state.runtime_store.write();
        let prev_effective = store.effective();
        let prev_override = store.override_runtime.clone();

        if req.clear_override {
            store.override_runtime = RuntimeConfig::default();
        }

        let mut applied = Vec::new();
        let mut restart_req = Vec::new();

        if let Some(policy) = req.policy {
            store.policy = policy;
            applied.push("policy".to_string());
        }

        if let Some(mut node) = req.node {
            // Preserve instance_id bootstrap anchor (do not silently invalidate GAN fingerprint)
            if node
                .instance_id
                .as_deref()
                .is_some_and(|id| !id.trim().is_empty() && id.trim() != store.bootstrap.instance_id)
            {
                restart_req.push("node.instance_id".to_string());
            }
            node.instance_id = None;
            store.override_runtime.node.merge_from(&node);
            applied.push("node".to_string());
        }

        if let Some(mut server) = req.server {
            server.api_token = merge_secret(
                server.api_token,
                prev_effective.server.api_token.as_deref(),
            );
            if server.bind.as_deref().is_some_and(|b| {
                !b.trim().is_empty() && b.trim() != store.bootstrap.bind_addr
            }) {
                restart_req.push("server.bind".to_string());
            }
            if server.tls_cert != prev_override.server.tls_cert && server.tls_cert.is_some() {
                restart_req.push("server.tls_cert".to_string());
            }
            if server.tls_key != prev_override.server.tls_key && server.tls_key.is_some() {
                restart_req.push("server.tls_key".to_string());
            }
            store.override_runtime.server.merge_from(&server);
            applied.push("server".to_string());
        }

        if let Some(mut hist) = req.historian {
            // Preserve secrets when omitted or redacted
            hist.tdengine.password = merge_secret(
                hist.tdengine.password,
                prev_effective.historian.tdengine.password.as_deref(),
            );
            hist.questdb.token = merge_secret(
                hist.questdb.token,
                prev_effective.historian.questdb.token.as_deref(),
            );
            hist.influxdb.token = merge_secret(
                hist.influxdb.token,
                prev_effective.historian.influxdb.token.as_deref(),
            );
            hist.clickhouse.password = merge_secret(
                hist.clickhouse.password,
                prev_effective.historian.clickhouse.password.as_deref(),
            );
            validate_historian_runtime(&hist)?;
            // Replace historian override cleanly so deleting a super_table or route rule takes effect!
            store.override_runtime.historian = hist;
            applied.push("historian".to_string());
        }

        if let Some(mut mqtt) = req.mqtt {
            mqtt.password = merge_secret(mqtt.password, prev_effective.mqtt.password.as_deref());
            // Validate broker URL / format if non-empty
            if let Some(url) = mqtt.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let _ = crate::mqtt_bridge::parse_mqtt_broker_url(url)?;
            }
            if let Some(fmt) = mqtt.format.as_deref() {
                let _ = MqttPayloadFormat::parse(fmt)?;
            }
            store.override_runtime.mqtt = mqtt;
            applied.push("mqtt".to_string());
        }

        if let Some(prefix) = req.upstream_gan_tag_prefix {
            let trimmed = prefix.trim().to_string();
            store.override_runtime.upstream.gan_tag_prefix = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            };
            applied.push("upstream.gan_tag_prefix".to_string());
        }

        let next_effective = store.effective();
        if let Err(err) = validate_historian_runtime(&next_effective.historian) {
            // Rollback in-memory store on validation failure
            store.override_runtime = prev_override;
            return Err(err);
        }
        (prev_effective, next_effective, applied, restart_req)
    };

    let (historian_restarted, mqtt_restarted) =
        apply_effective_runtime_delta(state, &prev_effective, &next_effective).await?;

    state.schedule_persist_state();

    Ok(UpdateRuntimeConfigResponse {
        ok: true,
        applied_sections,
        restart_required_fields,
        historian_restarted,
        mqtt_restarted,
        view: build_runtime_config_view(state),
    })
}

/// Apply the runtime delta between `prev` and `next` effective [`RuntimeConfig`] onto live
/// subsystems inside [`CollectorState`].
pub async fn apply_effective_runtime_delta(
    state: &CollectorState,
    prev: &RuntimeConfig,
    next: &RuntimeConfig,
) -> Result<(bool, bool), String> {
    // 1. Live node identity metadata
    {
        let mut ident = state.identity.write();
        if let Some(dn) = next
            .node
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            ident.display_name = dn.to_string();
        }
        if let Some(site) = next
            .node
            .site
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            ident.site = site.to_string();
        }
        if let Some(ws) = next
            .node
            .workshop
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            ident.workshop = ws.to_string();
        }
    }

    // 2. Live security & server switches
    if let Some(ro) = next.server.read_only {
        state.set_read_only(ro);
    }
    if next.server.api_token != prev.server.api_token
        || next.server.allow_anonymous_lan != prev.server.allow_anonymous_lan
    {
        let allow_anon = next.server.allow_anonymous_lan.unwrap_or(false);
        if allow_anon && next.server.api_token.as_deref().map(str::trim).unwrap_or("").is_empty() {
            state.set_api_token(None);
        } else {
            state.set_api_token(next.server.api_token.clone());
        }
    }

    // 3. Simulator toggle / interval (when CLI registered a hook)
    if next.server.no_sim != prev.server.no_sim
        || next.server.sim_interval_ms != prev.server.sim_interval_ms
    {
        if let Some(hook) = state.simulator_control.read().clone() {
            let enabled = !next.server.no_sim.unwrap_or(false);
            let interval = next.server.sim_interval_ms.unwrap_or(1000).clamp(50, 60_000);
            hook(enabled, interval);
        }
    }

    // 4. Managed Python worker toggle
    if next.server.disable_python_worker != prev.server.disable_python_worker {
        if next.server.disable_python_worker.unwrap_or(false) {
            state.script_manager.shutdown_worker().await;
        } else if let Some((base_url, mut py_cfg)) = state.python_worker_boot.read().clone() {
            py_cfg.disabled = false;
            if let Some(bin) = &next.server.python_bin {
                py_cfg.python_bin = Some(bin.clone());
            }
            state.script_manager.start_worker(base_url, py_cfg);
        }
    }

    // 5. Historian pipeline hot-swap (when sink/WAL/routing changed) or zero-downtime in-place policy sync
    let mut historian_restarted = false;
    if next.historian != prev.historian {
        let sink_or_wal_changed = prev.historian.sink != next.historian.sink
            || prev.historian.wal_dir != next.historian.wal_dir
            || prev.historian.wal_max_total_bytes != next.historian.wal_max_total_bytes
            || prev.historian.flush_batch_size != next.historian.flush_batch_size
            || prev.historian.flush_interval_ms != next.historian.flush_interval_ms
            || prev.historian.routing != next.historian.routing
            || prev.historian.tdengine != next.historian.tdengine
            || prev.historian.questdb != next.historian.questdb
            || prev.historian.influxdb != next.historian.influxdb
            || prev.historian.clickhouse != next.historian.clickhouse;
        if sink_or_wal_changed {
            hot_swap_historian(state, next).await?;
            historian_restarted = true;
            info!(
                sink = next.historian.sink.as_deref().unwrap_or("memory"),
                "hot-swapped SureMimi HistorianPipeline"
            );
        } else {
            sync_historian_tag_policies(state);
            info!("hot-updated SureMimi Historian storage groups & dirty-data policies in place");
        }
    }

    // 6. Northbound MQTT bridge hot-swap (only when mqtt config actually changed)
    let mut mqtt_restarted = false;
    if next.mqtt != prev.mqtt {
        hot_swap_mqtt(state, next).await?;
        mqtt_restarted = true;
        info!(
            broker = next.mqtt.url.as_deref().unwrap_or("<disabled>"),
            "hot-swapped SureMimi northbound MQTT bridge"
        );
    }

    Ok((historian_restarted, mqtt_restarted))
}

/// Online connection probe for `POST /api/v1/historian/test` without altering the running pipeline.
pub async fn test_historian_connection(
    state: &CollectorState,
    req: HistorianTestRequest,
) -> HistorianTestResult {
    let start = Instant::now();
    let effective_prev = state.runtime_store.read().effective();
    let mut h = req
        .historian
        .unwrap_or_else(|| effective_prev.historian.clone());

    // Fill redacted/empty secrets from currently saved effective config so users can click "Test"
    // without retyping passwords!
    h.tdengine.password = merge_secret(
        h.tdengine.password,
        effective_prev.historian.tdengine.password.as_deref(),
    );
    h.questdb.token = merge_secret(
        h.questdb.token,
        effective_prev.historian.questdb.token.as_deref(),
    );
    h.influxdb.token = merge_secret(
        h.influxdb.token,
        effective_prev.historian.influxdb.token.as_deref(),
    );
    h.clickhouse.password = merge_secret(
        h.clickhouse.password,
        effective_prev.historian.clickhouse.password.as_deref(),
    );

    let sink = h
        .sink
        .as_deref()
        .unwrap_or("memory")
        .trim()
        .to_ascii_lowercase();

    match sink.as_str() {
        "" | "memory" | "mem" => HistorianTestResult {
            ok: true,
            sink: "memory".to_string(),
            target: "local-wal+memory".to_string(),
            latency_ms: start.elapsed().as_millis() as u64,
            server_version: Some(env!("CARGO_PKG_VERSION").to_string()),
            message: "本地 Disk WAL + 内存历史引擎就绪".to_string(),
        },
        "tdengine" => {
            let defaults = TdengineConfig::default();
            let base = h
                .tdengine
                .endpoint_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .trim_end_matches('/');
            let db = h
                .tdengine
                .database
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.database);
            let user = h
                .tdengine
                .username
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.username);
            let pass = h
                .tdengine
                .password
                .as_deref()
                .unwrap_or(&defaults.password);
            let target = format!("{base}/{db}");
            let timeout_ms = h.tdengine.timeout_ms.unwrap_or(5_000).clamp(500, 15_000);

            let client = match reqwest::Client::builder()
                .timeout(Duration::from_millis(timeout_ms))
                .no_proxy()
                .build()
            {
                Ok(c) => c,
                Err(e) => {
                    return HistorianTestResult {
                        ok: false,
                        sink: "tdengine".to_string(),
                        target,
                        latency_ms: start.elapsed().as_millis() as u64,
                        server_version: None,
                        message: format!("HTTP 客户端初始化失败: {e}"),
                    };
                }
            };

            let db_url = format!("{base}/rest/sql/{db}");
            match client
                .post(&db_url)
                .basic_auth(user, Some(pass))
                .body("SELECT SERVER_VERSION()")
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    let parsed = serde_json::from_str::<serde_json::Value>(&body).ok();
                    let code = parsed
                        .as_ref()
                        .and_then(|v| v.get("code"))
                        .and_then(|c| c.as_i64())
                        .unwrap_or(-1);
                    if status.is_success() && code == 0 {
                        let ver = parsed
                            .as_ref()
                            .and_then(|v| v.get("data"))
                            .and_then(|d| d.get(0))
                            .and_then(|r| r.get(0))
                            .and_then(|s| s.as_str())
                            .map(ToString::to_string);
                        return HistorianTestResult {
                            ok: true,
                            sink: "tdengine".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: ver.clone(),
                            message: format!(
                                "TDengine 连通正常，目标库 `{db}` 已就绪{}",
                                ver.map(|v| format!(" (v{v})")).unwrap_or_default()
                            ),
                        };
                    }
                    let desc = parsed
                        .as_ref()
                        .and_then(|v| v.get("desc"))
                        .and_then(|s| s.as_str())
                        .unwrap_or(&body)
                        .to_string();
                    // If database does not exist yet, probe `/rest/sql` root to verify credentials & connectivity
                    if desc.to_ascii_lowercase().contains("database not exist")
                        || desc.to_ascii_lowercase().contains("does not exist")
                    {
                        let root_url = format!("{base}/rest/sql");
                        if let Ok(root_resp) = client
                            .post(&root_url)
                            .basic_auth(user, Some(pass))
                            .body("SELECT SERVER_VERSION()")
                            .send()
                            .await
                        {
                            let root_body = root_resp.text().await.unwrap_or_default();
                            if let Ok(rv) = serde_json::from_str::<serde_json::Value>(&root_body) {
                                if rv.get("code").and_then(|c| c.as_i64()) == Some(0) {
                                    let ver = rv
                                        .get("data")
                                        .and_then(|d| d.get(0))
                                        .and_then(|r| r.get(0))
                                        .and_then(|s| s.as_str())
                                        .map(ToString::to_string);
                                    let auto_create =
                                        h.tdengine.auto_create_schema.unwrap_or(true);
                                    return HistorianTestResult {
                                        ok: auto_create,
                                        sink: "tdengine".to_string(),
                                        target,
                                        latency_ms: start.elapsed().as_millis() as u64,
                                        server_version: ver,
                                        message: if auto_create {
                                            format!(
                                                "TDengine 认证成功，库 `{db}` 尚未创建（auto_create_schema=true，写入时将自动按 PRECISION 'ms' 建库建超级表）"
                                            )
                                        } else {
                                            format!(
                                                "TDengine 认证成功，但库 `{db}` 不存在且 auto_create_schema=false"
                                            )
                                        },
                                    };
                                }
                            }
                        }
                    }
                    HistorianTestResult {
                        ok: false,
                        sink: "tdengine".to_string(),
                        target,
                        latency_ms: start.elapsed().as_millis() as u64,
                        server_version: None,
                        message: format!("TDengine 返回错误 (HTTP {}): {desc}", status.as_u16()),
                    }
                }
                Err(e) => HistorianTestResult {
                    ok: false,
                    sink: "tdengine".to_string(),
                    target,
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: format!("无法连接 TDengine ({base}): {e}"),
                },
            }
        }
        "questdb" => {
            let raw_url = h
                .questdb
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("http://127.0.0.1:9000/write");
            match parse_questdb_transport(raw_url) {
                Ok((QuestDbTransport::Tcp { addr }, target)) => {
                    match tokio::time::timeout(
                        Duration::from_secs(5),
                        tokio::net::TcpStream::connect(&addr),
                    )
                    .await
                    {
                        Ok(Ok(_)) => HistorianTestResult {
                            ok: true,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: format!("QuestDB ILP TCP ({addr}) 连通正常"),
                        },
                        Ok(Err(e)) => HistorianTestResult {
                            ok: false,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: format!("QuestDB TCP 连接失败: {e}"),
                        },
                        Err(_) => HistorianTestResult {
                            ok: false,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: "QuestDB TCP 连接超时 (5s)".to_string(),
                        },
                    }
                }
                Ok((QuestDbTransport::Http { url, .. }, target)) => {
                    let base = url
                        .trim_end_matches('/')
                        .strip_suffix("/write")
                        .unwrap_or(url.trim_end_matches('/'));
                    let probe_url = format!("{base}/exec?query=SELECT+1");
                    let client = reqwest::Client::builder()
                        .timeout(Duration::from_secs(5))
                        .no_proxy()
                        .build()
                        .unwrap();
                    let mut req_b = client.get(&probe_url);
                    if let Some(tok) = h.questdb.token.as_deref().filter(|s| !s.is_empty()) {
                        req_b = req_b.bearer_auth(tok);
                    }
                    match req_b.send().await {
                        Ok(r) if r.status().is_success() => HistorianTestResult {
                            ok: true,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: "QuestDB HTTP SQL 探活成功".to_string(),
                        },
                        Ok(r) => HistorianTestResult {
                            ok: false,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: format!("QuestDB 返回 HTTP {}", r.status().as_u16()),
                        },
                        Err(e) => HistorianTestResult {
                            ok: false,
                            sink: "questdb".to_string(),
                            target,
                            latency_ms: start.elapsed().as_millis() as u64,
                            server_version: None,
                            message: format!("QuestDB HTTP 连接失败: {e}"),
                        },
                    }
                }
                Err(msg) => HistorianTestResult {
                    ok: false,
                    sink: "questdb".to_string(),
                    target: raw_url.to_string(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: msg,
                },
            }
        }
        "influxdb" | "influx" | "influxdb2" | "influxdb3" => {
            let defaults = InfluxDbConfig::default();
            let base = h
                .influxdb
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .trim_end_matches('/');
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .no_proxy()
                .build()
                .unwrap();
            let probe_url = format!("{base}/health");
            let mut req_b = client.get(&probe_url);
            if let Some(tok) = h.influxdb.token.as_deref().filter(|s| !s.is_empty()) {
                req_b = req_b.header("Authorization", format!("Token {tok}"));
            }
            match req_b.send().await {
                Ok(r) if r.status().is_success() => {
                    let body = r.text().await.unwrap_or_default();
                    let ver = serde_json::from_str::<serde_json::Value>(&body)
                        .ok()
                        .and_then(|v| v.get("version").and_then(|s| s.as_str()).map(ToString::to_string));
                    HistorianTestResult {
                        ok: true,
                        sink: "influxdb".to_string(),
                        target: base.to_string(),
                        latency_ms: start.elapsed().as_millis() as u64,
                        server_version: ver,
                        message: "InfluxDB /health 连通正常".to_string(),
                    }
                }
                Ok(r) => HistorianTestResult {
                    ok: false,
                    sink: "influxdb".to_string(),
                    target: base.to_string(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: format!("InfluxDB 返回 HTTP {}", r.status().as_u16()),
                },
                Err(e) => HistorianTestResult {
                    ok: false,
                    sink: "influxdb".to_string(),
                    target: base.to_string(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: format!("无法连接 InfluxDB: {e}"),
                },
            }
        }
        "clickhouse" | "ch" => {
            let defaults = ClickHouseConfig::default();
            let base = h
                .clickhouse
                .url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&defaults.endpoint_url)
                .trim_end_matches('/');
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .no_proxy()
                .build()
                .unwrap();
            let mut req_b = client.post(base).body("SELECT version()");
            if let Some(user) = h.clickhouse.username.as_deref().filter(|s| !s.is_empty()) {
                req_b = req_b.basic_auth(user, h.clickhouse.password.as_deref());
            }
            match req_b.send().await {
                Ok(r) if r.status().is_success() => {
                    let ver = r.text().await.unwrap_or_default().trim().to_string();
                    HistorianTestResult {
                        ok: true,
                        sink: "clickhouse".to_string(),
                        target: base.to_string(),
                        latency_ms: start.elapsed().as_millis() as u64,
                        server_version: if ver.is_empty() { None } else { Some(ver.clone()) },
                        message: format!("ClickHouse 连通正常 ({ver})"),
                    }
                }
                Ok(r) => HistorianTestResult {
                    ok: false,
                    sink: "clickhouse".to_string(),
                    target: base.to_string(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: format!("ClickHouse 返回 HTTP {}", r.status().as_u16()),
                },
                Err(e) => HistorianTestResult {
                    ok: false,
                    sink: "clickhouse".to_string(),
                    target: base.to_string(),
                    latency_ms: start.elapsed().as_millis() as u64,
                    server_version: None,
                    message: format!("无法连接 ClickHouse: {e}"),
                },
            }
        }
        other => HistorianTestResult {
            ok: false,
            sink: other.to_string(),
            target: String::new(),
            latency_ms: start.elapsed().as_millis() as u64,
            server_version: None,
            message: format!("不支持的 Historian Sink 类型 `{other}`"),
        },
    }
}

/// Online MQTT connection test for `POST /api/v1/mqtt/test`.
pub async fn test_mqtt_from_request(
    state: &CollectorState,
    req: MqttTestRequest,
) -> MqttTestResult {
    let eff = state.runtime_store.read().effective();
    let mut mqtt = req.mqtt.unwrap_or_else(|| eff.mqtt.clone());
    mqtt.password = merge_secret(mqtt.password, eff.mqtt.password.as_deref());
    let mut tmp_rt = RuntimeConfig::default();
    tmp_rt.mqtt = mqtt;
    match build_mqtt_bridge_config_from_runtime(&tmp_rt) {
        Ok(Some(cfg)) => test_mqtt_connection(&cfg).await,
        Ok(None) => MqttTestResult {
            ok: false,
            broker_url: String::new(),
            latency_ms: 0,
            message: "请先填写 MQTT Broker URL".to_string(),
        },
        Err(msg) => MqttTestResult {
            ok: false,
            broker_url: tmp_rt.mqtt.url.unwrap_or_default(),
            latency_ms: 0,
            message: msg,
        },
    }
}

/// Parse SureCore Config Server flat runtime properties (`service=suremimi`) into a [`RuntimeConfig`].
pub fn parse_core_runtime_properties(props: &BTreeMap<String, String>) -> RuntimeConfig {
    let mut rt = RuntimeConfig::default();

    let get = |key: &str| -> Option<String> {
        props
            .get(key)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };

    if let Some(site) = get("suremimi.site.code") {
        rt.node.site = Some(site);
    }

    if let Some(sink) = get("suremimi.historian.sink") {
        rt.historian.sink = Some(sink.to_ascii_lowercase());
    }
    if let Some(v) = get("suremimi.historian.tdengine.endpoint-url") {
        rt.historian.tdengine.endpoint_url = Some(v);
    }
    if let Some(v) = get("suremimi.historian.tdengine.database") {
        rt.historian.tdengine.database = Some(v);
    }
    if let Some(v) = get("suremimi.historian.tdengine.super-table") {
        rt.historian.tdengine.super_table = Some(v);
    }
    if let Some(v) = get("suremimi.historian.tdengine.username") {
        rt.historian.tdengine.username = Some(v);
    }
    if let Some(v) = props.get("suremimi.historian.tdengine.password") {
        if !v.is_empty() {
            rt.historian.tdengine.password = Some(v.clone());
        }
    }
    if let Some(v) = get("suremimi.historian.questdb.url") {
        rt.historian.questdb.url = Some(v);
    }
    if let Some(v) = props.get("suremimi.historian.questdb.token") {
        if !v.is_empty() {
            rt.historian.questdb.token = Some(v.clone());
        }
    }
    if let Some(v) = get("suremimi.historian.influxdb.url") {
        rt.historian.influxdb.url = Some(v);
    }
    if let Some(v) = get("suremimi.historian.influxdb.org") {
        rt.historian.influxdb.org = Some(v);
    }
    if let Some(v) = get("suremimi.historian.influxdb.bucket") {
        rt.historian.influxdb.bucket = Some(v);
    }
    if let Some(v) = props.get("suremimi.historian.influxdb.token") {
        if !v.is_empty() {
            rt.historian.influxdb.token = Some(v.clone());
        }
    }
    if let Some(v) = get("suremimi.historian.clickhouse.url") {
        rt.historian.clickhouse.url = Some(v);
    }
    if let Some(v) = get("suremimi.historian.clickhouse.database") {
        rt.historian.clickhouse.database = Some(v);
    }
    if let Some(v) = get("suremimi.historian.clickhouse.username") {
        rt.historian.clickhouse.username = Some(v);
    }
    if let Some(v) = props.get("suremimi.historian.clickhouse.password") {
        if !v.is_empty() {
            rt.historian.clickhouse.password = Some(v.clone());
        }
    }

    if let Some(v) = get("suremimi.mqtt.url") {
        rt.mqtt.url = Some(v);
    }
    if let Some(v) = get("suremimi.mqtt.format") {
        rt.mqtt.format = Some(v);
    }
    if let Some(v) = get("suremimi.mqtt.username") {
        rt.mqtt.username = Some(v);
    }
    if let Some(v) = props.get("suremimi.mqtt.password") {
        if !v.is_empty() {
            rt.mqtt.password = Some(v.clone());
        }
    }

    rt
}

#[derive(Deserialize)]
struct CoreRuntimeResponseEnvelope {
    #[serde(default)]
    data: Option<CoreRuntimeServicePayload>,
    #[serde(default)]
    properties: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
struct CoreRuntimeServicePayload {
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

/// Apply freshly pulled SureCore Config Server defaults onto `state` (only triggers a hot-swap if
/// the effective config actually changed).
pub async fn apply_core_pulled_runtime(
    state: &CollectorState,
    core_rt: RuntimeConfig,
    props_hash: String,
) -> Result<bool, String> {
    let _reconfig_guard = state.runtime_reconfig_lock.lock().await;
    let now_ms = Utc::now().timestamp_millis();

    let (prev_eff, next_eff, changed) = {
        let mut store = state.runtime_store.write();
        store.core_sync.last_sync_at_ms = Some(now_ms);
        store.core_sync.last_success_at_ms = Some(now_ms);
        store.core_sync.last_error = None;
        if store.core_sync.applied_hash.as_deref() == Some(props_hash.as_str()) {
            return Ok(false);
        }
        let prev_eff = store.effective();
        store.core_runtime = if core_rt.is_empty() {
            None
        } else {
            Some(core_rt)
        };
        store.core_sync.applied_hash = Some(props_hash);
        let next_eff = store.effective();
        let changed = next_eff != prev_eff;
        (prev_eff, next_eff, changed)
    };

    if changed {
        let (hist_swapped, mqtt_swapped) =
            apply_effective_runtime_delta(state, &prev_eff, &next_eff).await?;
        info!(
            historian_restarted = hist_swapped,
            mqtt_restarted = mqtt_swapped,
            "applied hot-synced SureCore Config Server defaults to SureMimi"
        );
        return Ok(hist_swapped || mqtt_swapped);
    }
    Ok(false)
}

/// Spawn optional non-blocking background pull from SureCore IAM Config Server
/// (`GET {core_url}/api/v1/platform/config/runtime?service=suremimi`).
///
/// Honors pure-OT independence: unreachable Core or non-2xx responses never block acquisition.
pub fn spawn_core_config_sync(
    state: CollectorState,
    core_url: String,
    internal_secret: Option<String>,
    interval: Duration,
) -> JoinHandle<()> {
    let clean_base = core_url.trim().trim_end_matches('/').to_string();
    let endpoint = format!("{clean_base}/api/v1/platform/config/runtime?service=suremimi");
    {
        let mut store = state.runtime_store.write();
        store.core_sync.enabled = true;
        store.core_sync.core_url = Some(clean_base.clone());
    }

    tokio::spawn(async move {
        let client = match reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .no_proxy()
            .build()
        {
            Ok(c) => c,
            Err(err) => {
                warn!(%err, "failed to create SureCore config sync HTTP client");
                return;
            }
        };

        let mut ticker = tokio::time::interval(interval.max(Duration::from_secs(2)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            ticker.tick().await;
            let mut req = client
                .get(&endpoint)
                .header("Accept-Encoding", "identity");
            if let Some(sec) = internal_secret.as_deref().filter(|s| !s.trim().is_empty()) {
                req = req.header("X-Internal-Secret", sec.trim());
            }

            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    let body = resp.text().await.unwrap_or_default();
                    match serde_json::from_str::<CoreRuntimeResponseEnvelope>(&body) {
                        Ok(env) => {
                            let props = env
                                .data
                                .map(|d| d.properties)
                                .or(env.properties)
                                .unwrap_or_default();
                            let canonical =
                                serde_json::to_string(&props).unwrap_or_else(|_| body.clone());
                            let hash = hex_sha256(canonical.as_bytes());
                            let parsed = parse_core_runtime_properties(&props);
                            if let Err(err) = apply_core_pulled_runtime(&state, parsed, hash).await
                            {
                                let mut store = state.runtime_store.write();
                                store.core_sync.last_sync_at_ms =
                                    Some(Utc::now().timestamp_millis());
                                store.core_sync.last_error = Some(err.clone());
                                warn!(%err, "failed to apply SureCore config sync snapshot");
                            }
                        }
                        Err(err) => {
                            let mut store = state.runtime_store.write();
                            store.core_sync.last_sync_at_ms = Some(Utc::now().timestamp_millis());
                            store.core_sync.last_error =
                                Some(format!("invalid JSON from SureCore Config Server: {err}"));
                        }
                    }
                }
                Ok(resp) => {
                    let msg = format!("HTTP {} from {}", resp.status().as_u16(), endpoint);
                    debug!(%msg, "SureCore config sync poll non-2xx (non-blocking)");
                    let mut store = state.runtime_store.write();
                    store.core_sync.last_sync_at_ms = Some(Utc::now().timestamp_millis());
                    store.core_sync.last_error = Some(msg);
                }
                Err(err) => {
                    let msg = format!("SureCore Config Server unreachable: {err}");
                    debug!(%msg, "SureCore config sync unreachable (non-blocking)");
                    let mut store = state.runtime_store.write();
                    store.core_sync.last_sync_at_ms = Some(Utc::now().timestamp_millis());
                    store.core_sync.last_error = Some(msg);
                }
            }
        }
    })
}

fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Resolve the managed `tcp_protocols.yaml` path next to the Python scripts directory.
pub fn resolve_tcp_protocols_file_path(state: &CollectorState) -> Option<PathBuf> {
    let dir = state.script_manager.scripts_dir();
    if !dir.as_os_str().is_empty() {
        return Some(dir.join("tcp_protocols.yaml"));
    }
    state
        .state_store
        .as_ref()
        .and_then(|s| s.path().parent().map(|p| p.join("scripts").join("tcp_protocols.yaml")))
}

/// Read the active TCP protocol configuration (`GET /api/v1/tcp-protocols`).
pub fn get_tcp_protocols_view(state: &CollectorState, worker_restarted: bool) -> TcpProtocolsView {
    let file_path = resolve_tcp_protocols_file_path(state);
    let mut yaml = state.tcp_protocols_yaml.read().clone();
    if yaml.trim().is_empty() {
        if let Some(path) = &file_path {
            if let Ok(disk_yaml) = fs::read_to_string(path) {
                yaml = disk_yaml;
            }
        }
    }
    if yaml.trim().is_empty() {
        yaml = "channels: {}\n".to_string();
    }
    let parsed_doc = serde_yaml::from_str::<serde_json::Value>(&yaml)
        .unwrap_or_else(|_| serde_json::json!({ "channels": {} }));
    let channels = parsed_doc
        .get("channels")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let channel_count = match &channels {
        serde_json::Value::Object(m) => m.len(),
        serde_json::Value::Array(a) => a.len(),
        _ => 0,
    };
    TcpProtocolsView {
        yaml,
        channels,
        channel_count,
        file_path: file_path.map(|p| p.display().to_string()),
        worker_restarted,
    }
}

/// Validate, persist, and write `tcp_protocols.yaml` to `{scripts_dir}/tcp_protocols.yaml`,
/// optionally restarting the Python worker so `@on_tcp_frame("tcp_protocols.yaml", ...)` reloads.
pub async fn update_tcp_protocols(
    state: &CollectorState,
    req: UpdateTcpProtocolsRequest,
) -> Result<TcpProtocolsView, String> {
    let yaml_text = if let Some(raw_yaml) = req.yaml {
        let trimmed = raw_yaml.trim();
        if trimmed.is_empty() {
            "channels: {}\n".to_string()
        } else {
            let val: serde_json::Value = serde_yaml::from_str(trimmed)
                .map_err(|e| format!("invalid tcp_protocols YAML: {e}"))?;
            if !val.is_object() {
                return Err("tcp_protocols YAML root must be a mapping (e.g. `channels: {...}`)".into());
            }
            if let Some(ch) = val.get("channels") {
                if !ch.is_object() && !ch.is_array() && !ch.is_null() {
                    return Err("`channels` in tcp_protocols YAML must be a map or list".into());
                }
            }
            format!("{trimmed}\n")
        }
    } else if let Some(channels_val) = req.channels {
        if !channels_val.is_object() && !channels_val.is_array() {
            return Err("`channels` payload must be a JSON object or array".into());
        }
        let doc = serde_json::json!({ "channels": channels_val });
        serde_yaml::to_string(&doc)
            .map_err(|e| format!("failed to serialize channels to YAML: {e}"))?
    } else {
        return Err("provide either `yaml` or `channels`".into());
    };

    *state.tcp_protocols_yaml.write() = yaml_text.clone();

    if let Some(path) = resolve_tcp_protocols_file_path(state) {
        if let Some(parent) = path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("yaml.tmp");
        fs::write(&tmp, yaml_text.as_bytes())
            .map_err(|e| format!("failed to write {}: {e}", tmp.display()))?;
        fs::rename(&tmp, &path)
            .map_err(|e| format!("failed to persist {}: {e}", path.display()))?;
    }

    state.schedule_persist_state();

    let mut worker_restarted = false;
    if req.restart_worker {
        let status = state.script_manager.worker_status();
        if status.connected || status.pid.is_some() {
            if state.script_manager.restart_worker().is_ok() {
                worker_restarted = true;
            }
        }
    }

    Ok(get_tcp_protocols_view(state, worker_restarted))
}

/// Apply per-tag runtime configuration patches (`PATCH /api/v1/tags/config`) to `TagEngine`,
/// `MemoryTagRegistry`, `HistorianPipeline`, and rebuild the active historian router if needed.
pub async fn patch_tags_config(
    state: &CollectorState,
    req: PatchTagsConfigRequest,
) -> Result<PatchTagsConfigResponse, String> {
    let mut items = req.patches;
    if let Some(path) = req.path {
        if !path.trim().is_empty() {
            items.push(TagConfigPatchItem {
                path,
                history_enabled: req.history_enabled,
                history_target: req.history_target,
                history_tags: req.history_tags,
                history_group: req.history_group,
                history_policy: req.history_policy,
                sdt_deviation: req.sdt_deviation,
                deadband_mode: req.deadband_mode,
                deadband_value: req.deadband_value,
                writable: req.writable,
            });
        }
    }
    if items.is_empty() {
        return Err("at least one tag patch item is required".into());
    }

    let mut updated = 0usize;
    let mut missing = Vec::new();
    let mut need_router_rebuild = false;

    for item in items {
        let path = item.path.trim().to_string();
        if path.is_empty() {
            continue;
        }
        let Some(tag_id) = state.tag_engine.lookup(&path) else {
            missing.push(path);
            continue;
        };

        if item.deadband_mode.is_some()
            || item.deadband_value.is_some()
            || item.history_enabled.is_some()
        {
            let _ = state.tag_engine.update_tag_meta(
                tag_id,
                item.deadband_mode,
                item.deadband_value,
                item.history_enabled,
            );
        }

        if let Some(dev) = item.sdt_deviation {
            if let Some(hist) = state.active_historian() {
                hist.configure_tag_sdt(
                    tag_id,
                    SdtConfig {
                        comp_dev: dev,
                        ..SdtConfig::default()
                    },
                );
            }
        }

        if let Some(existing_mem) = state.memory_tags.get_by_id(tag_id) {
            state.memory_tags.upsert(
                tag_id,
                existing_mem.path,
                existing_mem.kind,
                existing_mem.data_type,
                existing_mem.alias,
                existing_mem.unit,
                existing_mem.description,
                item.history_enabled.unwrap_or(existing_mem.record_history),
                item.sdt_deviation.or(existing_mem.sdt_deviation),
            );
        }

        // Persist override
        {
            let mut ov = state.tag_config_overrides.write();
            let entry = ov.entry(path.clone()).or_default();
            if let Some(he) = item.history_enabled {
                entry.history_enabled = Some(he);
            }
            if let Some(ht) = item.history_target {
                entry.history_target = Some(ht);
                need_router_rebuild = true;
            }
            if let Some(tags) = item.history_tags {
                entry.history_tags = tags;
                need_router_rebuild = true;
            }
            if let Some(hg) = item.history_group {
                entry.history_group = Some(hg);
            }
            if let Some(hp) = item.history_policy {
                entry.history_policy = Some(hp);
            }
            if let Some(dev) = item.sdt_deviation {
                entry.sdt_deviation = Some(dev);
            }
            if let Some(dm) = item.deadband_mode {
                entry.deadband_mode = Some(dm);
            }
            if let Some(dv) = item.deadband_value {
                entry.deadband_value = Some(dv);
            }
            if let Some(w) = item.writable {
                entry.writable = Some(w);
            }
        }

        updated += 1;
    }

    let mut router_rebuilt = false;
    if need_router_rebuild {
        let _guard = state.runtime_reconfig_lock.lock().await;
        let eff = state.runtime_store.read().effective();
        let sink = eff
            .historian
            .sink
            .as_deref()
            .unwrap_or("memory")
            .to_ascii_lowercase();
        if sink != "memory" && sink != "mem" && !sink.is_empty() {
            hot_swap_historian(state, &eff).await?;
            router_rebuilt = true;
        }
    }

    if updated > 0 {
        sync_historian_tag_policies(state);
        state.schedule_persist_state();
    }

    Ok(PatchTagsConfigResponse {
        ok: true,
        updated,
        missing,
        router_rebuilt,
    })
}

/// Export sanitized GitOps YAML files (`GET /api/v1/config/export`).
pub fn export_effective_config(state: &CollectorState) -> ExportConfigResponse {
    let ident = state.identity_snapshot();
    let eff_redacted = state.runtime_store.read().effective().redacted();
    let runtime_yaml = serde_yaml::to_string(&eff_redacted)
        .unwrap_or_else(|e| format!("# failed to serialize runtime.yaml: {e}\n"));
    let tcp_view = get_tcp_protocols_view(state, false);
    let scan_classes = state.scan_classes.read().clone();
    let scan_classes_yaml = serde_yaml::to_string(&scan_classes)
        .unwrap_or_else(|e| format!("# failed to serialize scan_classes.yaml: {e}\n"));

    ExportConfigResponse {
        instance_id: ident.instance_id,
        exported_at_ms: Utc::now().timestamp_millis(),
        runtime_yaml,
        tcp_protocols_yaml: tcp_view.yaml,
        scan_classes_yaml,
    }
}
