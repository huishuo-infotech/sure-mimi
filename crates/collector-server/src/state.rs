//! Shared state, multi-Mimi node identity, control-plane heartbeat, durable state snapshot/restore,
//! live southbound driver status tracking, and background COV bridge for `suremimi-collector-server`.

use crate::binary_proto::StringDeltaEntry;
use crate::derived::DerivedTagEngine;
use crate::drivers::{
    DriverRuntimeManager, DriverView, DynamicDriverError, DynamicDriverSpec, SouthboundWriteRouter,
};
use crate::fanout::SubscriptionHub;
use crate::gan_tunnel::{spawn_gan_tunnel, GanTunnelConfig, GanTunnelStatus};
use crate::memory_tags::{coerce_tag_value, MemoryTagRegistry, TagKind};
use crate::mqtt_bridge::{spawn_mqtt_bridge, MqttBridgeConfig, MqttBridgeStatus};
use crate::scripts::{PythonWorkerConfig, ScriptManager};
use crate::state_store::{
    AppliedSyncRevision, MemoryTagDefinition, MimiStateStore, PersistedState, RestoreSummary,
};
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::{CovEvent, DataType, Quality, TagValue};
use suremimi_historian::{CachedHistorySink, HistorianPipeline, HistoryPoint, MemorySink, SdtConfig};
use suremimi_tag_engine::TagEngine;
use tracing::{debug, info, warn};

/// Result summary returned by `POST /api/v1/config/reload` or `SIGHUP`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigReloadReport {
    pub reloaded_at_ms: i64,
    pub config_dir: String,
    pub profiles: Vec<String>,
    pub tags_registered: usize,
    pub drivers_restarted: usize,
    pub derived_rules_updated: usize,
}

/// Pluggable callback registered by the CLI runtime to validate and atomically hot-reload
/// declarative YAML project files (`devices.yaml`, `udts.yaml`, `instances.yaml`, `tags.yaml`,
/// `profiles/*.yaml`) without restarting the `suremimi` process.
#[async_trait]
pub trait ConfigReloader: Send + Sync {
    async fn reload(&self) -> Result<ConfigReloadReport, String>;
}

/// Default SureCore Control Plane heartbeat interval (15 seconds).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

/// Multi-Mimi node identity & plant topology metadata (`1 Core · 1 Augen · N Mimi · N Manus`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeIdentity {
    pub instance_id: String,
    pub display_name: String,
    pub role: String,
    pub site: String,
    pub workshop: String,
    pub bind_addr: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_url: Option<String>,
}

impl Default for NodeIdentity {
    fn default() -> Self {
        Self {
            instance_id: "mimi-edge-01".to_string(),
            display_name: "SureMimi 边缘数采节点".to_string(),
            role: "SURE_MIMI".to_string(),
            site: "Plant-A".to_string(),
            workshop: "General".to_string(),
            bind_addr: "127.0.0.1:8091".to_string(),
            core_url: None,
        }
    }
}

/// Live node identity & telemetry snapshot returned by `GET /api/v1/instance`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstanceInfoResponse {
    pub instance_id: String,
    pub display_name: String,
    pub role: String,
    pub site: String,
    pub workshop: String,
    pub bind_addr: String,
    pub ws_endpoint: String,
    pub tags_endpoint: String,
    pub device_tag_count: usize,
    pub memory_tag_count: usize,
    pub derived_tag_count: usize,
    pub historian_records_saved: u64,
    pub uptime_secs: u64,
    pub version: String,
    pub status: String,
    pub active_ws_clients: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gan_tunnel: Option<GanTunnelStatus>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gan_tunnels: Vec<GanTunnelStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mqtt_bridge: Option<MqttBridgeStatus>,
}

/// Live southbound protocol driver status exposed by `GET /api/v1/drivers`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriverStatus {
    pub id: String,
    pub name: String,
    pub protocol: String,
    pub endpoint: String,
    #[serde(default)]
    pub tag_count: usize,
    pub connected: bool,
    pub polls: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_poll_ms: Option<i64>,
}

/// Telemetry metadata nested inside SureCore's `POST /api/v1/platform/instances/heartbeat`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoreHeartbeatMetadata {
    pub device_tag_count: usize,
    pub memory_tag_count: usize,
    pub derived_tag_count: usize,
    pub historian_records_saved: u64,
    pub uptime_secs: u64,
    pub ws_endpoint: String,
    pub active_ws_clients: usize,
    pub driver_count: usize,
}

/// Exact camelCase `HeartbeatCommand` payload posted to SureCore Control Plane
/// (`POST /api/v1/platform/instances/heartbeat`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoreHeartbeatPayload {
    pub instance_id: String,
    pub node_type: String,
    pub display_name: String,
    pub endpoint_url: String,
    pub site: String,
    pub workshop: String,
    pub app_version: String,
    pub status: String,
    pub metadata: CoreHeartbeatMetadata,
}

/// Shared handle cloned into every Axum route handler and WebSocket session.
#[derive(Clone)]
pub struct CollectorState {
    pub tag_engine: Arc<TagEngine>,
    pub historian: Option<Arc<HistorianPipeline>>,
    pub history_sink: Option<Arc<MemorySink>>,
    pub history_reader: Option<Arc<CachedHistorySink>>,
    pub historian_sink_name: String,
    pub historian_sink_target: Option<String>,
    pub state_store: Option<Arc<MimiStateStore>>,
    pub subscription_hub: Arc<SubscriptionHub>,
    pub memory_tags: Arc<MemoryTagRegistry>,
    pub derived_engine: Arc<DerivedTagEngine>,
    pub script_manager: Arc<ScriptManager>,
    pub driver_manager: Arc<DriverRuntimeManager>,
    pub southbound_writes: Arc<SouthboundWriteRouter>,
    pub driver_statuses: Arc<RwLock<BTreeMap<String, DriverStatus>>>,
    pub applied_revisions: Arc<RwLock<BTreeMap<String, AppliedSyncRevision>>>,
    /// Unified Equipment Ontology YAML registry (`id -> *.ontology.yaml`).
    pub ontology_types: Arc<RwLock<BTreeMap<String, String>>>,
    pub gan_tunnel_status: Arc<RwLock<Option<GanTunnelStatus>>>,
    pub gan_tunnel_statuses: Arc<RwLock<BTreeMap<String, GanTunnelStatus>>>,
    pub mqtt_bridge_status: Arc<RwLock<Option<MqttBridgeStatus>>>,
    pub config_reloader: Option<Arc<dyn ConfigReloader>>,
    pub identity: NodeIdentity,
    pub driver_count: usize,
    pub started_at_ms: i64,
    /// Optional shared API token protecting all REST & WebSocket endpoints except `/health` and `/ws/v1/worker`.
    pub api_token: Option<Arc<str>>,
    /// When `true`, blocks all physical/southbound writes through `POST /api/v1/tags/write` with `403 Forbidden`.
    pub read_only: bool,
    persist_pending: Arc<AtomicBool>,
}

impl CollectorState {
    /// Construct a new [`CollectorState`] backed by a [`TagEngine`].
    pub fn new(tag_engine: Arc<TagEngine>) -> Self {
        Self {
            tag_engine,
            historian: None,
            history_sink: None,
            history_reader: None,
            historian_sink_name: "memory".to_string(),
            historian_sink_target: None,
            state_store: None,
            subscription_hub: Arc::new(SubscriptionHub::new()),
            memory_tags: Arc::new(MemoryTagRegistry::new()),
            derived_engine: Arc::new(DerivedTagEngine::new()),
            script_manager: Arc::new(ScriptManager::new()),
            driver_manager: Arc::new(DriverRuntimeManager::new()),
            southbound_writes: Arc::new(SouthboundWriteRouter::new()),
            driver_statuses: Arc::new(RwLock::new(BTreeMap::new())),
            applied_revisions: Arc::new(RwLock::new(BTreeMap::new())),
            ontology_types: Arc::new(RwLock::new(BTreeMap::new())),
            gan_tunnel_status: Arc::new(RwLock::new(None)),
            gan_tunnel_statuses: Arc::new(RwLock::new(BTreeMap::new())),
            mqtt_bridge_status: Arc::new(RwLock::new(None)),
            config_reloader: None,
            identity: NodeIdentity::default(),
            driver_count: 0,
            started_at_ms: Utc::now().timestamp_millis(),
            api_token: None,
            read_only: false,
            persist_pending: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Attach multi-Mimi node identity & topology metadata.
    pub fn with_identity(mut self, mut identity: NodeIdentity) -> Self {
        if identity.role.trim().is_empty() {
            identity.role = "SURE_MIMI".to_string();
        }
        self.identity = identity;
        self
    }

    /// Attach an optional [`HistorianPipeline`] (SDT + segmented Disk WAL + sink).
    pub fn with_historian(mut self, historian: Arc<HistorianPipeline>) -> Self {
        self.historian = Some(historian);
        self
    }

    /// Attach the queryable in-memory [`MemorySink`] backing `GET /api/v1/historian/query`.
    pub fn with_history_sink(mut self, sink: Arc<MemorySink>) -> Self {
        self.history_sink = Some(sink);
        self
    }

    /// Attach a [`CachedHistorySink`] enabling real external TSDB read queries (TDengine,
    /// QuestDB, InfluxDB, ClickHouse) with automatic offline fallback to the local memory cache.
    pub fn with_history_reader(mut self, reader: Arc<CachedHistorySink>) -> Self {
        self.history_sink = Some(Arc::clone(reader.cache()));
        self.history_reader = Some(reader);
        self
    }

    /// Attach a live declarative YAML config hot-reloader for `POST /api/v1/config/reload`.
    pub fn with_config_reloader(mut self, reloader: Arc<dyn ConfigReloader>) -> Self {
        self.config_reloader = Some(reloader);
        self
    }

    /// Detach the config reloader reference (prevents `Arc` cycles when a reloader retains a state handle).
    pub fn clear_config_reloader(&mut self) {
        self.config_reloader = None;
    }

    /// Record the active Historian sink metadata (`memory` | `tdengine` | `questdb`) and optional
    /// sanitized target endpoint (without credentials) for observability APIs.
    pub fn with_historian_sink_meta(
        mut self,
        sink_name: impl Into<String>,
        sink_target: Option<String>,
    ) -> Self {
        self.historian_sink_name = sink_name.into();
        self.historian_sink_target = sink_target;
        self
    }

    /// Attach an optional atomic JSON [`MimiStateStore`] (`mimi-state.json`) and align
    /// `script_manager`'s `.py` persistence directory to `{state_dir}/scripts`.
    pub fn with_state_store(mut self, store: Arc<MimiStateStore>) -> Self {
        let scripts_dir = store
            .path()
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("scripts");
        self.script_manager.set_scripts_dir(scripts_dir);
        self.state_store = Some(store);
        self
    }

    /// Start the managed Python 3.11+ sidecar script worker against `http_base_url`.
    pub fn start_python_worker(&self, http_base_url: String, config: PythonWorkerConfig) {
        self.script_manager.start_worker(http_base_url, config);
    }

    /// Gracefully shut down the managed Python 3.11+ sidecar script worker.
    pub async fn shutdown_python_worker(&self) {
        self.script_manager.shutdown_worker().await;
    }

    /// Report the baseline number of active southbound drivers (e.g. simulator, OPC UA, S7+, Modbus).
    pub fn with_driver_count(mut self, count: usize) -> Self {
        self.driver_count = count;
        self
    }

    /// Enforce an API bearer/key token across all REST & WebSocket endpoints (except `/health`
    /// and the dedicated token-authenticated `/ws/v1/worker` loopback channel).
    pub fn with_api_token(mut self, token: Option<String>) -> Self {
        self.api_token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .map(Arc::from);
        self
    }

    /// Enable or disable read-only mode (when `true`, `POST /api/v1/tags/write` returns `403 Forbidden`).
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Constant-time verification of a candidate API token against the configured `api_token`.
    pub fn verify_api_token(&self, candidate: &str) -> bool {
        let Some(expected) = self.api_token.as_deref() else {
            return true;
        };
        let a = expected.as_bytes();
        let b = candidate.as_bytes();
        if a.len() != b.len() {
            return false;
        }
        let mut diff = 0u8;
        for (&x, &y) in a.iter().zip(b.iter()) {
            diff |= x ^ y;
        }
        diff == 0
    }

    /// Register or update a live southbound driver's status snapshot.
    pub fn upsert_driver_status(&self, status: DriverStatus) {
        self.driver_statuses
            .write()
            .insert(status.id.clone(), status);
    }

    /// Remove a southbound driver's status snapshot by `id`.
    pub fn remove_driver_status(&self, id: &str) -> Option<DriverStatus> {
        self.driver_statuses.write().remove(id)
    }

    /// Snapshot all tracked southbound driver statuses sorted by driver `id`.
    pub fn list_driver_statuses(&self) -> Vec<DriverStatus> {
        self.driver_statuses.read().values().cloned().collect()
    }

    /// Snapshot combined live statuses + configured spec summaries for `GET /api/v1/drivers`.
    pub fn list_drivers(&self) -> Vec<DriverView> {
        self.driver_manager.list_views(self.list_driver_statuses())
    }

    /// Hot-register or update a runtime southbound driver, persist to `mimi-state.json`,
    /// and immediately start/restart its live polling/subscription task.
    pub async fn upsert_dynamic_driver(
        &self,
        spec: DynamicDriverSpec,
    ) -> Result<DriverView, DynamicDriverError> {
        let view = self.driver_manager.upsert_driver(spec, self).await?;
        self.persist_state();
        Ok(view)
    }

    /// Stop and remove a runtime southbound driver by `id` and persist `mimi-state.json`.
    pub async fn delete_dynamic_driver(&self, id: &str) -> Option<DynamicDriverSpec> {
        let removed = self.driver_manager.delete_driver(id, self).await?;
        self.persist_state();
        Some(removed)
    }

    /// Start any enabled restored dynamic drivers that are not yet running.
    pub fn start_dynamic_drivers(&self) -> usize {
        self.driver_manager.start_all_pending(self)
    }

    /// Gracefully stop and disconnect all running dynamic southbound drivers.
    pub async fn shutdown_dynamic_drivers(&self) {
        self.southbound_writes.clear();
        self.driver_manager.shutdown_all().await;
    }

    /// Effective count of active southbound drivers.
    pub fn effective_driver_count(&self) -> usize {
        self.driver_statuses.read().len().max(self.driver_count)
    }

    /// Snapshot all applied SureCore sync revisions keyed by scope.
    pub fn applied_revisions_snapshot(&self) -> BTreeMap<String, AppliedSyncRevision> {
        self.applied_revisions.read().clone()
    }

    /// Record or update the latest applied sync revision for a scope.
    pub fn record_applied_revision(&self, rev: AppliedSyncRevision) {
        self.applied_revisions
            .write()
            .insert(rev.scope.clone(), rev);
    }

    /// Snapshot all unified Equipment Ontology YAMLs (`id -> raw YAML`).
    pub fn list_ontology_yamls(&self) -> BTreeMap<String, String> {
        self.ontology_types.read().clone()
    }

    /// Retrieve a single unified Equipment Ontology YAML by `id`.
    pub fn get_ontology_yaml(&self, id: &str) -> Option<String> {
        self.ontology_types.read().get(id).cloned()
    }

    /// Upsert a validated `*.ontology.yaml`, mirror it atomically under `{state_dir}/ontology/`,
    /// and persist `mimi-state.json`.
    pub fn upsert_ontology_yaml(&self, id: String, raw_yaml: String) -> Option<String> {
        let mut saved_path = None;
        if let Some(store) = &self.state_store {
            let ont_dir = store
                .path()
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."))
                .join("ontology");
            if std::fs::create_dir_all(&ont_dir).is_ok() {
                let target = ont_dir.join(format!("{id}.ontology.yaml"));
                let tmp = ont_dir.join(format!("{id}.ontology.yaml.tmp"));
                if std::fs::write(&tmp, &raw_yaml).is_ok()
                    && std::fs::rename(&tmp, &target).is_ok()
                {
                    saved_path = Some(target.display().to_string());
                }
            }
        }
        self.ontology_types.write().insert(id, raw_yaml);
        self.persist_state();
        saved_path
    }

    /// Delete a unified Equipment Ontology YAML by `id` from memory, disk mirror, and state store.
    pub fn delete_ontology_yaml(&self, id: &str) -> bool {
        let existed = self.ontology_types.write().remove(id).is_some();
        if let Some(store) = &self.state_store {
            let target = store
                .path()
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."))
                .join("ontology")
                .join(format!("{id}.ontology.yaml"));
            let _ = std::fs::remove_file(target);
        }
        if existed {
            self.persist_state();
        }
        existed
    }

    /// Compute live `(device_tag_count, memory_tag_count, derived_tag_count)` excluding disabled tags.
    pub fn tag_kind_counts(&self) -> (usize, usize, usize) {
        let total_tags = self.tag_engine.tag_count();
        let (memory_tag_count, derived_tag_count) = self.memory_tags.counts();
        let disabled_count = self.memory_tags.disabled_count();
        let device_tag_count =
            total_tags.saturating_sub(memory_tag_count + derived_tag_count + disabled_count);
        (device_tag_count, memory_tag_count, derived_tag_count)
    }

    /// Number of history points archived into the Historian WAL so far.
    pub fn historian_records_saved(&self) -> u64 {
        self.historian
            .as_ref()
            .map(|h| h.metrics().archived_points)
            .unwrap_or(0)
    }

    /// Snapshot primary GAN outbound tunnel status (if configured).
    pub fn gan_tunnel_status(&self) -> Option<GanTunnelStatus> {
        self.gan_tunnel_status
            .read()
            .clone()
            .or_else(|| self.gan_tunnel_statuses.read().values().next().cloned())
    }

    /// Snapshot all configured GAN outbound tunnel statuses (supports Dual-Homed HA).
    pub fn gan_tunnel_statuses(&self) -> Vec<GanTunnelStatus> {
        let map = self.gan_tunnel_statuses.read();
        if !map.is_empty() {
            return map.values().cloned().collect();
        }
        self.gan_tunnel_status.read().clone().into_iter().collect()
    }

    /// Spawn the edge-initiated outgoing full-duplex GAN WebSocket tunnel to SureAugen.
    pub fn spawn_gan_tunnel(&self, config: GanTunnelConfig) -> tokio::task::JoinHandle<()> {
        spawn_gan_tunnel(self.clone(), config)
    }

    /// Spawn one independent GAN tunnel task per target URL for Active-Active Dual-Homed HA.
    pub fn spawn_gan_tunnels(&self, configs: Vec<GanTunnelConfig>) -> Vec<tokio::task::JoinHandle<()>> {
        configs
            .into_iter()
            .map(|cfg| spawn_gan_tunnel(self.clone(), cfg))
            .collect()
    }

    /// Snapshot live northbound MQTT / Sparkplug B bridge status (if configured).
    pub fn mqtt_bridge_status(&self) -> Option<MqttBridgeStatus> {
        self.mqtt_bridge_status.read().clone()
    }

    /// Spawn the northbound MQTT 3.1.1 / Eclipse Sparkplug B v1.0 publisher task.
    pub fn spawn_mqtt_bridge(&self, config: MqttBridgeConfig) -> tokio::task::JoinHandle<()> {
        spawn_mqtt_bridge(self.clone(), config)
    }

    /// Snapshot node identity & runtime telemetry for `GET /api/v1/instance`.
    pub fn instance_info(&self) -> InstanceInfoResponse {
        let now_ms = Utc::now().timestamp_millis();
        let uptime_ms = now_ms.saturating_sub(self.started_at_ms).max(0) as u64;
        let (device_tag_count, memory_tag_count, derived_tag_count) = self.tag_kind_counts();

        InstanceInfoResponse {
            instance_id: self.identity.instance_id.clone(),
            display_name: self.identity.display_name.clone(),
            role: self.identity.role.clone(),
            site: self.identity.site.clone(),
            workshop: self.identity.workshop.clone(),
            bind_addr: self.identity.bind_addr.clone(),
            ws_endpoint: "/ws/v1/tags".to_string(),
            tags_endpoint: "/api/v1/tags".to_string(),
            device_tag_count,
            memory_tag_count,
            derived_tag_count,
            historian_records_saved: self.historian_records_saved(),
            uptime_secs: uptime_ms / 1000,
            version: env!("CARGO_PKG_VERSION").to_string(),
            status: "online".to_string(),
            active_ws_clients: self.subscription_hub.metrics().active_clients,
            gan_tunnel: self.gan_tunnel_status(),
            gan_tunnels: self.gan_tunnel_statuses(),
            mqtt_bridge: self.mqtt_bridge_status(),
        }
    }

    /// Build the exact camelCase `HeartbeatCommand` payload expected by SureCore Control Plane.
    pub fn core_heartbeat_payload(&self) -> CoreHeartbeatPayload {
        let now_ms = Utc::now().timestamp_millis();
        let uptime_ms = now_ms.saturating_sub(self.started_at_ms).max(0) as u64;
        let (device_tag_count, memory_tag_count, derived_tag_count) = self.tag_kind_counts();

        let node_type = if self.identity.role.trim().is_empty() {
            "SURE_MIMI".to_string()
        } else {
            self.identity.role.clone()
        };

        let endpoint_url = if self.identity.bind_addr.starts_with("http://")
            || self.identity.bind_addr.starts_with("https://")
        {
            self.identity.bind_addr.clone()
        } else {
            format!("http://{}", self.identity.bind_addr)
        };

        CoreHeartbeatPayload {
            instance_id: self.identity.instance_id.clone(),
            node_type,
            display_name: self.identity.display_name.clone(),
            endpoint_url,
            site: self.identity.site.clone(),
            workshop: self.identity.workshop.clone(),
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            status: "ONLINE".to_string(),
            metadata: CoreHeartbeatMetadata {
                device_tag_count,
                memory_tag_count,
                derived_tag_count,
                historian_records_saved: self.historian_records_saved(),
                uptime_secs: uptime_ms / 1000,
                ws_endpoint: "/ws/v1/tags".to_string(),
                active_ws_clients: self.subscription_hub.metrics().active_clients,
                driver_count: self.effective_driver_count(),
            },
        }
    }

    /// Build a point-in-time [`PersistedState`] snapshot of all active Memory Tags, Derived Tag
    /// Rules, and applied SureCore sync revisions.
    pub fn snapshot_persisted_state(&self) -> PersistedState {
        let memory_tags: Vec<MemoryTagDefinition> = self
            .memory_tags
            .list_active(Some(TagKind::Memory))
            .into_iter()
            .map(|meta| {
                let (latest_value, latest_quality, latest_timestamp_ns) =
                    if self.tag_engine.is_initialized(meta.tag_id) {
                        match self.tag_engine.read(meta.tag_id) {
                            Some(vtq) => {
                                (Some(vtq.value), Some(vtq.quality), Some(vtq.timestamp_ns))
                            }
                            None => (None, None, None),
                        }
                    } else {
                        (None, None, None)
                    };

                MemoryTagDefinition {
                    path: meta.path,
                    data_type: meta.data_type,
                    alias: meta.alias,
                    unit: meta.unit,
                    description: meta.description,
                    record_history: meta.record_history,
                    sdt_deviation: meta.sdt_deviation,
                    latest_value,
                    latest_quality,
                    latest_timestamp_ns,
                }
            })
            .collect();

        let derived_rules = self.derived_engine.list_rule_requests();
        let applied_revisions = self.applied_revisions_snapshot();
        let drivers = self.driver_manager.list_specs();
        let scripts = self.script_manager.snapshot_persisted_scripts();
        let ontology_types = self.list_ontology_yamls();

        PersistedState {
            schema_version: 1,
            updated_at_ms: Utc::now().timestamp_millis(),
            memory_tags,
            derived_rules,
            applied_revisions,
            drivers,
            scripts,
            ontology_types,
        }
    }

    /// Immediately persist current Memory Tags, Derived Rules, Sync Revisions, and Dynamic Drivers
    /// to disk (no-op when `state_store` is `None`). Errors are logged and never disrupt acquisition.
    pub fn persist_state(&self) {
        let Some(store) = &self.state_store else {
            return;
        };
        let snapshot = self.snapshot_persisted_state();
        if let Err(err) = store.save(&snapshot) {
            warn!(
                path = %store.path().display(),
                %err,
                "failed to atomically persist SureMimi state"
            );
        }
    }

    /// Coalesced, non-blocking background persistence for high-frequency tag value writes.
    ///
    /// Multiple value writes arriving within a 50 ms window collapse into a single off-thread
    /// `spawn_blocking` atomic disk flush so Tokio HTTP/WS workers never stall on `fdatasync`.
    pub fn schedule_persist_state(&self) {
        if self.state_store.is_none() {
            return;
        }
        if self
            .persist_pending
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let state = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            state.persist_pending.store(false, Ordering::Release);
            let Some(store) = state.state_store.clone() else {
                return;
            };
            let snapshot = state.snapshot_persisted_state();
            let _ = tokio::task::spawn_blocking(move || {
                if let Err(err) = store.save(&snapshot) {
                    warn!(
                        path = %store.path().display(),
                        %err,
                        "failed to persist coalesced SureMimi state snapshot"
                    );
                }
            })
            .await;
        });
    }

    /// Load persisted Dynamic Drivers, Memory Tags, Derived Rules, and Sync Revisions from
    /// `state_store` into `TagEngine`, `DriverRuntimeManager`, `MemoryTagRegistry`,
    /// `DerivedTagEngine`, and `applied_revisions`.
    ///
    /// Uses [`MimiStateStore::load_or_recover`] so corrupted or truncated JSON on disk is
    /// automatically quarantined rather than crash-looping startup.
    pub fn restore_persisted_state(&self) -> io::Result<RestoreSummary> {
        let Some(store) = &self.state_store else {
            return Ok(RestoreSummary::default());
        };
        let (persisted, quarantined) = store.load_or_recover();

        let sync_scopes_restored = persisted.applied_revisions.len();
        *self.applied_revisions.write() = persisted.applied_revisions;

        // Restore dynamic drivers first so derived rules referencing driver tags resolve cleanly.
        let mut drivers_restored = 0usize;
        for drv in persisted.drivers {
            let drv_id = drv.id.clone();
            match self.driver_manager.restore_driver_sync(drv, self) {
                Ok(_) => drivers_restored += 1,
                Err(err) => {
                    warn!(driver_id = %drv_id, %err, "failed to restore persisted dynamic driver");
                }
            }
        }

        let mut memory_tags_restored = 0usize;
        for mt in persisted.memory_tags {
            let path = mt.path.trim().to_string();
            if path.is_empty() {
                continue;
            }
            match self
                .tag_engine
                .register_memory_tag(&path, mt.data_type, mt.record_history)
            {
                Ok((tag_id, _)) => {
                    if let (Some(dev), Some(hist)) = (mt.sdt_deviation, &self.historian) {
                        hist.configure_tag_sdt(
                            tag_id,
                            SdtConfig {
                                comp_dev: dev,
                                ..SdtConfig::default()
                            },
                        );
                    }
                    self.memory_tags.upsert(
                        tag_id,
                        path.clone(),
                        TagKind::Memory,
                        mt.data_type,
                        mt.alias,
                        mt.unit,
                        mt.description,
                        mt.record_history,
                        mt.sdt_deviation,
                    );
                    self.subscription_hub.notify_tag_registered(tag_id, &path);

                    if let Some(raw_val) = mt.latest_value {
                        let val = coerce_tag_value(&raw_val, mt.data_type).unwrap_or(raw_val);
                        let ts = mt.latest_timestamp_ns.unwrap_or_else(now_ns);
                        let q = mt.latest_quality.unwrap_or(Quality::GOOD);
                        if let Err(err) = self.tag_engine.write_value(tag_id, &val, ts, q) {
                            warn!(%path, %err, "failed to restore latest value for memory tag");
                        }
                    }
                    memory_tags_restored += 1;
                }
                Err(err) => {
                    warn!(%path, %err, "failed to restore persisted memory tag");
                }
            }
        }

        let mut derived_rules_restored = 0usize;
        for rule in persisted.derived_rules {
            let rule_id = rule.id.clone();
            match self.derived_engine.upsert_rule_with_hub(
                rule,
                &self.tag_engine,
                &self.memory_tags,
                self.historian.as_deref(),
                Some(&self.subscription_hub),
            ) {
                Ok(_) => derived_rules_restored += 1,
                Err(err) => {
                    warn!(rule_id = %rule_id, %err, "failed to restore persisted derived rule");
                }
            }
        }

        if derived_rules_restored > 0 {
            self.derived_engine
                .resolve_and_evaluate_pending(&self.tag_engine, &self.memory_tags);
        }

        let scripts_restored = self
            .script_manager
            .restore_persisted_scripts(&persisted.scripts);

        let ontology_types_restored = persisted.ontology_types.len();
        if !persisted.ontology_types.is_empty() {
            *self.ontology_types.write() = persisted.ontology_types;
        }

        Ok(RestoreSummary {
            memory_tags_restored,
            derived_rules_restored,
            sync_scopes_restored,
            drivers_restored,
            scripts_restored,
            ontology_types_restored,
            recovered_from_corrupt: quarantined.is_some(),
        })
    }

    /// Spawn a resilient, non-blocking background heartbeat task that posts SureCore's exact
    /// camelCase `HeartbeatCommand` payload every `interval` (15s by default) to
    /// `{core_url}/api/v1/platform/instances/heartbeat`.
    ///
    /// Connection errors or non-2xx responses are logged at `warn`/`debug` only and NEVER block
    /// or impact real-time tag acquisition.
    pub fn spawn_core_heartbeat(
        &self,
        core_url: String,
        interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        let endpoint = format!(
            "{}/api/v1/platform/instances/heartbeat",
            core_url.trim_end_matches('/')
        );
        let period = interval.max(Duration::from_millis(50));

        tokio::spawn(async move {
            let client = match reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
            {
                Ok(c) => c,
                Err(err) => {
                    warn!(%err, endpoint, "failed to initialize SureCore heartbeat HTTP client");
                    return;
                }
            };

            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut consecutive_failures: u64 = 0;

            loop {
                ticker.tick().await;
                let payload = state.core_heartbeat_payload();
                match client.post(&endpoint).json(&payload).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        if consecutive_failures > 0 {
                            info!(
                                instance_id = %payload.instance_id,
                                endpoint,
                                recovered_after = consecutive_failures,
                                "SureCore Control Plane heartbeat restored"
                            );
                            consecutive_failures = 0;
                        } else {
                            debug!(
                                instance_id = %payload.instance_id,
                                status = %resp.status(),
                                endpoint,
                                "SureCore heartbeat acknowledged"
                            );
                        }
                    }
                    Ok(resp) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        let status = resp.status();
                        if consecutive_failures == 1 {
                            warn!(
                                instance_id = %payload.instance_id,
                                %status,
                                endpoint,
                                "SureCore heartbeat rejected (non-blocking; will retry)"
                            );
                        } else {
                            debug!(
                                instance_id = %payload.instance_id,
                                %status,
                                consecutive_failures,
                                endpoint,
                                "SureCore heartbeat still failing"
                            );
                        }
                    }
                    Err(err) => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        if consecutive_failures == 1 {
                            warn!(
                                instance_id = %payload.instance_id,
                                %err,
                                endpoint,
                                "SureCore Control Plane unreachable for heartbeat (acquisition unaffected)"
                            );
                        } else {
                            debug!(
                                instance_id = %payload.instance_id,
                                %err,
                                consecutive_failures,
                                endpoint,
                                "SureCore heartbeat retry failed"
                            );
                        }
                    }
                }
            }
        })
    }

    /// Wire a background COV bridge from [`TagEngine`] into:
    /// 1. [`SubscriptionHub`] (Binary `8B + 23B/Δ` WebSocket fanout with late-bound & wildcard resolution)
    /// 2. [`DerivedTagEngine`] (real-time JSON extraction, bit extraction, value_map, Rhai/linear, rounding, deadband)
    /// 3. [`HistorianPipeline`] (SDT + CRC32 Disk WAL archival for history-enabled tags)
    pub fn spawn_cov_bridge(&self, channel_capacity: usize) -> tokio::task::JoinHandle<()> {
        let (tx, rx) = crossbeam_channel::bounded::<Vec<CovEvent>>(channel_capacity.max(64));
        self.tag_engine.add_cov_sink(tx);

        let hub = Arc::clone(&self.subscription_hub);
        let derived = Arc::clone(&self.derived_engine);
        let mem_tags = Arc::clone(&self.memory_tags);
        let historian = self.historian.clone();
        // Use Weak<TagEngine> so this blocking task never forms a reference cycle with
        // TagEngine::cov_sinks (which holds `tx`), allowing clean shutdown on drop.
        let tag_engine_weak = Arc::downgrade(&self.tag_engine);

        tokio::task::spawn_blocking(move || {
            while let Ok(batch) = rx.recv() {
                let Some(tag_engine) = tag_engine_weak.upgrade() else {
                    break;
                };

                let mut scalar_batch = Vec::with_capacity(batch.len());
                let mut string_batch = Vec::new();
                for &ev in &batch {
                    if ev.data_type == DataType::Str {
                        if let Some(vtq) = tag_engine.read(ev.tag_id) {
                            let str_val: Arc<str> = match vtq.value {
                                TagValue::Str(s) => s,
                                other => Arc::from(format!("{other:?}")),
                            };
                            string_batch.push(StringDeltaEntry {
                                tag_id: ev.tag_id,
                                value: str_val,
                                quality: ev.quality,
                                timestamp_ns: ev.timestamp_ns,
                            });
                        }
                    } else {
                        scalar_batch.push(ev);
                    }
                }

                if !scalar_batch.is_empty() {
                    hub.publish_cov_batch_with_resolver(&scalar_batch, |id| tag_engine.resolve(id));
                }
                if !string_batch.is_empty() {
                    hub.publish_string_batch_with_resolver(&string_batch, |id| {
                        tag_engine.resolve(id)
                    });
                }

                // Real-time secondary/derived tag pipeline evaluation
                derived.evaluate_cov_batch(&batch, &tag_engine, &mem_tags);

                // Archive history-enabled tags into SDT + Disk WAL
                if let Some(hist) = &historian {
                    let mut pts = Vec::with_capacity(batch.len());
                    for ev in &batch {
                        if !tag_engine.is_history_enabled(ev.tag_id) {
                            continue;
                        }
                        let Some(path) = tag_engine.resolve(ev.tag_id) else {
                            continue;
                        };
                        if ev.data_type == DataType::Str {
                            if let Some(vtq) = tag_engine.read(ev.tag_id) {
                                pts.push(HistoryPoint::new(
                                    ev.tag_id,
                                    path,
                                    vtq.value,
                                    ev.timestamp_ns,
                                    ev.quality,
                                ));
                            }
                        } else {
                            pts.push(HistoryPoint::from_cov(ev, path));
                        }
                    }
                    if !pts.is_empty() {
                        let _ = hist.ingest_batch(&pts);
                    }
                }
            }
        })
    }
}
