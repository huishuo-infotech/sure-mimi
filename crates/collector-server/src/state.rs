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
use crate::runtime_control::{
    BootstrapRuntimeInfo, RunningMqttHandle, RuntimeConfigStore, SimulatorControlFn,
    WiredHistorian,
};
use crate::scripts::{PythonWorkerConfig, ScriptManager};
use crate::state_store::{
    AppliedSyncRevision, MemoryTagDefinition, MimiStateStore, PersistedState, RestoreSummary,
    TagRuntimePatch,
};
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::{
    CovEvent, DataType, HistoryStorageMode, Quality, RuntimeConfig, ScanClassConfig, TagDefinition,
    TagValue, UdtDefinition,
};
use suremimi_historian::{
    CachedHistorySink, HistorianPipeline, HistoryCleanupRequest, HistoryPoint, MemorySink,
    SdtConfig,
};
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

/// Atomic slot holding the currently active Historian pipeline, memory cache, external reader,
/// and observability metadata so `PUT /api/v1/runtime/config` can hot-swap sinks with zero downtime.
#[derive(Clone, Default)]
pub struct HistorianSlot {
    pub pipeline: Option<Arc<HistorianPipeline>>,
    pub memory_sink: Option<Arc<MemorySink>>,
    pub history_reader: Option<Arc<CachedHistorySink>>,
    pub sink_name: String,
    pub sink_target: Option<String>,
}

/// Shared handle cloned into every Axum route handler and WebSocket session.
#[derive(Clone)]
pub struct CollectorState {
    pub tag_engine: Arc<TagEngine>,
    pub historian_slot: Arc<RwLock<HistorianSlot>>,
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
    /// Managed handle to the active northbound MQTT bridge task (hot-swappable).
    pub mqtt_handle: Arc<tokio::sync::Mutex<Option<RunningMqttHandle>>>,
    /// Layered runtime configuration store (base + optional Core Config Server + local overrides).
    pub runtime_store: Arc<RwLock<RuntimeConfigStore>>,
    /// Serializes concurrent runtime reconfigurations (`PUT /api/v1/runtime/config` & Core sync).
    pub runtime_reconfig_lock: Arc<tokio::sync::Mutex<()>>,
    /// Managed multi-framing TCP protocols YAML (`tcp_protocols.yaml`).
    pub tcp_protocols_yaml: Arc<RwLock<String>>,
    /// Global scan classes (`GET / PUT /api/v1/scan-classes`).
    pub scan_classes: Arc<RwLock<Vec<ScanClassConfig>>>,
    /// Per-tag runtime overrides (`PATCH /api/v1/tags/config`).
    pub tag_config_overrides: Arc<RwLock<BTreeMap<String, TagRuntimePatch>>>,
    /// Optional simulator toggle callback registered by `suremimi-cli`.
    pub simulator_control: Arc<RwLock<Option<SimulatorControlFn>>>,
    /// Stored Python worker bootstrap parameters for hot re-enabling via runtime config.
    pub python_worker_boot: Arc<RwLock<Option<(String, PythonWorkerConfig)>>>,
    pub config_reloader: Option<Arc<dyn ConfigReloader>>,
    pub identity: Arc<RwLock<NodeIdentity>>,
    pub driver_count: usize,
    pub started_at_ms: i64,
    /// Optional shared API token protecting all REST & WebSocket endpoints except `/health` and `/ws/v1/worker`.
    pub api_token: Arc<RwLock<Option<Arc<str>>>>,
    /// When `true`, blocks all physical/southbound writes through `POST /api/v1/tags/write` with `403 Forbidden`.
    pub read_only: Arc<AtomicBool>,
    persist_pending: Arc<AtomicBool>,
}

fn default_scan_classes() -> Vec<ScanClassConfig> {
    vec![
        ScanClassConfig {
            name: "fast_100ms".to_string(),
            interval_ms: 100,
            mode: "poll".to_string(),
        },
        ScanClassConfig {
            name: "default_1000ms".to_string(),
            interval_ms: 1000,
            mode: "poll".to_string(),
        },
        ScanClassConfig {
            name: "slow_5000ms".to_string(),
            interval_ms: 5000,
            mode: "poll".to_string(),
        },
    ]
}

impl CollectorState {
    /// Construct a new [`CollectorState`] backed by a [`TagEngine`].
    pub fn new(tag_engine: Arc<TagEngine>) -> Self {
        let default_ident = NodeIdentity::default();
        let mut rt_store = RuntimeConfigStore::default();
        rt_store.bootstrap = BootstrapRuntimeInfo {
            instance_id: default_ident.instance_id.clone(),
            bind_addr: default_ident.bind_addr.clone(),
            ..BootstrapRuntimeInfo::default()
        };
        Self {
            tag_engine,
            historian_slot: Arc::new(RwLock::new(HistorianSlot {
                pipeline: None,
                memory_sink: None,
                history_reader: None,
                sink_name: "memory".to_string(),
                sink_target: None,
            })),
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
            mqtt_handle: Arc::new(tokio::sync::Mutex::new(None)),
            runtime_store: Arc::new(RwLock::new(rt_store)),
            runtime_reconfig_lock: Arc::new(tokio::sync::Mutex::new(())),
            tcp_protocols_yaml: Arc::new(RwLock::new(String::new())),
            scan_classes: Arc::new(RwLock::new(default_scan_classes())),
            tag_config_overrides: Arc::new(RwLock::new(BTreeMap::new())),
            simulator_control: Arc::new(RwLock::new(None)),
            python_worker_boot: Arc::new(RwLock::new(None)),
            config_reloader: None,
            identity: Arc::new(RwLock::new(default_ident)),
            driver_count: 0,
            started_at_ms: Utc::now().timestamp_millis(),
            api_token: Arc::new(RwLock::new(None)),
            read_only: Arc::new(AtomicBool::new(false)),
            persist_pending: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Snapshot current [`NodeIdentity`] safely.
    pub fn identity_snapshot(&self) -> NodeIdentity {
        self.identity.read().clone()
    }

    /// Return the currently active [`HistorianPipeline`] (hot-swappable).
    pub fn active_historian(&self) -> Option<Arc<HistorianPipeline>> {
        self.historian_slot.read().pipeline.clone()
    }

    /// Return the currently active queryable [`MemorySink`].
    pub fn active_history_sink(&self) -> Option<Arc<MemorySink>> {
        self.historian_slot.read().memory_sink.clone()
    }

    /// Return the currently active external [`CachedHistorySink`] reader, if any.
    pub fn active_history_reader(&self) -> Option<Arc<CachedHistorySink>> {
        self.historian_slot.read().history_reader.clone()
    }

    /// Return the current historian sink metadata `(sink_name, sink_target)`.
    pub fn historian_sink_meta(&self) -> (String, Option<String>) {
        let g = self.historian_slot.read();
        (g.sink_name.clone(), g.sink_target.clone())
    }

    /// Atomically install a freshly wired [`WiredHistorian`] into the live slot.
    pub fn install_wired_historian(&self, wired: WiredHistorian) {
        let mut g = self.historian_slot.write();
        g.pipeline = Some(wired.pipeline);
        g.memory_sink = Some(wired.memory_cache);
        g.history_reader = wired.history_reader;
        g.sink_name = wired.sink_name;
        g.sink_target = wired.sink_target;
    }

    /// Return whether write-protection (`read_only`) is currently active.
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Acquire)
    }

    /// Hot-toggle write-protection (`read_only`) mode at runtime.
    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::Release);
    }

    /// Return whether API token authentication is currently enforced.
    pub fn has_api_token(&self) -> bool {
        self.api_token.read().is_some()
    }

    /// Hot-update or clear the API bearer/key token at runtime.
    pub fn set_api_token(&self, token: Option<String>) {
        let next = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .map(Arc::from);
        *self.api_token.write() = next;
    }

    /// Seed baseline [`RuntimeConfig`], bootstrap telemetry, WAL path, and project UDT/Tag metadata
    /// into [`RuntimeConfigStore`] so runtime hot-reconfiguration has full context.
    #[allow(clippy::too_many_arguments)]
    pub fn configure_runtime_context(
        &self,
        base_runtime: RuntimeConfig,
        bootstrap: BootstrapRuntimeInfo,
        wal_dir: Option<PathBuf>,
        project_udts: Vec<UdtDefinition>,
        project_tags: Vec<TagDefinition>,
        project_scan_classes: Vec<ScanClassConfig>,
    ) {
        let mut store = self.runtime_store.write();
        store.base_runtime = base_runtime;
        store.bootstrap = bootstrap;
        store.wal_dir = wal_dir;
        store.project_udts = project_udts;
        store.project_tags = project_tags;
        if !project_scan_classes.is_empty() {
            *self.scan_classes.write() = project_scan_classes;
        }
    }

    /// Attach multi-Mimi node identity & topology metadata.
    pub fn with_identity(self, mut identity: NodeIdentity) -> Self {
        if identity.role.trim().is_empty() {
            identity.role = "SURE_MIMI".to_string();
        }
        {
            let mut store = self.runtime_store.write();
            store.bootstrap.instance_id = identity.instance_id.clone();
            store.bootstrap.bind_addr = identity.bind_addr.clone();
            store.bootstrap.core_url = identity.core_url.clone();
        }
        *self.identity.write() = identity;
        self
    }

    /// Attach an optional [`HistorianPipeline`] (SDT + segmented Disk WAL + sink).
    pub fn with_historian(self, historian: Arc<HistorianPipeline>) -> Self {
        self.historian_slot.write().pipeline = Some(historian);
        self
    }

    /// Attach the queryable in-memory [`MemorySink`] backing `GET /api/v1/historian/query`.
    pub fn with_history_sink(self, sink: Arc<MemorySink>) -> Self {
        self.historian_slot.write().memory_sink = Some(sink);
        self
    }

    /// Attach a [`CachedHistorySink`] enabling real external TSDB read queries (TDengine,
    /// QuestDB, InfluxDB, ClickHouse) with automatic offline fallback to the local memory cache.
    pub fn with_history_reader(self, reader: Arc<CachedHistorySink>) -> Self {
        let mut g = self.historian_slot.write();
        g.memory_sink = Some(Arc::clone(reader.cache()));
        g.history_reader = Some(reader);
        drop(g);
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
        self,
        sink_name: impl Into<String>,
        sink_target: Option<String>,
    ) -> Self {
        let mut g = self.historian_slot.write();
        g.sink_name = sink_name.into();
        g.sink_target = sink_target;
        drop(g);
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
        *self.python_worker_boot.write() = Some((http_base_url.clone(), config.clone()));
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
    pub fn with_api_token(self, token: Option<String>) -> Self {
        self.set_api_token(token);
        self
    }

    /// Enable or disable read-only mode (when `true`, `POST /api/v1/tags/write` returns `403 Forbidden`).
    pub fn with_read_only(self, read_only: bool) -> Self {
        self.set_read_only(read_only);
        self
    }

    /// Constant-time verification of a candidate API token against the configured `api_token`.
    pub fn verify_api_token(&self, candidate: &str) -> bool {
        let guard = self.api_token.read();
        let Some(expected) = guard.as_deref() else {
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
        crate::runtime_control::sync_historian_tag_policies(self);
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
        self.active_historian()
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
        let ident = self.identity_snapshot();

        InstanceInfoResponse {
            instance_id: ident.instance_id,
            display_name: ident.display_name,
            role: ident.role,
            site: ident.site,
            workshop: ident.workshop,
            bind_addr: ident.bind_addr,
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
        let ident = self.identity_snapshot();

        let node_type = if ident.role.trim().is_empty() {
            "SURE_MIMI".to_string()
        } else {
            ident.role.clone()
        };

        let endpoint_url = if ident.bind_addr.starts_with("http://")
            || ident.bind_addr.starts_with("https://")
        {
            ident.bind_addr.clone()
        } else {
            format!("http://{}", ident.bind_addr)
        };

        CoreHeartbeatPayload {
            instance_id: ident.instance_id,
            node_type,
            display_name: ident.display_name,
            endpoint_url,
            site: ident.site,
            workshop: ident.workshop,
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
        let (runtime_override, runtime_policy) = {
            let store = self.runtime_store.read();
            let ov = if store.override_runtime.is_empty() {
                None
            } else {
                Some(store.override_runtime.clone())
            };
            (ov, store.policy.clone())
        };
        let tcp_yaml_raw = self.tcp_protocols_yaml.read().clone();
        let tcp_protocols_yaml = if tcp_yaml_raw.trim().is_empty() {
            None
        } else {
            Some(tcp_yaml_raw)
        };
        let scan_classes = self.scan_classes.read().clone();
        let tag_config_overrides = self.tag_config_overrides.read().clone();

        PersistedState {
            schema_version: 1,
            updated_at_ms: Utc::now().timestamp_millis(),
            memory_tags,
            derived_rules,
            applied_revisions,
            drivers,
            scripts,
            ontology_types,
            runtime_override,
            runtime_policy,
            tcp_protocols_yaml,
            scan_classes,
            tag_config_overrides,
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
                    let active_hist = self.active_historian();
                    if let (Some(dev), Some(hist)) = (mt.sdt_deviation, active_hist.as_ref()) {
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
        let active_hist_for_derived = self.active_historian();
        for rule in persisted.derived_rules {
            let rule_id = rule.id.clone();
            match self.derived_engine.upsert_rule_with_hub(
                rule,
                &self.tag_engine,
                &self.memory_tags,
                active_hist_for_derived.as_deref(),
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

        // Restore dynamic runtime overrides, policy, TCP protocols, scan classes, and tag overrides
        {
            let mut rt_store = self.runtime_store.write();
            if let Some(ov) = persisted.runtime_override {
                rt_store.override_runtime = ov;
            }
            rt_store.policy = persisted.runtime_policy;
        }
        if let Some(tcp_yaml) = persisted.tcp_protocols_yaml {
            if !tcp_yaml.trim().is_empty() {
                *self.tcp_protocols_yaml.write() = tcp_yaml.clone();
                if let Some(path) = crate::runtime_control::resolve_tcp_protocols_file_path(self) {
                    if let Some(parent) = path.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                    let _ = std::fs::write(&path, tcp_yaml.as_bytes());
                }
            }
        }
        if !persisted.scan_classes.is_empty() {
            *self.scan_classes.write() = persisted.scan_classes;
        }
        if !persisted.tag_config_overrides.is_empty() {
            let hist = self.active_historian();
            for (path, patch) in &persisted.tag_config_overrides {
                if let Some(tag_id) = self.tag_engine.lookup(path) {
                    if patch.deadband_mode.is_some()
                        || patch.deadband_value.is_some()
                        || patch.history_enabled.is_some()
                    {
                        let _ = self.tag_engine.update_tag_meta(
                            tag_id,
                            patch.deadband_mode,
                            patch.deadband_value,
                            patch.history_enabled,
                        );
                    }
                    if let (Some(dev), Some(h)) = (patch.sdt_deviation, hist.as_ref()) {
                        h.configure_tag_sdt(
                            tag_id,
                            SdtConfig {
                                comp_dev: dev,
                                ..SdtConfig::default()
                            },
                        );
                    }
                }
            }
            *self.tag_config_overrides.write() = persisted.tag_config_overrides;
        }

        crate::runtime_control::sync_historian_tag_policies(self);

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
        let historian_slot = Arc::clone(&self.historian_slot);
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

                // Archive history-enabled tags into SDT + Disk WAL (reads latest hot-swapped pipeline)
                let historian = historian_slot.read().pipeline.clone();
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

    /// Spawn the background Historian scheduler driving:
    /// 1. Group-aligned `periodic` / `hybrid` sampling (`sample_interval_ms`)
    /// 2. True silent-tag `max_gap_ms` Keep-Alive Watchdog (eliminates DB gaps on quiet tags)
    /// 3. Optional scheduled retroactive TSDB dirty-data & retention cleanup (`historian.cleanup`)
    pub fn spawn_history_scheduler(&self) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last_periodic_slot: std::collections::HashMap<u64, i64> =
                std::collections::HashMap::new();
            let mut last_watchdog_ms: i64 = 0;
            let mut last_cleanup_ms: i64 = Utc::now().timestamp_millis();

            loop {
                ticker.tick().await;
                let Some(hist) = state.active_historian() else {
                    continue;
                };

                let now_ms = Utc::now().timestamp_millis();
                let current_ns = now_ns();
                let run_watchdog = now_ms.saturating_sub(last_watchdog_ms) >= 200;
                let def_pol = hist.default_policy();
                let default_is_periodic = matches!(
                    def_pol.mode,
                    HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid
                );

                let history_ids: Option<Vec<_>> = if run_watchdog || default_is_periodic {
                    let all_ids = state.tag_engine.all_tag_ids();
                    let mut out = Vec::with_capacity(all_ids.len());
                    for tid in all_ids {
                        if state.tag_engine.is_history_enabled(tid)
                            && state.tag_engine.is_initialized(tid)
                        {
                            out.push(tid);
                        }
                    }
                    Some(out)
                } else {
                    None
                };

                // 1. Group-aligned periodic / hybrid sampling
                let buckets = if let Some(ref ids) = history_ids {
                    hist.periodic_schedule_buckets_for(ids)
                } else {
                    hist.periodic_schedule_buckets()
                };
                if !buckets.is_empty() {
                    let mut periodic_pts = Vec::new();
                    for (interval_ms, tag_ids) in buckets {
                        let interval_i64 = interval_ms.max(50) as i64;
                        let slot = now_ms / interval_i64;
                        if last_periodic_slot.get(&interval_ms).copied() == Some(slot) {
                            continue;
                        }
                        last_periodic_slot.insert(interval_ms, slot);
                        let aligned_ns = slot
                            .saturating_mul(interval_i64)
                            .saturating_mul(1_000_000);
                        for tid in tag_ids {
                            if !state.tag_engine.is_history_enabled(tid)
                                || !state.tag_engine.is_initialized(tid)
                            {
                                continue;
                            }
                            let Some(path) = state.tag_engine.resolve(tid) else {
                                continue;
                            };
                            let Some(vtq) = state.tag_engine.read(tid) else {
                                continue;
                            };
                            periodic_pts.push(HistoryPoint::new(
                                tid,
                                path,
                                vtq.value,
                                aligned_ns,
                                vtq.quality,
                            ));
                        }
                    }
                    if !periodic_pts.is_empty() {
                        let _ = hist.ingest_periodic_batch(&periodic_pts);
                    }
                }

                // 2. True Max-Gap Keep-Alive Watchdog (checks every 200ms)
                if run_watchdog {
                    last_watchdog_ms = now_ms;
                    if let Some(ref ids) = history_ids {
                        let due_ids = hist.tags_due_for_heartbeat(current_ns, ids);
                        if !due_ids.is_empty() {
                            let mut hb_pts = Vec::with_capacity(due_ids.len());
                            for tid in due_ids {
                                let Some(path) = state.tag_engine.resolve(tid) else {
                                    continue;
                                };
                                let Some(vtq) = state.tag_engine.read(tid) else {
                                    continue;
                                };
                                hb_pts.push(HistoryPoint::new(
                                    tid,
                                    path,
                                    vtq.value,
                                    current_ns,
                                    vtq.quality,
                                ));
                            }
                            if !hb_pts.is_empty() {
                                let _ = hist.ingest_heartbeat_batch(&hb_pts);
                            }
                        }
                    }
                }

                // 3. Optional scheduled retroactive TSDB dirty-data & retention cleanup
                let cleanup_cfg = state.runtime_store.read().effective().historian.cleanup;
                if cleanup_cfg.enabled == Some(true) {
                    let sched_ms = cleanup_cfg
                        .schedule_interval_secs
                        .unwrap_or(3600)
                        .max(10)
                        .saturating_mul(1000) as i64;
                    if now_ms.saturating_sub(last_cleanup_ms) >= sched_ms {
                        last_cleanup_ms = now_ms;
                        let before_ms = cleanup_cfg.retention_days.map(|days| {
                            now_ms.saturating_sub((days as i64).saturating_mul(86_400_000))
                        });
                        let req = HistoryCleanupRequest {
                            tag_path: None,
                            from_ms: None,
                            to_ms: None,
                            before_ms,
                            purge_bad_quality: cleanup_cfg.purge_bad_quality.unwrap_or(false),
                            purge_non_finite: cleanup_cfg.purge_non_finite.unwrap_or(true),
                            valid_range: None,
                            sentinel_values: Vec::new(),
                            sentinel_epsilon: None,
                            dry_run: false,
                        };
                        if req.has_any_predicate() {
                            match hist.cleanup_history(&req).await {
                                Ok(rep) => {
                                    if rep.deleted_points > 0 {
                                        info!(
                                            sink = %rep.sink,
                                            deleted = rep.deleted_points,
                                            "scheduled historian retroactive cleanup completed"
                                        );
                                    }
                                }
                                Err(err) => {
                                    warn!(%err, "scheduled historian retroactive cleanup failed");
                                }
                            }
                        }
                    }
                }
            }
        })
    }
}
