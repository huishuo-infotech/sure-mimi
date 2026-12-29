//! Runtime hot-reloadable southbound protocol driver manager for `suremimi-collector-server`.
//!
//! Enables live `POST /api/v1/drivers` and `DELETE /api/v1/drivers/{id}` lifecycle management
//! backed by real `suremimi-driver-{opcua,modbus,s7plus,sdk}` implementations, automatic
//! `TagEngine` + `SubscriptionHub` registration, atomic persistence in `mimi-state.json`,
//! and clean cancellation/disconnection without restarting `suremimi`.

use crate::memory_tags::coerce_tag_value;
use crate::state::{CollectorState, DriverStatus};
use chrono::Utc;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use suremimi_core_types::{DataType, DeadbandMode, HistoryPolicyOverride, TagId};
use suremimi_driver_modbus::ModbusTcpDriver;
use suremimi_driver_opcua::OpcUaDriver;
use suremimi_driver_openprotocol::OpenProtocolDriver;
use suremimi_driver_s7classic::S7ClassicDriver;
use suremimi_driver_s7plus::S7PlusDriver;
use suremimi_driver_sdk::{
    DataValueSnapshot, DriverAuth, DriverEndpointConfig, DriverError, IndustrialDriver,
    ProtocolKind, SimulatedOpcUaDriver,
};
use suremimi_tag_engine::TagRegistration;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

const INITIAL_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 30_000;
const DEFAULT_POLL_INTERVAL_MS: u64 = 1_000;
pub const DEFAULT_SOUTHBOUND_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const DRIVER_WRITE_CHANNEL_CAPACITY: usize = 64;

/// Typed errors raised while dispatching a write-through command to a physical southbound PLC.
#[derive(Debug, Error)]
pub enum SouthboundWriteError {
    #[error("tag `{path}` is read-only on driver `{driver_id}` (writable=false)")]
    ReadOnly { path: String, driver_id: String },
    #[error("southbound driver `{driver_id}` is not connected: {reason}")]
    NotConnected { driver_id: String, reason: String },
    #[error("PLC rejected write to `{address}` as not writable: {reason}")]
    NotWritable { address: String, reason: String },
    #[error("invalid southbound write payload/address `{address}`: {reason}")]
    InvalidInput { address: String, reason: String },
    #[error("southbound driver `{driver_id}` write timed out after {timeout_ms}ms")]
    Timeout { driver_id: String, timeout_ms: u64 },
    #[error("southbound driver `{driver_id}` protocol error on `{address}`: {reason}")]
    Protocol {
        driver_id: String,
        address: String,
        reason: String,
    },
}

/// Receipt returned when a physical southbound driver successfully committed a write to the PLC.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SouthboundWriteReceipt {
    pub driver_id: String,
    pub protocol: String,
    pub source_address: String,
    pub latency_ms: u64,
}

/// Actor command dispatched to a running southbound driver supervisor task.
pub struct DriverWriteRequest {
    pub source_address: String,
    pub value: serde_json::Value,
    pub reply_tx: oneshot::Sender<Result<(), DriverError>>,
}

/// Routing metadata binding a local [`TagId`] to its owning southbound driver actor channel.
#[derive(Clone)]
pub struct SouthboundTagBinding {
    pub tag_id: TagId,
    pub driver_id: String,
    pub protocol: String,
    pub source_address: String,
    pub writable: bool,
    pub tx: mpsc::Sender<DriverWriteRequest>,
}

/// Thread-safe registry routing `POST /api/v1/tags/write` calls for device tags directly to
/// their live southbound PLC driver actor (`ModbusTcpDriver`, `OpcUaDriver`, `S7PlusDriver`,
/// or `SimulatedOpcUaDriver`) with zero lock contention during reconnect backoff.
#[derive(Default)]
pub struct SouthboundWriteRouter {
    bindings: RwLock<HashMap<TagId, SouthboundTagBinding>>,
}

impl SouthboundWriteRouter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically replace all tag write bindings owned by `driver_id`.
    pub fn register_driver_bindings(
        &self,
        driver_id: &str,
        new_bindings: Vec<SouthboundTagBinding>,
    ) {
        let mut map = self.bindings.write();
        map.retain(|_, b| b.driver_id != driver_id);
        for binding in new_bindings {
            map.insert(binding.tag_id, binding);
        }
    }

    /// Remove all tag write bindings owned by `driver_id` (on delete, disable, or shutdown).
    pub fn unregister_driver(&self, driver_id: &str) {
        self.bindings.write().retain(|_, b| b.driver_id != driver_id);
    }

    /// Clear all bindings (on full shutdown).
    pub fn clear(&self) {
        self.bindings.write().clear();
    }

    /// Look up the southbound binding for a tag, if any.
    pub fn binding_for(&self, tag_id: TagId) -> Option<SouthboundTagBinding> {
        self.bindings.read().get(&tag_id).cloned()
    }

    /// Dispatch a write-through to the physical southbound PLC driver if `tag_id` is bound to one.
    ///
    /// Returns:
    /// - `None` if `tag_id` is not bound to an external driver (e.g. memory tag or built-in sim)
    /// - `Some(Ok(receipt))` when the physical PLC driver accepted `write_node()`
    /// - `Some(Err(err))` when read-only, disconnected, rejected by PLC, or timed out
    pub async fn write_tag(
        &self,
        tag_id: TagId,
        path: &str,
        value: serde_json::Value,
        timeout: Duration,
    ) -> Option<Result<SouthboundWriteReceipt, SouthboundWriteError>> {
        let binding = self.binding_for(tag_id)?;
        if !binding.writable {
            return Some(Err(SouthboundWriteError::ReadOnly {
                path: path.to_string(),
                driver_id: binding.driver_id,
            }));
        }

        let started = Instant::now();
        let (reply_tx, reply_rx) = oneshot::channel();
        let req = DriverWriteRequest {
            source_address: binding.source_address.clone(),
            value,
            reply_tx,
        };

        if binding.tx.send(req).await.is_err() {
            return Some(Err(SouthboundWriteError::NotConnected {
                driver_id: binding.driver_id,
                reason: "driver supervisor channel closed".to_string(),
            }));
        }

        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(()))) => Some(Ok(SouthboundWriteReceipt {
                driver_id: binding.driver_id,
                protocol: binding.protocol,
                source_address: binding.source_address,
                latency_ms: started.elapsed().as_millis() as u64,
            })),
            Ok(Ok(Err(driver_err))) => Some(Err(map_driver_write_error(
                &binding.driver_id,
                &binding.source_address,
                driver_err,
            ))),
            Ok(Err(_)) => Some(Err(SouthboundWriteError::NotConnected {
                driver_id: binding.driver_id,
                reason: "driver supervisor stopped before replying".to_string(),
            })),
            Err(_) => Some(Err(SouthboundWriteError::Timeout {
                driver_id: binding.driver_id,
                timeout_ms: timeout.as_millis() as u64,
            })),
        }
    }
}

fn map_driver_write_error(
    driver_id: &str,
    address: &str,
    err: DriverError,
) -> SouthboundWriteError {
    match err {
        DriverError::NotConnected(reason) => SouthboundWriteError::NotConnected {
            driver_id: driver_id.to_string(),
            reason,
        },
        DriverError::NotWritable(reason) => SouthboundWriteError::NotWritable {
            address: address.to_string(),
            reason,
        },
        DriverError::InvalidNodeId { reason, .. }
        | DriverError::InvalidConfig(reason)
        | DriverError::TypeConversion { reason, .. } => SouthboundWriteError::InvalidInput {
            address: address.to_string(),
            reason,
        },
        DriverError::Timeout { timeout_ms, .. } => SouthboundWriteError::Timeout {
            driver_id: driver_id.to_string(),
            timeout_ms,
        },
        other => SouthboundWriteError::Protocol {
            driver_id: driver_id.to_string(),
            address: address.to_string(),
            reason: other.to_string(),
        },
    }
}

/// Immediately reject any queued write requests while a driver supervisor is offline/reconnecting.
pub fn drain_pending_writes_disconnected(
    write_rx: &mut mpsc::Receiver<DriverWriteRequest>,
    endpoint: &str,
) {
    while let Ok(req) = write_rx.try_recv() {
        let _ = req
            .reply_tx
            .send(Err(DriverError::NotConnected(endpoint.to_string())));
    }
}

fn default_tag_data_type() -> DataType {
    DataType::F64
}

fn default_true() -> bool {
    true
}

fn default_poll_interval_ms() -> u64 {
    DEFAULT_POLL_INTERVAL_MS
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

/// Errors raised when validating or hot-deploying a [`DynamicDriverSpec`].
#[derive(Debug, Error)]
pub enum DynamicDriverError {
    #[error("validation error: {0}")]
    Validation(String),
    #[error("tag engine error: {0}")]
    TagEngine(String),
}

/// Single southbound tag binding belonging to a [`DynamicDriverSpec`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DynamicDriverTagSpec {
    pub path: String,
    #[serde(
        alias = "source_address",
        alias = "sourceAddress",
        alias = "node_id",
        alias = "nodeId"
    )]
    pub address: String,
    #[serde(default = "default_tag_data_type", alias = "dataType")]
    pub data_type: DataType,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub writable: bool,
    #[serde(
        default = "default_true",
        alias = "historyEnabled",
        alias = "record_history"
    )]
    pub history_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "historyTarget")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", alias = "historyTags")]
    pub history_tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "deadbandMode")]
    pub deadband_mode: Option<DeadbandMode>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "deadbandValue")]
    pub deadband_value: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "scanClass")]
    pub scan_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "historyGroup")]
    pub history_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "historyPolicy")]
    pub history_policy: Option<HistoryPolicyOverride>,
}

/// Declarative runtime specification for a hot-reloadable southbound protocol driver
/// (`POST /api/v1/drivers` and persisted inside `mimi-state.json`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DynamicDriverSpec {
    pub id: String,
    #[serde(default)]
    pub name: String,
    /// Protocol identifier: `"opcua" | "modbus_tcp" | "s7plus" | "simulator"` (aliases supported).
    pub protocol: String,
    pub endpoint: String,
    #[serde(default = "default_poll_interval_ms", alias = "pollIntervalMs")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub tags: Vec<DynamicDriverTagSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, serde_json::Value>,
}

/// Combined runtime status + configured spec summary returned by `GET /api/v1/drivers`
/// and `POST /api/v1/drivers`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriverView {
    pub id: String,
    pub name: String,
    pub protocol: String,
    pub endpoint: String,
    pub tag_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval_ms: Option<u64>,
    pub enabled: bool,
    pub dynamic: bool,
    pub connected: bool,
    pub polls: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_poll_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<DynamicDriverTagSpec>,
}

impl DriverView {
    /// Build a [`DriverView`] from a live [`DriverStatus`] plus optional [`DynamicDriverSpec`].
    pub fn from_status_and_spec(
        status: DriverStatus,
        spec: Option<&DynamicDriverSpec>,
    ) -> Self {
        match spec {
            Some(s) => Self {
                id: status.id,
                name: status.name,
                protocol: status.protocol,
                endpoint: status.endpoint,
                tag_count: s.tags.len(),
                poll_interval_ms: Some(s.poll_interval_ms),
                enabled: s.enabled,
                dynamic: true,
                connected: status.connected,
                polls: status.polls,
                last_error: status.last_error,
                last_poll_ms: status.last_poll_ms,
                tags: s.tags.clone(),
            },
            None => Self {
                id: status.id,
                name: status.name,
                protocol: status.protocol,
                endpoint: status.endpoint,
                tag_count: status.tag_count,
                poll_interval_ms: None,
                enabled: true,
                dynamic: false,
                connected: status.connected,
                polls: status.polls,
                last_error: status.last_error,
                last_poll_ms: status.last_poll_ms,
                tags: Vec::new(),
            },
        }
    }
}

/// Map a protocol string (`"opcua"`, `"modbus_tcp"`, `"modbus_rtu"`, `"modbus_rtu_tcp"`,
/// `"s7plus"`, `"simulator"`, etc.) to [`ProtocolKind`].
pub fn parse_protocol_kind(raw: &str) -> Option<ProtocolKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "opcua" | "opc_ua" | "opc-ua" => Some(ProtocolKind::OpcUa),
        "modbus"
        | "modbus_tcp"
        | "modbus-tcp"
        | "modbus+tcp"
        | "modbus_rtu"
        | "modbus-rtu"
        | "modbus+rtu"
        | "modbus_rtu_tcp"
        | "modbus-rtu-tcp"
        | "rtu"
        | "rtu_tcp" => Some(ProtocolKind::ModbusTcp),
        "s7plus" | "s7_comm_plus" | "s7-plus" | "s7commplus" | "s7" => {
            Some(ProtocolKind::S7CommPlus)
        }
        "s7classic" | "s7_classic" | "s7-classic" | "s7300" | "s7-300" | "s7400" | "s7-400"
        | "et200s" => Some(ProtocolKind::S7Classic),
        "openprotocol" | "open_protocol" | "open-protocol" | "atlas" | "tightening" => {
            Some(ProtocolKind::OpenProtocol)
        }
        "sim" | "simulator" | "simulated" => Some(ProtocolKind::Simulator),
        _ => None,
    }
}

fn param_as_string(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn build_endpoint_config(spec: &DynamicDriverSpec, protocol: ProtocolKind) -> DriverEndpointConfig {
    let mut cfg = DriverEndpointConfig::new(
        spec.id.clone(),
        spec.name.clone(),
        protocol,
        spec.endpoint.clone(),
    );

    if let Some(username) = spec
        .params
        .get("username")
        .and_then(param_as_string)
        .filter(|s| !s.trim().is_empty())
    {
        let password = spec
            .params
            .get("password")
            .and_then(param_as_string)
            .unwrap_or_default();
        cfg.auth = DriverAuth::UsernamePassword { username, password };
    } else if let (Some(cert_path), Some(key_path)) = (
        spec.params.get("cert_path").and_then(param_as_string),
        spec.params.get("key_path").and_then(param_as_string),
    ) {
        cfg.auth = DriverAuth::X509Certificate {
            cert_path,
            key_path,
        };
    }

    if let Some(policy) = spec.params.get("security_policy").and_then(param_as_string) {
        cfg.security_policy = Some(policy);
    }
    if let Some(mode) = spec.params.get("security_mode").and_then(param_as_string) {
        cfg.security_mode = Some(mode);
    }
    if let Some(timeout_ms) = spec.params.get("timeout_ms").and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
    }) {
        cfg.timeout_ms = timeout_ms.max(100);
    }

    for (k, v) in &spec.params {
        if matches!(
            k.as_str(),
            "username"
                | "password"
                | "cert_path"
                | "key_path"
                | "security_policy"
                | "security_mode"
                | "timeout_ms"
        ) {
            continue;
        }
        let normalized = if let Some(s) = v.as_str() {
            let trimmed = s.trim();
            if matches!(
                k.as_str(),
                "remote_tsap" | "application_name" | "application_uri" | "pki_dir"
            ) {
                serde_json::Value::String(s.to_string())
            } else if trimmed.eq_ignore_ascii_case("true") {
                serde_json::Value::Bool(true)
            } else if trimmed.eq_ignore_ascii_case("false") {
                serde_json::Value::Bool(false)
            } else if let Ok(n) = trimmed.parse::<u64>() {
                serde_json::Value::Number(n.into())
            } else if let Ok(n) = trimmed.parse::<i64>() {
                serde_json::Value::Number(n.into())
            } else {
                serde_json::Value::String(s.to_string())
            }
        } else {
            v.clone()
        };
        cfg.extra.insert(k.clone(), normalized);
    }

    cfg
}

fn normalize_and_validate_spec(
    mut spec: DynamicDriverSpec,
) -> Result<(DynamicDriverSpec, ProtocolKind, Box<dyn IndustrialDriver>), DynamicDriverError> {
    spec.id = spec.id.trim().to_string();
    if spec.id.is_empty() {
        return Err(DynamicDriverError::Validation(
            "driver `id` cannot be empty".to_string(),
        ));
    }
    spec.name = spec.name.trim().to_string();
    if spec.name.is_empty() {
        spec.name = spec.id.clone();
    }
    spec.endpoint = spec.endpoint.trim().to_string();
    if spec.endpoint.is_empty() {
        return Err(DynamicDriverError::Validation(
            "driver `endpoint` cannot be empty".to_string(),
        ));
    }
    if spec.poll_interval_ms == 0 {
        return Err(DynamicDriverError::Validation(
            "driver `poll_interval_ms` must be >= 1".to_string(),
        ));
    }
    spec.poll_interval_ms = spec.poll_interval_ms.clamp(20, 60_000);

    let protocol = parse_protocol_kind(&spec.protocol).ok_or_else(|| {
        DynamicDriverError::Validation(format!(
            "unsupported driver protocol `{}` (expected opcua | modbus_tcp | modbus_rtu | modbus_rtu_tcp | s7plus | s7classic | openprotocol | simulator)",
            spec.protocol
        ))
    })?;
    let raw_proto_lower = spec.protocol.trim().to_ascii_lowercase();
    if matches!(
        raw_proto_lower.as_str(),
        "modbus_rtu" | "modbus-rtu" | "modbus+rtu" | "rtu"
    ) && !spec.endpoint.contains("://")
    {
        spec.endpoint = format!("modbus+rtu://{}", spec.endpoint);
    } else if matches!(
        raw_proto_lower.as_str(),
        "modbus_rtu_tcp" | "modbus-rtu-tcp" | "rtu_tcp"
    ) && !spec.endpoint.contains("://")
    {
        spec.endpoint = format!("modbus+rtu-tcp://{}", spec.endpoint);
    }
    spec.protocol = protocol.to_string();

    for (idx, tag) in spec.tags.iter_mut().enumerate() {
        tag.path = tag.path.trim().to_string();
        tag.address = tag.address.trim().to_string();
        tag.unit = tag.unit.trim().to_string();
        if tag.path.is_empty() {
            return Err(DynamicDriverError::Validation(format!(
                "driver tag[{idx}] `path` cannot be empty"
            )));
        }
        if tag.address.is_empty() {
            return Err(DynamicDriverError::Validation(format!(
                "driver tag[{idx}] (`{}`) `address` cannot be empty",
                tag.path
            )));
        }
    }

    let endpoint_cfg = build_endpoint_config(&spec, protocol);
    let driver: Box<dyn IndustrialDriver> = match protocol {
        ProtocolKind::OpcUa => Box::new(
            OpcUaDriver::new(endpoint_cfg)
                .map_err(|e| DynamicDriverError::Validation(format!("OPC UA config error: {e}")))?,
        ),
        ProtocolKind::ModbusTcp => Box::new(
            ModbusTcpDriver::new(endpoint_cfg).map_err(|e| {
                DynamicDriverError::Validation(format!("Modbus TCP config error: {e}"))
            })?,
        ),
        ProtocolKind::S7CommPlus => Box::new(
            S7PlusDriver::new(endpoint_cfg).map_err(|e| {
                DynamicDriverError::Validation(format!("S7CommPlus config error: {e}"))
            })?,
        ),
        ProtocolKind::S7Classic => Box::new(
            S7ClassicDriver::new(endpoint_cfg).map_err(|e| {
                DynamicDriverError::Validation(format!("S7Classic config error: {e}"))
            })?,
        ),
        ProtocolKind::OpenProtocol => Box::new(
            OpenProtocolDriver::new(endpoint_cfg).map_err(|e| {
                DynamicDriverError::Validation(format!("OpenProtocol config error: {e}"))
            })?,
        ),
        ProtocolKind::Simulator => Box::new(SimulatedOpcUaDriver::new(endpoint_cfg)),
    };

    Ok((spec, protocol, driver))
}

#[derive(Clone, Debug)]
struct DynamicBoundTag {
    tag_id: TagId,
    source_address: String,
    data_type: DataType,
    writable: bool,
}

struct RunningDriverTask {
    generation: u64,
    cancel_tx: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
struct ManagerInner {
    specs: BTreeMap<String, DynamicDriverSpec>,
    running: HashMap<String, RunningDriverTask>,
    generations: HashMap<String, u64>,
    tag_units: HashMap<TagId, String>,
    next_generation: u64,
}

/// Thread-safe manager owning dynamically configured southbound protocol drivers and their
/// background Tokio polling/subscription tasks.
pub struct DriverRuntimeManager {
    inner: RwLock<ManagerInner>,
}

impl Default for DriverRuntimeManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for DriverRuntimeManager {
    fn drop(&mut self) {
        let mut inner = self.inner.write();
        for (_, task) in inner.running.drain() {
            let _ = task.cancel_tx.send(true);
            task.handle.abort();
        }
    }
}

impl DriverRuntimeManager {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(ManagerInner::default()),
        }
    }

    /// Snapshot all persisted dynamic driver specs sorted by `id`.
    pub fn list_specs(&self) -> Vec<DynamicDriverSpec> {
        self.inner.read().specs.values().cloned().collect()
    }

    /// Retrieve a dynamic driver spec by `id`.
    pub fn get_spec(&self, id: &str) -> Option<DynamicDriverSpec> {
        self.inner.read().specs.get(id).cloned()
    }

    /// Look up the engineering unit registered by a dynamic driver for `tag_id`.
    pub fn tag_unit(&self, tag_id: TagId) -> Option<String> {
        self.inner.read().tag_units.get(&tag_id).cloned()
    }

    fn is_current_generation(&self, id: &str, generation: u64) -> bool {
        self.inner
            .read()
            .generations
            .get(id)
            .copied()
            == Some(generation)
    }

    fn register_spec_tags(
        &self,
        spec: &DynamicDriverSpec,
        state: &CollectorState,
    ) -> Result<Vec<DynamicBoundTag>, DynamicDriverError> {
        let mut bound_tags = Vec::with_capacity(spec.tags.len());
        let mut units_to_store = Vec::new();
        for tag in &spec.tags {
            let mut reg = TagRegistration::simple(&tag.path, tag.data_type);
            reg.history_enabled = tag.history_enabled;
            if let Some(dm) = tag.deadband_mode {
                reg.deadband_mode = dm;
            }
            if let Some(dv) = tag.deadband_value {
                reg.deadband_value = dv;
            }
            let tag_id = state
                .tag_engine
                .register_tag(&reg)
                .map_err(|e| DynamicDriverError::TagEngine(e.to_string()))?;
            let _ = state.tag_engine.update_tag_meta(
                tag_id,
                tag.deadband_mode,
                tag.deadband_value,
                Some(tag.history_enabled),
            );
            state
                .subscription_hub
                .notify_tag_registered(tag_id, &tag.path);
            if !tag.unit.is_empty() {
                units_to_store.push((tag_id, tag.unit.clone()));
            }
            bound_tags.push(DynamicBoundTag {
                tag_id,
                source_address: tag.address.clone(),
                data_type: tag.data_type,
                writable: tag.writable,
            });
        }
        if !units_to_store.is_empty() {
            let mut inner = self.inner.write();
            for (tid, unit) in units_to_store {
                inner.tag_units.insert(tid, unit);
            }
        }
        Ok(bound_tags)
    }

    /// Register or replace a dynamic driver synchronously (used during startup state restore).
    ///
    /// If a Tokio runtime is active and `spec.enabled` is `true`, the driver task is spawned
    /// immediately; otherwise it remains registered and can be started via [`Self::start_all_pending`].
    pub fn restore_driver_sync(
        &self,
        raw_spec: DynamicDriverSpec,
        state: &CollectorState,
    ) -> Result<DriverView, DynamicDriverError> {
        let (spec, protocol, driver) = normalize_and_validate_spec(raw_spec)?;
        let bound_tags = self.register_spec_tags(&spec, state)?;

        let initial_status = DriverStatus {
            id: spec.id.clone(),
            name: spec.name.clone(),
            protocol: protocol.to_string(),
            endpoint: spec.endpoint.clone(),
            tag_count: spec.tags.len(),
            connected: false,
            polls: 0,
            last_error: None,
            last_poll_ms: None,
        };

        let old_task = {
            let mut inner = self.inner.write();
            inner.next_generation = inner.next_generation.wrapping_add(1).max(1);
            let generation = inner.next_generation;
            inner.generations.insert(spec.id.clone(), generation);
            inner.specs.insert(spec.id.clone(), spec.clone());
            let prev = inner.running.remove(&spec.id);

            state.upsert_driver_status(initial_status.clone());

            if spec.enabled {
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    let (write_tx, write_rx) = mpsc::channel(DRIVER_WRITE_CHANNEL_CAPACITY);
                    let write_bindings: Vec<SouthboundTagBinding> = bound_tags
                        .iter()
                        .map(|t| SouthboundTagBinding {
                            tag_id: t.tag_id,
                            driver_id: spec.id.clone(),
                            protocol: protocol.to_string(),
                            source_address: t.source_address.clone(),
                            writable: t.writable,
                            tx: write_tx.clone(),
                        })
                        .collect();
                    state
                        .southbound_writes
                        .register_driver_bindings(&spec.id, write_bindings);
                    let status_clone = initial_status.clone();
                    let state_clone = state.clone();
                    let poll_ms = spec.poll_interval_ms;
                    let handle = rt.spawn(async move {
                        run_dynamic_driver_supervisor(
                            driver,
                            status_clone,
                            bound_tags,
                            poll_ms,
                            generation,
                            cancel_rx,
                            write_rx,
                            state_clone,
                        )
                        .await;
                    });
                    inner.running.insert(
                        spec.id.clone(),
                        RunningDriverTask {
                            generation,
                            cancel_tx,
                            handle,
                        },
                    );
                }
            } else {
                state.southbound_writes.unregister_driver(&spec.id);
            }
            prev
        };

        if let Some(prev) = old_task {
            let _ = prev.cancel_tx.send(true);
            prev.handle.abort();
        }

        Ok(DriverView::from_status_and_spec(initial_status, Some(&spec)))
    }

    /// Start any enabled restored dynamic drivers that were loaded before a Tokio runtime existed.
    pub fn start_all_pending(&self, state: &CollectorState) -> usize {
        let pending_specs: Vec<DynamicDriverSpec> = {
            let inner = self.inner.read();
            inner
                .specs
                .values()
                .filter(|s| s.enabled && !inner.running.contains_key(&s.id))
                .cloned()
                .collect()
        };

        let mut started = 0usize;
        for spec in pending_specs {
            let id = spec.id.clone();
            match self.restore_driver_sync(spec, state) {
                Ok(_) => started += 1,
                Err(err) => {
                    warn!(driver_id = %id, %err, "failed to start persisted dynamic driver");
                }
            }
        }
        started
    }

    /// Hot-register or update a southbound driver at runtime, cleanly stopping any previous
    /// instance of the same `id`, registering tags, and spawning a fresh background task.
    pub async fn upsert_driver(
        &self,
        raw_spec: DynamicDriverSpec,
        state: &CollectorState,
    ) -> Result<DriverView, DynamicDriverError> {
        let (spec, protocol, driver) = normalize_and_validate_spec(raw_spec)?;
        let bound_tags = self.register_spec_tags(&spec, state)?;

        // Stop any previously running task for this driver ID cleanly before spawning the new one.
        let prev_task = {
            let mut inner = self.inner.write();
            inner.next_generation = inner.next_generation.wrapping_add(1).max(1);
            let generation = inner.next_generation;
            inner.generations.insert(spec.id.clone(), generation);
            inner.running.remove(&spec.id)
        };
        if let Some(prev) = prev_task {
            stop_task_gracefully(prev).await;
        }

        let initial_status = DriverStatus {
            id: spec.id.clone(),
            name: spec.name.clone(),
            protocol: protocol.to_string(),
            endpoint: spec.endpoint.clone(),
            tag_count: spec.tags.len(),
            connected: false,
            polls: 0,
            last_error: None,
            last_poll_ms: None,
        };

        {
            let mut inner = self.inner.write();
            let generation = inner
                .generations
                .get(&spec.id)
                .copied()
                .unwrap_or_else(|| {
                    inner.next_generation = inner.next_generation.wrapping_add(1).max(1);
                    let g = inner.next_generation;
                    inner.generations.insert(spec.id.clone(), g);
                    g
                });
            inner.specs.insert(spec.id.clone(), spec.clone());
            state.upsert_driver_status(initial_status.clone());

            if spec.enabled {
                let (cancel_tx, cancel_rx) = watch::channel(false);
                let (write_tx, write_rx) = mpsc::channel(DRIVER_WRITE_CHANNEL_CAPACITY);
                let write_bindings: Vec<SouthboundTagBinding> = bound_tags
                    .iter()
                    .map(|t| SouthboundTagBinding {
                        tag_id: t.tag_id,
                        driver_id: spec.id.clone(),
                        protocol: protocol.to_string(),
                        source_address: t.source_address.clone(),
                        writable: t.writable,
                        tx: write_tx.clone(),
                    })
                    .collect();
                state
                    .southbound_writes
                    .register_driver_bindings(&spec.id, write_bindings);
                let status_clone = initial_status.clone();
                let state_clone = state.clone();
                let poll_ms = spec.poll_interval_ms;
                let handle = tokio::spawn(async move {
                    run_dynamic_driver_supervisor(
                        driver,
                        status_clone,
                        bound_tags,
                        poll_ms,
                        generation,
                        cancel_rx,
                        write_rx,
                        state_clone,
                    )
                    .await;
                });
                inner.running.insert(
                    spec.id.clone(),
                    RunningDriverTask {
                        generation,
                        cancel_tx,
                        handle,
                    },
                );
            } else {
                state.southbound_writes.unregister_driver(&spec.id);
            }
        }

        Ok(DriverView::from_status_and_spec(initial_status, Some(&spec)))
    }

    /// Stop and remove a dynamically registered southbound driver by `id`.
    pub async fn delete_driver(
        &self,
        id: &str,
        state: &CollectorState,
    ) -> Option<DynamicDriverSpec> {
        let (removed_spec, running_task) = {
            let mut inner = self.inner.write();
            let spec = inner.specs.remove(id)?;
            inner.generations.remove(id);
            let task = inner.running.remove(id);
            (spec, task)
        };

        state.southbound_writes.unregister_driver(id);
        state.remove_driver_status(id);

        if let Some(task) = running_task {
            stop_task_gracefully(task).await;
        }

        Some(removed_spec)
    }

    /// Gracefully stop all running dynamic driver tasks (e.g. on server shutdown).
    pub async fn shutdown_all(&self) {
        let tasks: Vec<RunningDriverTask> = {
            let mut inner = self.inner.write();
            inner.generations.clear();
            inner.running.drain().map(|(_, t)| t).collect()
        };
        for task in tasks {
            stop_task_gracefully(task).await;
        }
    }

    /// Return combined [`DriverView`] list merging live statuses and configured dynamic specs.
    pub fn list_views(&self, statuses: Vec<DriverStatus>) -> Vec<DriverView> {
        let inner = self.inner.read();
        let mut by_id: BTreeMap<String, DriverView> = BTreeMap::new();

        for st in statuses {
            let spec = inner.specs.get(&st.id);
            by_id.insert(
                st.id.clone(),
                DriverView::from_status_and_spec(st, spec),
            );
        }

        // Include any dynamic spec that might not have a status entry yet.
        for (id, spec) in &inner.specs {
            by_id.entry(id.clone()).or_insert_with(|| DriverView {
                id: spec.id.clone(),
                name: spec.name.clone(),
                protocol: spec.protocol.clone(),
                endpoint: spec.endpoint.clone(),
                tag_count: spec.tags.len(),
                poll_interval_ms: Some(spec.poll_interval_ms),
                enabled: spec.enabled,
                dynamic: true,
                connected: false,
                polls: 0,
                last_error: None,
                last_poll_ms: None,
                tags: spec.tags.clone(),
            });
        }

        by_id.into_values().collect()
    }
}

async fn stop_task_gracefully(task: RunningDriverTask) {
    let _ = task.cancel_tx.send(true);
    let mut handle = task.handle;
    let _gen = task.generation;
    if tokio::time::timeout(Duration::from_millis(300), &mut handle)
        .await
        .is_err()
    {
        handle.abort();
        let _ = handle.await;
    }
}

fn apply_snapshot(
    snap: &DataValueSnapshot,
    addr_map: &HashMap<String, Vec<DynamicBoundTag>>,
    state: &CollectorState,
) {
    let matched = addr_map.get(&snap.node_id).or_else(|| {
        snap.node_id
            .strip_prefix("ns=0;")
            .and_then(|short| addr_map.get(short))
    });
    let Some(bindings) = matched else {
        return;
    };

    let raw_val = snap.to_tag_value();
    let quality = snap.to_quality();
    let ts_ns = if snap.source_timestamp_ms > 0 {
        snap.source_timestamp_ms.saturating_mul(1_000_000)
    } else {
        now_ns()
    };

    for binding in bindings {
        let coerced =
            coerce_tag_value(&raw_val, binding.data_type).unwrap_or_else(|_| raw_val.clone());
        let _ = state
            .tag_engine
            .write_value(binding.tag_id, &coerced, ts_ns, quality);
    }
}

fn publish_status_if_current(state: &CollectorState, generation: u64, status: &DriverStatus) {
    if state
        .driver_manager
        .is_current_generation(&status.id, generation)
    {
        state.upsert_driver_status(status.clone());
    }
}

async fn run_dynamic_driver_supervisor(
    mut driver: Box<dyn IndustrialDriver>,
    mut status: DriverStatus,
    bound_tags: Vec<DynamicBoundTag>,
    poll_interval_ms: u64,
    generation: u64,
    mut cancel_rx: watch::Receiver<bool>,
    mut write_rx: mpsc::Receiver<DriverWriteRequest>,
    state: CollectorState,
) {
    let mut addr_map: HashMap<String, Vec<DynamicBoundTag>> = HashMap::new();
    let mut node_ids: Vec<String> = Vec::new();
    for tag in bound_tags {
        if !addr_map.contains_key(&tag.source_address) {
            node_ids.push(tag.source_address.clone());
        }
        addr_map
            .entry(tag.source_address.clone())
            .or_default()
            .push(tag);
    }
    let poll_interval_ms = poll_interval_ms.clamp(20, 60_000);
    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let mut consecutive_connect_failures: u64 = 0;

    'outer: loop {
        if *cancel_rx.borrow() {
            break 'outer;
        }
        drain_pending_writes_disconnected(&mut write_rx, &status.endpoint);

        let connect_res = tokio::select! {
            biased;
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    break 'outer;
                }
                continue 'outer;
            }
            res = driver.connect() => res,
        };

        match connect_res {
            Ok(()) => {
                backoff_ms = INITIAL_BACKOFF_MS;
                consecutive_connect_failures = 0;
                status.connected = true;
                status.last_error = None;
                publish_status_if_current(&state, generation, &status);
                info!(
                    driver_id = %status.id,
                    protocol = %status.protocol,
                    endpoint = %status.endpoint,
                    bound_nodes = node_ids.len(),
                    poll_interval_ms,
                    "dynamic southbound driver connected"
                );
            }
            Err(err) => {
                consecutive_connect_failures = consecutive_connect_failures.saturating_add(1);
                status.connected = false;
                status.last_error = Some(err.to_string());
                publish_status_if_current(&state, generation, &status);
                if consecutive_connect_failures == 1 {
                    warn!(
                        driver_id = %status.id,
                        protocol = %status.protocol,
                        endpoint = %status.endpoint,
                        backoff_ms,
                        %err,
                        "dynamic southbound driver connect failed; retrying with backoff"
                    );
                } else {
                    debug!(
                        driver_id = %status.id,
                        attempt = consecutive_connect_failures,
                        backoff_ms,
                        %err,
                        "dynamic southbound driver reconnect failed"
                    );
                }
                let sleep_until = tokio::time::Instant::now() + Duration::from_millis(backoff_ms);
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel_rx.changed() => {
                            if *cancel_rx.borrow() {
                                break 'outer;
                            }
                        }
                        Some(req) = write_rx.recv() => {
                            let _ = req.reply_tx.send(Err(DriverError::NotConnected(status.endpoint.clone())));
                        }
                        _ = tokio::time::sleep_until(sleep_until) => {
                            break;
                        }
                    }
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue 'outer;
            }
        }

        if node_ids.is_empty() {
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            break 'outer;
                        }
                    }
                    Some(req) = write_rx.recv() => {
                        let res = driver.write_node(&req.source_address, req.value).await;
                        let _ = req.reply_tx.send(res);
                    }
                    _ = ticker.tick() => {
                        let health = driver.health();
                        if !health.connected {
                            status.connected = false;
                            status.last_error = health
                                .last_error
                                .or_else(|| Some("driver disconnected".to_string()));
                            publish_status_if_current(&state, generation, &status);
                            break;
                        }
                    }
                }
            }
        } else {
            let sub_res = tokio::select! {
                biased;
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() {
                        break 'outer;
                    }
                    continue 'outer;
                }
                res = driver.subscribe(&node_ids, poll_interval_ms) => res,
            };

            match sub_res {
                Ok(mut rx) => {
                    let mut health_ticker =
                        tokio::time::interval(Duration::from_millis(poll_interval_ms.max(1_000)));
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel_rx.changed() => {
                                if *cancel_rx.borrow() {
                                    drop(rx);
                                    break 'outer;
                                }
                            }
                            Some(req) = write_rx.recv() => {
                                let res = driver.write_node(&req.source_address, req.value).await;
                                let _ = req.reply_tx.send(res);
                            }
                            maybe_snap = rx.recv() => {
                                match maybe_snap {
                                    Some(snap) => {
                                        if *cancel_rx.borrow() {
                                            drop(rx);
                                            break 'outer;
                                        }
                                        apply_snapshot(&snap, &addr_map, &state);
                                        status.connected = true;
                                        status.polls = status.polls.saturating_add(1);
                                        status.last_error = None;
                                        status.last_poll_ms = Some(Utc::now().timestamp_millis());
                                        publish_status_if_current(&state, generation, &status);
                                    }
                                    None => {
                                        status.connected = false;
                                        status.last_error =
                                            Some("subscription stream closed".to_string());
                                        publish_status_if_current(&state, generation, &status);
                                        break;
                                    }
                                }
                            }
                            _ = health_ticker.tick() => {
                                let health = driver.health();
                                if !health.connected {
                                    status.connected = false;
                                    status.last_error = health
                                        .last_error
                                        .or_else(|| Some("driver connection lost".to_string()));
                                    publish_status_if_current(&state, generation, &status);
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(sub_err) => {
                    debug!(
                        driver_id = %status.id,
                        %sub_err,
                        "RBE subscribe unavailable; falling back to periodic read_nodes polling"
                    );
                    let mut ticker =
                        tokio::time::interval(Duration::from_millis(poll_interval_ms));
                    loop {
                        tokio::select! {
                            biased;
                            _ = cancel_rx.changed() => {
                                if *cancel_rx.borrow() {
                                    break 'outer;
                                }
                            }
                            Some(req) = write_rx.recv() => {
                                let res = driver.write_node(&req.source_address, req.value).await;
                                let _ = req.reply_tx.send(res);
                            }
                            _ = ticker.tick() => {
                                let read_res = tokio::select! {
                                    biased;
                                    _ = cancel_rx.changed() => {
                                        if *cancel_rx.borrow() {
                                            break 'outer;
                                        }
                                        continue;
                                    }
                                    res = driver.read_nodes(&node_ids) => res,
                                };
                                match read_res {
                                    Ok(snapshots) => {
                                        for snap in &snapshots {
                                            apply_snapshot(snap, &addr_map, &state);
                                        }
                                        status.connected = true;
                                        status.polls = status.polls.saturating_add(1);
                                        status.last_error = None;
                                        status.last_poll_ms = Some(Utc::now().timestamp_millis());
                                        publish_status_if_current(&state, generation, &status);
                                    }
                                    Err(read_err) => {
                                        warn!(
                                            driver_id = %status.id,
                                            %read_err,
                                            "dynamic driver poll failed; scheduling reconnect"
                                        );
                                        status.connected = false;
                                        status.last_error = Some(read_err.to_string());
                                        publish_status_if_current(&state, generation, &status);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let _ = tokio::time::timeout(Duration::from_millis(200), driver.disconnect()).await;
        drain_pending_writes_disconnected(&mut write_rx, &status.endpoint);
        let sleep_until = tokio::time::Instant::now() + Duration::from_millis(backoff_ms);
        loop {
            tokio::select! {
                biased;
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() {
                        break 'outer;
                    }
                }
                Some(req) = write_rx.recv() => {
                    let _ = req.reply_tx.send(Err(DriverError::NotConnected(status.endpoint.clone())));
                }
                _ = tokio::time::sleep_until(sleep_until) => {
                    break;
                }
            }
        }
        backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
    }

    drain_pending_writes_disconnected(&mut write_rx, &status.endpoint);
    let _ = tokio::time::timeout(Duration::from_millis(200), driver.disconnect()).await;
    debug!(driver_id = %status.id, "dynamic southbound driver task stopped cleanly");
}
