//! Asynchronous [`IndustrialDriver`] implementation for Atlas Copco Open Protocol controllers.

use crate::config::OpenProtocolDriverConfig;
use crate::nodes::{find_node_spec, folder_child_nodes, root_folder_nodes, FOLDERS};
use async_trait::async_trait;
use chrono::Utc;
use openprotocol_rs::{
    OpenProtocolClient, PushEvent, TighteningResult, TraceCurve, TraceType,
};
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;
use suremimi_driver_sdk::{
    AddressNode, DataValueSnapshot, DriverEndpointConfig, DriverError, DriverHealth,
    IndustrialDriver, NodeClass, NodeInspectorSnapshot, ProtocolKind, Result,
};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

enum ControlCmd {
    SelectPset(u16, oneshot::Sender<Result<()>>),
    SelectJob(u16, oneshot::Sender<Result<()>>),
    AbortJob(oneshot::Sender<Result<()>>),
    SetToolEnabled(bool, oneshot::Sender<Result<()>>),
    SetBatchSize(u16, u8, oneshot::Sender<Result<()>>),
    SendVin(String, oneshot::Sender<Result<()>>),
    SendIdentifier(String, oneshot::Sender<Result<()>>),
    SetTime(String, oneshot::Sender<Result<()>>),
}

struct Subscriber {
    filter: HashSet<String>,
    tx: mpsc::Sender<DataValueSnapshot>,
}

struct SharedState {
    connected: bool,
    latency_ms: Option<u64>,
    last_error: Option<String>,
    cache: HashMap<String, DataValueSnapshot>,
    subscribers: Vec<Subscriber>,
    shot_count: i64,
    curve_count: i64,
    alarm_count: i64,
}

impl Default for SharedState {
    fn default() -> Self {
        Self {
            connected: false,
            latency_ms: None,
            last_error: None,
            cache: HashMap::new(),
            subscribers: Vec::new(),
            shot_count: 0,
            curve_count: 0,
            alarm_count: 0,
        }
    }
}

impl SharedState {
    fn publish(&mut self, updates: Vec<DataValueSnapshot>) {
        for snap in &updates {
            self.cache.insert(snap.node_id.clone(), snap.clone());
        }
        self.subscribers.retain(|sub| !sub.tx.is_closed());
        for snap in updates {
            for sub in &self.subscribers {
                if sub.filter.is_empty() || sub.filter.contains(&snap.node_id) {
                    let _ = sub.tx.try_send(snap.clone());
                }
            }
        }
    }
}

struct SessionHandle {
    cmd_tx: mpsc::Sender<ControlCmd>,
    cancel_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// Pure-Rust asynchronous Open Protocol tightening controller driver implementing
/// SureMimi's [`IndustrialDriver`] trait.
pub struct OpenProtocolDriver {
    endpoint_cfg: DriverEndpointConfig,
    driver_cfg: OpenProtocolDriverConfig,
    shared: Arc<RwLock<SharedState>>,
    session: RwLock<Option<SessionHandle>>,
}

impl OpenProtocolDriver {
    /// Validate configuration and build a disconnected [`OpenProtocolDriver`].
    pub fn new(endpoint_cfg: DriverEndpointConfig) -> Result<Self> {
        let driver_cfg = OpenProtocolDriverConfig::from_endpoint_config(&endpoint_cfg)?;
        Ok(Self {
            endpoint_cfg,
            driver_cfg,
            shared: Arc::new(RwLock::new(SharedState::default())),
            session: RwLock::new(None),
        })
    }

    /// Access the validated Open Protocol driver configuration.
    pub fn driver_config(&self) -> &OpenProtocolDriverConfig {
        &self.driver_cfg
    }
}

impl Drop for OpenProtocolDriver {
    fn drop(&mut self) {
        if let Some(sess) = self.session.write().take() {
            let _ = sess.cancel_tx.send(true);
            sess.task.abort();
        }
    }
}

#[async_trait]
impl IndustrialDriver for OpenProtocolDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::OpenProtocol
    }

    async fn connect(&mut self) -> Result<()> {
        // Tear down any previous session cleanly before reconnecting.
        let _ = self.disconnect().await;

        let started = Instant::now();
        let mut client = OpenProtocolClient::connect(
            self.driver_cfg.target_addr.as_str(),
            self.driver_cfg.connect_options.clone(),
        )
        .await
        .map_err(|e| {
            let msg = format!("OpenProtocol connect failed: {e}");
            let mut st = self.shared.write();
            st.connected = false;
            st.last_error = Some(msg.clone());
            DriverError::ConnectionFailed {
                endpoint: self.endpoint_cfg.endpoint_url.clone(),
                reason: msg,
            }
        })?;

        let latency_ms = started.elapsed().as_millis() as u64;

        if self.driver_cfg.enable_tool_on_connect {
            if let Err(err) = client.enable_tool().await {
                warn!(
                    endpoint = %self.endpoint_cfg.endpoint_url,
                    %err,
                    "MID 0043 enable_tool_on_connect failed; continuing session"
                );
            }
        }

        let negotiated_result_rev = client
            .subscribe_tightening_results(self.driver_cfg.result_revision)
            .await
            .map_err(|e| DriverError::Protocol(format!("subscribe_tightening_results: {e}")))?;

        if self.driver_cfg.subscribe_curves {
            if let Err(err) = client
                .subscribe_trace_curves(
                    self.driver_cfg.curve_revision,
                    &self.driver_cfg.curve_types,
                )
                .await
            {
                warn!(
                    endpoint = %self.endpoint_cfg.endpoint_url,
                    %err,
                    "MID 0008 trace curve subscription rejected by controller; continuing without curves"
                );
            }
        }

        if self.driver_cfg.subscribe_alarms {
            if let Err(err) = client.subscribe_alarms(self.driver_cfg.alarm_revision).await {
                debug!(
                    endpoint = %self.endpoint_cfg.endpoint_url,
                    %err,
                    "MID 0070 alarm subscription not supported by controller; continuing"
                );
            }
        }

        if self.driver_cfg.subscribe_vin {
            if let Err(err) = client.subscribe_vin(1).await {
                debug!(
                    endpoint = %self.endpoint_cfg.endpoint_url,
                    %err,
                    "MID 0051 VIN subscription not supported by controller; continuing"
                );
            }
        }

        let info = client.controller_info().clone();
        let now_ms = Utc::now().timestamp_millis();
        {
            let mut st = self.shared.write();
            st.connected = true;
            st.latency_ms = Some(latency_ms);
            st.last_error = None;
            let status_updates = vec![
                mk_snap("Status/Connected", serde_json::json!(true), "Boolean", now_ms),
                mk_snap("Status/ControllerName", serde_json::json!(info.controller_name), "String", now_ms),
                mk_snap("Status/SupplierCode", serde_json::json!(info.supplier_code), "String", now_ms),
                mk_snap("Status/CellId", serde_json::json!(info.cell_id), "Int32", now_ms),
                mk_snap("Status/ChannelId", serde_json::json!(info.channel_id), "Int32", now_ms),
                mk_snap("Status/OpenProtocolVersion", serde_json::json!(info.open_protocol_version), "String", now_ms),
                mk_snap("Status/ControllerSoftwareVersion", serde_json::json!(info.controller_software_version), "String", now_ms),
                mk_snap("Status/ControllerSerialNumber", serde_json::json!(info.controller_serial_number), "String", now_ms),
                mk_snap("Status/NegotiatedCommRevision", serde_json::json!(info.revision), "Int32", now_ms),
                mk_snap("Status/NegotiatedResultRevision", serde_json::json!(negotiated_result_rev), "Int32", now_ms),
                mk_snap("Status/ShotCount", serde_json::json!(st.shot_count), "Int64", now_ms),
                mk_snap("Status/CurveCount", serde_json::json!(st.curve_count), "Int64", now_ms),
                mk_snap("Status/AlarmCount", serde_json::json!(st.alarm_count), "Int64", now_ms),
            ];
            st.publish(status_updates);
        }

        info!(
            device = %self.endpoint_cfg.id,
            target = %self.driver_cfg.target_addr,
            controller = %info.controller_name,
            comm_rev = info.revision,
            result_rev = negotiated_result_rev,
            latency_ms,
            "OpenProtocol driver connected"
        );

        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let shared_bg = Arc::clone(&self.shared);
        let keep_alive = self.driver_cfg.keep_alive_interval;
        let dev_id = self.endpoint_cfg.id.clone();

        let task = tokio::spawn(async move {
            run_session_actor(client, cmd_rx, cancel_rx, shared_bg, keep_alive, dev_id).await;
        });

        *self.session.write() = Some(SessionHandle {
            cmd_tx,
            cancel_tx,
            task,
        });
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        let sess = self.session.write().take();
        if let Some(s) = sess {
            let _ = s.cancel_tx.send(true);
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), s.task).await;
        }
        let now_ms = Utc::now().timestamp_millis();
        let mut st = self.shared.write();
        st.connected = false;
        st.publish(vec![mk_snap(
            "Status/Connected",
            serde_json::json!(false),
            "Boolean",
            now_ms,
        )]);
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let st = self.shared.read();
        DriverHealth {
            connected: st.connected,
            protocol: ProtocolKind::OpenProtocol,
            endpoint_url: self.endpoint_cfg.endpoint_url.clone(),
            latency_ms: st.latency_ms,
            active_subscriptions: st.subscribers.iter().filter(|s| !s.tx.is_closed()).count(),
            last_error: st.last_error.clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        match parent_node_id.map(str::trim) {
            None | Some("") | Some("i=85") | Some("Root") | Some("OpenProtocol") => {
                Ok(root_folder_nodes())
            }
            Some(folder) => {
                if FOLDERS.iter().any(|&(f, _)| f.eq_ignore_ascii_case(folder)) {
                    Ok(folder_child_nodes(folder))
                } else {
                    Ok(Vec::new())
                }
            }
        }
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        let spec = find_node_spec(node_id).ok_or_else(|| DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "unknown OpenProtocol node ID".to_string(),
        })?;
        let current_value = self.shared.read().cache.get(spec.node_id).cloned();
        Ok(NodeInspectorSnapshot {
            node_id: spec.node_id.to_string(),
            browse_name: spec.name.to_string(),
            display_name: spec.name.to_string(),
            node_class: NodeClass::Variable,
            data_type: Some(spec.data_type.to_string()),
            access_level: Some(if spec.writable {
                "ReadWrite".to_string()
            } else {
                "Read".to_string()
            }),
            type_definition: Some("OpenProtocolVariable".to_string()),
            browse_path: format!("OpenProtocol/{}", spec.node_id),
            current_value,
            attributes: vec![
                ("Folder".to_string(), spec.folder.to_string()),
                ("Description".to_string(), spec.description.to_string()),
            ],
            references: Vec::new(),
        })
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        let st = self.shared.read();
        if !st.connected {
            return Err(DriverError::NotConnected(
                self.endpoint_cfg.endpoint_url.clone(),
            ));
        }
        let now_ms = Utc::now().timestamp_millis();
        let mut out = Vec::with_capacity(node_ids.len());
        for nid in node_ids {
            let canonical = find_node_spec(nid).map(|s| s.node_id).unwrap_or(nid.as_str());
            if let Some(snap) = st.cache.get(canonical) {
                let mut cloned = snap.clone();
                cloned.node_id = nid.clone();
                out.push(cloned);
            } else if let Some(spec) = find_node_spec(nid) {
                out.push(DataValueSnapshot {
                    node_id: nid.clone(),
                    value: serde_json::Value::Null,
                    data_type: spec.data_type.to_string(),
                    quality: "UncertainInitialValue".to_string(),
                    status_code: 0x4092_0000,
                    source_timestamp_ms: now_ms,
                    server_timestamp_ms: now_ms,
                });
            } else {
                return Err(DriverError::InvalidNodeId {
                    node_id: nid.clone(),
                    reason: "unknown OpenProtocol node ID".to_string(),
                });
            }
        }
        Ok(out)
    }

    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()> {
        let spec = find_node_spec(node_id).ok_or_else(|| DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "unknown OpenProtocol node ID".to_string(),
        })?;
        if !spec.writable {
            return Err(DriverError::NotWritable(format!(
                "OpenProtocol node `{}` is read-only",
                spec.node_id
            )));
        }
        let cmd_tx = self
            .session
            .read()
            .as_ref()
            .map(|s| s.cmd_tx.clone())
            .ok_or_else(|| DriverError::NotConnected(self.endpoint_cfg.endpoint_url.clone()))?;

        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = match spec.node_id {
            "Control/SelectPset" => {
                let id = json_to_u16(&value, "Control/SelectPset")?;
                ControlCmd::SelectPset(id, reply_tx)
            }
            "Control/SelectJob" => {
                let id = json_to_u16(&value, "Control/SelectJob")?;
                ControlCmd::SelectJob(id, reply_tx)
            }
            "Control/AbortJob" => {
                if !json_to_bool(&value, "Control/AbortJob")? {
                    return Ok(());
                }
                ControlCmd::AbortJob(reply_tx)
            }
            "Control/ToolEnabled" => {
                let enabled = json_to_bool(&value, "Control/ToolEnabled")?;
                ControlCmd::SetToolEnabled(enabled, reply_tx)
            }
            "Control/SetBatchSize" => {
                let (pset, batch) = parse_batch_size_value(&value)?;
                ControlCmd::SetBatchSize(pset, batch, reply_tx)
            }
            "Control/Vin" => {
                let vin = json_to_string(&value, "Control/Vin")?;
                ControlCmd::SendVin(vin, reply_tx)
            }
            "Control/Identifier" => {
                let ident = json_to_string(&value, "Control/Identifier")?;
                ControlCmd::SendIdentifier(ident, reply_tx)
            }
            "Control/SyncTime" => {
                let ts = if value.as_bool() == Some(true) {
                    Utc::now().format("%Y-%m-%d:%H:%M:%S").to_string()
                } else {
                    json_to_string(&value, "Control/SyncTime")?
                };
                ControlCmd::SetTime(ts, reply_tx)
            }
            other => {
                return Err(DriverError::NotWritable(format!(
                    "unsupported OpenProtocol control node `{other}`"
                )));
            }
        };

        cmd_tx
            .send(cmd)
            .await
            .map_err(|_| DriverError::NotConnected(self.endpoint_cfg.endpoint_url.clone()))?;

        reply_rx
            .await
            .map_err(|_| DriverError::NotConnected(self.endpoint_cfg.endpoint_url.clone()))?
    }

    async fn subscribe(
        &self,
        node_ids: &[String],
        _publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>> {
        let mut st = self.shared.write();
        if !st.connected {
            return Err(DriverError::NotConnected(
                self.endpoint_cfg.endpoint_url.clone(),
            ));
        }

        let mut filter = HashSet::with_capacity(node_ids.len());
        let mut initial_snaps = Vec::new();
        for nid in node_ids {
            let canonical = find_node_spec(nid).map(|s| s.node_id).unwrap_or(nid.as_str());
            filter.insert(canonical.to_string());
            if let Some(snap) = st.cache.get(canonical) {
                initial_snaps.push(snap.clone());
            }
        }

        let (tx, rx) = mpsc::channel(256);
        for snap in initial_snaps {
            let _ = tx.try_send(snap);
        }
        st.subscribers.push(Subscriber { filter, tx });
        Ok(rx)
    }
}

async fn run_session_actor(
    mut client: OpenProtocolClient<TcpStream>,
    mut cmd_rx: mpsc::Receiver<ControlCmd>,
    mut cancel_rx: watch::Receiver<bool>,
    shared: Arc<RwLock<SharedState>>,
    keep_alive_interval: std::time::Duration,
    dev_id: String,
) {
    let mut keep_alive = tokio::time::interval(keep_alive_interval);
    keep_alive.tick().await;

    loop {
        tokio::select! {
            biased;
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    let _ = client.disconnect().await;
                    break;
                }
            }
            Some(cmd) = cmd_rx.recv() => {
                handle_control_cmd(&mut client, cmd, &shared).await;
            }
            _ = keep_alive.tick() => {
                let started = Instant::now();
                match client.keep_alive().await {
                    Ok(()) => {
                        shared.write().latency_ms = Some(started.elapsed().as_millis() as u64);
                    }
                    Err(err) => {
                        warn!(device = %dev_id, %err, "OpenProtocol keep-alive failed; closing session");
                        mark_disconnected(&shared, format!("keep-alive failed: {err}"));
                        break;
                    }
                }
            }
            ev_res = client.recv_event() => {
                match ev_res {
                    Ok(ev) => apply_push_event(ev, &shared),
                    Err(err) => {
                        warn!(device = %dev_id, %err, "OpenProtocol event stream ended");
                        mark_disconnected(&shared, err.to_string());
                        break;
                    }
                }
            }
        }
    }
}

async fn handle_control_cmd(
    client: &mut OpenProtocolClient<TcpStream>,
    cmd: ControlCmd,
    shared: &Arc<RwLock<SharedState>>,
) {
    let now_ms = Utc::now().timestamp_millis();
    match cmd {
        ControlCmd::SelectPset(id, reply) => {
            let res = client.select_pset(id).await.map_err(map_op_err);
            if res.is_ok() {
                shared.write().publish(vec![mk_snap(
                    "Control/SelectPset",
                    serde_json::json!(id),
                    "Int32",
                    now_ms,
                )]);
            }
            let _ = reply.send(res);
        }
        ControlCmd::SelectJob(id, reply) => {
            let rev = if id > 99 { 2 } else { 1 };
            let res = client.select_job(id, rev).await.map_err(map_op_err);
            if res.is_ok() {
                shared.write().publish(vec![mk_snap(
                    "Control/SelectJob",
                    serde_json::json!(id),
                    "Int32",
                    now_ms,
                )]);
            }
            let _ = reply.send(res);
        }
        ControlCmd::AbortJob(reply) => {
            let res = client.abort_job().await.map_err(map_op_err);
            let _ = reply.send(res);
        }
        ControlCmd::SetToolEnabled(enabled, reply) => {
            let res = if enabled {
                client.enable_tool().await.map_err(map_op_err)
            } else {
                client.disable_tool().await.map_err(map_op_err)
            };
            if res.is_ok() {
                shared.write().publish(vec![mk_snap(
                    "Control/ToolEnabled",
                    serde_json::json!(enabled),
                    "Boolean",
                    now_ms,
                )]);
            }
            let _ = reply.send(res);
        }
        ControlCmd::SetBatchSize(pset, batch, reply) => {
            let res = client.set_batch_size(pset, batch).await.map_err(map_op_err);
            if res.is_ok() {
                shared.write().publish(vec![mk_snap(
                    "Control/SetBatchSize",
                    serde_json::json!(format!("{pset}:{batch}")),
                    "String",
                    now_ms,
                )]);
            }
            let _ = reply.send(res);
        }
        ControlCmd::SendVin(vin, reply) => {
            let res = client.send_vin(&vin).await.map_err(map_op_err);
            if res.is_ok() {
                shared.write().publish(vec![mk_snap(
                    "Control/Vin",
                    serde_json::json!(vin),
                    "String",
                    now_ms,
                )]);
            }
            let _ = reply.send(res);
        }
        ControlCmd::SendIdentifier(ident, reply) => {
            let res = client.send_identifier(&ident).await.map_err(map_op_err);
            let _ = reply.send(res);
        }
        ControlCmd::SetTime(ts, reply) => {
            let res = client.set_time(&ts).await.map_err(map_op_err);
            let _ = reply.send(res);
        }
    }
}

fn apply_push_event(event: PushEvent, shared: &Arc<RwLock<SharedState>>) {
    let now_ms = Utc::now().timestamp_millis();
    let mut st = shared.write();

    match event {
        PushEvent::TighteningResult(res) => {
            st.shot_count += 1;
            let seq = st.shot_count;
            let updates = build_result_snapshots(&res, seq, now_ms);
            st.publish(updates);
        }
        PushEvent::TraceCurve(curve) => {
            st.curve_count += 1;
            let count = st.curve_count;
            let updates = build_curve_snapshots(&curve, count, now_ms);
            st.publish(updates);
        }
        PushEvent::Alarm(alarm) => {
            st.alarm_count += 1;
            let alarm_json = serde_json::to_string(&alarm).unwrap_or_default();
            let count = st.alarm_count;
            let updates = vec![
                mk_snap("Alarm/Active", serde_json::json!(true), "Boolean", now_ms),
                mk_snap("Alarm/Code", serde_json::json!(alarm.error_code), "String", now_ms),
                mk_snap("Alarm/ControllerReady", serde_json::json!(alarm.controller_ready), "Boolean", now_ms),
                mk_snap("Alarm/ToolReady", serde_json::json!(alarm.tool_ready), "Boolean", now_ms),
                mk_snap("Alarm/Timestamp", serde_json::json!(alarm.timestamp), "String", now_ms),
                mk_snap("Alarm/Text", serde_json::json!(alarm.alarm_text.unwrap_or_default()), "String", now_ms),
                mk_snap("Alarm/Json", serde_json::json!(alarm_json), "String", now_ms),
                mk_snap("Status/AlarmCount", serde_json::json!(count), "Int64", now_ms),
            ];
            st.publish(updates);
        }
        PushEvent::AlarmAcknowledged(code) => {
            let updates = vec![
                mk_snap("Alarm/Active", serde_json::json!(false), "Boolean", now_ms),
                mk_snap("Alarm/Code", serde_json::json!(code), "String", now_ms),
            ];
            st.publish(updates);
        }
        PushEvent::AlarmStatus(status) => {
            let updates = vec![
                mk_snap("Alarm/Active", serde_json::json!(status.alarm_active), "Boolean", now_ms),
                mk_snap("Alarm/Code", serde_json::json!(status.error_code), "String", now_ms),
                mk_snap("Alarm/ControllerReady", serde_json::json!(status.controller_ready), "Boolean", now_ms),
                mk_snap("Alarm/ToolReady", serde_json::json!(status.tool_ready), "Boolean", now_ms),
                mk_snap("Alarm/Timestamp", serde_json::json!(status.timestamp), "String", now_ms),
            ];
            st.publish(updates);
        }
        PushEvent::Vin(vin) => {
            st.publish(vec![mk_snap(
                "Result/Vin",
                serde_json::json!(vin),
                "String",
                now_ms,
            )]);
        }
        PushEvent::RawFrame(_) => {}
    }
}

fn build_result_snapshots(
    r: &TighteningResult,
    seq: i64,
    now_ms: i64,
) -> Vec<DataValueSnapshot> {
    let result_json = serde_json::to_string(r).unwrap_or_default();
    let status_str = if r.is_ok() { "OK" } else { "NOK" };
    // Emit payload fields BEFORE TighteningId & Sequence so downstream tag-change listeners
    // never observe torn snapshots!
    vec![
        mk_snap("Result/Torque", serde_json::json!(r.torque), "Double", now_ms),
        mk_snap("Result/TorqueMin", serde_json::json!(r.torque_min), "Double", now_ms),
        mk_snap("Result/TorqueMax", serde_json::json!(r.torque_max), "Double", now_ms),
        mk_snap("Result/TorqueTarget", serde_json::json!(r.torque_target), "Double", now_ms),
        mk_snap("Result/TorqueUnit", serde_json::json!(r.torque_unit.as_str()), "String", now_ms),
        mk_snap("Result/TorqueStatus", serde_json::json!(format!("{:?}", r.torque_status)), "String", now_ms),
        mk_snap("Result/Angle", serde_json::json!(r.angle), "Int32", now_ms),
        mk_snap("Result/AngleMin", serde_json::json!(r.angle_min), "Int32", now_ms),
        mk_snap("Result/AngleMax", serde_json::json!(r.angle_max), "Int32", now_ms),
        mk_snap("Result/AngleTarget", serde_json::json!(r.angle_target), "Int32", now_ms),
        mk_snap("Result/AngleStatus", serde_json::json!(format!("{:?}", r.angle_status)), "String", now_ms),
        mk_snap("Result/Ok", serde_json::json!(r.is_ok()), "Boolean", now_ms),
        mk_snap("Result/Status", serde_json::json!(status_str), "String", now_ms),
        mk_snap("Result/PsetId", serde_json::json!(r.pset_id), "Int32", now_ms),
        mk_snap("Result/PsetName", serde_json::json!(r.pset_name), "String", now_ms),
        mk_snap("Result/JobId", serde_json::json!(r.job_id), "Int32", now_ms),
        mk_snap("Result/BatchSize", serde_json::json!(r.batch_size), "Int32", now_ms),
        mk_snap("Result/BatchCounter", serde_json::json!(r.batch_counter), "Int32", now_ms),
        mk_snap("Result/BatchStatus", serde_json::json!(format!("{:?}", r.batch_status)), "String", now_ms),
        mk_snap("Result/Vin", serde_json::json!(r.vin), "String", now_ms),
        mk_snap("Result/ToolSerialNumber", serde_json::json!(r.tool_serial_number), "String", now_ms),
        mk_snap("Result/Timestamp", serde_json::json!(r.timestamp), "String", now_ms),
        mk_snap("Result/Json", serde_json::json!(result_json), "String", now_ms),
        mk_snap("Status/ShotCount", serde_json::json!(seq), "Int64", now_ms),
        mk_snap("Result/TighteningId", serde_json::json!(r.tightening_id), "String", now_ms),
        mk_snap("Result/Sequence", serde_json::json!(seq), "Int64", now_ms),
    ]
}

fn build_curve_snapshots(
    c: &TraceCurve,
    count: i64,
    now_ms: i64,
) -> Vec<DataValueSnapshot> {
    let curve_json = serde_json::to_string(c).unwrap_or_default();
    let type_name = match c.trace_type {
        Some(tt) => format!("{tt:?}"),
        None => format!("Type{}", c.trace_type_code),
    };
    let mut updates = vec![
        mk_snap("Curve/LastType", serde_json::json!(type_name), "String", now_ms),
        mk_snap("Curve/LastResultId", serde_json::json!(c.result_id), "String", now_ms),
        mk_snap("Curve/LastSampleCount", serde_json::json!(c.samples.len()), "Int32", now_ms),
        mk_snap("Status/CurveCount", serde_json::json!(count), "Int64", now_ms),
    ];
    match c.trace_type {
        Some(TraceType::Torque) => {
            updates.push(mk_snap("Curve/TorqueJson", serde_json::json!(curve_json.clone()), "String", now_ms));
        }
        Some(TraceType::Angle) => {
            updates.push(mk_snap("Curve/AngleJson", serde_json::json!(curve_json.clone()), "String", now_ms));
        }
        _ => {}
    }
    updates.push(mk_snap("Curve/LastJson", serde_json::json!(curve_json), "String", now_ms));
    updates
}

fn mark_disconnected(shared: &Arc<RwLock<SharedState>>, reason: String) {
    let now_ms = Utc::now().timestamp_millis();
    let mut st = shared.write();
    st.connected = false;
    st.last_error = Some(reason);
    st.publish(vec![mk_snap(
        "Status/Connected",
        serde_json::json!(false),
        "Boolean",
        now_ms,
    )]);
    // Drop active subscriber senders so SureMimi's driver supervisor detects closure and reconnects.
    st.subscribers.clear();
}

fn mk_snap(
    node_id: &str,
    value: serde_json::Value,
    data_type: &str,
    now_ms: i64,
) -> DataValueSnapshot {
    DataValueSnapshot {
        node_id: node_id.to_string(),
        value,
        data_type: data_type.to_string(),
        quality: "Good".to_string(),
        status_code: 0,
        source_timestamp_ms: now_ms,
        server_timestamp_ms: now_ms,
    }
}

fn map_op_err(err: openprotocol_rs::OpenProtocolError) -> DriverError {
    match err {
        openprotocol_rs::OpenProtocolError::Disconnected => {
            DriverError::NotConnected("OpenProtocol stream closed".to_string())
        }
        openprotocol_rs::OpenProtocolError::Timeout(d) => DriverError::Timeout {
            operation: "openprotocol_command".to_string(),
            timeout_ms: d.as_millis() as u64,
        },
        openprotocol_rs::OpenProtocolError::InvalidArgument(msg) => DriverError::InvalidConfig(msg),
        other => DriverError::Protocol(other.to_string()),
    }
}

fn json_to_u16(val: &serde_json::Value, node: &str) -> Result<u16> {
    let n = val
        .as_u64()
        .or_else(|| val.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
        .ok_or_else(|| DriverError::TypeConversion {
            node_id: node.to_string(),
            reason: format!("expected positive integer u16, got {val}"),
        })?;
    u16::try_from(n).map_err(|_| DriverError::TypeConversion {
        node_id: node.to_string(),
        reason: format!("integer {n} out of u16 range"),
    })
}

fn json_to_bool(val: &serde_json::Value, node: &str) -> Result<bool> {
    if let Some(b) = val.as_bool() {
        return Ok(b);
    }
    if let Some(n) = val.as_i64() {
        return Ok(n != 0);
    }
    if let Some(s) = val.as_str() {
        match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => return Ok(true),
            "false" | "0" | "no" | "off" => return Ok(false),
            _ => {}
        }
    }
    Err(DriverError::TypeConversion {
        node_id: node.to_string(),
        reason: format!("cannot convert {val} to Boolean"),
    })
}

fn json_to_string(val: &serde_json::Value, node: &str) -> Result<String> {
    match val {
        serde_json::Value::String(s) => Ok(s.clone()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        other => Err(DriverError::TypeConversion {
            node_id: node.to_string(),
            reason: format!("expected String value, got {other}"),
        }),
    }
}

fn parse_batch_size_value(val: &serde_json::Value) -> Result<(u16, u8)> {
    if let Some(obj) = val.as_object() {
        let pset = obj
            .get("pset")
            .or_else(|| obj.get("pset_id"))
            .and_then(|v| v.as_u64())
            .ok_or_else(|| DriverError::TypeConversion {
                node_id: "Control/SetBatchSize".to_string(),
                reason: "missing numeric `pset` field".to_string(),
            })?;
        let batch = obj
            .get("batch")
            .or_else(|| obj.get("batch_size"))
            .and_then(|v| v.as_u64())
            .ok_or_else(|| DriverError::TypeConversion {
                node_id: "Control/SetBatchSize".to_string(),
                reason: "missing numeric `batch` field".to_string(),
            })?;
        return Ok((pset as u16, batch as u8));
    }
    if let Some(s) = val.as_str() {
        let parts: Vec<&str> = s.split(':').collect();
        if parts.len() == 2 {
            let pset = parts[0].trim().parse::<u16>().map_err(|e| {
                DriverError::TypeConversion {
                    node_id: "Control/SetBatchSize".to_string(),
                    reason: format!("invalid psetId in \"psetId:batchSize\": {e}"),
                }
            })?;
            let batch = parts[1].trim().parse::<u8>().map_err(|e| {
                DriverError::TypeConversion {
                    node_id: "Control/SetBatchSize".to_string(),
                    reason: format!("invalid batchSize in \"psetId:batchSize\": {e}"),
                }
            })?;
            return Ok((pset, batch));
        }
    }
    Err(DriverError::TypeConversion {
        node_id: "Control/SetBatchSize".to_string(),
        reason: format!("invalid batch size payload (expected \"psetId:batchSize\" or {{\"pset\": 3, \"batch\": 4}}): {val}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use openprotocol_rs::{SimController, SimProfile, SimShot};
    use std::time::Duration;

    #[tokio::test]
    async fn e2e_driver_results_curves_alarms_and_control_writes() {
        let sim = SimController::start(SimProfile::AtlasPf6000)
            .await
            .expect("start PF6000 sim");

        let mut cfg = DriverEndpointConfig::new(
            "pf6000-st01",
            "PF6000-ST01",
            ProtocolKind::OpenProtocol,
            format!("openprotocol://{}", sim.addr()),
        );
        cfg.extra
            .insert("subscribe_curves".into(), serde_json::json!(true));
        cfg.extra
            .insert("subscribe_alarms".into(), serde_json::json!(true));

        let mut driver = OpenProtocolDriver::new(cfg).expect("new driver");
        driver.connect().await.expect("connect");
        assert!(driver.health().connected);

        // Browse hierarchy
        let folders = driver.browse(None).await.expect("browse root");
        assert_eq!(folders.len(), 5);
        let result_nodes = driver.browse(Some("Result")).await.expect("browse Result");
        assert!(result_nodes.iter().any(|n| n.node_id == "Result/Torque"));

        // Subscribe to key nodes
        let mut rx = driver
            .subscribe(
                &[
                    "Result/Torque".into(),
                    "Result/Angle".into(),
                    "Result/Ok".into(),
                    "Result/PsetId".into(),
                    "Result/Vin".into(),
                    "Result/Sequence".into(),
                    "Curve/TorqueJson".into(),
                    "Alarm/Code".into(),
                ],
                500,
            )
            .await
            .expect("subscribe");

        // Write Pset 3, VIN, and ensure tool enabled via IndustrialDriver::write_node
        driver
            .write_node("Control/SelectPset", serde_json::json!(3))
            .await
            .expect("select pset 3");
        driver
            .write_node("Control/Vin", serde_json::json!("WBA1234567890"))
            .await
            .expect("send vin");
        driver
            .write_node("Control/ToolEnabled", serde_json::json!(true))
            .await
            .expect("enable tool");

        // Fire tightening shot & alarm
        sim.fire_shot(SimShot::ok()).expect("fire shot");
        sim.fire_alarm("E1021", "Over temperature");

        let mut seen_torque = false;
        let mut seen_curve = false;
        let mut seen_alarm = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(seen_torque && seen_curve && seen_alarm)
            && tokio::time::Instant::now() < deadline
        {
            if let Ok(Some(snap)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            {
                match snap.node_id.as_str() {
                    "Result/Torque" => {
                        assert_eq!(snap.value.as_f64(), Some(45.0));
                        seen_torque = true;
                    }
                    "Curve/TorqueJson" => {
                        assert!(snap.value.as_str().unwrap_or("").contains("\"samples\""));
                        seen_curve = true;
                    }
                    "Alarm/Code" if snap.value.as_str() == Some("E1021") => {
                        seen_alarm = true;
                    }
                    _ => {}
                }
            }
        }
        assert!(seen_torque, "expected Result/Torque RBE event");
        assert!(seen_curve, "expected Curve/TorqueJson RBE event");
        assert!(seen_alarm, "expected Alarm/Code RBE event");

        // Verify read_nodes() returns cached values
        let reads = driver
            .read_nodes(&["Result/PsetId".into(), "Result/Vin".into(), "Status/ControllerName".into()])
            .await
            .expect("read_nodes");
        assert_eq!(reads[0].value.as_i64(), Some(3));
        assert_eq!(reads[1].value.as_str(), Some("WBA1234567890"));
        assert_eq!(reads[2].value.as_str(), Some("PF6000-SIM"));

        driver.disconnect().await.expect("disconnect");
        assert!(!driver.health().connected);
    }
}
