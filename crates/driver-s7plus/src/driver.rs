//! Async Siemens S7CommPlus driver implementing [`IndustrialDriver`].
//!
//! Architecture:
//! - Single-owner Connection Actor over `tokio::select!` sharing one TCP/TLS/V3-CSI session
//!   across `browse`, `inspect_node`, `read_nodes`, `write_node`, native hardware push
//!   subscriptions (`CreateObject(CLASS_SUBSCRIPTION = 1001)` + `opcode::NOTIFICATION = 0x33`),
//!   and sub-100ms / legacy RBE polling fallback.
//! - Zero mutex contention across network I/O and 100% cancel-safe TPKT/COTP/TLS push reception.
//! - Automatic native subscription chunking (`native_max_items_per_sub`, default 500 tags/sub),
//!   automatic cleanup via `DeleteObject` when subscribers drop, and automatic reconnect +
//!   native subscription re-registration with exponential backoff.

use crate::config::{S7PlusConfig, S7SubscriptionMode};
use crate::convert::{
    chunk_by_limit, json_to_pvalue, json_to_s7_tag_value, parse_area_node_id,
    parse_datablock_node_id, parse_s7_node_id, partition_by_scan_class, pvalue_to_json,
    s7_tag_value_to_json, soft_datatype_name, S7TargetRef,
};
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use s7commplus_rs::consts::ids;
use s7commplus_rs::{
    subscription_route_mode, CatalogChild, CommResources, DataBlockInfo, ItemAddress,
    NotificationPdu, PObject, S7CommPlusClient, S7Error, SubscriptionHandle, SubscriptionOptions,
    SymbolCatalog, SymbolicTag, PROCESS_AREAS,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_core_types::Quality;
use suremimi_driver_sdk::{
    quality_to_opcua_status_code, AddressNode, DataValueSnapshot, DriverEndpointConfig,
    DriverError, DriverHealth, IndustrialDriver, NodeClass, NodeInspectorSnapshot, NodeReference,
    ProtocolKind, Result,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// Siemens S7CommPlus (`S7-1200` / `S7-1500` / `S7-PLCSIM`) southbound driver.
pub struct S7PlusDriver {
    config: DriverEndpointConfig,
    validated: S7PlusConfig,
    resources: Arc<RwLock<CommResources>>,
    datablocks: Arc<RwLock<Vec<DataBlockInfo>>>,
    symbol_catalog: Arc<RwLock<Option<SymbolCatalog>>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    native_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    actor_tx: Arc<parking_lot::Mutex<Option<mpsc::Sender<ActorCmd>>>>,
    actor_handle: Arc<parking_lot::Mutex<Option<JoinHandle<()>>>>,
    sub_handles: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
}

impl Drop for S7PlusDriver {
    fn drop(&mut self) {
        {
            let mut handles = self.sub_handles.lock();
            for h in handles.drain(..) {
                h.abort();
            }
        }
        self.actor_tx.lock().take();
        if let Some(h) = self.actor_handle.lock().take() {
            h.abort();
        }
    }
}

struct ResolvedSubItem {
    node_id: String,
    address: ItemAddress,
    symbolic: Option<SymbolicTag>,
}

struct NativeBucketSpec {
    bucket_name: String,
    node_ids: Vec<String>,
    interval_ms: u64,
    force_native: bool,
    tx: mpsc::Sender<DataValueSnapshot>,
}

struct ActiveNativeSub {
    handle: SubscriptionHandle,
    bucket_name: String,
    force_native: bool,
    requested_interval_ms: u64,
    items: Vec<ResolvedSubItem>,
    tx: mpsc::Sender<DataValueSnapshot>,
    next_credit_limit: i16,
}

enum ActorCmd {
    ExploreDatablocks {
        reply: oneshot::Sender<Result<Vec<DataBlockInfo>>>,
    },
    ExploreRid {
        rid: u32,
        attrs: Vec<u32>,
        reply: oneshot::Sender<Result<Vec<PObject>>>,
    },
    EnsureCatalog {
        reply: oneshot::Sender<Result<SymbolCatalog>>,
    },
    ReadNodes {
        node_ids: Vec<String>,
        reply: oneshot::Sender<Result<Vec<DataValueSnapshot>>>,
    },
    WriteNode {
        node_id: String,
        value: serde_json::Value,
        reply: oneshot::Sender<Result<()>>,
    },
    CreateNativeBucket {
        spec: NativeBucketSpec,
        reply: oneshot::Sender<Result<usize>>,
    },
    Disconnect {
        reply: oneshot::Sender<Result<()>>,
    },
}

struct ActorShared {
    endpoint_url: String,
    validated: S7PlusConfig,
    resources: Arc<RwLock<CommResources>>,
    datablocks: Arc<RwLock<Vec<DataBlockInfo>>>,
    symbol_catalog: Arc<RwLock<Option<SymbolCatalog>>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    native_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
}

impl S7PlusDriver {
    /// Validate configuration and create a disconnected [`S7PlusDriver`].
    pub fn new(config: DriverEndpointConfig) -> Result<Self> {
        let validated = S7PlusConfig::from_endpoint_config(&config)?;
        Ok(Self {
            config,
            validated,
            resources: Arc::new(RwLock::new(CommResources {
                tags_per_read_max: 20,
                tags_per_write_max: 20,
                ..Default::default()
            })),
            datablocks: Arc::new(RwLock::new(Vec::new())),
            symbol_catalog: Arc::new(RwLock::new(None)),
            connected: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            native_subscriptions: Arc::new(AtomicUsize::new(0)),
            last_latency_ms: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
            actor_tx: Arc::new(parking_lot::Mutex::new(None)),
            actor_handle: Arc::new(parking_lot::Mutex::new(None)),
            sub_handles: Arc::new(parking_lot::Mutex::new(Vec::new())),
        })
    }

    pub fn s7_config(&self) -> &S7PlusConfig {
        &self.validated
    }

    pub fn comm_resources(&self) -> CommResources {
        self.resources.read().clone()
    }

    pub fn cached_datablocks(&self) -> Vec<DataBlockInfo> {
        self.datablocks.read().clone()
    }

    pub fn cached_symbol_catalog(&self) -> Option<SymbolCatalog> {
        self.symbol_catalog.read().clone()
    }

    /// Number of active native S7CommPlus hardware push subscriptions (`CLASS_SUBSCRIPTION`).
    pub fn active_native_subscriptions(&self) -> usize {
        self.native_subscriptions.load(Ordering::Acquire)
    }

    fn record_error(&self, msg: &str) {
        *self.last_error.write() = Some(msg.to_string());
    }

    fn record_latency(&self, started: Instant) {
        self.last_latency_ms
            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    fn ensure_connected(&self) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(DriverError::NotConnected(self.config.endpoint_url.clone()));
        }
        Ok(())
    }

    fn current_actor_tx(&self) -> Result<mpsc::Sender<ActorCmd>> {
        self.actor_tx
            .lock()
            .clone()
            .ok_or_else(|| DriverError::NotConnected(self.config.endpoint_url.clone()))
    }

    async fn call_actor<T>(&self, make_cmd: impl FnOnce(oneshot::Sender<Result<T>>) -> ActorCmd) -> Result<T> {
        let tx = self.current_actor_tx()?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(make_cmd(reply_tx))
            .await
            .map_err(|_| DriverError::NotConnected(self.config.endpoint_url.clone()))?;
        reply_rx
            .await
            .map_err(|_| DriverError::NotConnected(self.config.endpoint_url.clone()))?
    }

    async fn ensure_symbol_catalog(&self) -> Result<SymbolCatalog> {
        if let Some(existing) = self.symbol_catalog.read().clone() {
            return Ok(existing);
        }
        self.call_actor(|reply| ActorCmd::EnsureCatalog { reply })
            .await
    }
}

fn is_transport_error(err: &S7Error) -> bool {
    matches!(
        err,
        S7Error::Io(_)
            | S7Error::Timeout(_)
            | S7Error::Cotp(_)
            | S7Error::Tls(_)
            | S7Error::UnexpectedEof(_)
            | S7Error::FatalSystemEvent(_)
            | S7Error::Integrity(_)
    )
}

fn resolve_bucket_mode(
    bucket_mode: Option<&str>,
    driver_mode: S7SubscriptionMode,
) -> S7SubscriptionMode {
    match bucket_mode.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("poll" | "poll_rbe" | "polling") => S7SubscriptionMode::Poll,
        Some("native" | "push" | "hardware" | "subscription") => S7SubscriptionMode::Native,
        Some("auto") | Some("") | None => driver_mode,
        _ => driver_mode,
    }
}

async fn ensure_catalog_on_client(
    client: &mut S7CommPlusClient,
    shared: &ActorShared,
) -> std::result::Result<SymbolCatalog, S7Error> {
    if let Some(existing) = shared.symbol_catalog.read().clone() {
        return Ok(existing);
    }
    let catalog = client.browse_symbols().await?;
    *shared.symbol_catalog.write() = Some(catalog.clone());
    Ok(catalog)
}

async fn resolve_items_on_client(
    client: &mut S7CommPlusClient,
    shared: &ActorShared,
    node_ids: &[String],
) -> Result<(Vec<ResolvedSubItem>, bool /*transport_broken*/)> {
    let mut parsed = Vec::with_capacity(node_ids.len());
    let mut needs_catalog = false;
    for nid in node_ids {
        let p = parse_s7_node_id(nid)?;
        if matches!(p.target, S7TargetRef::Symbolic(_)) {
            needs_catalog = true;
        }
        parsed.push(p);
    }

    let catalog_opt = if needs_catalog {
        match ensure_catalog_on_client(client, shared).await {
            Ok(c) => Some(c),
            Err(e) => {
                let broken = is_transport_error(&e);
                return Err(DriverError::Protocol(format!(
                    "S7CommPlus browse_symbols failed: {e}{}",
                    if broken { " [transport]" } else { "" }
                )));
            }
        }
    } else {
        None
    };

    let mut items = Vec::with_capacity(node_ids.len());
    for (nid, p) in node_ids.iter().zip(parsed.iter()) {
        match &p.target {
            S7TargetRef::Direct(addr) => {
                items.push(ResolvedSubItem {
                    node_id: nid.clone(),
                    address: addr.clone(),
                    symbolic: None,
                });
            }
            S7TargetRef::Symbolic(path) => {
                let tag = catalog_opt
                    .as_ref()
                    .and_then(|c| c.resolve(path))
                    .ok_or_else(|| DriverError::InvalidNodeId {
                        node_id: nid.clone(),
                        reason: format!("symbolic tag `{path}` not found in PLC catalog"),
                    })?
                    .clone();
                items.push(ResolvedSubItem {
                    node_id: nid.clone(),
                    address: tag.address(),
                    symbolic: Some(tag),
                });
            }
        }
    }
    Ok((items, false))
}

async fn read_nodes_on_client(
    client: &mut S7CommPlusClient,
    shared: &ActorShared,
    node_ids: &[String],
) -> (Result<Vec<DataValueSnapshot>>, bool /*transport_broken*/) {
    if node_ids.is_empty() {
        return (Ok(Vec::new()), false);
    }

    let items = match resolve_items_on_client(client, shared, node_ids).await {
        Ok((items, _)) => items,
        Err(e) => {
            let broken = e.to_string().contains("[transport]");
            return (Err(e), broken);
        }
    };

    let addrs: Vec<ItemAddress> = items.iter().map(|i| i.address.clone()).collect();
    let max_per_read = shared.resources.read().tags_per_read_max.max(1);
    let mut all_vals = Vec::with_capacity(addrs.len());
    let mut all_errs = Vec::with_capacity(addrs.len());

    for chunk in chunk_by_limit(&addrs, max_per_read) {
        match client.read_multi(chunk).await {
            Ok((vals, errs)) => {
                all_vals.extend(vals);
                all_errs.extend(errs);
            }
            Err(e) => {
                let broken = is_transport_error(&e);
                return (
                    Err(DriverError::Protocol(format!(
                        "S7CommPlus read_multi failed: {e}"
                    ))),
                    broken,
                );
            }
        }
    }

    let now_ms = Utc::now().timestamp_millis();
    let mut snapshots = Vec::with_capacity(items.len());
    for (idx, item) in items.iter().enumerate() {
        let err_code = all_errs.get(idx).copied().unwrap_or(u64::MAX);
        let pval_opt = all_vals.get(idx).and_then(|v| v.as_ref());

        if err_code == 0 {
            if let Some(pval) = pval_opt {
                let (json_val, data_type) = if let Some(tag) = &item.symbolic {
                    let typed = tag.decode_pvalue(pval);
                    s7_tag_value_to_json(&typed, tag.softdatatype)
                } else {
                    let (j, ty) = pvalue_to_json(pval);
                    (j, ty.to_string())
                };
                let q = Quality::GOOD;
                snapshots.push(DataValueSnapshot {
                    node_id: item.node_id.clone(),
                    value: json_val,
                    data_type,
                    quality: q.to_string(),
                    status_code: quality_to_opcua_status_code(q),
                    source_timestamp_ms: now_ms,
                    server_timestamp_ms: now_ms,
                });
                continue;
            }
        }

        let q = Quality::BAD;
        snapshots.push(DataValueSnapshot {
            node_id: item.node_id.clone(),
            value: serde_json::Value::Null,
            data_type: "Null".to_string(),
            quality: format!("{q}(0x{err_code:X})"),
            status_code: quality_to_opcua_status_code(q),
            source_timestamp_ms: now_ms,
            server_timestamp_ms: now_ms,
        });
    }

    (Ok(snapshots), false)
}

async fn create_native_bucket_on_client(
    client: &mut S7CommPlusClient,
    shared: &ActorShared,
    spec: NativeBucketSpec,
    native_subs: &mut HashMap<u32, ActiveNativeSub>,
) -> (Result<usize>, bool /*transport_broken*/) {
    if client.resources().subscriptions_max == 0 {
        return (
            Err(DriverError::Subscription(
                "PLC reports subscriptions_max == 0".to_string(),
            )),
            false,
        );
    }

    let items = match resolve_items_on_client(client, shared, &spec.node_ids).await {
        Ok((items, _)) => items,
        Err(e) => {
            let broken = e.to_string().contains("[transport]");
            return (Err(e), broken);
        }
    };

    let max_per_sub = shared.validated.native_max_items_per_sub.max(1);
    let mut created_ids: Vec<u32> = Vec::new();
    let mut created_subs: Vec<ActiveNativeSub> = Vec::new();
    let mut remaining = items;
    let mut chunk_idx = 0usize;

    while !remaining.is_empty() {
        let split_at = remaining.len().min(max_per_sub);
        let tail = remaining.split_off(split_at);
        let chunk_items = remaining;
        remaining = tail;

        let addrs: Vec<ItemAddress> = chunk_items.iter().map(|i| i.address.clone()).collect();
        let requested_cycle = (spec.interval_ms.min(u64::from(u32::MAX)) as u32).max(1);
        let opts = SubscriptionOptions {
            cycle_time_ms: requested_cycle,
            route_mode: subscription_route_mode::ON_CHANGE_ONLY,
            credit_limit: -1,
            delay_time_ms: None,
            name: Some(format!("SureMimi_{}_{}", spec.bucket_name, chunk_idx)),
        };

        let attempt = client.create_subscription(&addrs, opts.clone()).await;
        let handle_res = match attempt {
            Ok(h) => Ok(h),
            Err(S7Error::PlcStatus { .. }) if spec.force_native && requested_cycle < 100 => {
                warn!(
                    bucket = %spec.bucket_name,
                    requested_ms = requested_cycle,
                    "PLC rejected sub-100ms native subscription; clamping to 100ms hardware floor for explicit native mode"
                );
                let mut clamped = opts;
                clamped.cycle_time_ms = 100;
                client.create_subscription(&addrs, clamped).await
            }
            Err(e) => Err(e),
        };

        match handle_res {
            Ok(handle) => {
                created_ids.push(handle.object_id);
                created_subs.push(ActiveNativeSub {
                    next_credit_limit: handle.credit_limit,
                    handle,
                    bucket_name: spec.bucket_name.clone(),
                    force_native: spec.force_native,
                    requested_interval_ms: spec.interval_ms,
                    items: chunk_items,
                    tx: spec.tx.clone(),
                });
                chunk_idx += 1;
            }
            Err(e) => {
                let broken = is_transport_error(&e);
                if !broken {
                    for id in created_ids {
                        let _ = client.delete_subscription(id).await;
                    }
                }
                return (
                    Err(DriverError::Subscription(format!(
                        "S7CommPlus native CreateObject(Subscription) failed: {e}"
                    ))),
                    broken,
                );
            }
        }
    }

    let count = created_subs.len();
    for sub in created_subs {
        info!(
            endpoint = %shared.endpoint_url,
            bucket = %sub.bucket_name,
            sub_object_id = format_args!("0x{:08X}", sub.handle.object_id),
            item_count = sub.items.len(),
            cycle_ms = sub.handle.cycle_time_ms,
            "S7CommPlus native hardware push subscription created"
        );
        native_subs.insert(sub.handle.object_id, sub);
    }
    shared.active_subscriptions.fetch_add(count, Ordering::AcqRel);
    shared.native_subscriptions.fetch_add(count, Ordering::AcqRel);

    (Ok(count), false)
}

async fn dispatch_notification(
    noti: NotificationPdu,
    native_subs: &mut HashMap<u32, ActiveNativeSub>,
    client: &mut S7CommPlusClient,
    shared: &ActorShared,
) {
    let sub_id = noti.subscription_object_id;
    let Some(sub) = native_subs.get_mut(&sub_id) else {
        debug!(
            sub_object_id = format_args!("0x{sub_id:08X}"),
            "ignoring notification for unknown/deleted subscription"
        );
        return;
    };

    let server_ts_ms = Utc::now().timestamp_millis();
    // Use PLC UTC timestamp when the controller RTC is reasonably synchronized (within 24h);
    // otherwise fall back to edge reception time so unsynced bench PLC clocks (e.g. 2012-01-01)
    // do not skew time-series storage or latency calculations.
    let source_ts_ms = noti
        .timestamp_ms()
        .filter(|&plc_ms| (plc_ms - server_ts_ms).abs() < 86_400_000)
        .unwrap_or(server_ts_ms);

    let mut closed = false;

    for (item_ref_id, pval) in &noti.values {
        let Some(idx) = (*item_ref_id as usize).checked_sub(1) else {
            continue;
        };
        let Some(item) = sub.items.get(idx) else {
            continue;
        };

        let (json_val, data_type) = if let Some(tag) = &item.symbolic {
            let typed = tag.decode_pvalue(pval);
            s7_tag_value_to_json(&typed, tag.softdatatype)
        } else {
            let (j, ty) = pvalue_to_json(pval);
            (j, ty.to_string())
        };

        let q = Quality::GOOD;
        let snap = DataValueSnapshot {
            node_id: item.node_id.clone(),
            value: json_val,
            data_type,
            quality: q.to_string(),
            status_code: quality_to_opcua_status_code(q),
            source_timestamp_ms: source_ts_ms,
            server_timestamp_ms: server_ts_ms,
        };

        match sub.tx.try_send(snap) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(snap)) => {
                match tokio::time::timeout(Duration::from_millis(50), sub.tx.send(snap)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        closed = true;
                        break;
                    }
                    Err(_) => {
                        warn!(
                            bucket = %sub.bucket_name,
                            "dropping S7CommPlus push snapshot because subscriber channel is full"
                        );
                    }
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                closed = true;
                break;
            }
        }
    }

    if !closed {
        for &(item_ref_id, err_byte) in &noti.item_errors {
            let Some(idx) = (item_ref_id as usize).checked_sub(1) else {
                continue;
            };
            let Some(item) = sub.items.get(idx) else {
                continue;
            };
            let q = Quality::BAD;
            let snap = DataValueSnapshot {
                node_id: item.node_id.clone(),
                value: serde_json::Value::Null,
                data_type: "Null".to_string(),
                quality: format!("{q}(0x{err_byte:02X})"),
                status_code: quality_to_opcua_status_code(q),
                source_timestamp_ms: source_ts_ms,
                server_timestamp_ms: server_ts_ms,
            };
            if sub.tx.try_send(snap).is_err() && sub.tx.is_closed() {
                closed = true;
                break;
            }
        }
    }

    if !closed && sub.handle.credit_limit > 0 && i16::from(noti.credit_tick) >= sub.next_credit_limit - 1
    {
        let mut next = (sub.next_credit_limit + 50) % 255;
        if next == 0 {
            next = 50;
        }
        sub.next_credit_limit = next;
        if let Err(e) = client
            .set_subscription_credit_limit(sub_id, next, false)
            .await
        {
            warn!(
                sub_object_id = format_args!("0x{sub_id:08X}"),
                error = %e,
                "failed to refresh S7CommPlus subscription credit limit"
            );
        }
    }

    if closed {
        native_subs.remove(&sub_id);
        shared.active_subscriptions.fetch_sub(1, Ordering::AcqRel);
        shared.native_subscriptions.fetch_sub(1, Ordering::AcqRel);
        if let Err(e) = client.delete_subscription(sub_id).await {
            debug!(
                sub_object_id = format_args!("0x{sub_id:08X}"),
                error = %e,
                "best-effort delete_subscription for dropped receiver failed"
            );
        }
    }
}

async fn drain_buffered_notifications(
    client: &mut S7CommPlusClient,
    native_subs: &mut HashMap<u32, ActiveNativeSub>,
    shared: &ActorShared,
) {
    while let Ok(Some(noti)) = client.try_recv_notification() {
        dispatch_notification(noti, native_subs, client, shared).await;
    }
}

fn mark_transport_disconnected(
    client_opt: &mut Option<S7CommPlusClient>,
    native_subs: &mut HashMap<u32, ActiveNativeSub>,
    pending_resubscribe: &mut Vec<NativeBucketSpec>,
    shared: &ActorShared,
    reason: &str,
) {
    *shared.last_error.write() = Some(reason.to_string());
    shared.connected.store(false, Ordering::Release);
    *client_opt = None;

    let drained = native_subs.len();
    for (_, sub) in native_subs.drain() {
        if !sub.tx.is_closed() {
            pending_resubscribe.push(NativeBucketSpec {
                bucket_name: sub.bucket_name,
                node_ids: sub.items.into_iter().map(|i| i.node_id).collect(),
                interval_ms: sub.requested_interval_ms,
                force_native: sub.force_native,
                tx: sub.tx,
            });
        }
    }
    if drained > 0 {
        shared
            .active_subscriptions
            .fetch_sub(drained, Ordering::AcqRel);
        shared
            .native_subscriptions
            .fetch_sub(drained, Ordering::AcqRel);
    }
}

async fn run_connection_actor(
    initial_client: S7CommPlusClient,
    mut cmd_rx: mpsc::Receiver<ActorCmd>,
    shared: ActorShared,
) {
    let mut client_opt: Option<S7CommPlusClient> = Some(initial_client);
    let mut native_subs: HashMap<u32, ActiveNativeSub> = HashMap::new();
    let mut pending_resubscribe: Vec<NativeBucketSpec> = Vec::new();
    let mut backoff_ms: u64 = 500;
    let mut prune_ticker = tokio::time::interval(Duration::from_secs(2));
    prune_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        // Prune dropped native subscribers cleanly so PLC subscription slots never leak.
        let closed_ids: Vec<u32> = native_subs
            .iter()
            .filter(|(_, sub)| sub.tx.is_closed())
            .map(|(&id, _)| id)
            .collect();
        for sub_id in closed_ids {
            native_subs.remove(&sub_id);
            shared.active_subscriptions.fetch_sub(1, Ordering::AcqRel);
            shared.native_subscriptions.fetch_sub(1, Ordering::AcqRel);
            if let Some(client) = client_opt.as_mut() {
                let _ = client.delete_subscription(sub_id).await;
            }
        }
        pending_resubscribe.retain(|spec| !spec.tx.is_closed());

        let need_reconnect = client_opt.is_none()
            && (!pending_resubscribe.is_empty()
                || shared.active_subscriptions.load(Ordering::Acquire) > 0);
        let listen_push = client_opt.is_some() && !native_subs.is_empty();

        tokio::select! {
            biased;

            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                match cmd {
                    ActorCmd::Disconnect { reply } => {
                        if let Some(mut client) = client_opt.take() {
                            let ids: Vec<u32> = native_subs.keys().copied().collect();
                            native_subs.clear();
                            for id in ids {
                                let _ = client.delete_subscription(id).await;
                            }
                            let _ = client.disconnect().await;
                        }
                        native_subs.clear();
                        pending_resubscribe.clear();
                        shared.active_subscriptions.store(0, Ordering::Release);
                        shared.native_subscriptions.store(0, Ordering::Release);
                        shared.connected.store(false, Ordering::Release);
                        let _ = reply.send(Ok(()));
                        break;
                    }
                    ActorCmd::ExploreDatablocks { reply } => {
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        match client.explore_datablocks().await {
                            Ok(dbs) => {
                                *shared.datablocks.write() = dbs.clone();
                                drain_buffered_notifications(client, &mut native_subs, &shared).await;
                                let _ = reply.send(Ok(dbs));
                            }
                            Err(e) => {
                                let msg = format!("S7CommPlus explore_datablocks failed: {e}");
                                if is_transport_error(&e) {
                                    mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                                }
                                let _ = reply.send(Err(DriverError::Protocol(msg)));
                            }
                        }
                    }
                    ActorCmd::ExploreRid { rid, attrs, reply } => {
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        match client.explore(rid, attrs).await {
                            Ok(resp) => {
                                drain_buffered_notifications(client, &mut native_subs, &shared).await;
                                let _ = reply.send(Ok(resp.objects));
                            }
                            Err(e) => {
                                let msg = format!("S7CommPlus explore({rid}) failed: {e}");
                                if is_transport_error(&e) {
                                    mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                                }
                                let _ = reply.send(Err(DriverError::Protocol(msg)));
                            }
                        }
                    }
                    ActorCmd::EnsureCatalog { reply } => {
                        if let Some(existing) = shared.symbol_catalog.read().clone() {
                            let _ = reply.send(Ok(existing));
                            continue;
                        }
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        match ensure_catalog_on_client(client, &shared).await {
                            Ok(cat) => {
                                drain_buffered_notifications(client, &mut native_subs, &shared).await;
                                let _ = reply.send(Ok(cat));
                            }
                            Err(e) => {
                                let msg = format!("S7CommPlus browse_symbols failed: {e}");
                                if is_transport_error(&e) {
                                    mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                                }
                                let _ = reply.send(Err(DriverError::Protocol(msg)));
                            }
                        }
                    }
                    ActorCmd::ReadNodes { node_ids, reply } => {
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        let started = Instant::now();
                        let (res, broken) = read_nodes_on_client(client, &shared, &node_ids).await;
                        if broken {
                            let msg = res.as_ref().err().map(|e| e.to_string()).unwrap_or_default();
                            mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                        } else if res.is_ok() {
                            shared.last_latency_ms.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                            drain_buffered_notifications(client, &mut native_subs, &shared).await;
                        }
                        let _ = reply.send(res);
                    }
                    ActorCmd::WriteNode { node_id, value, reply } => {
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        let started = Instant::now();
                        let parsed = match parse_s7_node_id(&node_id) {
                            Ok(p) => p,
                            Err(e) => {
                                let _ = reply.send(Err(e));
                                continue;
                            }
                        };
                        let encoded = match parsed.target {
                            S7TargetRef::Direct(item) => {
                                json_to_pvalue(&node_id, &value, parsed.type_hint.as_deref())
                                    .map(|pv| (item, pv))
                            }
                            S7TargetRef::Symbolic(sym_path) => {
                                match ensure_catalog_on_client(client, &shared).await {
                                    Ok(catalog) => {
                                        if let Some(tag) = catalog.resolve(&sym_path) {
                                            json_to_s7_tag_value(&node_id, tag.softdatatype, &value)
                                                .and_then(|typed| {
                                                    tag.encode_write_pvalue(&typed).map_err(|e| {
                                                        DriverError::TypeConversion {
                                                            node_id: node_id.clone(),
                                                            reason: e.to_string(),
                                                        }
                                                    })
                                                })
                                                .map(|pv| (tag.address(), pv))
                                        } else {
                                            Err(DriverError::InvalidNodeId {
                                                node_id: node_id.clone(),
                                                reason: format!("symbolic tag `{sym_path}` not found in PLC catalog"),
                                            })
                                        }
                                    }
                                    Err(e) => {
                                        let msg = format!("S7CommPlus browse_symbols failed: {e}");
                                        if is_transport_error(&e) {
                                            mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                                        }
                                        let _ = reply.send(Err(DriverError::Protocol(msg)));
                                        continue;
                                    }
                                }
                            }
                        };

                        let (item, pval) = match encoded {
                            Ok(pair) => pair,
                            Err(e) => {
                                let _ = reply.send(Err(e));
                                continue;
                            }
                        };

                        match client.write_multi(&[(item, pval)]).await {
                            Ok(errs) => {
                                drain_buffered_notifications(client, &mut native_subs, &shared).await;
                                if let Some(&code) = errs.first().filter(|&&c| c != 0) {
                                    let msg = format!("S7CommPlus PLC rejected write to `{node_id}` with status 0x{code:X}");
                                    *shared.last_error.write() = Some(msg.clone());
                                    let _ = reply.send(Err(DriverError::Protocol(msg)));
                                } else {
                                    shared.last_latency_ms.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                                    let _ = reply.send(Ok(()));
                                }
                            }
                            Err(e) => {
                                let msg = format!("S7CommPlus write_multi failed: {e}");
                                if is_transport_error(&e) {
                                    mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                                } else {
                                    *shared.last_error.write() = Some(msg.clone());
                                }
                                let _ = reply.send(Err(DriverError::Protocol(msg)));
                            }
                        }
                    }
                    ActorCmd::CreateNativeBucket { spec, reply } => {
                        let Some(client) = client_opt.as_mut() else {
                            let _ = reply.send(Err(DriverError::NotConnected(shared.endpoint_url.clone())));
                            continue;
                        };
                        let (res, broken) = create_native_bucket_on_client(client, &shared, spec, &mut native_subs).await;
                        if broken {
                            let msg = res.as_ref().err().map(|e| e.to_string()).unwrap_or_default();
                            mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                        } else if res.is_ok() {
                            drain_buffered_notifications(client, &mut native_subs, &shared).await;
                        }
                        let _ = reply.send(res);
                    }
                }
            }

            noti_res = async {
                client_opt.as_mut().unwrap().recv_notification().await
            }, if listen_push => {
                match noti_res {
                    Ok(noti) => {
                        if let Some(client) = client_opt.as_mut() {
                            dispatch_notification(noti, &mut native_subs, client, &shared).await;
                        }
                    }
                    Err(e) => {
                        let msg = format!("S7CommPlus native push stream disconnected: {e}");
                        warn!(endpoint = %shared.endpoint_url, error = %e, "S7CommPlus native push error; scheduling reconnect");
                        mark_transport_disconnected(&mut client_opt, &mut native_subs, &mut pending_resubscribe, &shared, &msg);
                    }
                }
            }

            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)), if need_reconnect => {
                debug!(endpoint = %shared.endpoint_url, backoff_ms, "S7CommPlus actor attempting auto-reconnect");
                let addr = shared.validated.socket_addr();
                let opts = shared.validated.to_connect_options();
                match S7CommPlusClient::connect(&addr, opts).await {
                    Ok(mut new_client) => {
                        *shared.resources.write() = new_client.resources().clone();
                        *shared.symbol_catalog.write() = None;
                        if let Ok(dbs) = new_client.explore_datablocks().await {
                            *shared.datablocks.write() = dbs;
                        }
                        let specs = std::mem::take(&mut pending_resubscribe);
                        let mut broken_during_restore = false;
                        for spec in specs {
                            if spec.tx.is_closed() {
                                continue;
                            }
                            let (res, broken) = create_native_bucket_on_client(
                                &mut new_client,
                                &shared,
                                spec,
                                &mut native_subs,
                            ).await;
                            if let Err(e) = res {
                                warn!(endpoint = %shared.endpoint_url, error = %e, "failed to restore native subscription after reconnect");
                                if broken {
                                    broken_during_restore = true;
                                    break;
                                }
                            }
                        }
                        if broken_during_restore {
                            backoff_ms = (backoff_ms * 2).min(shared.validated.max_reconnect_backoff_ms);
                        } else {
                            drain_buffered_notifications(&mut new_client, &mut native_subs, &shared).await;
                            client_opt = Some(new_client);
                            shared.connected.store(true, Ordering::Release);
                            *shared.last_error.write() = None;
                            backoff_ms = 500;
                            info!(
                                endpoint = %shared.endpoint_url,
                                restored_native_subs = native_subs.len(),
                                "S7CommPlus actor auto-reconnected"
                            );
                        }
                    }
                    Err(e) => {
                        *shared.last_error.write() = Some(format!("S7CommPlus reconnect failed: {e}"));
                        backoff_ms = (backoff_ms * 2).min(shared.validated.max_reconnect_backoff_ms);
                    }
                }
            }

            _ = prune_ticker.tick(), if !native_subs.is_empty() => {
                // Handled at top of loop.
            }
        }
    }

    // Best-effort cleanup if actor exits via channel drop
    if let Some(mut client) = client_opt.take() {
        for id in native_subs.keys().copied() {
            let _ = client.delete_subscription(id).await;
        }
        let _ = client.disconnect().await;
    }
}

#[async_trait]
impl IndustrialDriver for S7PlusDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::S7CommPlus
    }

    async fn connect(&mut self) -> Result<()> {
        // Tear down any prior actor cleanly before reconnecting
        if self.actor_tx.lock().is_some() {
            let _ = self.disconnect().await;
        }

        let started = Instant::now();
        let addr = self.validated.socket_addr();
        let opts = self.validated.to_connect_options();

        let mut client = S7CommPlusClient::connect(&addr, opts).await.map_err(|e| {
            let msg = format!("S7CommPlus connect failed: {e}");
            self.record_error(&msg);
            DriverError::ConnectionFailed {
                endpoint: self.config.endpoint_url.clone(),
                reason: e.to_string(),
            }
        })?;

        let resources = client.resources().clone();
        let security_mode = client.active_security_mode();
        *self.resources.write() = resources.clone();
        *self.symbol_catalog.write() = None;

        match client.explore_datablocks().await {
            Ok(dbs) => {
                info!(
                    endpoint = %self.config.endpoint_url,
                    ?security_mode,
                    db_count = dbs.len(),
                    tags_per_read_max = resources.tags_per_read_max,
                    subscriptions_max = resources.subscriptions_max,
                    "S7CommPlus connected and discovered DataBlocks"
                );
                *self.datablocks.write() = dbs;
            }
            Err(e) => {
                warn!(
                    endpoint = %self.config.endpoint_url,
                    ?security_mode,
                    error = %e,
                    "S7CommPlus connected but initial explore_datablocks failed"
                );
            }
        }

        let (cmd_tx, cmd_rx) = mpsc::channel::<ActorCmd>(256);
        let shared = ActorShared {
            endpoint_url: self.config.endpoint_url.clone(),
            validated: self.validated.clone(),
            resources: Arc::clone(&self.resources),
            datablocks: Arc::clone(&self.datablocks),
            symbol_catalog: Arc::clone(&self.symbol_catalog),
            connected: Arc::clone(&self.connected),
            active_subscriptions: Arc::clone(&self.active_subscriptions),
            native_subscriptions: Arc::clone(&self.native_subscriptions),
            last_latency_ms: Arc::clone(&self.last_latency_ms),
            last_error: Arc::clone(&self.last_error),
        };
        let handle = tokio::spawn(run_connection_actor(client, cmd_rx, shared));
        *self.actor_tx.lock() = Some(cmd_tx);
        *self.actor_handle.lock() = Some(handle);

        self.connected.store(true, Ordering::Release);
        *self.last_error.write() = None;
        self.record_latency(started);
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        {
            let mut handles = self.sub_handles.lock();
            for h in handles.drain(..) {
                h.abort();
            }
        }

        let maybe_tx = self.actor_tx.lock().take();
        if let Some(tx) = maybe_tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            if tx.send(ActorCmd::Disconnect { reply: reply_tx }).await.is_ok() {
                let _ = tokio::time::timeout(Duration::from_secs(3), reply_rx).await;
            }
        }
        if let Some(h) = self.actor_handle.lock().take() {
            h.abort();
        }

        self.active_subscriptions.store(0, Ordering::Release);
        self.native_subscriptions.store(0, Ordering::Release);
        self.connected.store(false, Ordering::Release);
        *self.symbol_catalog.write() = None;
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let latency = self.last_latency_ms.load(Ordering::Relaxed);
        DriverHealth {
            connected: self.connected.load(Ordering::Acquire),
            protocol: ProtocolKind::S7CommPlus,
            endpoint_url: self.config.endpoint_url.clone(),
            latency_ms: if self.connected.load(Ordering::Acquire) {
                Some(latency)
            } else {
                None
            },
            active_subscriptions: self.active_subscriptions.load(Ordering::Acquire),
            last_error: self.last_error.read().clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        self.ensure_connected()?;
        let started = Instant::now();

        let parent = parent_node_id.map(str::trim).filter(|s| !s.is_empty());
        if parent.is_none() || parent == Some("root") {
            let mut dbs = self.datablocks.read().clone();
            if dbs.is_empty() {
                if let Ok(discovered) = self
                    .call_actor(|reply| ActorCmd::ExploreDatablocks { reply })
                    .await
                {
                    dbs = discovered;
                }
            }
            let mut nodes: Vec<AddressNode> = dbs
                .into_iter()
                .map(|db| {
                    let browse_name = if db.name.is_empty() {
                        format!("DB{}", db.block_number)
                    } else {
                        db.name
                    };
                    let display = format!("DB{} ({browse_name})", db.block_number);
                    AddressNode {
                        node_id: format!("db:{}:{browse_name}", db.block_number),
                        browse_name,
                        display_name: display,
                        node_class: NodeClass::DataBlock,
                        data_type: None,
                        has_children: true,
                        access_level: None,
                    }
                })
                .collect();

            for &(area_name, _, _) in &PROCESS_AREAS {
                let short = match area_name {
                    "IArea" => "I",
                    "QArea" => "Q",
                    "MArea" => "M",
                    "S7Timers" => "T",
                    "S7Counters" => "C",
                    _ => area_name,
                };
                nodes.push(AddressNode {
                    node_id: format!("area:{short}"),
                    browse_name: area_name.to_string(),
                    display_name: area_name.to_string(),
                    node_class: NodeClass::Folder,
                    data_type: None,
                    has_children: true,
                    access_level: None,
                });
            }

            self.record_latency(started);
            return Ok(nodes);
        }

        let parent_str = parent.unwrap_or_default();

        let symbol_prefix_opt = if let Some((db_num, name_opt)) = parse_datablock_node_id(parent_str)
        {
            let name = name_opt
                .or_else(|| {
                    self.datablocks
                        .read()
                        .iter()
                        .find(|db| db.block_number == db_num && !db.name.is_empty())
                        .map(|db| db.name.clone())
                })
                .unwrap_or_else(|| format!("DB{db_num}"));
            Some(name)
        } else if let Some((area_name, _, _)) = parse_area_node_id(parent_str) {
            Some(area_name.to_string())
        } else {
            parent_str
                .strip_prefix("sym:")
                .or_else(|| parent_str.strip_prefix("SYM:"))
                .map(|s| s.trim().to_string())
        };

        if let Some(prefix) = symbol_prefix_opt {
            let catalog = self.ensure_symbol_catalog().await?;

            let children = catalog
                .direct_children(&prefix)
                .into_iter()
                .map(|child| match child {
                    CatalogChild::Container { segment, full_path } => AddressNode {
                        node_id: format!("sym:{full_path}"),
                        browse_name: segment.clone(),
                        display_name: segment,
                        node_class: NodeClass::Struct,
                        data_type: Some("STRUCT".to_string()),
                        has_children: true,
                        access_level: None,
                    },
                    CatalogChild::Leaf { segment, tag } => {
                        let access_level = if !tag.hmi_accessible {
                            "Restricted"
                        } else if tag.hmi_readonly {
                            "ReadOnly"
                        } else {
                            "ReadWrite"
                        };
                        AddressNode {
                            node_id: format!("sym:{}", tag.name),
                            browse_name: segment.clone(),
                            display_name: segment,
                            node_class: NodeClass::Variable,
                            data_type: Some(soft_datatype_name(tag.softdatatype).to_string()),
                            has_children: false,
                            access_level: Some(access_level.to_string()),
                        }
                    }
                })
                .collect();

            self.record_latency(started);
            return Ok(children);
        }

        if let Some(rid_str) = parent_str
            .strip_prefix("rid:")
            .or_else(|| parent_str.strip_prefix("RID:"))
        {
            let rid = rid_str
                .split(':')
                .next()
                .and_then(|s| {
                    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                        u32::from_str_radix(hex, 16).ok()
                    } else {
                        s.parse::<u32>().ok()
                    }
                })
                .ok_or_else(|| DriverError::InvalidNodeId {
                    node_id: parent_str.to_string(),
                    reason: "invalid RID parent node".to_string(),
                })?;

            let objects = self
                .call_actor(|reply| ActorCmd::ExploreRid {
                    rid,
                    attrs: vec![
                        ids::OBJECT_VARIABLE_TYPE_NAME,
                        ids::DATA_INTERFACE_DESCRIPTION,
                    ],
                    reply,
                })
                .await?;

            let mut children = Vec::new();
            for obj in &objects {
                collect_variable_nodes(obj, rid, &mut children);
            }
            self.record_latency(started);
            return Ok(children);
        }

        Err(DriverError::InvalidNodeId {
            node_id: parent_str.to_string(),
            reason: "expected `root`, `db:<number>:<name>`, `area:<I|Q|M|T|C>`, `sym:<path>`, or `rid:<u32>`".to_string(),
        })
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        self.ensure_connected()?;

        if let Some((db_num, name_opt)) = parse_datablock_node_id(node_id) {
            let db_info = self
                .datablocks
                .read()
                .iter()
                .find(|db| db.block_number == db_num)
                .cloned();
            let name = db_info
                .as_ref()
                .map(|d| d.name.clone())
                .or(name_opt)
                .unwrap_or_else(|| format!("DB{db_num}"));
            let rel_id = db_info
                .as_ref()
                .map(|d| d.relation_id)
                .unwrap_or(ids::DB_ACCESS_AREA_BASE + u32::from(db_num));
            let res = self.resources.read().clone();
            return Ok(NodeInspectorSnapshot {
                node_id: node_id.to_string(),
                browse_name: name.clone(),
                display_name: format!("DB{db_num} ({name})"),
                node_class: NodeClass::DataBlock,
                data_type: None,
                access_level: None,
                type_definition: Some("S7CommPlusDataBlock".to_string()),
                browse_path: format!("/PLC/Program/{name}"),
                current_value: None,
                attributes: vec![
                    ("BlockNumber".to_string(), db_num.to_string()),
                    ("RelationId".to_string(), format!("0x{rel_id:08X}")),
                    (
                        "TagsPerReadMax".to_string(),
                        res.tags_per_read_max.to_string(),
                    ),
                    (
                        "TagsPerWriteMax".to_string(),
                        res.tags_per_write_max.to_string(),
                    ),
                    (
                        "SubscriptionsMax".to_string(),
                        res.subscriptions_max.to_string(),
                    ),
                ],
                references: Vec::new(),
            });
        }

        let parsed = parse_s7_node_id(node_id)?;
        let res = self.resources.read().clone();

        match parsed.target {
            S7TargetRef::Symbolic(sym_path) => {
                let catalog = self.ensure_symbol_catalog().await?;
                if let Some(tag) = catalog.resolve(&sym_path).cloned() {
                    let current_value = self
                        .read_nodes(&[node_id.to_string()])
                        .await
                        .ok()
                        .and_then(|mut v| v.pop());
                    let access_level = if !tag.hmi_accessible {
                        "Restricted"
                    } else if tag.hmi_readonly {
                        "ReadOnly"
                    } else {
                        "ReadWrite"
                    };
                    return Ok(NodeInspectorSnapshot {
                        node_id: node_id.to_string(),
                        browse_name: tag.name.clone(),
                        display_name: tag.name.clone(),
                        node_class: NodeClass::Variable,
                        data_type: Some(soft_datatype_name(tag.softdatatype).to_string()),
                        access_level: Some(access_level.to_string()),
                        type_definition: Some("S7CommPlusSymbolicTag".to_string()),
                        browse_path: format!("/PLC/{}", tag.name.replace('.', "/")),
                        current_value,
                        attributes: vec![
                            ("AccessArea".to_string(), format!("0x{:08X}", tag.access_area)),
                            (
                                "LIDs".to_string(),
                                tag.lids
                                    .iter()
                                    .map(|l| format!("{l:X}"))
                                    .collect::<Vec<_>>()
                                    .join("."),
                            ),
                            (
                                "SoftDatatype".to_string(),
                                format!(
                                    "{} ({})",
                                    soft_datatype_name(tag.softdatatype),
                                    tag.softdatatype
                                ),
                            ),
                            (
                                "OptimizedOffset".to_string(),
                                format!("{}.{}", tag.opt_address, tag.opt_bitoffset),
                            ),
                            (
                                "StandardOffset".to_string(),
                                format!("{}.{}", tag.nonopt_address, tag.nonopt_bitoffset),
                            ),
                            (
                                "TagsPerReadMax".to_string(),
                                res.tags_per_read_max.to_string(),
                            ),
                        ],
                        references: Vec::new(),
                    });
                }
                Ok(NodeInspectorSnapshot {
                    node_id: node_id.to_string(),
                    browse_name: sym_path.clone(),
                    display_name: sym_path.clone(),
                    node_class: NodeClass::Struct,
                    data_type: Some("STRUCT".to_string()),
                    access_level: None,
                    type_definition: Some("S7CommPlusStruct".to_string()),
                    browse_path: format!("/PLC/{}", sym_path.replace('.', "/")),
                    current_value: None,
                    attributes: vec![(
                        "ChildLeafCount".to_string(),
                        catalog.members(&sym_path).len().to_string(),
                    )],
                    references: Vec::new(),
                })
            }
            S7TargetRef::Direct(item) => {
                let current_value = self
                    .read_nodes(&[node_id.to_string()])
                    .await
                    .ok()
                    .and_then(|mut v| v.pop());
                let data_type = current_value
                    .as_ref()
                    .map(|s| s.data_type.clone())
                    .or(parsed.type_hint);

                Ok(NodeInspectorSnapshot {
                    node_id: node_id.to_string(),
                    browse_name: item.to_access_string(),
                    display_name: node_id.to_string(),
                    node_class: NodeClass::Variable,
                    data_type,
                    access_level: Some("ReadWrite".to_string()),
                    type_definition: Some("S7CommPlusVariable".to_string()),
                    browse_path: format!("/PLC/{}", item.to_access_string()),
                    current_value,
                    attributes: vec![
                        ("AccessArea".to_string(), format!("0x{:08X}", item.access_area)),
                        ("AccessSubArea".to_string(), item.access_sub_area.to_string()),
                        (
                            "LIDs".to_string(),
                            item.lids
                                .iter()
                                .map(|l| l.to_string())
                                .collect::<Vec<_>>()
                                .join(","),
                        ),
                        (
                            "TagsPerReadMax".to_string(),
                            res.tags_per_read_max.to_string(),
                        ),
                    ],
                    references: vec![NodeReference {
                        reference_type: "Organizes".to_string(),
                        is_forward: false,
                        target_node_id: format!("rid:0x{:08X}", item.access_area),
                        target_browse_name: format!("0x{:08X}", item.access_area),
                        target_node_class: NodeClass::DataBlock,
                    }],
                })
            }
        }
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        self.ensure_connected()?;
        let started = Instant::now();
        let res = self
            .call_actor(|reply| ActorCmd::ReadNodes {
                node_ids: node_ids.to_vec(),
                reply,
            })
            .await;
        match &res {
            Ok(_) => self.record_latency(started),
            Err(e) => self.record_error(&e.to_string()),
        }
        res
    }

    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()> {
        self.ensure_connected()?;
        let started = Instant::now();
        let res = self
            .call_actor(|reply| ActorCmd::WriteNode {
                node_id: node_id.to_string(),
                value,
                reply,
            })
            .await;
        match &res {
            Ok(_) => self.record_latency(started),
            Err(e) => self.record_error(&e.to_string()),
        }
        res
    }

    async fn subscribe(
        &self,
        node_ids: &[String],
        publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>> {
        self.ensure_connected()?;
        if node_ids.is_empty() {
            return Err(DriverError::Subscription(
                "subscribe requires at least one node_id".to_string(),
            ));
        }
        for nid in node_ids {
            parse_s7_node_id(nid)?;
        }

        let buckets = partition_by_scan_class(
            node_ids,
            &self.validated.scan_classes,
            publishing_interval_ms.max(10),
        );

        let (tx, rx) = mpsc::channel::<DataValueSnapshot>(4096);

        for bucket in buckets {
            let effective_mode =
                resolve_bucket_mode(bucket.mode.as_deref(), self.validated.subscription_mode);

            if matches!(
                effective_mode,
                S7SubscriptionMode::Auto | S7SubscriptionMode::Native
            ) {
                let force_native = effective_mode == S7SubscriptionMode::Native;
                let spec = NativeBucketSpec {
                    bucket_name: bucket.name.clone(),
                    node_ids: bucket.node_ids.clone(),
                    interval_ms: bucket.interval_ms,
                    force_native,
                    tx: tx.clone(),
                };
                match self
                    .call_actor(|reply| ActorCmd::CreateNativeBucket { spec, reply })
                    .await
                {
                    Ok(sub_count) => {
                        info!(
                            endpoint = %self.config.endpoint_url,
                            bucket = %bucket.name,
                            interval_ms = bucket.interval_ms,
                            tags = bucket.node_ids.len(),
                            native_subs = sub_count,
                            "S7CommPlus bucket subscribed via native hardware push"
                        );
                        continue;
                    }
                    Err(e) if force_native => {
                        return Err(e);
                    }
                    Err(e) => {
                        info!(
                            endpoint = %self.config.endpoint_url,
                            bucket = %bucket.name,
                            interval_ms = bucket.interval_ms,
                            reason = %e,
                            "S7CommPlus native push unavailable for bucket; falling back to RBE polling"
                        );
                    }
                }
            }

            // RBE polling task (explicit `Poll` mode or `Auto` fallback for sub-100ms / legacy PLCs)
            let tx = tx.clone();
            let actor_tx = self.current_actor_tx()?;
            let active_subs = Arc::clone(&self.active_subscriptions);
            let endpoint_url = self.config.endpoint_url.clone();

            active_subs.fetch_add(1, Ordering::AcqRel);

            let handle = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(bucket.interval_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut last_seen: HashMap<String, (serde_json::Value, u32)> = HashMap::new();

                loop {
                    ticker.tick().await;
                    if tx.is_closed() {
                        break;
                    }

                    let (reply_tx, reply_rx) = oneshot::channel();
                    if actor_tx
                        .send(ActorCmd::ReadNodes {
                            node_ids: bucket.node_ids.clone(),
                            reply: reply_tx,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }

                    match reply_rx.await {
                        Ok(Ok(snapshots)) => {
                            for snap in snapshots {
                                let changed = match last_seen.get(&snap.node_id) {
                                    Some((prev_v, prev_sc)) => {
                                        *prev_v != snap.value || *prev_sc != snap.status_code
                                    }
                                    None => true,
                                };
                                if changed {
                                    last_seen.insert(
                                        snap.node_id.clone(),
                                        (snap.value.clone(), snap.status_code),
                                    );
                                    if tx.send(snap).await.is_err() {
                                        active_subs.fetch_sub(1, Ordering::AcqRel);
                                        return;
                                    }
                                }
                            }
                        }
                        Ok(Err(e)) => {
                            debug!(
                                endpoint = %endpoint_url,
                                bucket = %bucket.name,
                                error = %e,
                                "S7CommPlus RBE poll tick error (actor manages reconnect)"
                            );
                        }
                        Err(_) => break,
                    }
                }

                active_subs.fetch_sub(1, Ordering::AcqRel);
            });

            self.sub_handles.lock().push(handle);
        }

        Ok(rx)
    }
}

fn collect_variable_nodes(obj: &PObject, access_area: u32, out: &mut Vec<AddressNode>) {
    if let (Some(types), Some(names)) = (&obj.vartype_list, &obj.varname_list) {
        for (idx, elem) in types.elements.iter().enumerate() {
            let name = names
                .names
                .get(idx)
                .cloned()
                .unwrap_or_else(|| format!("var_{}", elem.lid));
            let is_struct = elem.offset_info.relation_id().is_some();
            let access_level = if !elem.hmi_accessible() {
                "Restricted"
            } else if elem.hmi_readonly() {
                "ReadOnly"
            } else {
                "ReadWrite"
            };
            out.push(AddressNode {
                node_id: format!("rid:0x{access_area:08X}:lid:{}", elem.lid),
                browse_name: name.clone(),
                display_name: name,
                node_class: if is_struct {
                    NodeClass::Struct
                } else {
                    NodeClass::Variable
                },
                data_type: Some(soft_datatype_name(elem.soft_datatype).to_string()),
                has_children: is_struct,
                access_level: Some(access_level.to_string()),
            });
        }
    }

    for child in &obj.children {
        collect_variable_nodes(child, access_area, out);
    }
}
