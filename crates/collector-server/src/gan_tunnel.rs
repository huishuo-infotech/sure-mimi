//! GAN-style edge-initiated full-duplex outgoing WebSocket tunnel to SureAugen.
//!
//! Enables zero-port-forwarding connectivity from edge SureMimi collectors behind NAT/firewalls:
//! - Persistent cryptographic node fingerprint (SHA-256 over persisted UUIDv4 node key in `wal_dir`
//!   + `instance_id` + `site` + `workshop`)
//! - Optional `X-GAN-Token` & `Authorization: Bearer` authentication on WS upgrade and `gan_hello`
//! - Approval state machine (`PENDING_APPROVAL` -> stays connected & responds to pings ->
//!   `APPROVED` -> `resume_from_seq` replay + live `FrameType=1`/`FrameType=2` streaming + periodic
//!   `gan_catalog`; `QUARANTINED` -> warns & backs off)
//! - Full-duplex reverse RPC executor (`gan_rpc_req` -> in-process Axum `Router::oneshot` ->
//!   `gan_rpc_res`, followed immediately by fresh `gan_catalog` on mutating RPCs)
//! - Exponential backoff reconnect (`500ms..15s`) tracking `last_seq` across disconnects

use crate::fanout::{encode_replay_frames, ClientId, SubscriptionHub};
use crate::memory_tags::TagKind;
use crate::router::{build_router, resolve_tag_unit_and_alias};
use crate::state::CollectorState;
use axum::body::{to_bytes, Body};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use axum::http::{Method, Request};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::{DataType, Quality, TagId, TagValue};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tower::ServiceExt;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Default GAN WebSocket path appended when a base URL without a path is configured.
pub const DEFAULT_GAN_WS_PATH: &str = "/ws/v1/gan/mimi";
/// Default minimum reconnect backoff (500 ms).
pub const DEFAULT_RECONNECT_MIN_MS: u64 = 500;
/// Default maximum reconnect backoff (15 seconds).
pub const DEFAULT_RECONNECT_MAX_MS: u64 = 15_000;
/// Periodic structural catalog check interval (5 seconds — sends ZERO frames when unchanged).
pub const CATALOG_REFRESH_INTERVAL_SECS: u64 = 5;
/// Maximum tag entries per JSON `gan_hello` / `gan_catalog` WebSocket frame to stay well below
/// WebSocket frame limits even on 100k–1M tag plants.
pub const GAN_CATALOG_CHUNK_SIZE: usize = 5_000;
/// Persisted node key filename stored inside `wal_dir`.
pub const NODE_KEY_FILENAME: &str = "mimi-node-key.txt";

const MAX_RPC_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

fn default_reconnect_min_ms() -> u64 {
    DEFAULT_RECONNECT_MIN_MS
}

fn default_reconnect_max_ms() -> u64 {
    DEFAULT_RECONNECT_MAX_MS
}

/// Configuration for the edge-initiated outgoing GAN WebSocket tunnel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GanTunnelConfig {
    pub augen_url: String,
    #[serde(default)]
    pub gan_token: Option<String>,
    #[serde(default)]
    pub tag_prefix: Option<String>,
    #[serde(default = "default_reconnect_min_ms")]
    pub reconnect_min_ms: u64,
    #[serde(default = "default_reconnect_max_ms")]
    pub reconnect_max_ms: u64,
}

impl GanTunnelConfig {
    pub fn new(augen_url: impl Into<String>) -> Self {
        Self {
            augen_url: augen_url.into(),
            gan_token: None,
            tag_prefix: None,
            reconnect_min_ms: DEFAULT_RECONNECT_MIN_MS,
            reconnect_max_ms: DEFAULT_RECONNECT_MAX_MS,
        }
    }
}

/// Live GAN tunnel health & telemetry exposed inside `GET /api/v1/instance`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GanTunnelStatus {
    pub connected: bool,
    pub approved: bool,
    pub approval_status: String,
    pub augen_url: String,
    pub fingerprint: String,
    pub tx_frames: u64,
    pub rpc_handled: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

fn default_record_history() -> bool {
    true
}

/// Tag catalog entry advertised to SureAugen in `gan_hello` and `gan_catalog`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GanCatalogItem {
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub data_type: DataType,
    pub unit: String,
    pub alias: String,
    #[serde(default = "default_record_history")]
    pub record_history: bool,
    pub value: TagValue,
    pub quality: Quality,
    pub timestamp_ns: i64,
}

/// Initial handshake message sent by SureMimi immediately after connecting to SureAugen.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GanHelloMsg {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub protocol_version: u32,
    pub instance_id: String,
    pub display_name: String,
    pub site: String,
    pub workshop: String,
    pub version: String,
    pub fingerprint: String,
    pub token: Option<String>,
    pub tag_prefix: Option<String>,
    pub last_seq: u64,
    pub catalog: Vec<GanCatalogItem>,
}

/// Handshake/approval response sent by SureAugen.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GanHelloAckMsg {
    #[serde(default)]
    pub approved: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub resume_from_seq: u64,
    #[serde(default)]
    pub message: Option<String>,
}

/// Incremental or chunked tag catalog refresh sent from SureMimi to SureAugen.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GanCatalogMsg {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub instance_id: String,
    pub tag_prefix: Option<String>,
    pub current_seq: u64,
    #[serde(default)]
    pub incremental: bool,
    #[serde(default)]
    pub chunk_index: usize,
    #[serde(default = "default_total_chunks")]
    pub total_chunks: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_paths: Vec<String>,
    pub catalog: Vec<GanCatalogItem>,
}

fn default_total_chunks() -> usize {
    1
}

/// Reverse HTTP-over-WS RPC request sent from SureAugen to SureMimi.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GanRpcRequestMsg {
    pub request_id: String,
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub body: Option<serde_json::Value>,
}

/// Reverse RPC response returned by SureMimi to SureAugen.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GanRpcResponseMsg {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub request_id: String,
    pub status: u16,
    pub body: serde_json::Value,
}

/// Normalize a user-supplied Augen URL into a WebSocket endpoint URL.
///
/// - Converts `http://` -> `ws://` and `https://` -> `wss://`
/// - Appends `/ws/v1/gan/mimi` if the path is empty or `"/"`
/// - Preserves any explicit non-root path and query parameters
pub fn normalize_augen_ws_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("augen_url cannot be empty".to_string());
    }

    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
        ("ws://", r)
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        ("wss://", r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        ("ws://", r)
    } else if let Some(r) = trimmed.strip_prefix("wss://") {
        ("wss://", r)
    } else if trimmed.contains("://") {
        return Err(format!("unsupported URL scheme in augen_url `{trimmed}`"));
    } else {
        ("ws://", trimmed)
    };

    // Split off fragment if any, then query string, then authority/path.
    let without_frag = rest.split('#').next().unwrap_or(rest);
    let (auth_and_path, query_opt) = match without_frag.split_once('?') {
        Some((before, q)) => (before, Some(q)),
        None => (without_frag, None),
    };

    let (authority, path) = match auth_and_path.find('/') {
        Some(idx) => (&auth_and_path[..idx], &auth_and_path[idx..]),
        None => (auth_and_path, ""),
    };

    if authority.trim().is_empty() {
        return Err(format!("missing host in augen_url `{trimmed}`"));
    }

    let final_path = if path.is_empty() || path == "/" {
        DEFAULT_GAN_WS_PATH
    } else {
        path
    };

    let mut url = format!("{scheme}{authority}{final_path}");
    if let Some(q) = query_opt {
        url.push('?');
        url.push_str(q);
    }
    Ok(url)
}

fn load_or_create_node_key(dir: &Path) -> Option<String> {
    let key_path = dir.join(NODE_KEY_FILENAME);
    if let Ok(existing) = fs::read_to_string(&key_path) {
        let trimmed = existing.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }

    if let Err(err) = fs::create_dir_all(dir) {
        warn!(dir = %dir.display(), %err, "failed to create wal_dir for mimi-node-key.txt");
        return None;
    }

    let new_key = Uuid::new_v4().to_string();
    let tmp_path = dir.join(format!("{NODE_KEY_FILENAME}.tmp"));
    if let Err(err) = fs::write(&tmp_path, format!("{new_key}\n")) {
        warn!(path = %tmp_path.display(), %err, "failed to write temporary node key file");
        return None;
    }
    if let Err(err) = fs::rename(&tmp_path, &key_path) {
        warn!(path = %key_path.display(), %err, "failed to atomically persist mimi-node-key.txt");
        let _ = fs::remove_file(&tmp_path);
        return None;
    }

    Some(new_key)
}

fn sha256_hex(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// Compute a stable cryptographic SHA-256 node identity fingerprint.
///
/// When `state.state_store` is configured, persists a UUIDv4 node key in `{wal_dir}/mimi-node-key.txt`
/// and hashes `node_key | instance_id | site | workshop` so every Mimi installation keeps a stable
/// cryptographic identity across restarts. Otherwise hashes `instance_id | site | workshop`.
pub fn resolve_or_create_node_fingerprint(state: &CollectorState) -> String {
    let key_dir = state
        .state_store
        .as_ref()
        .and_then(|store| store.path().parent())
        .filter(|p| !p.as_os_str().is_empty());

    let ident = state.identity_snapshot();
    let node_key = key_dir.and_then(load_or_create_node_key);
    let material = match node_key {
        Some(key) => format!(
            "{key}|{}|{}|{}",
            ident.instance_id, ident.site, ident.workshop
        ),
        None => format!(
            "{}|{}|{}",
            ident.instance_id, ident.site, ident.workshop
        ),
    };
    sha256_hex(&material)
}

/// Snapshot all active tags in [`CollectorState`] as [`GanCatalogItem`] entries.
pub fn build_gan_catalog(state: &CollectorState) -> Vec<GanCatalogItem> {
    let scan_limit = state.tag_engine.tag_count().max(1);
    let all_tags = state.tag_engine.browse_prefix("", scan_limit);
    let mut catalog = Vec::with_capacity(all_tags.len());

    for (tag_id, path) in all_tags {
        let mem_meta = state.memory_tags.get_by_id(tag_id);
        if let Some(m) = &mem_meta {
            if m.disabled {
                continue;
            }
        }
        let kind = mem_meta
            .as_ref()
            .map(|m| m.kind)
            .unwrap_or(TagKind::Device);
        let (data_type, value, quality, timestamp_ns) = match state.tag_engine.read(tag_id) {
            Some(vtq) => (
                vtq.value.data_type(),
                vtq.value,
                vtq.quality,
                vtq.timestamp_ns,
            ),
            None => (
                mem_meta
                    .as_ref()
                    .map(|m| m.data_type)
                    .or_else(|| state.tag_engine.tag_data_type(tag_id))
                    .unwrap_or(DataType::Null),
                TagValue::Null,
                Quality::UNCERTAIN_INITIAL,
                0,
            ),
        };
        let (unit, alias) = resolve_tag_unit_and_alias(state, tag_id, mem_meta.as_ref());
        let record_history = state.tag_engine.is_history_enabled(tag_id);

        catalog.push(GanCatalogItem {
            tag_id,
            path,
            kind,
            data_type,
            unit,
            alias,
            record_history,
            value,
            quality,
            timestamp_ns,
        });
    }

    catalog
}

/// Dispatch an inbound `gan_rpc_req` in-process against SureMimi's Axum [`Router`].
///
/// Returns `(GanRpcResponseMsg, should_refresh_catalog)`.
pub async fn execute_in_process_rpc(
    state: CollectorState,
    req: GanRpcRequestMsg,
) -> (GanRpcResponseMsg, bool) {
    let method_upper = req.method.trim().to_ascii_uppercase();
    let method = match Method::from_bytes(method_upper.as_bytes()) {
        Ok(m) => m,
        Err(_) => {
            return (
                GanRpcResponseMsg {
                    msg_type: "gan_rpc_res".to_string(),
                    request_id: req.request_id,
                    status: 400,
                    body: serde_json::json!({
                        "error": format!("invalid HTTP method `{}`", req.method)
                    }),
                },
                false,
            );
        }
    };

    let trimmed_path = req.path.trim();
    let uri = if trimmed_path.is_empty() {
        "/".to_string()
    } else if trimmed_path.starts_with('/') {
        trimmed_path.to_string()
    } else {
        format!("/{trimmed_path}")
    };

    let mut builder = Request::builder().method(method.clone()).uri(&uri);
    let body = match &req.body {
        Some(val) if !val.is_null() => {
            builder = builder.header(CONTENT_TYPE, "application/json");
            match serde_json::to_vec(val) {
                Ok(bytes) => Body::from(bytes),
                Err(err) => {
                    return (
                        GanRpcResponseMsg {
                            msg_type: "gan_rpc_res".to_string(),
                            request_id: req.request_id,
                            status: 400,
                            body: serde_json::json!({
                                "error": format!("failed to serialize RPC body: {err}")
                            }),
                        },
                        false,
                    );
                }
            }
        }
        _ => Body::empty(),
    };

    let http_req = match builder.body(body) {
        Ok(r) => r,
        Err(err) => {
            return (
                GanRpcResponseMsg {
                    msg_type: "gan_rpc_res".to_string(),
                    request_id: req.request_id,
                    status: 400,
                    body: serde_json::json!({
                        "error": format!("invalid RPC request `{uri}`: {err}")
                    }),
                },
                false,
            );
        }
    };

    let router = build_router(state);
    let response = match router.oneshot(http_req).await {
        Ok(resp) => resp,
        Err(err) => {
            return (
                GanRpcResponseMsg {
                    msg_type: "gan_rpc_res".to_string(),
                    request_id: req.request_id,
                    status: 500,
                    body: serde_json::json!({
                        "error": format!("in-process router dispatch error: {err}")
                    }),
                },
                false,
            );
        }
    };

    let status = response.status().as_u16();
    let body_value = match to_bytes(response.into_body(), MAX_RPC_RESPONSE_BYTES).await {
        Ok(bytes) if bytes.is_empty() => serde_json::Value::Null,
        Ok(bytes) => serde_json::from_slice::<serde_json::Value>(&bytes)
            .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&bytes).into())),
        Err(err) => serde_json::json!({
            "error": format!("failed to read RPC response body: {err}")
        }),
    };

    let is_mutating_method = matches!(
        method,
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    );
    let is_read_or_value_only_post = uri.starts_with("/api/v1/tags/read")
        || uri.starts_with("/api/v1/tags/write")
        || uri.starts_with("/api/v1/memory-tags/write")
        || uri.contains("/preview")
        || uri.contains("/dry-run");
    let should_refresh_catalog = status < 400 && is_mutating_method && !is_read_or_value_only_post;

    (
        GanRpcResponseMsg {
            msg_type: "gan_rpc_res".to_string(),
            request_id: req.request_id,
            status,
            body: body_value,
        },
        should_refresh_catalog,
    )
}

struct HubClientGuard {
    hub: Arc<SubscriptionHub>,
    client_id: ClientId,
}

impl Drop for HubClientGuard {
    fn drop(&mut self) {
        self.hub.unregister_client(self.client_id);
    }
}

enum ControlOut {
    RpcResponse {
        res: GanRpcResponseMsg,
        refresh_catalog: bool,
    },
}

enum SessionOutcome {
    Disconnected {
        was_approved: bool,
        reason: String,
    },
    Quarantined {
        reason: String,
    },
}

async fn recv_opt(rx: &mut Option<mpsc::Receiver<Bytes>>) -> Option<Bytes> {
    match rx {
        Some(inner) => inner.recv().await,
        None => std::future::pending().await,
    }
}

/// Tracks previously advertised catalog structural signatures so steady-state GAN sessions
/// send zero catalog frames when only tag values change (values stream over 23B binary WS),
/// and emit only incremental deltas when tags are added, reconfigured, or removed.
#[derive(Clone, Debug, Default)]
pub struct GanCatalogTracker {
    /// `path -> (tag_id, kind_u8, data_type_u8, unit, alias)`
    entries: std::collections::HashMap<String, (u32, u8, u8, String, String)>,
}

impl GanCatalogTracker {
    fn sig(item: &GanCatalogItem) -> (u32, u8, u8, String, String) {
        let mut kind_u8 = match item.kind {
            TagKind::Device => 0,
            TagKind::Memory => 1,
            TagKind::Derived => 2,
        };
        if item.record_history {
            kind_u8 |= 0x80;
        }
        let dt_u8 = item.data_type as u8;
        (
            item.tag_id.raw(),
            kind_u8,
            dt_u8,
            item.unit.clone(),
            item.alias.clone(),
        )
    }

    /// Record a full catalog snapshot as advertised.
    pub fn reset_from(&mut self, items: &[GanCatalogItem]) {
        self.entries.clear();
        self.entries.reserve(items.len());
        for item in items {
            self.entries.insert(item.path.clone(), Self::sig(item));
        }
    }

    /// Compute `(changed_or_added_items, removed_paths)` relative to the last advertised catalog,
    /// updating the tracker in place. Returns empty vecs when structure is unchanged.
    pub fn diff_and_update(
        &mut self,
        current: Vec<GanCatalogItem>,
    ) -> (Vec<GanCatalogItem>, Vec<String>) {
        let mut seen = std::collections::HashSet::with_capacity(current.len());
        let mut changed = Vec::new();
        for item in current {
            let sig = Self::sig(&item);
            seen.insert(item.path.clone());
            let is_changed = self.entries.get(&item.path) != Some(&sig);
            if is_changed {
                self.entries.insert(item.path.clone(), sig);
                changed.push(item);
            }
        }
        let mut removed = Vec::new();
        self.entries.retain(|path, _| {
            if seen.contains(path) {
                true
            } else {
                removed.push(path.clone());
                false
            }
        });
        (changed, removed)
    }
}

/// Split a catalog slice into bounded [`GanCatalogMsg`] chunks of at most `chunk_size` items.
pub fn build_chunked_catalog_msgs(
    instance_id: &str,
    tag_prefix: Option<&str>,
    current_seq: u64,
    items: Vec<GanCatalogItem>,
    removed_paths: Vec<String>,
    incremental: bool,
    chunk_size: usize,
) -> Vec<GanCatalogMsg> {
    let cap = chunk_size.max(1);
    if items.is_empty() && removed_paths.is_empty() {
        return Vec::new();
    }
    if items.is_empty() {
        return vec![GanCatalogMsg {
            msg_type: "gan_catalog".to_string(),
            instance_id: instance_id.to_string(),
            tag_prefix: tag_prefix.map(str::to_owned),
            current_seq,
            incremental,
            chunk_index: 0,
            total_chunks: 1,
            removed_paths,
            catalog: Vec::new(),
        }];
    }
    let total_chunks = items.len().div_ceil(cap);
    let mut msgs = Vec::with_capacity(total_chunks);
    let mut iter = items.into_iter();
    for chunk_index in 0..total_chunks {
        let chunk: Vec<GanCatalogItem> = iter.by_ref().take(cap).collect();
        let rem = if chunk_index == 0 {
            removed_paths.clone()
        } else {
            Vec::new()
        };
        msgs.push(GanCatalogMsg {
            msg_type: "gan_catalog".to_string(),
            instance_id: instance_id.to_string(),
            tag_prefix: tag_prefix.map(str::to_owned),
            current_seq,
            incremental,
            chunk_index,
            total_chunks,
            removed_paths: rem,
            catalog: chunk,
        });
    }
    msgs
}

fn update_status(
    state: &CollectorState,
    status_key: &str,
    f: impl FnOnce(&mut GanTunnelStatus),
) {
    let updated = {
        let mut map = state.gan_tunnel_statuses.write();
        if let Some(status) = map.get_mut(status_key) {
            f(status);
            Some(status.clone())
        } else {
            None
        }
    };
    if let Some(st) = updated {
        let mut primary = state.gan_tunnel_status.write();
        if primary
            .as_ref()
            .is_none_or(|p| p.augen_url == status_key)
        {
            *primary = Some(st);
        }
    }
}

/// Spawn the resilient full-duplex GAN outgoing WebSocket tunnel background task.
pub fn spawn_gan_tunnel(
    state: CollectorState,
    config: GanTunnelConfig,
) -> tokio::task::JoinHandle<()> {
    let fingerprint = resolve_or_create_node_fingerprint(&state);
    let normalized_result = normalize_augen_ws_url(&config.augen_url);
    let display_url = normalized_result
        .as_ref()
        .cloned()
        .unwrap_or_else(|_| config.augen_url.clone());

    let init_status = GanTunnelStatus {
        connected: false,
        approved: false,
        approval_status: "CONNECTING".to_string(),
        augen_url: display_url.clone(),
        fingerprint: fingerprint.clone(),
        tx_frames: 0,
        rpc_handled: 0,
        last_error: None,
    };
    state
        .gan_tunnel_statuses
        .write()
        .insert(display_url.clone(), init_status.clone());
    {
        let mut primary = state.gan_tunnel_status.write();
        if primary.is_none() {
            *primary = Some(init_status);
        }
    }

    tokio::spawn(async move {
        let ws_url = match normalized_result {
            Ok(url) => url,
            Err(err) => {
                warn!(%err, raw = %config.augen_url, "invalid GAN augen_url; tunnel not started");
                update_status(&state, &display_url, |s| {
                    s.connected = false;
                    s.approved = false;
                    s.approval_status = "ERROR".to_string();
                    s.last_error = Some(err);
                });
                return;
            }
        };

        let min_ms = config.reconnect_min_ms.max(50);
        let max_ms = config.reconnect_max_ms.max(min_ms);
        let mut backoff_ms = min_ms;
        let mut last_seq: u64 = 0;

        loop {
            update_status(&state, &display_url, |s| {
                s.connected = false;
                s.approved = false;
                if s.approval_status != "QUARANTINED" {
                    s.approval_status = "CONNECTING".to_string();
                }
            });

            match run_gan_session(
                &state,
                &config,
                &ws_url,
                &display_url,
                &fingerprint,
                &mut last_seq,
            )
            .await
            {
                SessionOutcome::Disconnected {
                    was_approved,
                    reason,
                } => {
                    if was_approved {
                        backoff_ms = min_ms;
                    }
                    warn!(
                        augen_url = %ws_url,
                        %reason,
                        backoff_ms,
                        last_seq,
                        "GAN tunnel disconnected; scheduling reconnect"
                    );
                    update_status(&state, &display_url, |s| {
                        s.connected = false;
                        s.approved = false;
                        s.approval_status = "DISCONNECTED".to_string();
                        s.last_error = Some(reason);
                    });
                }
                SessionOutcome::Quarantined { reason } => {
                    warn!(
                        augen_url = %ws_url,
                        %reason,
                        backoff_ms,
                        "GAN node quarantined by SureAugen; backing off before retry"
                    );
                    update_status(&state, &display_url, |s| {
                        s.connected = false;
                        s.approved = false;
                        s.approval_status = "QUARANTINED".to_string();
                        s.last_error = Some(reason);
                    });
                }
            }

            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            backoff_ms = backoff_ms.saturating_mul(2).min(max_ms);
        }
    })
}

async fn run_gan_session(
    state: &CollectorState,
    config: &GanTunnelConfig,
    ws_url: &str,
    status_key: &str,
    fingerprint: &str,
    last_seq: &mut u64,
) -> SessionOutcome {
    let mut request = match ws_url.into_client_request() {
        Ok(req) => req,
        Err(err) => {
            return SessionOutcome::Disconnected {
                was_approved: false,
                reason: format!("failed to build WS upgrade request: {err}"),
            };
        }
    };

    let token_clean = config
        .gan_token
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned);

    if let Some(token) = &token_clean {
        if let Ok(val) = HeaderValue::from_str(token) {
            request
                .headers_mut()
                .insert(HeaderName::from_static("x-gan-token"), val);
        }
        if let Ok(val) = HeaderValue::from_str(&format!("Bearer {token}")) {
            request.headers_mut().insert(AUTHORIZATION, val);
        }
    }

    let ident = state.identity_snapshot();
    // Pre-build `gan_hello` catalog snapshot OFF the async executor BEFORE opening the WebSocket,
    // so 500k–1M tag plants send `gan_hello` within milliseconds of TCP/WS connect and never
    // trigger SureAugen's 15s handshake timeout.
    let state_for_cat = state.clone();
    let ident_for_cat = ident.clone();
    let fp_for_cat = fingerprint.to_string();
    let tok_for_cat = token_clean.clone();
    let prefix_for_cat = config.tag_prefix.clone();
    let seq_for_cat = *last_seq;
    let prep = tokio::task::spawn_blocking(move || {
        let mut full_initial = build_gan_catalog(&state_for_cat);
        let mut catalog_tracker = GanCatalogTracker::default();
        catalog_tracker.reset_from(&full_initial);
        let pending_initial_overflow: Vec<GanCatalogItem> =
            if full_initial.len() > GAN_CATALOG_CHUNK_SIZE {
                full_initial.split_off(GAN_CATALOG_CHUNK_SIZE)
            } else {
                Vec::new()
            };
        let hello = GanHelloMsg {
            msg_type: "gan_hello".to_string(),
            protocol_version: 1,
            instance_id: ident_for_cat.instance_id,
            display_name: ident_for_cat.display_name,
            site: ident_for_cat.site,
            workshop: ident_for_cat.workshop,
            version: env!("CARGO_PKG_VERSION").to_string(),
            fingerprint: fp_for_cat,
            token: tok_for_cat,
            tag_prefix: prefix_for_cat,
            last_seq: seq_for_cat,
            catalog: full_initial,
        };
        serde_json::to_string(&hello)
            .map(|hello_json| (hello_json, catalog_tracker, pending_initial_overflow))
    })
    .await;

    let (hello_json, mut catalog_tracker, pending_initial_overflow) = match prep {
        Ok(Ok(tuple)) => tuple,
        Ok(Err(err)) => {
            return SessionOutcome::Disconnected {
                was_approved: false,
                reason: format!("failed to serialize gan_hello: {err}"),
            };
        }
        Err(err) => {
            return SessionOutcome::Disconnected {
                was_approved: false,
                reason: format!("failed to prepare gan_hello catalog: {err}"),
            };
        }
    };
    let mut overflow_to_send = Some(pending_initial_overflow);

    let (ws_stream, _resp) =
        match tokio_tungstenite::connect_async_with_config(request, None, true).await {
        Ok(pair) => pair,
        Err(err) => {
            return SessionOutcome::Disconnected {
                was_approved: false,
                reason: format!("WS connect failed: {err}"),
            };
        }
    };

    info!(
        augen_url = %ws_url,
        instance_id = %ident.instance_id,
        fingerprint = %fingerprint,
        last_seq = *last_seq,
        "GAN outbound tunnel TCP/WS connected; sending gan_hello"
    );

    update_status(state, status_key, |s| {
        s.connected = true;
        s.approved = false;
        s.approval_status = "HANDSHAKING".to_string();
        s.last_error = None;
    });

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    if let Err(err) = ws_tx.send(WsMsg::Text(hello_json.into())).await {
        return SessionOutcome::Disconnected {
            was_approved: false,
            reason: format!("failed to send gan_hello: {err}"),
        };
    }

    // Channel for concurrent in-process RPC executions to send responses back to WS writer
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<ControlOut>(256);

    let mut approved = false;
    let mut hub_rx: Option<mpsc::Receiver<Bytes>> = None;
    let mut _hub_guard: Option<HubClientGuard> = None;

    let mut catalog_ticker = tokio::time::interval(Duration::from_secs(1));
    catalog_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate first tick so periodic refreshes fire after 1s/5s.
    catalog_ticker.tick().await;
    let mut secs_since_catalog: u64 = 0;
    let mut secs_since_full_scan: u64 = 0;
    let mut secs_since_ping: u64 = 0;
    let mut last_peer_activity = tokio::time::Instant::now();
    let mut pending_tx_frames: u64 = 0;
    let mut total_tx_flushed: u64 = 0;
    let mut last_tx_flush = tokio::time::Instant::now();
    let mut last_struct_counts: (usize, usize) = (
        state.tag_engine.tag_count(),
        state.derived_engine.list_rules().len(),
    );

    loop {
        tokio::select! {
            maybe_frame = recv_opt(&mut hub_rx) => {
                match maybe_frame {
                    Some(frame) => {
                        if let Err(err) = ws_tx.send(WsMsg::Binary(frame)).await {
                            return SessionOutcome::Disconnected {
                                was_approved: approved,
                                reason: format!("failed to send binary delta frame: {err}"),
                            };
                        }
                        *last_seq = (*last_seq).max(state.subscription_hub.current_seq());
                        pending_tx_frames = pending_tx_frames.saturating_add(1);
                        if total_tx_flushed < 16
                            || pending_tx_frames >= 64
                            || last_tx_flush.elapsed() >= Duration::from_millis(200)
                        {
                            let delta = pending_tx_frames;
                            pending_tx_frames = 0;
                            total_tx_flushed = total_tx_flushed.saturating_add(delta);
                            last_tx_flush = tokio::time::Instant::now();
                            update_status(state, status_key, |s| {
                                s.tx_frames = s.tx_frames.saturating_add(delta);
                            });
                        }
                    }
                    None => {
                        return SessionOutcome::Disconnected {
                            was_approved: approved,
                            reason: "subscription hub channel closed".to_string(),
                        };
                    }
                }
            }
            maybe_ctrl = ctrl_rx.recv() => {
                if let Some(ControlOut::RpcResponse { res, refresh_catalog }) = maybe_ctrl {
                    if let Ok(json) = serde_json::to_string(&res) {
                        if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                            return SessionOutcome::Disconnected {
                                was_approved: approved,
                                reason: format!("failed to send gan_rpc_res: {err}"),
                            };
                        }
                        let tx_delta = pending_tx_frames;
                        pending_tx_frames = 0;
                        if tx_delta > 0 {
                            total_tx_flushed = total_tx_flushed.saturating_add(tx_delta);
                            last_tx_flush = tokio::time::Instant::now();
                        }
                        update_status(state, status_key, |s| {
                            s.rpc_handled = s.rpc_handled.saturating_add(1);
                            if tx_delta > 0 {
                                s.tx_frames = s.tx_frames.saturating_add(tx_delta);
                            }
                        });
                    }
                    if refresh_catalog {
                        let current = build_gan_catalog(state);
                        let (changed, removed) = catalog_tracker.diff_and_update(current);
                        last_struct_counts = (
                            state.tag_engine.tag_count(),
                            state.derived_engine.list_rules().len(),
                        );
                        secs_since_catalog = 0;
                        secs_since_full_scan = 0;
                        let chunks = build_chunked_catalog_msgs(
                            &ident.instance_id,
                            config.tag_prefix.as_deref(),
                            state.subscription_hub.current_seq(),
                            changed,
                            removed,
                            true,
                            GAN_CATALOG_CHUNK_SIZE,
                        );
                        for msg in chunks {
                            if let Ok(json) = serde_json::to_string(&msg) {
                                if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                    return SessionOutcome::Disconnected {
                                        was_approved: approved,
                                        reason: format!("failed to send post-RPC gan_catalog: {err}"),
                                    };
                                }
                            }
                        }
                    }
                }
            }
            _ = catalog_ticker.tick() => {
                // Keepalive & half-open TCP/WS zombie detection (e.g. after upstream SureAugen
                // rolling restart behind APISIX/NAT). Works in both HANDSHAKING and APPROVED states.
                if last_peer_activity.elapsed() >= Duration::from_secs(35) {
                    return SessionOutcome::Disconnected {
                        was_approved: approved,
                        reason: "GAN WebSocket keepalive timeout (no Pong/peer activity for 35s)".to_string(),
                    };
                }
                secs_since_ping = secs_since_ping.saturating_add(1);
                if secs_since_ping >= 15 {
                    secs_since_ping = 0;
                    if let Err(err) = ws_tx.send(WsMsg::Ping(Bytes::from_static(b"gan-ka"))).await {
                        return SessionOutcome::Disconnected {
                            was_approved: approved,
                            reason: format!("failed to send keepalive Ping: {err}"),
                        };
                    }
                }
                if !approved {
                    continue;
                }
                if pending_tx_frames > 0 {
                    let delta = pending_tx_frames;
                    pending_tx_frames = 0;
                    total_tx_flushed = total_tx_flushed.saturating_add(delta);
                    last_tx_flush = tokio::time::Instant::now();
                    update_status(state, status_key, |s| {
                        s.tx_frames = s.tx_frames.saturating_add(delta);
                    });
                }
                secs_since_catalog = secs_since_catalog.saturating_add(1);
                secs_since_full_scan = secs_since_full_scan.saturating_add(1);
                if secs_since_catalog >= CATALOG_REFRESH_INTERVAL_SECS {
                    secs_since_catalog = 0;
                    let cur_counts = (
                        state.tag_engine.tag_count(),
                        state.derived_engine.list_rules().len(),
                    );
                    // On high-scale plants (>10k tags), skip expensive full-catalog scans
                    // every 5s when structural tag/derived counts are unchanged (RPC mutations
                    // already trigger immediate refresh, and a full metadata check runs every 120s).
                    let should_scan = cur_counts.0 <= 10_000
                        || cur_counts != last_struct_counts
                        || secs_since_full_scan >= 120;
                    if should_scan {
                        secs_since_full_scan = 0;
                        last_struct_counts = cur_counts;
                        let current = build_gan_catalog(state);
                        let (changed, removed) = catalog_tracker.diff_and_update(current);
                        if !changed.is_empty() || !removed.is_empty() {
                            let chunks = build_chunked_catalog_msgs(
                                &ident.instance_id,
                                config.tag_prefix.as_deref(),
                                state.subscription_hub.current_seq(),
                                changed,
                                removed,
                                true,
                                GAN_CATALOG_CHUNK_SIZE,
                            );
                            for msg in chunks {
                                if let Ok(json) = serde_json::to_string(&msg) {
                                    if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                        return SessionOutcome::Disconnected {
                                            was_approved: approved,
                                            reason: format!("failed to send incremental gan_catalog: {err}"),
                                        };
                                    }
                                }
                            }
                        }
                    }
                }
            }
            maybe_in = ws_rx.next() => {
                if matches!(maybe_in, Some(Ok(_))) {
                    last_peer_activity = tokio::time::Instant::now();
                }
                match maybe_in {
                    Some(Ok(WsMsg::Ping(payload))) => {
                        if let Err(err) = ws_tx.send(WsMsg::Pong(payload)).await {
                            return SessionOutcome::Disconnected {
                                was_approved: approved,
                                reason: format!("failed to send Pong: {err}"),
                            };
                        }
                    }
                    Some(Ok(WsMsg::Pong(_))) => {}
                    Some(Ok(WsMsg::Close(frame))) => {
                        let reason = frame
                            .map(|f| format!("peer closed ({}: {})", f.code, f.reason))
                            .unwrap_or_else(|| "peer closed WS".to_string());
                        return SessionOutcome::Disconnected {
                            was_approved: approved,
                            reason,
                        };
                    }
                    Some(Ok(WsMsg::Text(text))) => {
                        let Ok(val) = serde_json::from_str::<serde_json::Value>(text.as_str()) else {
                            warn!("ignoring malformed non-JSON text message on GAN tunnel");
                            continue;
                        };
                        let msg_type = val
                            .get("type")
                            .or_else(|| val.get("op"))
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        match msg_type {
                            "gan_hello_ack" => {
                                let ack: GanHelloAckMsg = match serde_json::from_value(val) {
                                    Ok(a) => a,
                                    Err(err) => {
                                        warn!(%err, "failed to parse gan_hello_ack");
                                        continue;
                                    }
                                };
                                let status_upper = ack.status.trim().to_ascii_uppercase();
                                if status_upper == "QUARANTINED" {
                                    let reason = ack
                                        .message
                                        .unwrap_or_else(|| "node quarantined by SureAugen".to_string());
                                    let _ = ws_tx.send(WsMsg::Close(None)).await;
                                    return SessionOutcome::Quarantined { reason };
                                }

                                if ack.approved || status_upper == "APPROVED" {
                                    info!(
                                        instance_id = %ident.instance_id,
                                        resume_from_seq = ack.resume_from_seq,
                                        "GAN tunnel approved by SureAugen"
                                    );
                                    let first_approval = !approved;
                                    approved = true;
                                    update_status(state, status_key, |s| {
                                        s.connected = true;
                                        s.approved = true;
                                        s.approval_status = "APPROVED".to_string();
                                        s.last_error = None;
                                    });

                                    if first_approval {
                                        if let Some(overflow) = overflow_to_send.take() {
                                            if !overflow.is_empty() {
                                                let chunks = build_chunked_catalog_msgs(
                                                    &ident.instance_id,
                                                    config.tag_prefix.as_deref(),
                                                    state.subscription_hub.current_seq(),
                                                    overflow,
                                                    Vec::new(),
                                                    true,
                                                    GAN_CATALOG_CHUNK_SIZE,
                                                );
                                                for msg in chunks {
                                                    if let Ok(json) = serde_json::to_string(&msg) {
                                                        if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                                            return SessionOutcome::Disconnected {
                                                                was_approved: true,
                                                                reason: format!("failed to send overflow gan_catalog chunk: {err}"),
                                                            };
                                                        }
                                                    }
                                                }
                                            }
                                        }

                                        let (cid, rx) = state.subscription_hub.register_client(256);
                                        state.subscription_hub.subscribe_all(cid);
                                        hub_rx = Some(rx);
                                        _hub_guard = Some(HubClientGuard {
                                            hub: Arc::clone(&state.subscription_hub),
                                            client_id: cid,
                                        });

                                        if ack.resume_from_seq > 0 {
                                            let replay = state
                                                .subscription_hub
                                                .replay_since(ack.resume_from_seq, None);
                                            let frames = encode_replay_frames(&replay.events);
                                            for frame in frames {
                                                if let Err(err) = ws_tx.send(WsMsg::Binary(frame)).await {
                                                    return SessionOutcome::Disconnected {
                                                        was_approved: true,
                                                        reason: format!("failed to send replay frame: {err}"),
                                                    };
                                                }
                                                update_status(state, status_key, |s| {
                                                    s.tx_frames = s.tx_frames.saturating_add(1);
                                                });
                                            }
                                            *last_seq = (*last_seq).max(replay.current_seq);
                                            if replay.gap {
                                                let catalog = build_gan_catalog(state);
                                                catalog_tracker.reset_from(&catalog);
                                                secs_since_catalog = 0;
                                                let chunks = build_chunked_catalog_msgs(
                                                    &ident.instance_id,
                                                    config.tag_prefix.as_deref(),
                                                    replay.current_seq,
                                                    catalog,
                                                    Vec::new(),
                                                    false,
                                                    GAN_CATALOG_CHUNK_SIZE,
                                                );
                                                for msg in chunks {
                                                    if let Ok(json) = serde_json::to_string(&msg) {
                                                        if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                                            return SessionOutcome::Disconnected {
                                                                was_approved: true,
                                                                reason: format!("failed to send gap-recovery gan_catalog: {err}"),
                                                            };
                                                        }
                                                    }
                                                }
                                            }
                                        } else {
                                            *last_seq = (*last_seq).max(state.subscription_hub.current_seq());
                                        }
                                    }
                                } else {
                                    let display_status = if status_upper.is_empty() {
                                        "PENDING_APPROVAL".to_string()
                                    } else {
                                        status_upper
                                    };
                                    info!(
                                        instance_id = %ident.instance_id,
                                        status = %display_status,
                                        message = ?ack.message,
                                        "GAN tunnel awaiting approval; staying connected"
                                    );
                                    update_status(state, status_key, |s| {
                                        s.connected = true;
                                        s.approved = false;
                                        s.approval_status = display_status;
                                        s.last_error = None;
                                    });
                                }
                            }
                            "gan_rpc_req" => {
                                let rpc_req: GanRpcRequestMsg = match serde_json::from_value(val) {
                                    Ok(r) => r,
                                    Err(err) => {
                                        warn!(%err, "failed to parse gan_rpc_req");
                                        continue;
                                    }
                                };
                                if !approved {
                                    let denied = GanRpcResponseMsg {
                                        msg_type: "gan_rpc_res".to_string(),
                                        request_id: rpc_req.request_id,
                                        status: 403,
                                        body: serde_json::json!({
                                            "error": "GAN tunnel not approved"
                                        }),
                                    };
                                    if let Ok(json) = serde_json::to_string(&denied) {
                                        if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                            return SessionOutcome::Disconnected {
                                                was_approved: false,
                                                reason: format!("failed to send 403 gan_rpc_res: {err}"),
                                            };
                                        }
                                    }
                                    continue;
                                }
                                let state_cloned = state.clone();
                                let tx_cloned = ctrl_tx.clone();
                                tokio::spawn(async move {
                                    let (res, refresh_catalog) =
                                        execute_in_process_rpc(state_cloned, rpc_req).await;
                                    let _ = tx_cloned
                                        .send(ControlOut::RpcResponse {
                                            res,
                                            refresh_catalog,
                                        })
                                        .await;
                                });
                            }
                            "gan_catalog_req" => {
                                if approved {
                                    let catalog = build_gan_catalog(state);
                                    catalog_tracker.reset_from(&catalog);
                                    secs_since_catalog = 0;
                                    let chunks = build_chunked_catalog_msgs(
                                        &ident.instance_id,
                                        config.tag_prefix.as_deref(),
                                        state.subscription_hub.current_seq(),
                                        catalog,
                                        Vec::new(),
                                        false,
                                        GAN_CATALOG_CHUNK_SIZE,
                                    );
                                    for msg in chunks {
                                        if let Ok(json) = serde_json::to_string(&msg) {
                                            if let Err(err) = ws_tx.send(WsMsg::Text(json.into())).await {
                                                return SessionOutcome::Disconnected {
                                                    was_approved: approved,
                                                    reason: format!("failed to send requested gan_catalog: {err}"),
                                                };
                                            }
                                        }
                                    }
                                }
                            }
                            "gan_ping" => {
                                let pong = serde_json::json!({
                                    "type": "gan_pong",
                                    "instance_id": ident.instance_id,
                                    "current_seq": state.subscription_hub.current_seq(),
                                });
                                if let Err(err) = ws_tx.send(WsMsg::Text(pong.to_string().into())).await {
                                    return SessionOutcome::Disconnected {
                                        was_approved: approved,
                                        reason: format!("failed to send gan_pong: {err}"),
                                    };
                                }
                            }
                            other => {
                                debug!(msg_type = other, "ignoring unknown GAN control message");
                            }
                        }
                    }
                    Some(Ok(WsMsg::Binary(_))) | Some(Ok(WsMsg::Frame(_))) => {}
                    Some(Err(err)) => {
                        return SessionOutcome::Disconnected {
                            was_approved: approved,
                            reason: format!("WS read error: {err}"),
                        };
                    }
                    None => {
                        return SessionOutcome::Disconnected {
                            was_approved: approved,
                            reason: "WS stream ended".to_string(),
                        };
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::NodeIdentity;
    use crate::state_store::MimiStateStore;
    use suremimi_tag_engine::TagEngine;

    #[test]
    fn normalizes_augen_urls_and_appends_default_gan_path() {
        assert_eq!(
            normalize_augen_ws_url("http://127.0.0.1:8090").unwrap(),
            "ws://127.0.0.1:8090/ws/v1/gan/mimi"
        );
        assert_eq!(
            normalize_augen_ws_url("https://augen.factory.local:8443/").unwrap(),
            "wss://augen.factory.local:8443/ws/v1/gan/mimi"
        );
        assert_eq!(
            normalize_augen_ws_url("ws://10.0.0.5:8090").unwrap(),
            "ws://10.0.0.5:8090/ws/v1/gan/mimi"
        );
        assert_eq!(
            normalize_augen_ws_url("ws://127.0.0.1:8090/ws/v1/gan/mimi").unwrap(),
            "ws://127.0.0.1:8090/ws/v1/gan/mimi"
        );
        assert_eq!(
            normalize_augen_ws_url("http://127.0.0.1:8090?cluster=east").unwrap(),
            "ws://127.0.0.1:8090/ws/v1/gan/mimi?cluster=east"
        );
        assert!(normalize_augen_ws_url("   ").is_err());
        assert!(normalize_augen_ws_url("ftp://example.com").is_err());
    }

    #[test]
    fn node_fingerprint_persists_across_restarts_in_wal_dir() {
        let dir = std::env::temp_dir().join(format!(
            "suremimi-gan-fp-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);

        let identity = NodeIdentity {
            instance_id: "mimi-fp-01".to_string(),
            site: "Plant-A".to_string(),
            workshop: "Paint-1".to_string(),
            ..NodeIdentity::default()
        };

        let store1 = Arc::new(MimiStateStore::new(dir.join("mimi-state.json")));
        let st1 = CollectorState::new(Arc::new(TagEngine::new()))
            .with_identity(identity.clone())
            .with_state_store(store1);
        let fp1 = resolve_or_create_node_fingerprint(&st1);
        assert_eq!(fp1.len(), 64);
        assert!(dir.join(NODE_KEY_FILENAME).exists());

        // Second fresh CollectorState pointing to same wal_dir must produce identical fingerprint
        let store2 = Arc::new(MimiStateStore::new(dir.join("mimi-state.json")));
        let st2 = CollectorState::new(Arc::new(TagEngine::new()))
            .with_identity(identity)
            .with_state_store(store2);
        let fp2 = resolve_or_create_node_fingerprint(&st2);
        assert_eq!(fp1, fp2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn gan_catalog_tracker_emits_zero_frames_on_value_only_changes_and_chunks_deltas() {
        let mk = |id: u32, path: &str, val: f64, unit: &str| GanCatalogItem {
            tag_id: TagId::new(id),
            path: path.to_string(),
            kind: TagKind::Device,
            data_type: DataType::F64,
            unit: unit.to_string(),
            alias: String::new(),
            record_history: true,
            value: TagValue::F64(val),
            quality: Quality::GOOD,
            timestamp_ns: 1_700_000_000_000_000_000,
        };

        let mut tracker = GanCatalogTracker::default();
        let initial = vec![
            mk(1, "Plant/L1/T1", 20.0, "C"),
            mk(2, "Plant/L1/T2", 30.0, "C"),
        ];
        tracker.reset_from(&initial);

        // 1. Live value updates must produce ZERO catalog changes (values stream via 23B binary WS)
        let (changed, removed) = tracker.diff_and_update(vec![
            mk(1, "Plant/L1/T1", 99.5, "C"),
            mk(2, "Plant/L1/T2", 102.3, "C"),
        ]);
        assert!(changed.is_empty());
        assert!(removed.is_empty());

        // 2. Structural change (unit changed on T1, T2 removed, T3/T4/T5 added) emits only deltas
        let (changed, removed) = tracker.diff_and_update(vec![
            mk(1, "Plant/L1/T1", 99.5, "°C"),
            mk(3, "Plant/L1/T3", 1.0, "bar"),
            mk(4, "Plant/L1/T4", 2.0, "bar"),
            mk(5, "Plant/L1/T5", 3.0, "bar"),
        ]);
        assert_eq!(changed.len(), 4);
        assert_eq!(removed, vec!["Plant/L1/T2".to_string()]);

        // 3. Chunk builder splits 4 items into 2 chunks of size 2
        let msgs = build_chunked_catalog_msgs("mimi-01", None, 42, changed, removed, true, 2);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].chunk_index, 0);
        assert_eq!(msgs[0].total_chunks, 2);
        assert!(msgs[0].incremental);
        assert_eq!(msgs[0].catalog.len(), 2);
        assert_eq!(msgs[0].removed_paths, vec!["Plant/L1/T2".to_string()]);
        assert_eq!(msgs[1].chunk_index, 1);
        assert_eq!(msgs[1].catalog.len(), 2);
        assert!(msgs[1].removed_paths.is_empty());
    }
}
