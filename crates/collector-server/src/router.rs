//! Axum HTTP REST API + Binary Delta WebSocket router for `suremimi-collector-server`.

use crate::derived::{
    DerivedTagError, DerivedTagView, PreviewDerivedTagRequest, UpsertDerivedTagRequest,
};
use crate::drivers::{
    DriverView, DynamicDriverError, DynamicDriverSpec, SouthboundWriteError,
    DEFAULT_SOUTHBOUND_WRITE_TIMEOUT,
};
use crate::fanout::{encode_replay_frames, is_wildcard_pattern, wildcard_matches, HubMetrics};
use crate::memory_tags::{
    coerce_json_value, DeclareMemoryTagRequest, MemoryWriteRequest, QualityInput,
    SingleMemoryWrite, TagKind,
};
use crate::prometheus::{render_prometheus_metrics, PROMETHEUS_CONTENT_TYPE};
use crate::runtime_control::{
    apply_runtime_config_update, build_runtime_config_view, export_effective_config,
    get_historian_groups, get_tcp_protocols_view, patch_tags_config, sync_historian_tag_policies,
    test_historian_connection, test_mqtt_from_request, update_historian_groups,
    update_tcp_protocols, HistorianTestRequest, MqttTestRequest, PatchTagsConfigRequest,
    ScanClassesResponse, UpdateHistorianGroupsRequest, UpdateRuntimeConfigRequest,
    UpdateScanClassesRequest, UpdateTcpProtocolsRequest,
};
use crate::scripts::{
    DryRunScriptRequest, ListScriptsResponse, ScriptError, UpsertScriptRequest,
    MAX_SCRIPT_TRIGGER_DEPTH, SCRIPT_LOG_CAPACITY,
};
use crate::state::{CollectorState, InstanceInfoResponse};
use crate::state_store::AppliedSyncRevision;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::BTreeMap;
use suremimi_core_types::{DataType, OntologyObjectTypeConfig, Quality, TagId, TagValue, UdtDefinition, Vtq};
use suremimi_historian::{
    DownsampleMode, HistoryCleanupRequest, HistoryQueryRequest, HistorySink, SanitizerCounters,
    SdtConfig,
};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::{debug, warn};

/// Build the complete SureMimi headless collector Axum [`Router`].
pub fn build_router(state: CollectorState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/metrics", get(prometheus_metrics_handler))
        .route("/metric", get(prometheus_metrics_handler))
        .route("/api/v1/instance", get(instance_handler))
        .route("/api/v1/metrics", get(metrics_handler))
        .route(
            "/api/v1/drivers",
            get(list_drivers_handler).post(upsert_driver_handler),
        )
        .route("/api/v1/drivers/{*id}", delete(delete_driver_handler))
        .route("/api/v1/historian/stats", get(historian_stats_handler))
        .route("/api/v1/historian/query", get(historian_query_handler))
        .route("/api/v1/historian/test", post(historian_test_handler))
        .route(
            "/api/v1/historian/groups",
            get(get_historian_groups_handler).put(put_historian_groups_handler),
        )
        .route("/api/v1/historian/cleanup", post(historian_cleanup_handler))
        .route("/api/v1/mqtt/test", post(mqtt_test_handler))
        .route(
            "/api/v1/runtime/config",
            get(get_runtime_config_handler).put(put_runtime_config_handler),
        )
        .route(
            "/api/v1/tcp-protocols",
            get(get_tcp_protocols_handler).put(put_tcp_protocols_handler),
        )
        .route(
            "/api/v1/scan-classes",
            get(get_scan_classes_handler).put(put_scan_classes_handler),
        )
        .route("/api/v1/config/reload", post(config_reload_handler))
        .route("/api/v1/config/export", get(config_export_handler))
        // SureCore Control Plane sync receiver
        .route("/api/v1/sync/apply", post(sync_apply_handler))
        .route("/api/v1/sync/status", get(sync_status_handler))
        // Tags read, write, config & browse
        .route("/api/v1/tags", get(list_tags_handler))
        .route("/api/v1/tags/read", post(read_tags_handler))
        .route("/api/v1/tags/write", post(write_tag_handler))
        .route("/api/v1/tags/config", patch(patch_tags_config_handler))
        .route("/api/v1/tags/{*id}", get(get_tag_handler))
        // Script Memory Tags
        .route(
            "/api/v1/memory-tags",
            get(list_memory_tags_handler).post(declare_memory_tag_handler),
        )
        .route("/api/v1/memory-tags/write", post(write_memory_tags_handler))
        .route("/api/v1/memory-tags/{*path}", delete(delete_memory_tag_handler))
        // Derived Tags / Secondary Tag Configs (both canonical & alias routes)
        .route(
            "/api/v1/derived-tags",
            get(list_derived_tags_handler).post(upsert_derived_tag_handler),
        )
        .route(
            "/api/v1/derived-tags/preview",
            post(preview_derived_tag_handler),
        )
        .route(
            "/api/v1/derived-tags/{id}",
            delete(delete_derived_tag_handler),
        )
        .route(
            "/api/v1/tag-configs",
            get(list_tag_configs_handler).post(upsert_derived_tag_handler),
        )
        .route(
            "/api/v1/tag-configs/preview",
            post(preview_derived_tag_handler),
        )
        .route(
            "/api/v1/tag-configs/{id}",
            delete(delete_derived_tag_handler),
        )
        // Unified Ontology OT Data Contracts (UDTs derived directly from plant ontology)
        .route("/api/v1/ontology", get(list_ontology_handler))
        .route(
            "/api/v1/ontology/{id}",
            put(upsert_ontology_handler).delete(delete_ontology_handler),
        )
        .route(
            "/api/v1/ontology/{id}/instantiate",
            post(instantiate_ontology_handler),
        )
        // Managed Python Script Engine (static routes before `{id}`)
        .route(
            "/api/v1/scripts",
            get(list_scripts_handler).post(upsert_script_handler),
        )
        .route(
            "/api/v1/scripts/worker/status",
            get(script_worker_status_handler),
        )
        .route(
            "/api/v1/scripts/worker/restart",
            post(script_worker_restart_handler),
        )
        .route(
            "/api/v1/scripts/dry-run",
            post(dry_run_scratch_script_handler),
        )
        .route(
            "/api/v1/scripts/{id}",
            get(get_script_handler).delete(delete_script_handler),
        )
        .route("/api/v1/scripts/{id}/enable", post(enable_script_handler))
        .route("/api/v1/scripts/{id}/disable", post(disable_script_handler))
        .route("/api/v1/scripts/{id}/dry-run", post(dry_run_script_handler))
        .route("/api/v1/scripts/{id}/logs", get(get_script_logs_handler))
        // Loopback Python Sidecar Worker WebSocket (token-authenticated)
        .route("/ws/v1/worker", get(ws_worker_handler))
        // Binary Delta WebSocket (`8B "SA" + 23B/Δ`), with `/ws/tags` compat alias
        .route("/ws/v1/tags", get(ws_tags_handler))
        .route("/ws/tags", get(ws_tags_handler))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            api_auth_middleware,
        ))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let query = query?;
    for pair in query.split('&') {
        let (k, v) = pair.split_once('=')?;
        if k == key && !v.is_empty() {
            return Some(v.to_string());
        }
    }
    None
}

async fn api_auth_middleware(
    State(state): State<CollectorState>,
    request: Request,
    next: Next,
) -> Response {
    if !state.has_api_token() || request.method() == Method::OPTIONS {
        return next.run(request).await;
    }

    let path = request.uri().path();
    // `/health` stays open for container/orchestrator liveness probes;
    // `/ws/v1/worker` enforces its own dedicated 256-bit `X-Worker-Token`.
    if path == "/health" || path == "/ws/v1/worker" {
        return next.run(request).await;
    }

    let headers = request.headers();

    // 1. Allow the local managed Python sidecar worker authenticated with its dedicated worker token.
    if let Some(worker_tok) = headers
        .get("x-worker-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if state.script_manager.verify_worker_token(worker_tok) {
            return next.run(request).await;
        }
    }

    // 2. Check `Authorization: Bearer <token>`, `X-API-Key: <token>`, or `?token=<token>`.
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .strip_prefix("Bearer ")
                .or_else(|| trimmed.strip_prefix("bearer "))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .or_else(|| extract_query_param(request.uri().query(), "token"));

    if presented
        .as_deref()
        .is_some_and(|tok| state.verify_api_token(tok))
    {
        return next.run(request).await;
    }

    api_error(
        StatusCode::UNAUTHORIZED,
        "missing or invalid API token (provide `Authorization: Bearer <token>`, `X-API-Key`, or `?token=`)",
    )
}

#[derive(Serialize)]
struct ApiErrorBody {
    error: String,
}

fn api_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(ApiErrorBody { error: msg.into() })).into_response()
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

// ---------------------------------------------------------------------------
// Health, Metrics & Historian Stats
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthHistorianSummary {
    pub enabled: bool,
    pub wal_pending_frames: u64,
    pub wal_segment_count: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HealthResponse {
    pub status: String,
    pub service: String,
    pub version: String,
    pub instance_id: String,
    pub display_name: String,
    pub role: String,
    pub site: String,
    pub workshop: String,
    pub bind_addr: String,
    pub ws_endpoint: String,
    pub tags_endpoint: String,
    pub uptime_ms: i64,
    pub uptime_secs: u64,
    pub tag_count: usize,
    pub device_tag_count: usize,
    pub memory_tag_count: usize,
    pub derived_tag_count: usize,
    pub secondary_rule_count: usize,
    pub driver_count: usize,
    pub active_ws_clients: usize,
    pub historian_records_saved: u64,
    pub historian: HealthHistorianSummary,
}

async fn instance_handler(State(state): State<CollectorState>) -> Json<InstanceInfoResponse> {
    Json(state.instance_info())
}

async fn prometheus_metrics_handler(State(state): State<CollectorState>) -> Response {
    let body = render_prometheus_metrics(&state);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)],
        body,
    )
        .into_response()
}

async fn health_handler(State(state): State<CollectorState>) -> Json<HealthResponse> {
    let now_ms = Utc::now().timestamp_millis();
    let uptime_ms = now_ms.saturating_sub(state.started_at_ms);
    let (device_tag_count, memory_tag_count, derived_tag_count) = state.tag_kind_counts();
    let total_tags = device_tag_count + memory_tag_count + derived_tag_count;
    let historian_records_saved = state.historian_records_saved();
    let historian = if let Some(hist) = state.active_historian() {
        let m = hist.metrics();
        HealthHistorianSummary {
            enabled: true,
            wal_pending_frames: m.wal.pending_frames,
            wal_segment_count: m.wal.segment_count,
        }
    } else {
        HealthHistorianSummary {
            enabled: false,
            wal_pending_frames: 0,
            wal_segment_count: 0,
        }
    };
    let ident = state.identity_snapshot();

    Json(HealthResponse {
        status: "ok".to_string(),
        service: "suremimi-collector".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        instance_id: ident.instance_id,
        display_name: ident.display_name,
        role: ident.role,
        site: ident.site,
        workshop: ident.workshop,
        bind_addr: ident.bind_addr,
        ws_endpoint: "/ws/v1/tags".to_string(),
        tags_endpoint: "/api/v1/tags".to_string(),
        uptime_ms,
        uptime_secs: uptime_ms.max(0) as u64 / 1000,
        tag_count: total_tags,
        device_tag_count,
        memory_tag_count,
        derived_tag_count,
        secondary_rule_count: state.derived_engine.rule_count(),
        driver_count: state.effective_driver_count(),
        active_ws_clients: state.subscription_hub.metrics().active_clients,
        historian_records_saved,
        historian,
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetricsResponse {
    pub total_tags: usize,
    pub tag_count: usize,
    pub device_tags: usize,
    pub memory_tags: usize,
    pub derived_tags: usize,
    pub secondary_config_rules: usize,
    pub driver_count: usize,
    pub total_writes: u64,
    pub total_cov: u64,
    pub delta_throughput_per_sec: f64,
    pub engine_memory_bytes: usize,
    pub ws_clients: usize,
    pub ws_hub: HubMetrics,
}

async fn metrics_handler(State(state): State<CollectorState>) -> Json<MetricsResponse> {
    let mem = state.tag_engine.memory_stats();
    let (device_tags, memory_tags, derived_tags) = state.tag_kind_counts();
    let total_tags = device_tags + memory_tags + derived_tags;
    let total_cov = state.tag_engine.total_cov();
    let uptime_secs = ((Utc::now().timestamp_millis() - state.started_at_ms).max(1) as f64) / 1000.0;
    let delta_throughput_per_sec = ((total_cov as f64 / uptime_secs) * 100.0).round() / 100.0;
    let ws_hub = state.subscription_hub.metrics();

    Json(MetricsResponse {
        total_tags,
        tag_count: total_tags,
        device_tags,
        memory_tags,
        derived_tags,
        secondary_config_rules: state.derived_engine.rule_count(),
        driver_count: state.effective_driver_count(),
        total_writes: state.tag_engine.total_writes(),
        total_cov,
        delta_throughput_per_sec,
        engine_memory_bytes: mem.total_bytes(),
        ws_clients: ws_hub.active_clients,
        ws_hub,
    })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistorianStatsResponse {
    pub enabled: bool,
    pub sink: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_target: Option<String>,
    pub points_ingested: u64,
    pub points_archived: u64,
    pub compression_ratio: f64,
    pub wal_pending_bytes: u64,
    pub sink_writes: u64,
    pub sink_failures: u64,
    pub wal_pending_frames: u64,
    pub wal_segment_count: usize,
    #[serde(default)]
    pub sanitizer: SanitizerCounters,
}

async fn historian_stats_handler(
    State(state): State<CollectorState>,
) -> Json<HistorianStatsResponse> {
    let (sink, sink_target) = state.historian_sink_meta();
    if let Some(hist) = state.active_historian() {
        let m = hist.metrics();
        let wal_pending_bytes = if m.wal.pending_frames > 0 {
            m.wal.total_bytes
        } else {
            0
        };
        let compression_ratio = if m.ingested_points > 0 {
            ((m.archived_points as f64 / m.ingested_points as f64) * 10_000.0).round() / 10_000.0
        } else {
            0.0
        };
        Json(HistorianStatsResponse {
            enabled: true,
            sink,
            sink_target,
            points_ingested: m.ingested_points,
            points_archived: m.archived_points,
            compression_ratio,
            wal_pending_bytes,
            sink_writes: m.delivered_points,
            sink_failures: m.failed_batches,
            wal_pending_frames: m.wal.pending_frames,
            wal_segment_count: m.wal.segment_count,
            sanitizer: m.sanitizer,
        })
    } else {
        Json(HistorianStatsResponse {
            enabled: false,
            sink: "disabled".to_string(),
            sink_target: None,
            points_ingested: 0,
            points_archived: 0,
            compression_ratio: 0.0,
            wal_pending_bytes: 0,
            sink_writes: 0,
            sink_failures: 0,
            wal_pending_frames: 0,
            wal_segment_count: 0,
            sanitizer: SanitizerCounters::default(),
        })
    }
}

// ---------------------------------------------------------------------------
// Historian Time-Range Query & Live Southbound Drivers
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct HistorianQueryParams {
    #[serde(default, rename = "tagPath", alias = "tag", alias = "tag_path")]
    tag_path: Option<String>,
    #[serde(default, rename = "fromMs", alias = "from_ms")]
    from_ms: Option<i64>,
    #[serde(default, rename = "toMs", alias = "to_ms")]
    to_ms: Option<i64>,
    #[serde(default = "default_historian_limit")]
    limit: usize,
    #[serde(default)]
    downsample: Option<String>,
    #[serde(default, rename = "bucketMs", alias = "bucket_ms")]
    bucket_ms: Option<u64>,
    #[serde(default)]
    source: Option<String>,
}

fn default_historian_limit() -> usize {
    500
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorianQueryPoint {
    pub timestamp_ms: i64,
    pub value: TagValue,
    pub quality: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistorianQueryResponse {
    pub tag_path: String,
    pub tag_id: Option<u32>,
    pub sink: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_target: Option<String>,
    pub query_source: String,
    pub downsample: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub count: usize,
    pub points: Vec<HistorianQueryPoint>,
}

async fn config_reload_handler(State(state): State<CollectorState>) -> Response {
    let Some(reloader) = state.config_reloader.as_ref() else {
        return api_error(
            StatusCode::NOT_IMPLEMENTED,
            "YAML hot-reload is unavailable (start `suremimi serve --config-dir <dir>` to enable)",
        );
    };
    match reloader.reload().await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, format!("config reload failed: {err}")),
    }
}

async fn historian_query_handler(
    State(state): State<CollectorState>,
    Query(query): Query<HistorianQueryParams>,
) -> Response {
    let tag_path = query
        .tag_path
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    if tag_path.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "query parameter `tagPath` (or `tag`) is required",
        );
    }

    let downsample = match query.downsample.as_deref() {
        Some(raw) if !raw.trim().is_empty() => match DownsampleMode::parse(Some(raw)) {
            Some(mode) => mode,
            None => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "invalid `downsample` mode `{raw}`: expected none | lttb | bucket_avg | bucket_min_max"
                    ),
                );
            }
        },
        _ => DownsampleMode::None,
    };

    let prefer_cache = matches!(
        query
            .source
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("cache") | Some("memory") | Some("memory_cache")
    );

    let limit = query.limit.clamp(1, 10_000);
    let looked_up_id = state.tag_engine.lookup(&tag_path);
    let data_type = looked_up_id.and_then(|id| state.tag_engine.tag_data_type(id));

    let req = HistoryQueryRequest {
        tag_path: tag_path.clone(),
        data_type,
        from_ms: query.from_ms,
        to_ms: query.to_ms,
        limit,
        downsample,
        bucket_ms: query.bucket_ms,
    };

    let (sink, sink_target) = state.historian_sink_meta();
    let active_reader = state.active_history_reader();
    let active_mem = state.active_history_sink();
    let (raw_points, query_source, note) = if let Some(reader) = active_reader.as_ref() {
        reader.query_with_source(&req, prefer_cache).await
    } else if let Some(mem) = active_mem.as_ref() {
        let pts = mem.query_history(&req).await.unwrap_or_default();
        let is_external_tsdb = sink != "memory";
        let qsrc = if is_external_tsdb {
            "memory_cache".to_string()
        } else {
            "memory".to_string()
        };
        (pts, qsrc, None)
    } else {
        (Vec::new(), "none".to_string(), None)
    };

    let tag_id = looked_up_id
        .map(|id| id.raw())
        .or_else(|| raw_points.first().map(|pt| pt.tag_id.raw()));

    let points: Vec<HistorianQueryPoint> = raw_points
        .into_iter()
        .map(|pt| HistorianQueryPoint {
            timestamp_ms: pt.timestamp_ns.div_euclid(1_000_000),
            value: pt.value,
            quality: pt.quality.to_string(),
        })
        .collect();

    (
        StatusCode::OK,
        Json(HistorianQueryResponse {
            tag_path,
            tag_id,
            sink,
            sink_target,
            query_source,
            downsample: downsample.as_str().to_string(),
            note,
            count: points.len(),
            points,
        }),
    )
        .into_response()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListDriversResponse {
    pub drivers: Vec<DriverView>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeleteDriverResponse {
    pub deleted: bool,
    pub id: String,
}

async fn list_drivers_handler(
    State(state): State<CollectorState>,
) -> Json<ListDriversResponse> {
    Json(ListDriversResponse {
        drivers: state.list_drivers(),
    })
}

async fn upsert_driver_handler(
    State(state): State<CollectorState>,
    Json(spec): Json<DynamicDriverSpec>,
) -> Response {
    match state.upsert_dynamic_driver(spec).await {
        Ok(view) => (StatusCode::OK, Json(view)).into_response(),
        Err(DynamicDriverError::Validation(msg)) => api_error(StatusCode::BAD_REQUEST, msg),
        Err(DynamicDriverError::TagEngine(msg)) => {
            api_error(StatusCode::INTERNAL_SERVER_ERROR, msg)
        }
    }
}

async fn delete_driver_handler(
    State(state): State<CollectorState>,
    Path(raw_id): Path<String>,
) -> Response {
    let id = raw_id.trim_start_matches('/').trim().to_string();
    if id.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "driver `id` cannot be empty");
    }
    match state.delete_dynamic_driver(&id).await {
        Some(removed) => (
            StatusCode::OK,
            Json(DeleteDriverResponse {
                deleted: true,
                id: removed.id,
            }),
        )
            .into_response(),
        None => api_error(
            StatusCode::NOT_FOUND,
            format!("dynamic driver `{id}` not found"),
        ),
    }
}

// ---------------------------------------------------------------------------
// SureCore Control-Plane Sync Receiver (`POST /api/v1/sync/apply`, `GET /api/v1/sync/status`)
// ---------------------------------------------------------------------------

fn default_manifest_revision() -> serde_json::Value {
    serde_json::Value::String("0".to_string())
}

fn deserialize_opt_string_or_num<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let val = Option::<serde_json::Value>::deserialize(deserializer)?;
    match val {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(s)) => Ok(Some(s)),
        Some(serde_json::Value::Number(n)) => Ok(Some(n.to_string())),
        Some(other) => Ok(Some(other.to_string())),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncApplyRequest {
    #[serde(
        default,
        alias = "sync_id",
        deserialize_with = "deserialize_opt_string_or_num"
    )]
    pub sync_id: Option<String>,
    pub scope: String,
    #[serde(default = "default_manifest_revision", alias = "manifest_revision")]
    pub manifest_revision: serde_json::Value,
    #[serde(default, alias = "dry_run")]
    pub dry_run: bool,
    #[serde(default)]
    pub snapshot: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncApplyResponse {
    pub ok: bool,
    pub applied: bool,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub instance_id: String,
    pub scope: String,
    pub applied_revision: serde_json::Value,
    pub dry_run: bool,
    pub message: String,
}

fn is_supported_sync_scope(scope: &str) -> bool {
    matches!(
        scope.trim().to_ascii_lowercase().as_str(),
        "tags"
            | "tag_config"
            | "tag_configs"
            | "tag-configs"
            | "memory_tags"
            | "memory-tags"
            | "derived_tags"
            | "derived-tags"
            | "derived_rules"
            | "derived-rules"
            | "runtime"
            | "historian"
            | "mqtt"
            | "collector"
            | "mimi"
            | "all"
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatusResponse {
    pub instance_id: String,
    pub applied_revisions: BTreeMap<String, AppliedSyncRevision>,
}

async fn sync_apply_handler(
    State(state): State<CollectorState>,
    Json(req): Json<SyncApplyRequest>,
) -> Response {
    let scope = req.scope.trim().to_string();
    if scope.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "sync `scope` cannot be empty");
    }

    let sync_id = req.sync_id.unwrap_or_default();

    if !is_supported_sync_scope(&scope) {
        let reason = format!(
            "scope `{scope}` is not handled by SureMimi collector nodes; supported scopes: tags, memory_tags, derived_tags, derived_rules, tag_configs, runtime, historian, mqtt, collector, all"
        );
        warn!(
            scope = %scope,
            sync_id = %sync_id,
            dry_run = req.dry_run,
            %reason,
            "ignoring unsupported control-plane sync scope"
        );
        return (
            StatusCode::OK,
            Json(SyncApplyResponse {
                ok: true,
                applied: false,
                status: "unsupported_scope".to_string(),
                reason: Some(reason.clone()),
                instance_id: state.identity_snapshot().instance_id,
                scope: scope.clone(),
                applied_revision: req.manifest_revision,
                dry_run: req.dry_run,
                message: format!("unsupported_scope: {reason}"),
            }),
        )
            .into_response();
    }
    let mut mem_applied = 0usize;
    let mut derived_applied = 0usize;

    // Optionally apply declarative memoryTags / derivedTags sections bundled inside `snapshot`.
    if let Some(serde_json::Value::Object(obj)) = &req.snapshot {
        let mem_val = obj.get("memoryTags").or_else(|| obj.get("memory_tags"));
        if let Some(mv) = mem_val {
            match serde_json::from_value::<Vec<DeclareMemoryTagRequest>>(mv.clone()) {
                Ok(items) => {
                    if req.dry_run {
                        mem_applied = items.len();
                    } else {
                        for item in items {
                            let path = item.path.trim().to_string();
                            if path.is_empty() {
                                continue;
                            }
                            if let Ok((tag_id, is_new)) = state.tag_engine.register_memory_tag(
                                &path,
                                item.data_type,
                                item.record_history,
                            ) {
                                if let (Some(dev), Some(hist)) =
                                    (item.sdt_deviation, state.active_historian())
                                {
                                    hist.configure_tag_sdt(
                                        tag_id,
                                        SdtConfig {
                                            comp_dev: dev,
                                            ..SdtConfig::default()
                                        },
                                    );
                                }
                                state.memory_tags.upsert(
                                    tag_id,
                                    path.clone(),
                                    TagKind::Memory,
                                    item.data_type,
                                    item.alias,
                                    item.unit,
                                    item.description,
                                    item.record_history,
                                    item.sdt_deviation,
                                );
                                state.subscription_hub.notify_tag_registered(tag_id, &path);
                                if let Some(init_val) = item.initial_value {
                                    if is_new || !state.tag_engine.is_initialized(tag_id) {
                                        if let Ok(coerced) =
                                            coerce_json_value(&init_val, item.data_type)
                                        {
                                            let _ = state.tag_engine.write_value(
                                                tag_id,
                                                &coerced,
                                                now_ns(),
                                                Quality::GOOD,
                                            );
                                            state.memory_tags.record_write(tag_id);
                                        }
                                    }
                                }
                                mem_applied += 1;
                            }
                        }
                    }
                }
                Err(err) => {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid snapshot.memoryTags payload: {err}"),
                    );
                }
            }
        }

        let der_val = obj
            .get("derivedTags")
            .or_else(|| obj.get("derived_tags"))
            .or_else(|| obj.get("derivedRules"))
            .or_else(|| obj.get("derived_rules"));
        if let Some(dv) = der_val {
            match serde_json::from_value::<Vec<UpsertDerivedTagRequest>>(dv.clone()) {
                Ok(rules) => {
                    if req.dry_run {
                        derived_applied = rules.len();
                    } else {
                        for rule in rules {
                            if let Some(tp) =
                                rule.target_path.as_deref().map(str::trim).filter(|s| !s.is_empty())
                            {
                                if let Err(err) = state.script_manager.validate_rust_derived_rule_dag(
                                    rule.id.trim(),
                                    rule.source_path.trim(),
                                    tp,
                                    rule.enabled,
                                    &state.derived_engine,
                                ) {
                                    return api_error(
                                        StatusCode::BAD_REQUEST,
                                        format!("failed to apply derived rule from sync snapshot: {err}"),
                                    );
                                }
                            }
                            let active_hist = state.active_historian();
                            if let Err(err) = state.derived_engine.upsert_rule_with_hub(
                                rule,
                                &state.tag_engine,
                                &state.memory_tags,
                                active_hist.as_deref(),
                                Some(&state.subscription_hub),
                            ) {
                                return api_error(
                                    StatusCode::BAD_REQUEST,
                                    format!("failed to apply derived rule from sync snapshot: {err}"),
                                );
                            }
                            derived_applied += 1;
                        }
                    }
                }
                Err(err) => {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid snapshot.derivedTags payload: {err}"),
                    );
                }
            }
        }

        // Optionally apply declarative runtime / historian / mqtt block bundled inside `snapshot`.
        if let Some(rt_val) = obj.get("runtime") {
            match serde_json::from_value::<UpdateRuntimeConfigRequest>(rt_val.clone()) {
                Ok(rt_req) => {
                    if !req.dry_run {
                        if let Err(err) = apply_runtime_config_update(&state, rt_req).await {
                            return api_error(
                                StatusCode::BAD_REQUEST,
                                format!("failed to apply runtime config from sync snapshot: {err}"),
                            );
                        }
                    }
                }
                Err(err) => {
                    return api_error(
                        StatusCode::BAD_REQUEST,
                        format!("invalid snapshot.runtime payload: {err}"),
                    );
                }
            }
        }
    }

    let message = if req.dry_run {
        format!(
            "dry-run validated sync for scope `{scope}` (memory_tags={mem_applied}, derived_rules={derived_applied})"
        )
    } else {
        state.record_applied_revision(AppliedSyncRevision {
            scope: scope.clone(),
            manifest_revision: req.manifest_revision.clone(),
            sync_id,
            applied_at_ms: Utc::now().timestamp_millis(),
        });
        state.persist_state();
        format!(
            "applied sync manifest for scope `{scope}` (memory_tags={mem_applied}, derived_rules={derived_applied})"
        )
    };

    (
        StatusCode::OK,
        Json(SyncApplyResponse {
            ok: true,
            applied: !req.dry_run,
            status: if req.dry_run {
                "dry_run".to_string()
            } else {
                "applied".to_string()
            },
            reason: None,
            instance_id: state.identity_snapshot().instance_id,
            scope,
            applied_revision: req.manifest_revision,
            dry_run: req.dry_run,
            message,
        }),
    )
        .into_response()
}

async fn sync_status_handler(State(state): State<CollectorState>) -> Json<SyncStatusResponse> {
    Json(SyncStatusResponse {
        instance_id: state.identity_snapshot().instance_id,
        applied_revisions: state.applied_revisions_snapshot(),
    })
}

// ---------------------------------------------------------------------------
// Tag Browse & Read Endpoints
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListTagsQuery {
    #[serde(default)]
    prefix: String,
    #[serde(default = "default_tags_limit")]
    limit: usize,
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_kind_all")]
    kind: String,
}

fn default_tags_limit() -> usize {
    200
}

fn default_kind_all() -> String {
    "all".to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TagEntry {
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub instance_id: String,
    pub data_type: DataType,
    pub value: TagValue,
    pub quality: Quality,
    pub timestamp_ns: i64,
    pub version: u32,
    pub unit: String,
    pub alias: String,
    pub description: String,
    pub record_history: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListTagsResponse {
    pub tags: Vec<TagEntry>,
    #[serde(default)]
    pub total: usize,
    #[serde(default)]
    pub offset: usize,
    #[serde(default)]
    pub limit: usize,
    #[serde(default)]
    pub has_more: bool,
}

pub(crate) fn resolve_tag_unit_and_alias(
    state: &CollectorState,
    tag_id: TagId,
    mem_meta: Option<&crate::memory_tags::MemoryTagMeta>,
) -> (String, String) {
    let override_meta = state.derived_engine.in_place_override(tag_id);
    let unit = override_meta
        .as_ref()
        .filter(|o| !o.unit.is_empty())
        .map(|o| o.unit.clone())
        .or_else(|| {
            mem_meta
                .filter(|m| !m.unit.is_empty())
                .map(|m| m.unit.clone())
        })
        .or_else(|| state.driver_manager.tag_unit(tag_id))
        .unwrap_or_default();
    let alias = override_meta
        .as_ref()
        .filter(|o| !o.alias.is_empty())
        .map(|o| o.alias.clone())
        .or_else(|| {
            mem_meta
                .filter(|m| !m.alias.is_empty())
                .map(|m| m.alias.clone())
        })
        .unwrap_or_default();
    (unit, alias)
}

fn build_tag_entry(state: &CollectorState, tag_id: TagId, path: String) -> Option<TagEntry> {
    let mem_meta = state.memory_tags.get_by_id(tag_id);
    if let Some(m) = &mem_meta {
        if m.disabled {
            return None;
        }
    }
    let kind = mem_meta
        .as_ref()
        .map(|m| m.kind)
        .unwrap_or(TagKind::Device);
    let (data_type, value, quality, timestamp_ns, version) = match state.tag_engine.read(tag_id) {
        Some(vtq) => (
            vtq.value.data_type(),
            vtq.value,
            vtq.quality,
            vtq.timestamp_ns,
            vtq.version,
        ),
        None => (
            mem_meta
                .as_ref()
                .map(|m| m.data_type)
                .unwrap_or(DataType::Null),
            TagValue::Null,
            Quality::UNCERTAIN_INITIAL,
            0,
            0,
        ),
    };

    let (unit, alias) = resolve_tag_unit_and_alias(state, tag_id, mem_meta.as_ref());
    let description = mem_meta
        .as_ref()
        .map(|m| m.description.clone())
        .unwrap_or_default();
    let record_history = state.tag_engine.is_history_enabled(tag_id);

    Some(TagEntry {
        tag_id,
        path,
        kind,
        instance_id: state.identity_snapshot().instance_id,
        data_type,
        value,
        quality,
        timestamp_ns,
        version,
        unit,
        alias,
        description,
        record_history,
    })
}

async fn list_tags_handler(
    State(state): State<CollectorState>,
    Query(query): Query<ListTagsQuery>,
) -> Response {
    let kind_filter = match query.kind.trim().to_ascii_lowercase().as_str() {
        "" | "all" => None,
        "device" => Some(TagKind::Device),
        "memory" => Some(TagKind::Memory),
        "derived" => Some(TagKind::Derived),
        other => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("invalid kind filter `{other}`: expected all|device|memory|derived"),
            )
        }
    };

    let limit = query.limit.clamp(1, 10_000);
    let offset = query.offset;
    let total_registered = state.tag_engine.tag_count();
    let matches = state
        .tag_engine
        .browse_prefix(&query.prefix, total_registered.max(limit));

    let mut total = 0usize;
    let mut tags = Vec::with_capacity(limit.min(matches.len()));
    for (tag_id, path) in matches {
        let mem_meta = state.memory_tags.get_by_id(tag_id);
        if mem_meta.as_ref().is_some_and(|m| m.disabled) {
            continue;
        }
        let kind = mem_meta
            .as_ref()
            .map(|m| m.kind)
            .unwrap_or(TagKind::Device);
        if kind_filter.is_some_and(|k| kind != k) {
            continue;
        }
        if total >= offset && tags.len() < limit {
            if let Some(entry) = build_tag_entry(&state, tag_id, path) {
                tags.push(entry);
            }
        }
        total += 1;
    }

    let has_more = offset.saturating_add(tags.len()) < total;
    (
        StatusCode::OK,
        Json(ListTagsResponse {
            tags,
            total,
            offset,
            limit,
            has_more,
        }),
    )
        .into_response()
}

async fn get_tag_handler(
    State(state): State<CollectorState>,
    Path(raw_id): Path<String>,
) -> Response {
    let id_str = raw_id.trim_start_matches('/');
    let tag_id = if let Ok(raw) = id_str.parse::<u32>() {
        TagId::new(raw)
    } else if let Some(found) = state.tag_engine.lookup(id_str) {
        found
    } else {
        return api_error(StatusCode::NOT_FOUND, format!("tag `{id_str}` not found"));
    };

    let Some(path) = state.tag_engine.resolve(tag_id) else {
        return api_error(StatusCode::NOT_FOUND, format!("tag `{id_str}` not found"));
    };

    match build_tag_entry(&state, tag_id, path) {
        Some(entry) => (StatusCode::OK, Json(entry)).into_response(),
        None => api_error(StatusCode::NOT_FOUND, format!("tag `{id_str}` is disabled")),
    }
}

#[derive(Deserialize)]
pub struct ReadTagsRequest {
    pub paths: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TagSnapshotItem {
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub instance_id: String,
    pub vtq: Option<Vtq>,
    pub unit: String,
    pub alias: String,
}

async fn read_tags_handler(
    State(state): State<CollectorState>,
    Json(req): Json<ReadTagsRequest>,
) -> Json<Vec<TagSnapshotItem>> {
    let mut out = Vec::with_capacity(req.paths.len());
    for path in req.paths {
        if let Some(tag_id) = state.tag_engine.lookup(&path) {
            let mem_meta = state.memory_tags.get_by_id(tag_id);
            if mem_meta.as_ref().map(|m| m.disabled).unwrap_or(false) {
                continue;
            }
            let kind = mem_meta
                .as_ref()
                .map(|m| m.kind)
                .unwrap_or(TagKind::Device);
            let (unit, alias) = resolve_tag_unit_and_alias(&state, tag_id, mem_meta.as_ref());
            let vtq = state.tag_engine.read(tag_id);
            out.push(TagSnapshotItem {
                tag_id,
                path,
                kind,
                instance_id: state.identity_snapshot().instance_id,
                vtq,
                unit,
                alias,
            });
        }
    }
    Json(out)
}

#[derive(Clone, Debug, Deserialize)]
pub struct WriteTagRequest {
    pub path: String,
    pub value: serde_json::Value,
    #[serde(default)]
    pub quality: Option<QualityInput>,
    #[serde(default)]
    pub timestamp_ns: Option<i64>,
    #[serde(default)]
    pub origin: Option<String>,
    #[serde(default)]
    pub trigger_depth: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WriteTagResponse {
    pub ok: bool,
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub value: TagValue,
    pub quality: Quality,
    pub timestamp_ns: i64,
    pub cov_emitted: bool,
    #[serde(default)]
    pub southbound_written: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_latency_ms: Option<u64>,
}

fn tag_value_to_json(val: &TagValue) -> serde_json::Value {
    match val {
        TagValue::Null => serde_json::Value::Null,
        TagValue::Bool(b) => serde_json::Value::Bool(*b),
        TagValue::I32(i) => serde_json::Value::from(*i),
        TagValue::I64(i) => serde_json::Value::from(*i),
        TagValue::F32(f) => {
            if f.is_finite() && f.fract() == 0.0 && *f >= (i32::MIN as f32) && *f < (i32::MAX as f32) {
                serde_json::Value::from(*f as i64)
            } else {
                serde_json::Number::from_f64(f64::from(*f))
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            }
        }
        TagValue::F64(f) => {
            if f.is_finite() && f.fract() == 0.0 && *f >= (i64::MIN as f64) && *f < (i64::MAX as f64) {
                serde_json::Value::from(*f as i64)
            } else {
                serde_json::Number::from_f64(*f)
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            }
        }
        TagValue::Str(s) => serde_json::Value::String(s.to_string()),
    }
}

async fn write_tag_handler(
    State(state): State<CollectorState>,
    Json(req): Json<WriteTagRequest>,
) -> Response {
    if state.is_read_only() {
        return api_error(
            StatusCode::FORBIDDEN,
            "southbound tag writes are disabled (--read-only mode)",
        );
    }

    if req.trigger_depth > MAX_SCRIPT_TRIGGER_DEPTH {
        return api_error(
            StatusCode::CONFLICT,
            "script trigger depth exceeded maximum (4); potential feedback loop blocked",
        );
    }

    let path = req.path.trim().to_string();
    if path.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "tag `path` cannot be empty");
    }

    let Some(tag_id) = state.tag_engine.lookup(&path) else {
        return api_error(StatusCode::NOT_FOUND, format!("tag `{path}` not found"));
    };

    let mem_meta = state.memory_tags.get_by_id(tag_id);
    if mem_meta.as_ref().map(|m| m.disabled).unwrap_or(false) {
        return api_error(StatusCode::NOT_FOUND, format!("tag `{path}` is disabled"));
    }

    let kind = mem_meta
        .as_ref()
        .map(|m| m.kind)
        .unwrap_or(TagKind::Device);

    let target_dt = mem_meta
        .as_ref()
        .map(|m| m.data_type)
        .or_else(|| state.tag_engine.tag_data_type(tag_id))
        .unwrap_or(DataType::F64);

    let quality = match req.quality {
        Some(q) => match q.to_quality() {
            Ok(parsed) => parsed,
            Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
        },
        None => Quality::GOOD,
    };

    let coerced = match coerce_json_value(&req.value, target_dt) {
        Ok(v) => v,
        Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
    };

    // If this tag is bound to a real southbound PLC driver, execute physical `driver.write_node()`
    // FIRST before mutating `TagEngine` so memory state never diverges from the PLC on failure.
    let southbound_receipt = match state
        .southbound_writes
        .write_tag(
            tag_id,
            &path,
            tag_value_to_json(&coerced),
            DEFAULT_SOUTHBOUND_WRITE_TIMEOUT,
        )
        .await
    {
        Some(Ok(receipt)) => Some(receipt),
        Some(Err(err)) => {
            let status = match &err {
                SouthboundWriteError::ReadOnly { .. }
                | SouthboundWriteError::NotWritable { .. } => StatusCode::FORBIDDEN,
                SouthboundWriteError::InvalidInput { .. } => StatusCode::BAD_REQUEST,
                SouthboundWriteError::NotConnected { .. } => StatusCode::SERVICE_UNAVAILABLE,
                SouthboundWriteError::Timeout { .. } => StatusCode::GATEWAY_TIMEOUT,
                SouthboundWriteError::Protocol { .. } => StatusCode::BAD_GATEWAY,
            };
            return api_error(status, err.to_string());
        }
        None => None,
    };

    let ts = req.timestamp_ns.unwrap_or_else(now_ns);
    if req.origin.is_some() || req.trigger_depth > 0 {
        state
            .script_manager
            .notify_tag_origin(tag_id, &path, req.origin, req.trigger_depth, ts);
    }
    let cov_emitted = match state.tag_engine.write_value(tag_id, &coerced, ts, quality) {
        Ok(emitted) => emitted,
        Err(err) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };

    if mem_meta.is_some() {
        state.memory_tags.record_write(tag_id);
        if kind == TagKind::Memory {
            state.schedule_persist_state();
        }
    }

    (
        StatusCode::OK,
        Json(WriteTagResponse {
            ok: true,
            tag_id,
            path,
            kind,
            value: coerced,
            quality,
            timestamp_ns: ts,
            cov_emitted,
            southbound_written: southbound_receipt.is_some(),
            driver_id: southbound_receipt.as_ref().map(|r| r.driver_id.clone()),
            source_address: southbound_receipt
                .as_ref()
                .map(|r| r.source_address.clone()),
            write_latency_ms: southbound_receipt.as_ref().map(|r| r.latency_ms),
        }),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Script Memory Tags Endpoints
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MemoryTagResponse {
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub data_type: DataType,
    pub value: TagValue,
    pub quality: Quality,
    pub timestamp_ns: i64,
    pub alias: String,
    pub unit: String,
    pub description: String,
    pub record_history: bool,
    pub sdt_deviation: Option<f64>,
    pub write_count: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListMemoryTagsResponse {
    pub tags: Vec<MemoryTagResponse>,
}

fn build_memory_tag_response(
    state: &CollectorState,
    meta: &crate::memory_tags::MemoryTagMeta,
) -> MemoryTagResponse {
    let (value, quality, timestamp_ns) = match state.tag_engine.read(meta.tag_id) {
        Some(vtq) => (vtq.value, vtq.quality, vtq.timestamp_ns),
        None => (TagValue::Null, Quality::UNCERTAIN_INITIAL, 0),
    };
    MemoryTagResponse {
        tag_id: meta.tag_id,
        path: meta.path.clone(),
        kind: meta.kind,
        data_type: meta.data_type,
        value,
        quality,
        timestamp_ns,
        alias: meta.alias.clone(),
        unit: meta.unit.clone(),
        description: meta.description.clone(),
        record_history: meta.record_history,
        sdt_deviation: meta.sdt_deviation,
        write_count: meta.write_count,
    }
}

async fn declare_memory_tag_handler(
    State(state): State<CollectorState>,
    Json(req): Json<DeclareMemoryTagRequest>,
) -> Response {
    let path = req.path.trim().to_string();
    if path.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "memory tag `path` cannot be empty");
    }

    // Check if an existing pure Device tag occupies this path
    if let Some(existing_id) = state.tag_engine.lookup(&path) {
        if state.memory_tags.get_by_id(existing_id).is_none() {
            return api_error(
                StatusCode::CONFLICT,
                format!("path `{path}` is already registered as a southbound device tag"),
            );
        }
    }

    let (tag_id, is_new) = match state
        .tag_engine
        .register_memory_tag(&path, req.data_type, req.record_history)
    {
        Ok(pair) => pair,
        Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    if let (Some(dev), Some(hist)) = (req.sdt_deviation, state.active_historian()) {
        hist.configure_tag_sdt(
            tag_id,
            SdtConfig {
                comp_dev: dev,
                ..SdtConfig::default()
            },
        );
    }

    let was_disabled = state
        .memory_tags
        .get_by_id(tag_id)
        .map(|m| m.disabled)
        .unwrap_or(false);

    let meta = state.memory_tags.upsert(
        tag_id,
        path.clone(),
        TagKind::Memory,
        req.data_type,
        req.alias,
        req.unit,
        req.description,
        req.record_history,
        req.sdt_deviation,
    );

    // Promote any pending late-bound exact paths or wildcard patterns BEFORE writing initial_value.
    state.subscription_hub.notify_tag_registered(tag_id, &path);

    if let Some(init_val) = req.initial_value {
        if is_new || was_disabled || !state.tag_engine.is_initialized(tag_id) {
            let coerced = match coerce_json_value(&init_val, req.data_type) {
                Ok(v) => v,
                Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
            };
            let ts = now_ns();
            if let Err(e) = state
                .tag_engine
                .write_value(tag_id, &coerced, ts, Quality::GOOD)
            {
                return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
            }
            state.memory_tags.record_write(tag_id);
        }
    }

    let fresh_meta = state.memory_tags.get_by_id(tag_id).unwrap_or(meta);
    state.persist_state();
    (StatusCode::OK, Json(build_memory_tag_response(&state, &fresh_meta))).into_response()
}

#[derive(Deserialize)]
struct ListMemoryTagsQuery {
    #[serde(default)]
    include_derived: bool,
}

async fn list_memory_tags_handler(
    State(state): State<CollectorState>,
    Query(query): Query<ListMemoryTagsQuery>,
) -> Json<ListMemoryTagsResponse> {
    let filter = if query.include_derived {
        None
    } else {
        Some(TagKind::Memory)
    };
    let metas = state.memory_tags.list_active(filter);
    let tags = metas
        .iter()
        .map(|m| build_memory_tag_response(&state, m))
        .collect();
    Json(ListMemoryTagsResponse { tags })
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MemoryWriteResultItem {
    pub tag_id: TagId,
    pub path: String,
    pub value: TagValue,
    pub quality: Quality,
    pub timestamp_ns: i64,
    pub cov_emitted: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MemoryWriteResponse {
    pub written: usize,
    pub cov_emitted: usize,
    pub results: Vec<MemoryWriteResultItem>,
}

async fn write_memory_tags_handler(
    State(state): State<CollectorState>,
    Json(req): Json<MemoryWriteRequest>,
) -> Response {
    let items: Vec<SingleMemoryWrite> = match req {
        MemoryWriteRequest::Single(one) => vec![one],
        MemoryWriteRequest::Batch { writes } => writes,
    };

    if items.is_empty() {
        return (
            StatusCode::OK,
            Json(MemoryWriteResponse {
                written: 0,
                cov_emitted: 0,
                results: Vec::new(),
            }),
        )
            .into_response();
    }

    for item in &items {
        if item.trigger_depth > MAX_SCRIPT_TRIGGER_DEPTH {
            return api_error(
                StatusCode::CONFLICT,
                "script trigger depth exceeded maximum (4); potential feedback loop blocked",
            );
        }
    }

    let default_ts = now_ns();
    let mut results = Vec::with_capacity(items.len());
    let mut cov_count = 0usize;

    for item in items {
        let Some(meta) = state.memory_tags.get_by_path(&item.path) else {
            return api_error(
                StatusCode::NOT_FOUND,
                format!("memory tag `{}` is not declared", item.path),
            );
        };
        if meta.disabled {
            return api_error(
                StatusCode::NOT_FOUND,
                format!("memory tag `{}` has been removed/disabled", item.path),
            );
        }

        let quality = match item.quality {
            Some(q) => match q.to_quality() {
                Ok(parsed) => parsed,
                Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
            },
            None => Quality::GOOD,
        };
        let coerced = match coerce_json_value(&item.value, meta.data_type) {
            Ok(v) => v,
            Err(msg) => return api_error(StatusCode::BAD_REQUEST, msg),
        };
        let ts = item.timestamp_ns.unwrap_or(default_ts);

        if item.origin.is_some() || item.trigger_depth > 0 {
            state.script_manager.notify_tag_origin(
                meta.tag_id,
                &meta.path,
                item.origin,
                item.trigger_depth,
                ts,
            );
        }

        let emitted = match state
            .tag_engine
            .write_value(meta.tag_id, &coerced, ts, quality)
        {
            Ok(e) => e,
            Err(e) => return api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
        state.memory_tags.record_write(meta.tag_id);
        if emitted {
            cov_count += 1;
        }
        results.push(MemoryWriteResultItem {
            tag_id: meta.tag_id,
            path: meta.path,
            value: coerced,
            quality,
            timestamp_ns: ts,
            cov_emitted: emitted,
        });
    }

    state.persist_state();

    (
        StatusCode::OK,
        Json(MemoryWriteResponse {
            written: results.len(),
            cov_emitted: cov_count,
            results,
        }),
    )
        .into_response()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeleteMemoryTagResponse {
    pub deleted: bool,
    pub tag_id: TagId,
    pub path: String,
}

async fn delete_memory_tag_handler(
    State(state): State<CollectorState>,
    Path(raw_path): Path<String>,
) -> Response {
    let id_str = raw_path.trim_start_matches('/');
    let removed = if let Ok(raw) = id_str.parse::<u32>() {
        state.memory_tags.disable_by_id(TagId::new(raw))
    } else {
        state.memory_tags.disable_by_path(id_str)
    };

    let Some(meta) = removed else {
        return api_error(
            StatusCode::NOT_FOUND,
            format!("active memory tag `{id_str}` not found"),
        );
    };

    let _ = state
        .tag_engine
        .update_tag_meta(meta.tag_id, None, None, Some(false));
    state.persist_state();

    (
        StatusCode::OK,
        Json(DeleteMemoryTagResponse {
            deleted: true,
            tag_id: meta.tag_id,
            path: meta.path,
        }),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Derived Tags & Secondary Tag Config Endpoints
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListDerivedTagsResponse {
    pub derived_tags: Vec<DerivedTagView>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListTagConfigsResponse {
    pub configs: Vec<DerivedTagView>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeleteDerivedTagResponse {
    pub deleted: bool,
    pub id: String,
}

async fn upsert_derived_tag_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpsertDerivedTagRequest>,
) -> Response {
    if let Some(tp) = req
        .target_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Err(err) = state.script_manager.validate_rust_derived_rule_dag(
            req.id.trim(),
            req.source_path.trim(),
            tp,
            req.enabled,
            &state.derived_engine,
        ) {
            return api_error(StatusCode::BAD_REQUEST, err.to_string());
        }
    }

    let active_hist = state.active_historian();
    match state.derived_engine.upsert_rule_with_hub(
        req,
        &state.tag_engine,
        &state.memory_tags,
        active_hist.as_deref(),
        Some(&state.subscription_hub),
    ) {
        Ok(view) => {
            state.persist_state();
            (StatusCode::OK, Json(view)).into_response()
        }
        Err(
            e @ (DerivedTagError::Validation(_)
            | DerivedTagError::CycleDetected(_)
            | DerivedTagError::InvalidJsonPath { .. }
            | DerivedTagError::InvalidExpression { .. }),
        ) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
        Err(DerivedTagError::TagEngine(msg)) => api_error(StatusCode::INTERNAL_SERVER_ERROR, msg),
    }
}

async fn preview_derived_tag_handler(
    State(state): State<CollectorState>,
    Json(req): Json<PreviewDerivedTagRequest>,
) -> Response {
    match state.derived_engine.preview_rule(req, &state.tag_engine) {
        Ok(preview) => (StatusCode::OK, Json(preview)).into_response(),
        Err(e) => api_error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

async fn list_derived_tags_handler(
    State(state): State<CollectorState>,
) -> Json<ListDerivedTagsResponse> {
    Json(ListDerivedTagsResponse {
        derived_tags: state.derived_engine.list_rules(),
    })
}

async fn list_tag_configs_handler(
    State(state): State<CollectorState>,
) -> Json<ListTagConfigsResponse> {
    Json(ListTagConfigsResponse {
        configs: state.derived_engine.list_rules(),
    })
}

async fn delete_derived_tag_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    match state.derived_engine.delete_rule(&id) {
        Some(removed) => {
            state.persist_state();
            (
                StatusCode::OK,
                Json(DeleteDerivedTagResponse {
                    deleted: true,
                    id: removed.id,
                }),
            )
                .into_response()
        }
        None => api_error(
            StatusCode::NOT_FOUND,
            format!("derived tag / secondary config rule `{id}` not found"),
        ),
    }
}

// ---------------------------------------------------------------------------
// Binary Delta WebSocket Endpoint (`GET /ws/v1/tags`, alias `/ws/tags`)
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WsControlMsg {
    Subscribe {
        paths: Vec<String>,
        #[serde(default)]
        last_seq: Option<u64>,
    },
    SubscribeAll {
        #[serde(default)]
        last_seq: Option<u64>,
    },
    Unsubscribe { paths: Vec<String> },
    UnsubscribeAll,
}

#[derive(Serialize)]
struct WsControlAck {
    op: &'static str,
    tag_ids: Vec<u32>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pending_paths: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    patterns: Vec<String>,
    current_seq: u64,
}

#[derive(Serialize)]
struct WsResumeAck {
    #[serde(rename = "type")]
    msg_type: &'static str,
    requested_seq: u64,
    replayed: usize,
    current_seq: u64,
    gap: bool,
}

async fn ws_tags_handler(
    ws: WebSocketUpgrade,
    State(state): State<CollectorState>,
) -> Response {
    ws.on_upgrade(move |socket| handle_ws_connection(socket, state))
}

async fn handle_ws_connection(socket: WebSocket, state: CollectorState) {
    let (client_id, mut rx) = state.subscription_hub.register_client(128);
    let (mut ws_tx, mut ws_rx) = socket.split();
    debug!(client_id, "WS tag client connected");

    loop {
        tokio::select! {
            maybe_frame = rx.recv() => {
                match maybe_frame {
                    Some(frame) => {
                        if ws_tx.send(Message::Binary(frame)).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
            maybe_msg = ws_rx.next() => {
                match maybe_msg {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<WsControlMsg>(text.as_str()) {
                            Ok(WsControlMsg::Subscribe { paths, last_seq }) => {
                                let mut resolved_ids = Vec::with_capacity(paths.len());
                                let mut pending_paths = Vec::new();
                                let mut patterns = Vec::new();

                                for raw in &paths {
                                    let path = raw.trim();
                                    if path.is_empty() {
                                        continue;
                                    }
                                    if is_wildcard_pattern(path) {
                                        // Register wildcard pattern first to prevent race with concurrent tag creation.
                                        state.subscription_hub.subscribe_pattern(client_id, path, &[]);
                                        let static_prefix =
                                            &path[..path.find(['*', '?']).unwrap_or(path.len())];
                                        let scan_limit = state.tag_engine.tag_count().max(1);
                                        let matched_ids: Vec<TagId> = state
                                            .tag_engine
                                            .browse_prefix(static_prefix, scan_limit)
                                            .into_iter()
                                            .filter(|(_, p)| wildcard_matches(path, p))
                                            .map(|(id, _)| id)
                                            .collect();
                                        if !matched_ids.is_empty() {
                                            state.subscription_hub.subscribe_pattern(
                                                client_id,
                                                path,
                                                &matched_ids,
                                            );
                                            for id in matched_ids {
                                                if !resolved_ids.contains(&id) {
                                                    resolved_ids.push(id);
                                                }
                                            }
                                        }
                                        patterns.push(path.to_string());
                                    } else if let Some(id) = state.tag_engine.lookup(path) {
                                        state.subscription_hub.subscribe(client_id, &[id]);
                                        if !resolved_ids.contains(&id) {
                                            resolved_ids.push(id);
                                        }
                                    } else {
                                        // Late-binding pending path subscription: auto-activates when tag is created.
                                        state.subscription_hub.subscribe_pending_path(client_id, path);
                                        // Double-check against concurrent registration race.
                                        if let Some(id) = state.tag_engine.lookup(path) {
                                            state.subscription_hub.notify_tag_registered(id, path);
                                            if !resolved_ids.contains(&id) {
                                                resolved_ids.push(id);
                                            }
                                        } else {
                                            pending_paths.push(path.to_string());
                                        }
                                    }
                                }

                                let ack = WsControlAck {
                                    op: "subscribed",
                                    tag_ids: resolved_ids.iter().map(|id| id.raw()).collect(),
                                    pending_paths,
                                    patterns,
                                    current_seq: state.subscription_hub.current_seq(),
                                };
                                if let Ok(json) = serde_json::to_string(&ack) {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }

                                if let Some(requested_seq) = last_seq {
                                    let filter = if state.subscription_hub.is_subscribed_all(client_id) {
                                        None
                                    } else {
                                        Some(state.subscription_hub.client_subscribed_tags(client_id))
                                    };
                                    let replay = state
                                        .subscription_hub
                                        .replay_since(requested_seq, filter.as_ref());
                                    let mut send_failed = false;
                                    for frame in encode_replay_frames(&replay.events) {
                                        if ws_tx.send(Message::Binary(frame)).await.is_err() {
                                            send_failed = true;
                                            break;
                                        }
                                    }
                                    if send_failed {
                                        break;
                                    }
                                    let resume_ack = WsResumeAck {
                                        msg_type: "resume_ack",
                                        requested_seq,
                                        replayed: replay.events.len(),
                                        current_seq: replay.current_seq,
                                        gap: replay.gap,
                                    };
                                    if let Ok(json) = serde_json::to_string(&resume_ack) {
                                        if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(WsControlMsg::SubscribeAll { last_seq }) => {
                                state.subscription_hub.subscribe_all(client_id);
                                let all_ids = state.tag_engine.all_tag_ids();
                                let ack = WsControlAck {
                                    op: "subscribed_all",
                                    tag_ids: all_ids.iter().map(|id| id.raw()).collect(),
                                    pending_paths: Vec::new(),
                                    patterns: Vec::new(),
                                    current_seq: state.subscription_hub.current_seq(),
                                };
                                if let Ok(json) = serde_json::to_string(&ack) {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }

                                if let Some(requested_seq) = last_seq {
                                    let replay = state.subscription_hub.replay_since(requested_seq, None);
                                    let mut send_failed = false;
                                    for frame in encode_replay_frames(&replay.events) {
                                        if ws_tx.send(Message::Binary(frame)).await.is_err() {
                                            send_failed = true;
                                            break;
                                        }
                                    }
                                    if send_failed {
                                        break;
                                    }
                                    let resume_ack = WsResumeAck {
                                        msg_type: "resume_ack",
                                        requested_seq,
                                        replayed: replay.events.len(),
                                        current_seq: replay.current_seq,
                                        gap: replay.gap,
                                    };
                                    if let Ok(json) = serde_json::to_string(&resume_ack) {
                                        if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(WsControlMsg::Unsubscribe { paths }) => {
                                let removed_ids = state.subscription_hub.unsubscribe_paths(
                                    client_id,
                                    &paths,
                                    |p| state.tag_engine.lookup(p),
                                    |id| state.tag_engine.resolve(id),
                                );
                                let ack = WsControlAck {
                                    op: "unsubscribed",
                                    tag_ids: removed_ids.iter().map(|id| id.raw()).collect(),
                                    pending_paths: Vec::new(),
                                    patterns: Vec::new(),
                                    current_seq: state.subscription_hub.current_seq(),
                                };
                                if let Ok(json) = serde_json::to_string(&ack) {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Ok(WsControlMsg::UnsubscribeAll) => {
                                state.subscription_hub.unsubscribe_all(client_id);
                                let ack = WsControlAck {
                                    op: "unsubscribed_all",
                                    tag_ids: Vec::new(),
                                    pending_paths: Vec::new(),
                                    patterns: Vec::new(),
                                    current_seq: state.subscription_hub.current_seq(),
                                };
                                if let Ok(json) = serde_json::to_string(&ack) {
                                    if ws_tx.send(Message::Text(json.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Err(err) => {
                                warn!(client_id, %err, "ignoring invalid WS control message");
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if ws_tx.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }

    state.subscription_hub.unregister_client(client_id);
    debug!(client_id, "WS tag client disconnected");
}

// ---------------------------------------------------------------------------
// Managed Python Sidecar Script Engine REST & Loopback Worker WS Endpoints
// ---------------------------------------------------------------------------

fn script_error_response(err: ScriptError) -> Response {
    let status = match &err {
        ScriptError::Validation(_) | ScriptError::CycleDetected(_) => StatusCode::BAD_REQUEST,
        ScriptError::NotFound(_) => StatusCode::NOT_FOUND,
        ScriptError::WorkerUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        ScriptError::WorkerTimeout(_) => StatusCode::GATEWAY_TIMEOUT,
        ScriptError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    api_error(status, err.to_string())
}

async fn list_scripts_handler(
    State(state): State<CollectorState>,
) -> Json<ListScriptsResponse> {
    Json(state.script_manager.list_scripts())
}

async fn upsert_script_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpsertScriptRequest>,
) -> Response {
    match state
        .script_manager
        .upsert_script(req, &state.derived_engine)
        .await
    {
        Ok(view) => {
            state.persist_state();
            (StatusCode::OK, Json(view)).into_response()
        }
        Err(err) => script_error_response(err),
    }
}

async fn get_script_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    match state.script_manager.get_script(id.trim()) {
        Some(view) => (StatusCode::OK, Json(view)).into_response(),
        None => api_error(StatusCode::NOT_FOUND, format!("script `{id}` not found")),
    }
}

async fn delete_script_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    match state.script_manager.delete_script(id.trim()).await {
        Ok(resp) => {
            state.persist_state();
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(err) => script_error_response(err),
    }
}

async fn enable_script_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    match state
        .script_manager
        .set_script_enabled(id.trim(), true, &state.derived_engine)
        .await
    {
        Ok(view) => {
            state.persist_state();
            (StatusCode::OK, Json(view)).into_response()
        }
        Err(err) => script_error_response(err),
    }
}

async fn disable_script_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    match state
        .script_manager
        .set_script_enabled(id.trim(), false, &state.derived_engine)
        .await
    {
        Ok(view) => {
            state.persist_state();
            (StatusCode::OK, Json(view)).into_response()
        }
        Err(err) => script_error_response(err),
    }
}

async fn dry_run_scratch_script_handler(
    State(state): State<CollectorState>,
    Json(req): Json<DryRunScriptRequest>,
) -> Response {
    match state.script_manager.dry_run_script(None, req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => script_error_response(err),
    }
}

async fn dry_run_script_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
    Json(req): Json<DryRunScriptRequest>,
) -> Response {
    match state
        .script_manager
        .dry_run_script(Some(id.trim()), req)
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => script_error_response(err),
    }
}

#[derive(Deserialize)]
struct ScriptLogsQuery {
    #[serde(default = "default_script_logs_limit")]
    limit: usize,
}

fn default_script_logs_limit() -> usize {
    SCRIPT_LOG_CAPACITY
}

async fn get_script_logs_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
    Query(query): Query<ScriptLogsQuery>,
) -> Response {
    match state.script_manager.get_script_logs(id.trim(), query.limit) {
        Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
        None => api_error(StatusCode::NOT_FOUND, format!("script `{id}` not found")),
    }
}

async fn script_worker_status_handler(State(state): State<CollectorState>) -> Response {
    (StatusCode::OK, Json(state.script_manager.worker_status())).into_response()
}

async fn script_worker_restart_handler(State(state): State<CollectorState>) -> Response {
    match state.script_manager.restart_worker() {
        Ok(status) => (StatusCode::OK, Json(status)).into_response(),
        Err(err) => script_error_response(err),
    }
}

#[derive(Deserialize)]
struct WorkerWsQuery {
    #[serde(default)]
    token: Option<String>,
}

async fn ws_worker_handler(
    State(state): State<CollectorState>,
    headers: HeaderMap,
    Query(query): Query<WorkerWsQuery>,
    ws: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Response {
    let presented = headers
        .get("x-worker-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            query
                .token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });

    let Some(token) = presented else {
        return api_error(
            StatusCode::UNAUTHORIZED,
            "missing worker authentication token (`X-Worker-Token` header or `?token=`)",
        );
    };

    if !state.script_manager.verify_worker_token(token) {
        return api_error(
            StatusCode::UNAUTHORIZED,
            "invalid worker authentication token",
        );
    }

    let ws = match ws {
        Ok(ws) => ws,
        Err(rejection) => return rejection.into_response(),
    };

    let mgr = state.script_manager.clone();
    ws.on_upgrade(move |socket| mgr.handle_worker_ws_connection(socket, state))
}

// ============================================================================
// Unified Ontology OT Data Contract APIs (Headless UDT Derivation)
// ============================================================================

fn valid_ontology_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id.as_bytes()[0].is_ascii_lowercase().then_some(true).or_else(|| id.as_bytes()[0].is_ascii_digit().then_some(true)).is_some()
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OntologyListItem {
    id: String,
    name: String,
    members_count: usize,
    udt: UdtDefinition,
    yaml: String,
}

#[derive(Serialize)]
struct OntologyListResponse {
    items: Vec<OntologyListItem>,
}

async fn list_ontology_handler(State(state): State<CollectorState>) -> Response {
    let entries = state.list_ontology_yamls();
    let mut items = Vec::with_capacity(entries.len());
    for (id, raw_yaml) in entries {
        if let Ok(ot) = serde_yaml::from_str::<OntologyObjectTypeConfig>(&raw_yaml) {
            let udt = ot.into_udt_definition();
            items.push(OntologyListItem {
                id,
                name: ot.name.unwrap_or_else(|| ot.id.clone()),
                members_count: udt.members.len(),
                udt,
                yaml: raw_yaml,
            });
        }
    }
    (StatusCode::OK, Json(OntologyListResponse { items })).into_response()
}

#[derive(Deserialize)]
struct UpsertOntologyRequest {
    yaml: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UpsertOntologyResponse {
    id: String,
    name: String,
    members_count: usize,
    udt: UdtDefinition,
    #[serde(skip_serializing_if = "Option::is_none")]
    saved_path: Option<String>,
}

async fn upsert_ontology_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
    Json(req): Json<UpsertOntologyRequest>,
) -> Response {
    let clean_id = id.trim();
    if !valid_ontology_id(clean_id) {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("invalid ontology id `{clean_id}` (must match ^[a-z0-9][a-z0-9_-]{{0,63}}$)"),
        );
    }

    let mut ot: OntologyObjectTypeConfig = match serde_yaml::from_str(&req.yaml) {
        Ok(parsed) => parsed,
        Err(err) => {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("invalid ontology OT contract YAML: {err}"),
            );
        }
    };
    if ot.id.trim().is_empty() {
        ot.id = clean_id.to_string();
    } else if ot.id.trim() != clean_id {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("YAML id `{}` does not match route id `{clean_id}`", ot.id),
        );
    }

    // Re-serialize strictly the headless OT data contract (strips any UI-only presentation keys)
    let ot_yaml = match serde_yaml::to_string(&ot) {
        Ok(s) => s,
        Err(err) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to serialize OT ontology contract: {err}"),
            );
        }
    };
    let udt = ot.into_udt_definition();
    let saved_path = state.upsert_ontology_yaml(clean_id.to_string(), ot_yaml);

    (
        StatusCode::OK,
        Json(UpsertOntologyResponse {
            id: clean_id.to_string(),
            name: ot.name.unwrap_or_else(|| clean_id.to_string()),
            members_count: udt.members.len(),
            udt,
            saved_path,
        }),
    )
        .into_response()
}

async fn delete_ontology_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
) -> Response {
    let clean_id = id.trim();
    if !valid_ontology_id(clean_id) {
        return api_error(StatusCode::BAD_REQUEST, format!("invalid ontology id `{clean_id}`"));
    }
    if state.delete_ontology_yaml(clean_id) {
        (StatusCode::OK, Json(serde_json::json!({ "deleted": clean_id }))).into_response()
    } else {
        api_error(StatusCode::NOT_FOUND, format!("ontology `{clean_id}` not found"))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstantiateOntologyRequest {
    base_path: String,
    #[serde(default)]
    record_history: Option<bool>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InstantiateOntologyResponse {
    ontology_id: String,
    base_path: String,
    tags_created: Vec<String>,
}

async fn instantiate_ontology_handler(
    State(state): State<CollectorState>,
    Path(id): Path<String>,
    Json(req): Json<InstantiateOntologyRequest>,
) -> Response {
    let clean_id = id.trim();
    let Some(raw_yaml) = state.get_ontology_yaml(clean_id) else {
        return api_error(
            StatusCode::NOT_FOUND,
            format!("ontology `{clean_id}` is not registered on this SureMimi node"),
        );
    };
    let base_path = req.base_path.trim().trim_matches('/');
    if base_path.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "basePath must not be empty");
    }

    let ot: OntologyObjectTypeConfig = match serde_yaml::from_str(&raw_yaml) {
        Ok(parsed) => parsed,
        Err(err) => {
            return api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("stored ontology `{clean_id}` failed to parse: {err}"),
            );
        }
    };
    let udt = ot.into_udt_definition();
    let now = Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000);
    let mut tags_created = Vec::with_capacity(udt.members.len());

    // Build fallback lookup by member path/key for clean initial values
    let mut fallbacks: BTreeMap<String, String> = BTreeMap::new();
    for p in &ot.properties {
        if let Some(fb) = &p.fallback {
            let m_name = p
                .path
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&p.key)
                .trim_start_matches('/')
                .to_string();
            fallbacks.insert(m_name, fb.clone());
        }
    }

    for member in &udt.members {
        let full_path = format!("{base_path}/{}", member.name.trim_start_matches('/'));
        let record_history = req.record_history.unwrap_or(member.history_enabled);
        let (tag_id, _) = match state
            .tag_engine
            .register_memory_tag(&full_path, member.data_type, record_history)
        {
            Ok(pair) => pair,
            Err(err) => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!("failed to register tag `{full_path}`: {err}"),
                );
            }
        };

        state.memory_tags.upsert(
            tag_id,
            full_path.clone(),
            TagKind::Memory,
            member.data_type,
            member.name.clone(),
            member.unit.clone().unwrap_or_default(),
            format!("Instantiated from ontology `{clean_id}`"),
            record_history,
            None,
        );
        state.subscription_hub.notify_tag_registered(tag_id, &full_path);

        if let Some(fb) = fallbacks.get(&member.name) {
            let init_val = match member.data_type {
                DataType::F32 => fb.parse::<f32>().ok().map(TagValue::F32),
                DataType::F64 => fb.parse::<f64>().ok().map(TagValue::F64),
                DataType::I32 => fb.parse::<i32>().ok().map(TagValue::I32),
                DataType::I64 => fb.parse::<i64>().ok().map(TagValue::I64),
                DataType::Bool => fb.parse::<bool>().ok().map(TagValue::Bool),
                DataType::Str => Some(TagValue::Str(fb.clone().into())),
                DataType::Null => None,
            };
            if let Some(val) = init_val {
                let _ = state
                    .tag_engine
                    .write_value(tag_id, &val, now, Quality::UNCERTAIN_INITIAL);
            }
        }
        if member.history_group.is_some() || member.history_policy.is_some() {
            let mut ov = state.tag_config_overrides.write();
            let entry = ov.entry(full_path.clone()).or_default();
            if let Some(ref g) = member.history_group {
                entry.history_group = Some(g.clone());
            }
            if let Some(ref hp) = member.history_policy {
                entry.history_policy = Some(hp.clone());
            }
        }
        tags_created.push(full_path);
    }

    sync_historian_tag_policies(&state);
    state.persist_state();

    (
        StatusCode::OK,
        Json(InstantiateOntologyResponse {
            ontology_id: clean_id.to_string(),
            base_path: base_path.to_string(),
            tags_created,
        }),
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Dynamic Runtime Config, Historian/MQTT Probes, TCP Protocols, Scan Classes & Tag Overrides
// ---------------------------------------------------------------------------

async fn get_runtime_config_handler(State(state): State<CollectorState>) -> Response {
    (StatusCode::OK, Json(build_runtime_config_view(&state))).into_response()
}

async fn put_runtime_config_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpdateRuntimeConfigRequest>,
) -> Response {
    match apply_runtime_config_update(&state, req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn historian_test_handler(
    State(state): State<CollectorState>,
    Json(req): Json<HistorianTestRequest>,
) -> Response {
    let result = test_historian_connection(&state, req).await;
    (StatusCode::OK, Json(result)).into_response()
}

async fn get_historian_groups_handler(State(state): State<CollectorState>) -> Response {
    (StatusCode::OK, Json(get_historian_groups(&state))).into_response()
}

async fn put_historian_groups_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpdateHistorianGroupsRequest>,
) -> Response {
    match update_historian_groups(&state, req).await {
        Ok(view) => (StatusCode::OK, Json(view)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn historian_cleanup_handler(
    State(state): State<CollectorState>,
    Json(req): Json<HistoryCleanupRequest>,
) -> Response {
    if !req.has_any_predicate() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "at least one cleanup predicate is required (before_ms, purge_bad_quality, purge_non_finite, valid_range, sentinel_values, or tag_path + from_ms + to_ms)",
        );
    }
    let Some(hist) = state.active_historian() else {
        return api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "historian pipeline is not enabled on this SureMimi node",
        );
    };
    match hist.cleanup_history(&req).await {
        Ok(report) => (StatusCode::OK, Json(report)).into_response(),
        Err(err) => api_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

async fn mqtt_test_handler(
    State(state): State<CollectorState>,
    Json(req): Json<MqttTestRequest>,
) -> Response {
    let result = test_mqtt_from_request(&state, req).await;
    (StatusCode::OK, Json(result)).into_response()
}

async fn get_tcp_protocols_handler(State(state): State<CollectorState>) -> Response {
    (StatusCode::OK, Json(get_tcp_protocols_view(&state, false))).into_response()
}

async fn put_tcp_protocols_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpdateTcpProtocolsRequest>,
) -> Response {
    match update_tcp_protocols(&state, req).await {
        Ok(view) => (StatusCode::OK, Json(view)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn get_scan_classes_handler(State(state): State<CollectorState>) -> Response {
    let scan_classes = state.scan_classes.read().clone();
    (StatusCode::OK, Json(ScanClassesResponse { scan_classes })).into_response()
}

async fn put_scan_classes_handler(
    State(state): State<CollectorState>,
    Json(req): Json<UpdateScanClassesRequest>,
) -> Response {
    for sc in &req.scan_classes {
        if sc.name.trim().is_empty() {
            return api_error(StatusCode::BAD_REQUEST, "scan_class `name` cannot be empty");
        }
        if sc.interval_ms < 10 {
            return api_error(
                StatusCode::BAD_REQUEST,
                format!("scan_class `{}` interval_ms must be >= 10", sc.name),
            );
        }
    }
    *state.scan_classes.write() = req.scan_classes.clone();
    state.schedule_persist_state();
    (
        StatusCode::OK,
        Json(ScanClassesResponse {
            scan_classes: req.scan_classes,
        }),
    )
        .into_response()
}

async fn patch_tags_config_handler(
    State(state): State<CollectorState>,
    Json(req): Json<PatchTagsConfigRequest>,
) -> Response {
    match patch_tags_config(&state, req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => api_error(StatusCode::BAD_REQUEST, err),
    }
}

async fn config_export_handler(State(state): State<CollectorState>) -> Response {
    (StatusCode::OK, Json(export_effective_config(&state))).into_response()
}
