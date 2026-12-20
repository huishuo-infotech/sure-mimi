//! SureMimi Headless Collector Server (`suremimi-collector-server`).
//!
//! Combines:
//! - Wire-compatible Binary WebSocket delta frames (`8B "SA" + 23B/Δ`) via [`binary_proto`] & [`fanout`]
//!   with late-bound exact paths and glob/wildcard subscriptions across device, memory, and derived tags
//! - Dynamic Script Memory Tags via [`memory_tags`]
//! - Live Derived Tag & Secondary Tag Configuration Pipeline (JSON path extraction, decimal rounding,
//!   bit extraction, discrete value mapping, linear calibration, clamping, deadband, Rhai expressions,
//!   and dry-run preview) via [`derived`]
//! - Multi-Mimi node identity (`GET /api/v1/instance`) and optional resilient SureCore Control Plane
//!   heartbeat via [`state`]
//! - Zero-bloat Axum HTTP + WebSocket router via [`router`]

pub mod binary_proto;
pub mod derived;
pub mod drivers;
pub mod fanout;
pub mod gan_tunnel;
pub mod memory_tags;
pub mod mqtt_bridge;
pub mod prometheus;
pub mod router;
pub mod scripts;
pub mod state;
pub mod state_store;

pub use binary_proto::{
    decode_delta_batch, decode_string_delta_batch, encode_delta_batch, encode_string_delta_batch,
    BinaryProtoError, StringDeltaEntry, ENTRY_LEN, FRAME_TYPE_TAG_DELTA_BATCH,
    FRAME_TYPE_TAG_STRING_DELTA_BATCH, HEADER_LEN, MAGIC, MAX_STRING_VALUE_LEN, PROTOCOL_VERSION,
    STRING_ENTRY_HEADER_LEN,
};
pub use derived::{
    compile_json_path, eval_json_path, DerivedTagEngine, DerivedTagError, DerivedTagView,
    JsonPathSegment, PreviewDerivedTagRequest, PreviewDerivedTagResponse, PreviewStageTrace,
    TagMetadataOverride, UpsertDerivedTagRequest,
};
pub use drivers::{
    drain_pending_writes_disconnected, DriverRuntimeManager, DriverView, DriverWriteRequest,
    DynamicDriverError, DynamicDriverSpec, DynamicDriverTagSpec, SouthboundTagBinding,
    SouthboundWriteError, SouthboundWriteReceipt, SouthboundWriteRouter,
    DEFAULT_SOUTHBOUND_WRITE_TIMEOUT,
};
pub use fanout::{
    encode_replay_frames, is_wildcard_pattern, wildcard_matches, ClientId, FanoutStats, HubMetrics,
    ReplayBatch, SequencedEvent, SequencedPayload, SubscriptionHub, DEFAULT_REPLAY_RING_CAPACITY,
};
pub use gan_tunnel::{
    build_chunked_catalog_msgs, build_gan_catalog, execute_in_process_rpc, normalize_augen_ws_url,
    resolve_or_create_node_fingerprint, spawn_gan_tunnel, GanCatalogItem, GanCatalogMsg,
    GanCatalogTracker, GanHelloAckMsg, GanHelloMsg, GanRpcRequestMsg, GanRpcResponseMsg,
    GanTunnelConfig, GanTunnelStatus, DEFAULT_GAN_WS_PATH, DEFAULT_RECONNECT_MAX_MS,
    DEFAULT_RECONNECT_MIN_MS, GAN_CATALOG_CHUNK_SIZE,
};
pub use memory_tags::{
    coerce_tag_value, DeclareMemoryTagRequest, MemoryTagMeta, MemoryTagRegistry,
    MemoryWriteRequest, QualityInput, SingleMemoryWrite, TagKind,
};
pub use mqtt_bridge::{
    apply_spb_write_commands, build_mqtt_tls_connector, build_spb_nbirth_payload,
    build_spb_ndeath_payload, decode_spb_payload, encode_spb_payload, parse_mqtt_broker_url,
    spb_datatype, spawn_mqtt_bridge, MqttBridgeConfig, MqttBridgeStatus, MqttPayloadFormat,
    ParsedBrokerUrl, SpbMetric, SpbPayload, SpbValue, DEFAULT_MQTTS_PORT, DEFAULT_MQTT_PORT,
    SPARKPLUG_NAMESPACE,
};
pub use prometheus::{render_prometheus_metrics, PROMETHEUS_CONTENT_TYPE};
pub use router::build_router;
pub use scripts::{
    check_derived_dag_acyclic, extract_derived_tags_from_python_source,
    extract_memory_tags_from_python_source, resolve_python_binary, resolve_python_sdk_dir,
    DeclaredDerivedSpec, DeleteScriptResponse, DryRunScriptRequest, DryRunScriptResponse,
    DryRunWriteIntent, ListScriptsResponse, PersistedScriptMeta, PythonWorkerConfig, ScriptError,
    ScriptLogEntry, ScriptLogsResponse, ScriptManager, ScriptMode, ScriptRunState,
    ScriptStatusView, UpsertScriptRequest, WorkerRunState, WorkerStatusView,
    MAX_SCRIPT_TRIGGER_DEPTH, SCRIPT_LOG_CAPACITY,
};
pub use state::{
    CollectorState, ConfigReloadReport, ConfigReloader, CoreHeartbeatMetadata, CoreHeartbeatPayload,
    DriverStatus, InstanceInfoResponse, NodeIdentity, DEFAULT_HEARTBEAT_INTERVAL,
};
pub use state_store::{
    AppliedSyncRevision, DerivedTagRule, MemoryTagDefinition, MimiStateStore, PersistedState,
    RestoreSummary,
};
