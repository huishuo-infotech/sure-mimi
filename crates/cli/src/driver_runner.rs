//! Real southbound industrial protocol driver supervisor for `suremimi serve --config-dir`.
//!
//! Spawns one resilient async Tokio task per enabled device in a loaded [`ProjectConfig`],
//! wiring real [`OpcUaDriver`], [`ModbusTcpDriver`], [`S7PlusDriver`], or [`SimulatedOpcUaDriver`]
//! instances into [`TagEngine`] with exponential-backoff reconnection, RBE subscription /
//! periodic polling, and live [`DriverStatus`] reporting for `GET /api/v1/drivers`.

use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use suremimi_collector_server::{
    coerce_tag_value, drain_pending_writes_disconnected, CollectorState, DriverStatus,
    DriverWriteRequest, SouthboundTagBinding, UpsertDerivedTagRequest,
};
use suremimi_core_types::{DataType, DeviceConfig, ProjectConfig, Quality, TagId};
use suremimi_driver_modbus::ModbusTcpDriver;
use suremimi_driver_opcua::OpcUaDriver;
use suremimi_driver_openprotocol::OpenProtocolDriver;
use suremimi_driver_s7classic::S7ClassicDriver;
use suremimi_driver_s7plus::S7PlusDriver;
use suremimi_driver_sdk::{
    DataValueSnapshot, DriverAuth, DriverEndpointConfig, DriverError, IndustrialDriver,
    ProtocolKind, SimulatedOpcUaDriver,
};
use suremimi_tag_engine::{
    expand_project_tags, CompiledExpression, ExpressionEngine, TagEngine,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

const INITIAL_BACKOFF_MS: u64 = 500;
const MAX_BACKOFF_MS: u64 = 30_000;
const DEFAULT_POLL_INTERVAL_MS: u64 = 1_000;

#[derive(Clone, Debug)]
struct BoundTag {
    tag_id: TagId,
    source_address: String,
    data_type: DataType,
    interval_ms: u64,
    writable: bool,
    compiled_expr: Option<CompiledExpression>,
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

/// Map a declarative YAML `DeviceConfig.driver` string to a canonical [`ProtocolKind`].
pub fn parse_protocol_kind(raw: &str) -> Option<ProtocolKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "opcua" | "opc_ua" | "opc-ua" => Some(ProtocolKind::OpcUa),
        "modbus" | "modbus_tcp" | "modbus-tcp" | "modbus+tcp" => Some(ProtocolKind::ModbusTcp),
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

/// Convert a YAML [`DeviceConfig`] into a validated [`DriverEndpointConfig`].
pub fn build_endpoint_config(dev: &DeviceConfig, protocol: ProtocolKind) -> DriverEndpointConfig {
    let mut cfg = DriverEndpointConfig::new(
        dev.name.clone(),
        dev.name.clone(),
        protocol,
        dev.endpoint.clone(),
    );

    if let Some(username) = dev.params.get("username").filter(|s| !s.trim().is_empty()) {
        let password = dev.params.get("password").cloned().unwrap_or_default();
        cfg.auth = DriverAuth::UsernamePassword {
            username: username.clone(),
            password,
        };
    } else if let (Some(cert_path), Some(key_path)) =
        (dev.params.get("cert_path"), dev.params.get("key_path"))
    {
        cfg.auth = DriverAuth::X509Certificate {
            cert_path: cert_path.clone(),
            key_path: key_path.clone(),
        };
    }

    if let Some(policy) = dev.params.get("security_policy") {
        cfg.security_policy = Some(policy.clone());
    }
    if let Some(mode) = dev.params.get("security_mode") {
        cfg.security_mode = Some(mode.clone());
    }
    if let Some(timeout_ms) = dev
        .params
        .get("timeout_ms")
        .and_then(|s| s.trim().parse::<u64>().ok())
    {
        cfg.timeout_ms = timeout_ms.max(100);
    }

    for (k, v) in &dev.params {
        if matches!(
            k.as_str(),
            "username" | "password" | "cert_path" | "key_path" | "security_policy" | "security_mode" | "timeout_ms"
        ) {
            continue;
        }
        let trimmed = v.trim();
        let json_val = if matches!(
            k.as_str(),
            "remote_tsap" | "application_name" | "application_uri" | "pki_dir"
        ) {
            serde_json::Value::String(v.clone())
        } else if trimmed.eq_ignore_ascii_case("true") {
            serde_json::Value::Bool(true)
        } else if trimmed.eq_ignore_ascii_case("false") {
            serde_json::Value::Bool(false)
        } else if let Ok(n) = trimmed.parse::<u64>() {
            serde_json::Value::Number(n.into())
        } else if let Ok(n) = trimmed.parse::<i64>() {
            serde_json::Value::Number(n.into())
        } else if (trimmed.starts_with('[') && trimmed.ends_with(']'))
            || (trimmed.starts_with('{') && trimmed.ends_with('}'))
        {
            serde_json::from_str::<serde_json::Value>(trimmed)
                .unwrap_or_else(|_| serde_json::Value::String(v.clone()))
        } else {
            serde_json::Value::String(v.clone())
        };
        cfg.extra.insert(k.clone(), json_val);
    }

    cfg
}

fn instantiate_driver(
    dev: &DeviceConfig,
) -> std::result::Result<(ProtocolKind, Box<dyn IndustrialDriver>), String> {
    let protocol = parse_protocol_kind(&dev.driver)
        .ok_or_else(|| format!("unsupported driver protocol `{}`", dev.driver))?;
    let endpoint_cfg = build_endpoint_config(dev, protocol);
    let driver: Box<dyn IndustrialDriver> = match protocol {
        ProtocolKind::OpcUa => Box::new(
            OpcUaDriver::new(endpoint_cfg)
                .map_err(|e| format!("OPC UA config error: {e}"))?,
        ),
        ProtocolKind::ModbusTcp => Box::new(
            ModbusTcpDriver::new(endpoint_cfg)
                .map_err(|e| format!("Modbus TCP config error: {e}"))?,
        ),
        ProtocolKind::S7CommPlus => Box::new(
            S7PlusDriver::new(endpoint_cfg)
                .map_err(|e| format!("S7CommPlus config error: {e}"))?,
        ),
        ProtocolKind::S7Classic => Box::new(
            S7ClassicDriver::new(endpoint_cfg)
                .map_err(|e| format!("S7Classic config error: {e}"))?,
        ),
        ProtocolKind::OpenProtocol => Box::new(
            OpenProtocolDriver::new(endpoint_cfg)
                .map_err(|e| format!("OpenProtocol config error: {e}"))?,
        ),
        ProtocolKind::Simulator => Box::new(SimulatedOpcUaDriver::new(endpoint_cfg)),
    };
    Ok((protocol, driver))
}

/// Spawn one background southbound driver supervisor task for every enabled device in `project`.
///
/// Also applies any YAML `TagDefinition.initial_value` (when not yet initialized) and registers
/// YAML `TagDefinition.expression` rules (derived tags via `DerivedTagEngine`, inline device
/// scaling expressions, or standalone constant expressions) so YAML project fields are never
/// silently dropped at runtime.
///
/// Updates live status snapshots in `state` (`GET /api/v1/drivers`) and streams polled/subscribed
/// values directly into `tag_engine`.
pub fn spawn_project_drivers(
    project: &ProjectConfig,
    tag_engine: Arc<TagEngine>,
    state: &CollectorState,
) -> Vec<JoinHandle<()>> {
    let scan_intervals: HashMap<&str, u64> = project
        .scan_classes
        .iter()
        .map(|sc| (sc.name.as_str(), u64::from(sc.interval_ms.max(50))))
        .collect();

    let expr_engine = Arc::new(ExpressionEngine::new());
    let mut tags_by_device: HashMap<String, Vec<BoundTag>> = HashMap::new();
    let mut yaml_derived_expr_tags = Vec::new();
    let mut yaml_standalone_expr_tags = Vec::new();

    match expand_project_tags(project) {
        Ok(expanded) => {
            let init_ts_ns = now_ns();
            for tag in expanded {
                let tag_id_opt = tag_engine.lookup(&tag.path);

                // 1. Apply YAML `initial_value` when not already initialized in TagEngine.
                if let (Some(tag_id), Some(init_val)) = (tag_id_opt, tag.initial_value.as_ref()) {
                    if !tag_engine.is_initialized(tag_id) {
                        let coerced = coerce_tag_value(init_val, tag.data_type)
                            .unwrap_or_else(|_| init_val.clone());
                        if let Err(err) =
                            tag_engine.write_value(tag_id, &coerced, init_ts_ns, Quality::GOOD)
                        {
                            warn!(path = %tag.path, %err, "failed to apply YAML initial_value");
                        }
                    }
                }

                let trimmed_expr = tag
                    .expression
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let trimmed_source = tag
                    .source_address
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);

                // 2. Partition device-bound tags vs YAML expression/derived tags.
                match (tag.device.as_deref().map(str::trim).filter(|s| !s.is_empty()), trimmed_source) {
                    (Some(device_name), Some(source_addr)) => {
                        let Some(tag_id) = tag_id_opt else {
                            continue;
                        };
                        let compiled_expr = match trimmed_expr {
                            Some(ref expr_src) => match expr_engine.compile(expr_src) {
                                Ok(compiled) => Some(compiled),
                                Err(err) => {
                                    warn!(
                                        path = %tag.path,
                                        expr = %expr_src,
                                        %err,
                                        "failed to compile inline YAML device tag expression"
                                    );
                                    None
                                }
                            },
                            None => None,
                        };
                        let interval_ms = scan_intervals
                            .get(tag.scan_class.as_str())
                            .copied()
                            .unwrap_or(DEFAULT_POLL_INTERVAL_MS);
                        tags_by_device
                            .entry(device_name.to_string())
                            .or_default()
                            .push(BoundTag {
                                tag_id,
                                source_address: source_addr,
                                data_type: tag.data_type,
                                interval_ms,
                                writable: tag.writable,
                                compiled_expr,
                            });
                    }
                    (None, Some(source_path)) => {
                        if let Some(expr_src) = trimmed_expr {
                            yaml_derived_expr_tags.push((tag, source_path, expr_src));
                        }
                    }
                    (None, None) => {
                        if let Some(expr_src) = trimmed_expr {
                            yaml_standalone_expr_tags.push((tag, expr_src));
                        }
                    }
                    (Some(_), None) => {
                        if let Some(expr_src) = trimmed_expr {
                            yaml_standalone_expr_tags.push((tag, expr_src));
                        }
                    }
                }
            }
        }
        Err(err) => {
            warn!(%err, "failed to expand project tags for driver runner");
        }
    }

    // 3. Register YAML derived expression tags (source_address -> expression -> target tag.path)
    //    into DerivedTagEngine so every COV on source_path recomputes target in real time.
    for (tag, source_path, expr_src) in yaml_derived_expr_tags {
        let rule_id = format!("yaml_expr:{}", tag.path);
        let req = UpsertDerivedTagRequest {
            id: rule_id.clone(),
            source_path: source_path.clone(),
            target_path: Some(tag.path.clone()),
            alias: String::new(),
            unit: tag.unit.clone().unwrap_or_default(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: (tag.deadband_value > 0.0).then_some(f64::from(tag.deadband_value)),
            expression: Some(expr_src.clone()),
            target_data_type: Some(tag.data_type),
            record_history: tag.history_enabled,
            sdt_deviation: None,
            enabled: true,
        };
        let active_hist = state.active_historian();
        match state.derived_engine.upsert_rule_with_hub(
            req,
            &tag_engine,
            &state.memory_tags,
            active_hist.as_deref(),
            Some(&state.subscription_hub),
        ) {
            Ok(_) => {
                info!(
                    rule_id = %rule_id,
                    source = %source_path,
                    target = %tag.path,
                    "registered YAML expression derived tag rule"
                );
            }
            Err(err) => {
                warn!(
                    rule_id = %rule_id,
                    source = %source_path,
                    target = %tag.path,
                    expr = %expr_src,
                    %err,
                    "failed to register YAML expression derived tag rule"
                );
            }
        }
    }

    // 4. Evaluate standalone parameterless / constant YAML expression tags once at startup.
    let eval_ts_ns = now_ns();
    for (tag, expr_src) in yaml_standalone_expr_tags {
        let Some(tag_id) = tag_engine.lookup(&tag.path) else {
            continue;
        };
        match expr_engine.compile(&expr_src) {
            Ok(compiled) => {
                let eval_res = if let Some(init_val) = tag.initial_value.clone() {
                    let inputs = [("x", init_val.clone()), ("value", init_val)];
                    expr_engine.eval(&compiled, &inputs)
                } else {
                    expr_engine.eval(&compiled, &[])
                };
                match eval_res {
                    Ok(computed) => {
                        let coerced =
                            coerce_tag_value(&computed, tag.data_type).unwrap_or(computed);
                        if let Err(err) =
                            tag_engine.write_value(tag_id, &coerced, eval_ts_ns, Quality::GOOD)
                        {
                            warn!(path = %tag.path, %err, "failed to write evaluated YAML expression tag");
                        }
                    }
                    Err(err) => {
                        warn!(
                            path = %tag.path,
                            expr = %expr_src,
                            %err,
                            "YAML expression tag without `source_address` failed evaluation; set `source_address` to the upstream tag path for reactive derived expressions"
                        );
                    }
                }
            }
            Err(err) => {
                warn!(
                    path = %tag.path,
                    expr = %expr_src,
                    %err,
                    "failed to compile standalone YAML expression tag"
                );
            }
        }
    }

    let mut handles = Vec::new();
    for dev in &project.devices {
        if !dev.enabled {
            info!(device = %dev.name, driver = %dev.driver, "skipping disabled southbound device");
            continue;
        }

        let bound_tags = tags_by_device.remove(&dev.name).unwrap_or_default();
        let (protocol, driver) = match instantiate_driver(dev) {
            Ok(pair) => pair,
            Err(err) => {
                warn!(
                    device = %dev.name,
                    driver = %dev.driver,
                    endpoint = %dev.endpoint,
                    %err,
                    "failed to instantiate southbound driver; recording error status"
                );
                state.upsert_driver_status(DriverStatus {
                    id: dev.name.clone(),
                    name: dev.name.clone(),
                    protocol: dev.driver.clone(),
                    endpoint: dev.endpoint.clone(),
                    tag_count: bound_tags.len(),
                    connected: false,
                    polls: 0,
                    last_error: Some(err),
                    last_poll_ms: None,
                });
                continue;
            }
        };

        let initial_status = DriverStatus {
            id: dev.name.clone(),
            name: dev.name.clone(),
            protocol: protocol.to_string(),
            endpoint: dev.endpoint.clone(),
            tag_count: bound_tags.len(),
            connected: false,
            polls: 0,
            last_error: None,
            last_poll_ms: None,
        };
        state.upsert_driver_status(initial_status.clone());

        let (write_tx, write_rx) = mpsc::channel::<DriverWriteRequest>(64);
        let write_bindings: Vec<SouthboundTagBinding> = bound_tags
            .iter()
            .map(|t| SouthboundTagBinding {
                tag_id: t.tag_id,
                driver_id: dev.name.clone(),
                protocol: protocol.to_string(),
                source_address: t.source_address.clone(),
                writable: t.writable,
                tx: write_tx.clone(),
            })
            .collect();
        state
            .southbound_writes
            .register_driver_bindings(&dev.name, write_bindings);

        let engine_clone = Arc::clone(&tag_engine);
        let expr_clone = Arc::clone(&expr_engine);
        let state_clone = state.clone();
        handles.push(tokio::spawn(async move {
            run_device_supervisor(
                driver,
                initial_status,
                bound_tags,
                write_rx,
                engine_clone,
                expr_clone,
                state_clone,
            )
            .await;
        }));
    }

    handles
}

fn apply_snapshot(
    snap: &DataValueSnapshot,
    addr_map: &HashMap<String, Vec<BoundTag>>,
    tag_engine: &TagEngine,
    expr_engine: &ExpressionEngine,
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
        let effective = if let Some(compiled) = &binding.compiled_expr {
            let inputs = [("x", raw_val.clone()), ("value", raw_val.clone())];
            match expr_engine.eval(compiled, &inputs) {
                Ok(v) => v,
                Err(err) => {
                    warn!(
                        tag_id = binding.tag_id.raw(),
                        expr = compiled.source(),
                        %err,
                        "inline YAML device tag expression evaluation failed; using raw value"
                    );
                    raw_val.clone()
                }
            }
        } else {
            raw_val.clone()
        };
        let coerced =
            coerce_tag_value(&effective, binding.data_type).unwrap_or(effective);
        let _ = tag_engine.write_value(binding.tag_id, &coerced, ts_ns, quality);
    }
}

async fn run_device_supervisor(
    mut driver: Box<dyn IndustrialDriver>,
    mut status: DriverStatus,
    bound_tags: Vec<BoundTag>,
    mut write_rx: mpsc::Receiver<DriverWriteRequest>,
    tag_engine: Arc<TagEngine>,
    expr_engine: Arc<ExpressionEngine>,
    state: CollectorState,
) {
    let mut addr_map: HashMap<String, Vec<BoundTag>> = HashMap::new();
    let mut node_ids: Vec<String> = Vec::new();
    let mut poll_interval_ms = DEFAULT_POLL_INTERVAL_MS;

    for tag in bound_tags {
        if !addr_map.contains_key(&tag.source_address) {
            node_ids.push(tag.source_address.clone());
        }
        poll_interval_ms = poll_interval_ms.min(tag.interval_ms);
        addr_map
            .entry(tag.source_address.clone())
            .or_default()
            .push(tag);
    }
    poll_interval_ms = poll_interval_ms.clamp(50, 60_000);

    let mut backoff_ms = INITIAL_BACKOFF_MS;
    let mut consecutive_connect_failures: u64 = 0;

    loop {
        drain_pending_writes_disconnected(&mut write_rx, &status.endpoint);
        match driver.connect().await {
            Ok(()) => {
                backoff_ms = INITIAL_BACKOFF_MS;
                consecutive_connect_failures = 0;
                status.connected = true;
                status.last_error = None;
                state.upsert_driver_status(status.clone());
                info!(
                    device = %status.id,
                    protocol = %status.protocol,
                    endpoint = %status.endpoint,
                    bound_nodes = node_ids.len(),
                    poll_interval_ms,
                    "southbound driver connected"
                );
            }
            Err(err) => {
                consecutive_connect_failures = consecutive_connect_failures.saturating_add(1);
                status.connected = false;
                status.last_error = Some(err.to_string());
                state.upsert_driver_status(status.clone());
                if consecutive_connect_failures == 1 {
                    warn!(
                        device = %status.id,
                        protocol = %status.protocol,
                        endpoint = %status.endpoint,
                        backoff_ms,
                        %err,
                        "southbound driver connect failed; retrying with exponential backoff"
                    );
                } else {
                    debug!(
                        device = %status.id,
                        attempt = consecutive_connect_failures,
                        backoff_ms,
                        %err,
                        "southbound driver reconnect attempt failed"
                    );
                }
                let sleep_until = tokio::time::Instant::now() + Duration::from_millis(backoff_ms);
                loop {
                    tokio::select! {
                        biased;
                        Some(req) = write_rx.recv() => {
                            let _ = req.reply_tx.send(Err(DriverError::NotConnected(status.endpoint.clone())));
                        }
                        _ = tokio::time::sleep_until(sleep_until) => {
                            break;
                        }
                    }
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue;
            }
        }

        if node_ids.is_empty() {
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    biased;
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
                            state.upsert_driver_status(status.clone());
                            break;
                        }
                    }
                }
            }
        } else {
            // Prefer native RBE subscribe(); fall back to periodic read_nodes() polling.
            match driver.subscribe(&node_ids, poll_interval_ms).await {
                Ok(mut rx) => {
                    let mut health_ticker =
                        tokio::time::interval(Duration::from_millis(poll_interval_ms.max(1_000)));
                    let mut last_status_flush = tokio::time::Instant::now()
                        .checked_sub(Duration::from_secs(1))
                        .unwrap_or_else(tokio::time::Instant::now);
                    let mut status_dirty = false;
                    loop {
                        tokio::select! {
                            biased;
                            Some(req) = write_rx.recv() => {
                                let res = driver.write_node(&req.source_address, req.value).await;
                                let _ = req.reply_tx.send(res);
                            }
                            maybe_snap = rx.recv() => {
                                match maybe_snap {
                                    Some(snap) => {
                                        apply_snapshot(&snap, &addr_map, &tag_engine, &expr_engine);
                                        status.connected = true;
                                        status.polls = status.polls.saturating_add(1);
                                        status.last_error = None;
                                        status.last_poll_ms = Some(Utc::now().timestamp_millis());
                                        status_dirty = true;
                                        if last_status_flush.elapsed() >= Duration::from_millis(500) {
                                            state.upsert_driver_status(status.clone());
                                            last_status_flush = tokio::time::Instant::now();
                                            status_dirty = false;
                                        }
                                    }
                                    None => {
                                        status.connected = false;
                                        status.last_error = Some("subscription stream closed".to_string());
                                        state.upsert_driver_status(status.clone());
                                        break;
                                    }
                                }
                            }
                            _ = health_ticker.tick() => {
                                if status_dirty {
                                    state.upsert_driver_status(status.clone());
                                    last_status_flush = tokio::time::Instant::now();
                                    status_dirty = false;
                                }
                                let health = driver.health();
                                if !health.connected {
                                    status.connected = false;
                                    status.last_error = health
                                        .last_error
                                        .or_else(|| Some("driver connection lost".to_string()));
                                    state.upsert_driver_status(status.clone());
                                    break;
                                }
                            }
                        }
                    }
                }
                Err(sub_err) => {
                    debug!(
                        device = %status.id,
                        %sub_err,
                        "RBE subscribe unavailable; falling back to periodic read_nodes polling"
                    );
                    let mut ticker =
                        tokio::time::interval(Duration::from_millis(poll_interval_ms));
                    loop {
                        tokio::select! {
                            biased;
                            Some(req) = write_rx.recv() => {
                                let res = driver.write_node(&req.source_address, req.value).await;
                                let _ = req.reply_tx.send(res);
                            }
                            _ = ticker.tick() => {
                                match driver.read_nodes(&node_ids).await {
                                    Ok(snapshots) => {
                                        for snap in &snapshots {
                                            apply_snapshot(snap, &addr_map, &tag_engine, &expr_engine);
                                        }
                                        status.connected = true;
                                        status.polls = status.polls.saturating_add(1);
                                        status.last_error = None;
                                        status.last_poll_ms = Some(Utc::now().timestamp_millis());
                                        state.upsert_driver_status(status.clone());
                                    }
                                    Err(read_err) => {
                                        warn!(
                                            device = %status.id,
                                            %read_err,
                                            "southbound poll failed; scheduling reconnect"
                                        );
                                        status.connected = false;
                                        status.last_error = Some(read_err.to_string());
                                        state.upsert_driver_status(status.clone());
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let _ = driver.disconnect().await;
        drain_pending_writes_disconnected(&mut write_rx, &status.endpoint);
        let sleep_until = tokio::time::Instant::now() + Duration::from_millis(backoff_ms);
        loop {
            tokio::select! {
                biased;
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use suremimi_core_types::{DeadbandMode, ScanClassConfig, TagDefinition, TagValue};
    use suremimi_tag_engine::udt::load_project_into_engine;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_tiny_modbus_server(
        holding_reg_100: u16,
    ) -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicU16>,
        JoinHandle<()>,
    ) {
        let reg_val = Arc::new(std::sync::atomic::AtomicU16::new(holding_reg_100));
        let reg_clone = Arc::clone(&reg_val);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let reg_conn = Arc::clone(&reg_clone);
                tokio::spawn(async move {
                    let mut mbap = [0u8; 7];
                    while sock.read_exact(&mut mbap).await.is_ok() {
                        let tx_id = u16::from_be_bytes([mbap[0], mbap[1]]);
                        let len = u16::from_be_bytes([mbap[4], mbap[5]]) as usize;
                        let unit_id = mbap[6];
                        if len < 2 {
                            break;
                        }
                        let mut pdu = vec![0u8; len - 1];
                        if sock.read_exact(&mut pdu).await.is_err() {
                            break;
                        }
                        let fc = pdu[0];
                        let resp_pdu = if fc == 0x03 {
                            let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                            let cur = reg_conn.load(std::sync::atomic::Ordering::SeqCst);
                            let mut out = Vec::with_capacity(2 + qty * 2);
                            out.push(0x03);
                            out.push((qty * 2) as u8);
                            for _ in 0..qty {
                                out.extend_from_slice(&cur.to_be_bytes());
                            }
                            out
                        } else if fc == 0x06 && pdu.len() >= 5 {
                            let new_val = u16::from_be_bytes([pdu[3], pdu[4]]);
                            reg_conn.store(new_val, std::sync::atomic::Ordering::SeqCst);
                            pdu.clone()
                        } else {
                            vec![fc | 0x80, 0x01]
                        };
                        let mut frame = Vec::with_capacity(7 + resp_pdu.len());
                        frame.extend_from_slice(&tx_id.to_be_bytes());
                        frame.extend_from_slice(&0u16.to_be_bytes());
                        frame.extend_from_slice(&((1 + resp_pdu.len()) as u16).to_be_bytes());
                        frame.push(unit_id);
                        frame.extend_from_slice(&resp_pdu);
                        if sock.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, reg_val, handle)
    }

    #[tokio::test]
    async fn driver_runner_polls_real_modbus_tcp_and_tracks_live_status() {
        let (addr, reg_val, server_handle) = spawn_tiny_modbus_server(2450).await;

        let project = ProjectConfig {
            name: "modbus-runner-test".into(),
            version: "0.1.0".into(),
            description: None,
            active_profiles: Vec::new(),
            runtime: Default::default(),
            scan_classes: vec![ScanClassConfig {
                name: "fast_50ms".into(),
                interval_ms: 50,
                mode: "poll".into(),
            }],
            devices: vec![DeviceConfig {
                name: "MODBUS_METER_01".into(),
                driver: "modbus".into(),
                endpoint: format!("modbus://{addr}"),
                enabled: true,
                params: BTreeMap::from([("unit_id".into(), "1".into())]),
            }],
            udts: Vec::new(),
            ontology_types: Vec::new(),
            udt_instances: Vec::new(),
            tags: vec![TagDefinition {
                path: "Plant/Energy/Meter01/PowerW".into(),
                data_type: DataType::F64,
                unit: Some("W".into()),
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "fast_50ms".into(),
                device: Some("MODBUS_METER_01".into()),
                source_address: Some("hr:100:u16".into()),
                expression: None,
                writable: true,
                history_enabled: false,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                entity_path: None,
                member_name: None,
                udt_name: None,
                initial_value: None,
            }],
            tag_overrides: BTreeMap::new(),
        };

        let engine = Arc::new(TagEngine::with_capacity(32, 48));
        load_project_into_engine(&project, &engine).unwrap();
        let state = CollectorState::new(engine.clone());

        let handles = spawn_project_drivers(&project, engine.clone(), &state);
        assert_eq!(handles.len(), 1);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut observed = None;
        while tokio::time::Instant::now() < deadline {
            if let Some(vtq) = engine.read_by_path("Plant/Energy/Meter01/PowerW") {
                if vtq.value == TagValue::F64(2450.0) {
                    observed = Some(vtq.value);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(observed, Some(TagValue::F64(2450.0)));

        // Verify real southbound FC06 write-through on static YAML driver!
        let tag_id = engine.lookup("Plant/Energy/Meter01/PowerW").unwrap();
        let receipt = state
            .southbound_writes
            .write_tag(
                tag_id,
                "Plant/Energy/Meter01/PowerW",
                serde_json::json!(3780),
                Duration::from_secs(3),
            )
            .await
            .expect("expected southbound binding")
            .expect("expected real Modbus FC06 write to succeed");
        assert_eq!(receipt.driver_id, "MODBUS_METER_01");
        assert_eq!(receipt.source_address, "hr:100:u16");
        assert_eq!(reg_val.load(std::sync::atomic::Ordering::SeqCst), 3780);

        // Next Modbus poll reads back 3780 directly from the mutated PLC register
        let deadline2 = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut readback = None;
        while tokio::time::Instant::now() < deadline2 {
            if let Some(vtq) = engine.read_by_path("Plant/Energy/Meter01/PowerW") {
                if vtq.value == TagValue::F64(3780.0) {
                    readback = Some(vtq.value);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(readback, Some(TagValue::F64(3780.0)));

        let statuses = state.list_driver_statuses();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].id, "MODBUS_METER_01");
        assert_eq!(statuses[0].protocol, "modbus_tcp");
        assert!(statuses[0].connected);
        assert!(statuses[0].polls >= 1);
        assert!(statuses[0].last_poll_ms.is_some());

        for h in handles {
            h.abort();
        }
        server_handle.abort();
    }

    #[tokio::test]
    async fn yaml_initial_value_and_expressions_are_wired_at_runtime() {
        let (addr, _reg_val, server_handle) = spawn_tiny_modbus_server(2450).await;

        let project = ProjectConfig {
            name: "yaml-expr-runtime-test".into(),
            version: "0.1.0".into(),
            description: None,
            active_profiles: Vec::new(),
            runtime: Default::default(),
            scan_classes: vec![ScanClassConfig {
                name: "fast_50ms".into(),
                interval_ms: 50,
                mode: "poll".into(),
            }],
            devices: vec![DeviceConfig {
                name: "MODBUS_SCALED_01".into(),
                driver: "modbus".into(),
                endpoint: format!("modbus://{addr}"),
                enabled: true,
                params: BTreeMap::from([("unit_id".into(), "1".into())]),
            }],
            udts: Vec::new(),
            ontology_types: Vec::new(),
            udt_instances: Vec::new(),
            tags: vec![
                // 1. Standalone tag with YAML initial_value
                TagDefinition {
                    path: "Plant/Oven/Zone1/TempC".into(),
                    data_type: DataType::F64,
                    unit: Some("C".into()),
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "fast_50ms".into(),
                    device: None,
                    source_address: None,
                    expression: None,
                    writable: true,
                    history_enabled: false,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    entity_path: None,
                    member_name: None,
                    udt_name: None,
                    initial_value: Some(TagValue::F64(100.0)),
                },
                // 2. Reactive YAML derived expression tag (source_address = upstream UNS path)
                TagDefinition {
                    path: "Plant/Oven/Zone1/TempF".into(),
                    data_type: DataType::F64,
                    unit: Some("F".into()),
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "fast_50ms".into(),
                    device: None,
                    source_address: Some("Plant/Oven/Zone1/TempC".into()),
                    expression: Some("x * 1.8 + 32.0".into()),
                    writable: false,
                    history_enabled: false,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    entity_path: None,
                    member_name: None,
                    udt_name: None,
                    initial_value: None,
                },
                // 3. Inline device-bound scaling expression (2450 * 0.1 = 245.0)
                TagDefinition {
                    path: "Plant/Energy/Meter01/PowerKW".into(),
                    data_type: DataType::F64,
                    unit: Some("kW".into()),
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "fast_50ms".into(),
                    device: Some("MODBUS_SCALED_01".into()),
                    source_address: Some("hr:100:u16".into()),
                    expression: Some("x * 0.1".into()),
                    writable: false,
                    history_enabled: false,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    entity_path: None,
                    member_name: None,
                    udt_name: None,
                    initial_value: None,
                },
                // 4. Standalone constant YAML expression tag
                TagDefinition {
                    path: "Plant/Config/TargetRatio".into(),
                    data_type: DataType::F64,
                    unit: None,
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "fast_50ms".into(),
                    device: None,
                    source_address: None,
                    expression: Some("2.0 * 3.5".into()),
                    writable: false,
                    history_enabled: false,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    entity_path: None,
                    member_name: None,
                    udt_name: None,
                    initial_value: None,
                },
            ],
            tag_overrides: BTreeMap::new(),
        };

        let engine = Arc::new(TagEngine::with_capacity(32, 48));
        load_project_into_engine(&project, &engine).unwrap();
        let state = CollectorState::new(engine.clone());
        let cov_bridge = state.spawn_cov_bridge(64);

        let handles = spawn_project_drivers(&project, engine.clone(), &state);

        // Initial value + immediate derived evaluation + constant expression
        assert_eq!(
            engine.read_by_path("Plant/Oven/Zone1/TempC").unwrap().value,
            TagValue::F64(100.0)
        );
        assert_eq!(
            engine.read_by_path("Plant/Oven/Zone1/TempF").unwrap().value,
            TagValue::F64(212.0)
        );
        assert_eq!(
            engine.read_by_path("Plant/Config/TargetRatio").unwrap().value,
            TagValue::F64(7.0)
        );

        // Reactive COV recomputation when upstream TempC changes to 25.0 -> 77.0 F
        let temp_c_id = engine.lookup("Plant/Oven/Zone1/TempC").unwrap();
        engine
            .write_value(temp_c_id, &TagValue::F64(25.0), now_ns(), Quality::GOOD)
            .unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut temp_f_updated = false;
        let mut scaled_kw_ok = false;
        while tokio::time::Instant::now() < deadline {
            if engine
                .read_by_path("Plant/Oven/Zone1/TempF")
                .is_some_and(|v| v.value == TagValue::F64(77.0))
            {
                temp_f_updated = true;
            }
            if engine
                .read_by_path("Plant/Energy/Meter01/PowerKW")
                .is_some_and(|v| v.value == TagValue::F64(245.0))
            {
                scaled_kw_ok = true;
            }
            if temp_f_updated && scaled_kw_ok {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(temp_f_updated, "expected YAML derived TempF to reactively update to 77.0");
        assert!(scaled_kw_ok, "expected inline Modbus scaling expression to produce 245.0");

        for h in handles {
            h.abort();
        }
        cov_bridge.abort();
        server_handle.abort();
    }
}
