//! `suremimi serve` — single-binary headless SureMimi Collector Server.
//!
//! Launches:
//! - 64-shard `TagEngine` seeded with either a declarative YAML project (`--config-dir`)
//!   or the built-in industrial workshop telemetry simulator (SEW3P drives, Paint Oven Zones 1-2,
//!   JSON sensor payload, KUKA Weld robots, Conveyor status word)
//! - Edge `HistorianPipeline` (Swinging Door Trending + segmented CRC32 Disk WAL + `MemorySink`)
//! - Live Derived Tag & Secondary Tag Configuration evaluator (`json_path`, `round_decimals`,
//!   `bit_index`, `value_map`, Rhai expressions, linear calibration, clamping, deadband)
//! - Dynamic Script Memory Tags (`/api/v1/memory-tags`)
//! - Axum HTTP REST API + Binary Delta WebSocket (`/ws/v1/tags`, `8B "SA" + 23B/Δ`)

use crate::driver_runner::spawn_project_drivers;
use anyhow::{Context, Result};
use async_trait::async_trait;
use axum::serve::ListenerExt;
use chrono::Utc;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use suremimi_collector_server::{
    apply_effective_runtime_delta, build_router, spawn_core_config_sync,
    spawn_mqtt_bridge_with_shutdown, sync_historian_tag_policies, BootstrapRuntimeInfo,
    CollectorState, ConfigReloadReport, ConfigReloader, DriverStatus, GanTunnelConfig,
    MimiStateStore, MqttBridgeConfig, MqttPayloadFormat, NodeIdentity, PythonWorkerConfig,
    RunningMqttHandle, DEFAULT_CORE_CONFIG_SYNC_INTERVAL, DEFAULT_HEARTBEAT_INTERVAL,
};
use suremimi_core_types::{
    DataType, HistoryRouteRule, ProjectConfig, Quality, RuntimeConfig, TagId, TagWrite,
    TdengineSuperTableSpec,
};
use suremimi_historian::{
    resolve_super_table_specs, resolve_tag_history_policy, CachedHistorySink, ClickHouseConfig,
    ClickHouseSink, HistorianPipeline, HistorianPipelineConfig, HistoryRouter, HistorySink,
    InfluxDbConfig, InfluxDbSink, MemorySink, QuestDbConfig, QuestDbSink, QuestDbTransport,
    SdtConfig, TdengineConfig, TdengineSink, WalConfig, DEFAULT_WAL_MAX_TOTAL_BYTES,
};
use suremimi_storage_config::load_from_dir_with_profiles;
use suremimi_tag_engine::udt::{expand_project_tags, load_project_into_engine};
use suremimi_tag_engine::{TagEngine, TagRegistration};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};

const ENV_PROFILES: &str = "SUREMIMI_PROFILES";
const ENV_BIND: &str = "SUREMIMI_BIND";
const ENV_INSTANCE_ID: &str = "SUREMIMI_INSTANCE_ID";
const ENV_DISPLAY_NAME: &str = "SUREMIMI_DISPLAY_NAME";
const ENV_SITE: &str = "SUREMIMI_SITE";
const ENV_WORKSHOP: &str = "SUREMIMI_WORKSHOP";
const ENV_WAL_DIR: &str = "SUREMIMI_WAL_DIR";
const ENV_WAL_MAX_TOTAL_BYTES: &str = "SUREMIMI_WAL_MAX_TOTAL_BYTES";
const ENV_TLS_CERT: &str = "SUREMIMI_TLS_CERT";
const ENV_TLS_KEY: &str = "SUREMIMI_TLS_KEY";
const ENV_CORE_URL: &str = "SUREMIMI_CORE_URL";
const ENV_CORE_CONFIG_SERVER_URL: &str = "SURECORE_CONFIG_SERVER_URL";
const ENV_CORE_INTERNAL_SECRET: &str = "SURECORE_INTERNAL_SECRET";
const ENV_AUGEN_URL: &str = "SUREMIMI_AUGEN_URL";
const ENV_AUGEN_URLS: &str = "SUREMIMI_AUGEN_URLS";
const ENV_GAN_TOKEN: &str = "SUREMIMI_GAN_TOKEN";
const ENV_GAN_TAG_PREFIX: &str = "SUREMIMI_GAN_TAG_PREFIX";
const ENV_API_TOKEN: &str = "SUREMIMI_API_TOKEN";
const ENV_ALLOW_ANONYMOUS_LAN: &str = "SUREMIMI_ALLOW_ANONYMOUS_LAN";
const ENV_READ_ONLY: &str = "SUREMIMI_READ_ONLY";
const ENV_PYTHON_BIN: &str = "SUREMIMI_PYTHON_BIN";
const ENV_DISABLE_PYTHON_WORKER: &str = "SUREMIMI_DISABLE_PYTHON_WORKER";
const ENV_NO_SIM: &str = "SUREMIMI_NO_SIM";
const ENV_SIM_INTERVAL_MS: &str = "SUREMIMI_SIM_INTERVAL_MS";
const ENV_MQTT_URL: &str = "SUREMIMI_MQTT_URL";
const ENV_MQTT_FORMAT: &str = "SUREMIMI_MQTT_FORMAT";
const ENV_MQTT_TOPIC_PREFIX: &str = "SUREMIMI_MQTT_TOPIC_PREFIX";
const ENV_MQTT_GROUP_ID: &str = "SUREMIMI_MQTT_GROUP_ID";
const ENV_MQTT_NODE_ID: &str = "SUREMIMI_MQTT_NODE_ID";
const ENV_MQTT_USERNAME: &str = "SUREMIMI_MQTT_USERNAME";
const ENV_MQTT_PASSWORD: &str = "SUREMIMI_MQTT_PASSWORD";
const ENV_MQTT_QOS: &str = "SUREMIMI_MQTT_QOS";
const ENV_MQTT_CA_CERT: &str = "SUREMIMI_MQTT_CA_CERT";
const ENV_MQTT_INSECURE_TLS: &str = "SUREMIMI_MQTT_INSECURE_TLS";
const ENV_MQTT_ALLOW_WRITE_BACK: &str = "SUREMIMI_MQTT_ALLOW_WRITE_BACK";
const ENV_HISTORIAN_SINK: &str = "SUREMIMI_HISTORIAN_SINK";
const ENV_TDENGINE_URL: &str = "SUREMIMI_TDENGINE_URL";
const ENV_TDENGINE_DB: &str = "SUREMIMI_TDENGINE_DB";
const ENV_TDENGINE_SUPERTABLE: &str = "SUREMIMI_TDENGINE_SUPERTABLE";
const ENV_TDENGINE_USER: &str = "SUREMIMI_TDENGINE_USER";
const ENV_TDENGINE_PASS: &str = "SUREMIMI_TDENGINE_PASS";
const ENV_QUESTDB_URL: &str = "SUREMIMI_QUESTDB_URL";
const ENV_QUESTDB_TOKEN: &str = "SUREMIMI_QUESTDB_TOKEN";
const ENV_QUESTDB_MEASUREMENT: &str = "SUREMIMI_QUESTDB_MEASUREMENT";
const ENV_INFLUXDB_URL: &str = "SUREMIMI_INFLUXDB_URL";
const ENV_INFLUXDB_ORG: &str = "SUREMIMI_INFLUXDB_ORG";
const ENV_INFLUXDB_BUCKET: &str = "SUREMIMI_INFLUXDB_BUCKET";
const ENV_INFLUXDB_TOKEN: &str = "SUREMIMI_INFLUXDB_TOKEN";
const ENV_INFLUXDB_MEASUREMENT: &str = "SUREMIMI_INFLUXDB_MEASUREMENT";
const ENV_CLICKHOUSE_URL: &str = "SUREMIMI_CLICKHOUSE_URL";
const ENV_CLICKHOUSE_DB: &str = "SUREMIMI_CLICKHOUSE_DB";
const ENV_CLICKHOUSE_TABLE: &str = "SUREMIMI_CLICKHOUSE_TABLE";
const ENV_CLICKHOUSE_USER: &str = "SUREMIMI_CLICKHOUSE_USER";
const ENV_CLICKHOUSE_PASS: &str = "SUREMIMI_CLICKHOUSE_PASS";

/// CLI configuration for `suremimi serve`.
///
/// Every optional field falls back in deterministic 4-layer order:
/// `CLI explicit flag > Environment variable (SUREMIMI_*) > Active Profile(s) YAML > Base runtime.yaml > Built-in default`.
#[derive(Clone, Debug, Default)]
pub struct ServeConfig {
    pub bind: Option<String>,
    pub instance_id: Option<String>,
    pub display_name: Option<String>,
    pub site: Option<String>,
    pub workshop: Option<String>,
    pub core_url: Option<String>,
    pub augen_url: Option<String>,
    pub augen_urls: Vec<String>,
    pub gan_token: Option<String>,
    pub gan_tag_prefix: Option<String>,
    pub mqtt_url: Option<String>,
    pub mqtt_format: Option<String>,
    pub mqtt_topic_prefix: Option<String>,
    pub mqtt_group_id: Option<String>,
    pub mqtt_node_id: Option<String>,
    pub mqtt_username: Option<String>,
    pub mqtt_password: Option<String>,
    pub mqtt_qos: Option<u8>,
    pub mqtt_ca_cert: Option<String>,
    pub mqtt_insecure_tls: Option<bool>,
    pub mqtt_allow_write_back: Option<bool>,
    pub sim_interval_ms: Option<u64>,
    pub wal_dir: Option<PathBuf>,
    pub wal_max_total_bytes: Option<u64>,
    pub historian_sink: Option<String>,
    pub tdengine_url: Option<String>,
    pub tdengine_db: Option<String>,
    pub tdengine_supertable: Option<String>,
    pub tdengine_user: Option<String>,
    pub tdengine_pass: Option<String>,
    pub questdb_url: Option<String>,
    pub questdb_token: Option<String>,
    pub questdb_measurement: Option<String>,
    pub influxdb_url: Option<String>,
    pub influxdb_org: Option<String>,
    pub influxdb_bucket: Option<String>,
    pub influxdb_token: Option<String>,
    pub influxdb_measurement: Option<String>,
    pub clickhouse_url: Option<String>,
    pub clickhouse_db: Option<String>,
    pub clickhouse_table: Option<String>,
    pub clickhouse_user: Option<String>,
    pub clickhouse_pass: Option<String>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub config_dir: Option<PathBuf>,
    pub profiles: Vec<String>,
    pub python_bin: Option<String>,
    pub disable_python_worker: Option<bool>,
    pub no_sim: Option<bool>,
    pub api_token: Option<String>,
    pub allow_anonymous_lan: Option<bool>,
    pub read_only: Option<bool>,
    pub parent_stdin_watchdog: bool,
}

/// Resolve active profile names from explicit CLI `--profile` args or `SUREMIMI_PROFILES` env var.
pub fn resolve_profiles_list(cli_profiles: &[String]) -> Vec<String> {
    let raw_list: Vec<String> = if !cli_profiles.is_empty() {
        cli_profiles.to_vec()
    } else if let Ok(env_val) = std::env::var(ENV_PROFILES) {
        env_val
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    } else {
        Vec::new()
    };

    let mut out = Vec::new();
    for item in raw_list {
        for part in item.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && !out.iter().any(|x: &String| x == trimmed) {
                out.push(trimmed.to_string());
            }
        }
    }
    out
}

fn parse_env_bool(env_key: &str) -> Option<bool> {
    std::env::var(env_key).ok().and_then(|v| {
        match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => None,
        }
    })
}

fn resolve_bool_4(cli: Option<bool>, env_key: &str, yaml: Option<bool>, default: bool) -> bool {
    cli.or_else(|| parse_env_bool(env_key))
        .or(yaml)
        .unwrap_or(default)
}

fn resolve_opt_3(cli: Option<&str>, env: Option<&str>, yaml: Option<&str>) -> Option<String> {
    normalize_non_empty(cli)
        .or_else(|| normalize_non_empty(env))
        .or_else(|| normalize_non_empty(yaml))
}

fn resolve_opt_4(cli: Option<&str>, env_key: &str, yaml: Option<&str>) -> Option<String> {
    let env_val = std::env::var(env_key).ok();
    resolve_opt_3(cli, env_val.as_deref(), yaml)
}

fn resolve_str_4(
    cli: Option<&str>,
    env_key: &str,
    yaml: Option<&str>,
    default_val: &str,
) -> String {
    resolve_opt_4(cli, env_key, yaml).unwrap_or_else(|| default_val.to_string())
}

fn resolve_u64_4(cli: Option<u64>, env_key: &str, yaml: Option<u64>, default: u64) -> u64 {
    cli.or_else(|| {
        std::env::var(env_key)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
    })
    .or(yaml)
    .unwrap_or(default)
}

/// Build the compiled [`HistoryRouter`] and resolved [`TdengineSuperTableSpec`] list (with any
/// `wide` UDT columns auto-derived from `project.udts`) for a project and historian sink.
pub fn build_history_router_for_project(
    project: Option<&ProjectConfig>,
    sink_kind: &str,
    default_target: &str,
    site: &str,
    workshop: &str,
) -> (Arc<HistoryRouter>, Vec<TdengineSuperTableSpec>) {
    let mut default_tags = BTreeMap::new();
    if !site.trim().is_empty() {
        default_tags.insert("site".to_string(), site.trim().to_string());
    }
    if !workshop.trim().is_empty() {
        default_tags.insert("workshop".to_string(), workshop.trim().to_string());
    }

    let Some(proj) = project else {
        return (
            Arc::new(HistoryRouter::from_expanded_tags(
                default_target.to_string(),
                Vec::new(),
                &[],
                HashMap::new(),
                default_tags,
            )),
            Vec::new(),
        );
    };

    let (resolved_stables, udt_auto_targets) =
        resolve_super_table_specs(&proj.runtime.historian.tdengine.super_tables, &proj.udts);

    // Sink-specific routing rules take precedence over shared `historian.routing` rules
    let mut rules: Vec<HistoryRouteRule> = match sink_kind {
        "tdengine" => proj.runtime.historian.tdengine.routing.clone(),
        "questdb" => proj.runtime.historian.questdb.routing.clone(),
        "influxdb" | "influx" | "influxdb2" | "influxdb3" => {
            proj.runtime.historian.influxdb.routing.clone()
        }
        "clickhouse" | "ch" => proj.runtime.historian.clickhouse.routing.clone(),
        _ => proj.runtime.historian.tdengine.routing.clone(),
    };
    rules.extend(proj.runtime.historian.routing.iter().cloned());

    let expanded = expand_project_tags(proj).unwrap_or_default();
    let auto_map = if sink_kind == "tdengine" || sink_kind == "memory" || sink_kind == "mem" {
        udt_auto_targets
    } else {
        HashMap::new()
    };

    let router = Arc::new(HistoryRouter::from_expanded_tags(
        default_target.to_string(),
        rules,
        &expanded,
        auto_map,
        default_tags,
    ));

    (router, resolved_stables)
}

fn validate_bind_security(
    bind_addr: SocketAddr,
    api_token: Option<&str>,
    allow_anonymous_lan: bool,
) -> Result<()> {
    if !bind_addr.ip().is_loopback() && api_token.is_none() && !allow_anonymous_lan {
        anyhow::bail!(
            "refusing to bind non-loopback address `{bind_addr}` without API authentication: \
             REST endpoints expose southbound PLC writes (`/api/v1/tags/write`), dynamic driver config, \
             and managed Python script execution. Set `--api-token <SECRET>` (or `SUREMIMI_API_TOKEN`), \
             bind to `127.0.0.1`, or explicitly opt in with `--allow-anonymous-lan` (isolated lab networks only)."
        );
    }
    Ok(())
}

fn normalize_non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn parse_questdb_transport(raw_url: &str) -> Result<(QuestDbTransport, String)> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        anyhow::bail!("--questdb-url must not be empty");
    }
    if let Some(addr) = trimmed.strip_prefix("tcp://") {
        let addr = addr.trim().trim_end_matches('/');
        if addr.is_empty() {
            anyhow::bail!("invalid QuestDB TCP URL `{trimmed}`");
        }
        return Ok((
            QuestDbTransport::Tcp {
                addr: addr.to_string(),
            },
            format!("tcp://{addr}"),
        ));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        let normalized = if let Some(scheme_end) = trimmed.find("://") {
            let after_scheme = &trimmed[scheme_end + 3..];
            if !after_scheme.contains('/') {
                format!("{trimmed}/write")
            } else if after_scheme.ends_with('/') {
                format!("{trimmed}write")
            } else {
                trimmed.to_string()
            }
        } else {
            trimmed.to_string()
        };
        return Ok((
            QuestDbTransport::Http {
                url: normalized.clone(),
                auth_token: None,
            },
            normalized,
        ));
    }
    anyhow::bail!(
        "invalid --questdb-url `{trimmed}` (expected http(s)://host:9000/write or tcp://host:9009)"
    );
}

struct WiredHistorian {
    pipeline: Arc<HistorianPipeline>,
    memory_cache: Arc<MemorySink>,
    history_reader: Option<Arc<CachedHistorySink>>,
    sink_name: String,
    sink_target: Option<String>,
    replayed_wal_points: usize,
}

fn start_historian_pipeline(
    cfg: &ServeConfig,
    yaml_rt: &RuntimeConfig,
    project: Option<&ProjectConfig>,
    site: &str,
    workshop: &str,
    wal_dir: &PathBuf,
    hist_cfg: HistorianPipelineConfig,
) -> Result<WiredHistorian> {
    let sink_kind = resolve_str_4(
        cfg.historian_sink.as_deref(),
        ENV_HISTORIAN_SINK,
        yaml_rt.historian.sink.as_deref(),
        "memory",
    )
    .to_ascii_lowercase();

    let memory_cache = Arc::new(MemorySink::new());

    match sink_kind.as_str() {
        "memory" | "mem" => {
            let (pipeline_raw, replayed_wal_points) =
                HistorianPipeline::start_with_memory_sink_replay(hist_cfg, memory_cache.clone())
                    .with_context(|| {
                        format!("failed to start HistorianPipeline at {:?}", wal_dir)
                    })?;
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
            let td_yaml = &yaml_rt.historian.tdengine;
            let endpoint_url = resolve_str_4(
                cfg.tdengine_url.as_deref(),
                ENV_TDENGINE_URL,
                td_yaml.endpoint_url.as_deref(),
                &defaults.endpoint_url,
            );
            let database = resolve_str_4(
                cfg.tdengine_db.as_deref(),
                ENV_TDENGINE_DB,
                td_yaml.database.as_deref(),
                &defaults.database,
            );
            let super_table = resolve_str_4(
                cfg.tdengine_supertable.as_deref(),
                ENV_TDENGINE_SUPERTABLE,
                td_yaml.super_table.as_deref(),
                &defaults.super_table,
            );
            let username = resolve_str_4(
                cfg.tdengine_user.as_deref(),
                ENV_TDENGINE_USER,
                td_yaml.username.as_deref(),
                &defaults.username,
            );
            let password = resolve_str_4(
                cfg.tdengine_pass.as_deref(),
                ENV_TDENGINE_PASS,
                td_yaml.password.as_deref(),
                &defaults.password,
            );
            let timeout_ms = td_yaml.timeout_ms.unwrap_or(defaults.timeout_ms);
            let auto_create_schema = td_yaml
                .auto_create_schema
                .unwrap_or(defaults.auto_create_schema);

            let (router, resolved_stables) = build_history_router_for_project(
                project,
                "tdengine",
                &super_table,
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
                routing: td_yaml.routing.clone(),
            })
            .context("failed to initialize TDengine historian sink")?
            .with_router(router);

            let primary: Arc<dyn HistorySink> = Arc::new(td_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw =
                HistorianPipeline::start(hist_cfg, Arc::clone(&cached_sink) as Arc<dyn HistorySink>)
                    .with_context(|| {
                        format!(
                            "failed to start TDengine HistorianPipeline at {:?}",
                            wal_dir
                        )
                    })?;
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
            let qdb_yaml = &yaml_rt.historian.questdb;
            let raw_url = resolve_str_4(
                cfg.questdb_url.as_deref(),
                ENV_QUESTDB_URL,
                qdb_yaml.url.as_deref(),
                "http://127.0.0.1:9000/write",
            );
            let qdb_token = resolve_opt_4(
                cfg.questdb_token.as_deref(),
                ENV_QUESTDB_TOKEN,
                qdb_yaml.token.as_deref(),
            );
            let measurement = resolve_str_4(
                cfg.questdb_measurement.as_deref(),
                ENV_QUESTDB_MEASUREMENT,
                qdb_yaml.measurement.as_deref(),
                &defaults.measurement,
            );
            let timeout_ms = qdb_yaml.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (mut transport, target_display) = parse_questdb_transport(&raw_url)?;
            if let QuestDbTransport::Http { auth_token, .. } = &mut transport {
                *auth_token = qdb_token;
            }
            let (router, _) = build_history_router_for_project(
                project,
                "questdb",
                &measurement,
                site,
                workshop,
            );
            let qdb_sink = QuestDbSink::new(QuestDbConfig {
                transport,
                measurement,
                timeout_ms,
            })
            .context("failed to initialize QuestDB historian sink")?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(qdb_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw =
                HistorianPipeline::start(hist_cfg, Arc::clone(&cached_sink) as Arc<dyn HistorySink>)
                    .with_context(|| {
                        format!(
                            "failed to start QuestDB HistorianPipeline at {:?}",
                            wal_dir
                        )
                    })?;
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
            let in_yaml = &yaml_rt.historian.influxdb;
            let endpoint_url = resolve_str_4(
                cfg.influxdb_url.as_deref(),
                ENV_INFLUXDB_URL,
                in_yaml.url.as_deref(),
                &defaults.endpoint_url,
            );
            let org = resolve_str_4(
                cfg.influxdb_org.as_deref(),
                ENV_INFLUXDB_ORG,
                in_yaml.org.as_deref(),
                &defaults.org,
            );
            let bucket = resolve_str_4(
                cfg.influxdb_bucket.as_deref(),
                ENV_INFLUXDB_BUCKET,
                in_yaml.bucket.as_deref(),
                &defaults.bucket,
            );
            let token = resolve_opt_4(
                cfg.influxdb_token.as_deref(),
                ENV_INFLUXDB_TOKEN,
                in_yaml.token.as_deref(),
            );
            let measurement = resolve_str_4(
                cfg.influxdb_measurement.as_deref(),
                ENV_INFLUXDB_MEASUREMENT,
                in_yaml.measurement.as_deref(),
                &defaults.measurement,
            );
            let timeout_ms = in_yaml.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (router, _) = build_history_router_for_project(
                project,
                "influxdb",
                &measurement,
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
            .context("failed to initialize InfluxDB historian sink")?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(influx_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw =
                HistorianPipeline::start(hist_cfg, Arc::clone(&cached_sink) as Arc<dyn HistorySink>)
                    .with_context(|| {
                        format!(
                            "failed to start InfluxDB HistorianPipeline at {:?}",
                            wal_dir
                        )
                    })?;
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
            let ch_yaml = &yaml_rt.historian.clickhouse;
            let endpoint_url = resolve_str_4(
                cfg.clickhouse_url.as_deref(),
                ENV_CLICKHOUSE_URL,
                ch_yaml.url.as_deref(),
                &defaults.endpoint_url,
            );
            let database = resolve_str_4(
                cfg.clickhouse_db.as_deref(),
                ENV_CLICKHOUSE_DB,
                ch_yaml.database.as_deref(),
                &defaults.database,
            );
            let table = resolve_str_4(
                cfg.clickhouse_table.as_deref(),
                ENV_CLICKHOUSE_TABLE,
                ch_yaml.table.as_deref(),
                &defaults.table,
            );
            let username = resolve_str_4(
                cfg.clickhouse_user.as_deref(),
                ENV_CLICKHOUSE_USER,
                ch_yaml.username.as_deref(),
                &defaults.username,
            );
            let password = resolve_str_4(
                cfg.clickhouse_pass.as_deref(),
                ENV_CLICKHOUSE_PASS,
                ch_yaml.password.as_deref(),
                &defaults.password,
            );
            let auto_create_table = ch_yaml
                .auto_create_table
                .unwrap_or(defaults.auto_create_table);
            let timeout_ms = ch_yaml.timeout_ms.unwrap_or(defaults.timeout_ms);
            let (router, _) = build_history_router_for_project(
                project,
                "clickhouse",
                &table,
                site,
                workshop,
            );
            let target_display = format!(
                "{}/{} ({})",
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
                routing: ch_yaml.routing.clone(),
            })
            .context("failed to initialize ClickHouse historian sink")?
            .with_router(router);
            let primary: Arc<dyn HistorySink> = Arc::new(ch_sink);
            let cached_sink = Arc::new(CachedHistorySink::new(primary, memory_cache.clone()));
            let pipeline_raw =
                HistorianPipeline::start(hist_cfg, Arc::clone(&cached_sink) as Arc<dyn HistorySink>)
                    .with_context(|| {
                        format!(
                            "failed to start ClickHouse HistorianPipeline at {:?}",
                            wal_dir
                        )
                    })?;
            Ok(WiredHistorian {
                pipeline: Arc::new(pipeline_raw),
                memory_cache,
                history_reader: Some(cached_sink),
                sink_name: "clickhouse".to_string(),
                sink_target: Some(target_display),
                replayed_wal_points: 0,
            })
        }
        other => {
            anyhow::bail!(
                "unsupported --historian-sink `{other}` (expected one of: memory, tdengine, questdb, influxdb, clickhouse)"
            );
        }
    }
}

/// Dedicated OS-thread stdin EOF watchdog for zero-orphan managed local sidecar launches.
///
/// Loops reading from `std::io::stdin()`; as soon as the parent closes the pipe or crashes
/// (including `SIGKILL -9`), `read()` returns `Ok(0)` or an I/O error. This immediately logs
/// the shutdown event, signals Axum graceful shutdown, and arms a 700ms hard failsafe thread
/// so SureMimi always exits well within 1s (and closing its child stdin pipe tears down the
/// managed Python worker within ~50ms).
fn spawn_parent_stdin_watchdog(
    shutdown_notify: Arc<Notify>,
    watchdog_triggered: Arc<AtomicBool>,
) {
    let _ = std::thread::Builder::new()
        .name("parent-stdin-watchdog".to_string())
        .spawn(move || {
            let mut stdin = std::io::stdin();
            let mut buf = [0u8; 64];
            let err_opt: Option<std::io::Error> = loop {
                match stdin.read(&mut buf) {
                    Ok(0) => break None,
                    Ok(_) => {
                        // Discard any parent keepalive bytes and continue watching for EOF.
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                        continue;
                    }
                    Err(err) => break Some(err),
                }
            };

            // CRITICAL: Arm the hard failsafe and signal shutdown BEFORE any stdout/tracing I/O!
            // When the parent process dies via SIGKILL -9, parent's stdout pipe closes at the exact
            // same instant as stdin — writing to a broken stdout pipe can panic inside tracing_subscriber.
            let _ = std::thread::Builder::new()
                .name("sidecar-exit-failsafe".to_string())
                .spawn(|| {
                    std::thread::sleep(Duration::from_millis(700));
                    std::process::exit(0);
                });

            watchdog_triggered.store(true, Ordering::Release);
            shutdown_notify.notify_waiters();

            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(err) = err_opt {
                    info!(
                        %err,
                        "parent stdin EOF detected; shutting down SureMimi sidecar cleanly"
                    );
                } else {
                    info!("parent stdin EOF detected; shutting down SureMimi sidecar cleanly");
                }
            }));
        });
}

struct SewDriveTags {
    act_speed: TagId,
    set_speed: TagId,
    act_current: TagId,
    torque: TagId,
    fault_code: TagId,
    status: TagId,
}

struct OvenZone1Tags {
    act_temp: TagId,
    set_temp: TagId,
    fan_speed: TagId,
    burner_valve: TagId,
    sensor_json: TagId,
}

struct OvenZone2Tags {
    act_temp: TagId,
    set_temp: TagId,
    fan_speed: TagId,
}

struct WeldRobotTags {
    weld_current: TagId,
    weld_voltage: TagId,
    cycle_time: TagId,
    spot_count: TagId,
    status: TagId,
}

struct WorkshopTags {
    estop_ok: TagId,
    door_closed: TagId,
    sew_drives: Vec<SewDriveTags>,
    oven_z1: OvenZone1Tags,
    oven_z2: OvenZone2Tags,
    weld_r01: WeldRobotTags,
    weld_r02: WeldRobotTags,
    conveyor_estop_tripped: TagId,
    conveyor_status_word: TagId,
    conveyor_mode_code: TagId,
}

fn now_ns() -> i64 {
    Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| Utc::now().timestamp_millis() * 1_000_000)
}

fn reg_tag(engine: &TagEngine, path: &str, data_type: DataType, history: bool) -> Result<TagId> {
    let mut reg = TagRegistration::simple(path, data_type);
    reg.history_enabled = history;
    engine
        .register_tag(&reg)
        .with_context(|| format!("failed to register tag `{path}`"))
}

fn bootstrap_workshop_tags(engine: &TagEngine) -> Result<WorkshopTags> {
    let estop_ok = reg_tag(engine, "Plant/Safety/Line1/EStopOk", DataType::I64, true)?;
    let door_closed = reg_tag(engine, "Plant/Safety/Line1/DoorClosed", DataType::I64, true)?;

    let mut sew_drives = Vec::with_capacity(4);
    for i in 0..4usize {
        let base = format!("Plant/Trim/Line1/SEW3P_{i:02}");
        sew_drives.push(SewDriveTags {
            act_speed: reg_tag(engine, &format!("{base}/ActSpeed"), DataType::F64, true)?,
            set_speed: reg_tag(engine, &format!("{base}/SetSpeed"), DataType::F64, true)?,
            act_current: reg_tag(engine, &format!("{base}/ActCurrent"), DataType::F64, true)?,
            torque: reg_tag(engine, &format!("{base}/Torque"), DataType::F64, true)?,
            fault_code: reg_tag(engine, &format!("{base}/FaultCode"), DataType::I64, true)?,
            status: reg_tag(engine, &format!("{base}/Status"), DataType::I64, true)?,
        });
    }

    let oven_z1 = OvenZone1Tags {
        act_temp: reg_tag(engine, "Plant/Paint/Oven/Zone1/ActTemp", DataType::F64, true)?,
        set_temp: reg_tag(engine, "Plant/Paint/Oven/Zone1/SetTemp", DataType::F64, true)?,
        fan_speed: reg_tag(engine, "Plant/Paint/Oven/Zone1/FanSpeed", DataType::F64, true)?,
        burner_valve: reg_tag(
            engine,
            "Plant/Paint/Oven/Zone1/BurnerValve",
            DataType::F64,
            true,
        )?,
        sensor_json: reg_tag(
            engine,
            "Plant/Paint/Oven/Zone1/SensorJson",
            DataType::Str,
            false,
        )?,
    };

    let oven_z2 = OvenZone2Tags {
        act_temp: reg_tag(engine, "Plant/Paint/Oven/Zone2/ActTemp", DataType::F64, true)?,
        set_temp: reg_tag(engine, "Plant/Paint/Oven/Zone2/SetTemp", DataType::F64, true)?,
        fan_speed: reg_tag(engine, "Plant/Paint/Oven/Zone2/FanSpeed", DataType::F64, true)?,
    };

    let register_robot = |name: &str| -> Result<WeldRobotTags> {
        let base = format!("Plant/Weld/Line1/{name}");
        Ok(WeldRobotTags {
            weld_current: reg_tag(engine, &format!("{base}/WeldCurrent"), DataType::F64, true)?,
            weld_voltage: reg_tag(engine, &format!("{base}/WeldVoltage"), DataType::F64, true)?,
            cycle_time: reg_tag(engine, &format!("{base}/CycleTime"), DataType::F64, true)?,
            spot_count: reg_tag(engine, &format!("{base}/SpotCount"), DataType::I64, true)?,
            status: reg_tag(engine, &format!("{base}/Status"), DataType::I64, true)?,
        })
    };
    let weld_r01 = register_robot("KUKA_R01")?;
    let weld_r02 = register_robot("KUKA_R02")?;

    let conveyor_estop_tripped = reg_tag(
        engine,
        "Plant/Trim/Line1/Conveyor/EStopTripped",
        DataType::I64,
        true,
    )?;
    let conveyor_status_word = reg_tag(
        engine,
        "Plant/Trim/Line1/Conveyor/StatusWord",
        DataType::I64,
        true,
    )?;
    let conveyor_mode_code = reg_tag(
        engine,
        "Plant/Trim/Line1/Conveyor/ModeCode",
        DataType::I64,
        true,
    )?;

    let ts = now_ns();
    let mut init_writes = vec![
        TagWrite::i64(estop_ok, 1, ts, Quality::GOOD),
        TagWrite::i64(door_closed, 1, ts, Quality::GOOD),
        TagWrite::f64(oven_z1.act_temp, 182.345, ts, Quality::GOOD),
        TagWrite::f64(oven_z1.set_temp, 185.0, ts, Quality::GOOD),
        TagWrite::f64(oven_z1.fan_speed, 1180.0, ts, Quality::GOOD),
        TagWrite::f64(oven_z1.burner_valve, 62.5432, ts, Quality::GOOD),
        TagWrite::f64(oven_z2.act_temp, 176.125, ts, Quality::GOOD),
        TagWrite::f64(oven_z2.set_temp, 178.0, ts, Quality::GOOD),
        TagWrite::f64(oven_z2.fan_speed, 1120.0, ts, Quality::GOOD),
        TagWrite::f64(weld_r01.weld_current, 11.4, ts, Quality::GOOD),
        TagWrite::f64(weld_r01.weld_voltage, 24.2, ts, Quality::GOOD),
        TagWrite::f64(weld_r01.cycle_time, 3.8, ts, Quality::GOOD),
        TagWrite::i64(weld_r01.spot_count, 1024, ts, Quality::GOOD),
        TagWrite::i64(weld_r01.status, 1, ts, Quality::GOOD),
        TagWrite::f64(weld_r02.weld_current, 11.1, ts, Quality::GOOD),
        TagWrite::f64(weld_r02.weld_voltage, 23.9, ts, Quality::GOOD),
        TagWrite::f64(weld_r02.cycle_time, 4.0, ts, Quality::GOOD),
        TagWrite::i64(weld_r02.spot_count, 988, ts, Quality::GOOD),
        TagWrite::i64(weld_r02.status, 1, ts, Quality::GOOD),
        TagWrite::i64(conveyor_estop_tripped, 0, ts, Quality::GOOD),
        TagWrite::i64(conveyor_status_word, 0b0011, ts, Quality::GOOD),
        TagWrite::i64(conveyor_mode_code, 1, ts, Quality::GOOD),
    ];

    for (idx, drv) in sew_drives.iter().enumerate() {
        let base_speed = 1450.0 + (idx as f64) * 15.0;
        init_writes.push(TagWrite::f64(drv.set_speed, base_speed, ts, Quality::GOOD));
        init_writes.push(TagWrite::f64(drv.act_speed, base_speed, ts, Quality::GOOD));
        init_writes.push(TagWrite::f64(
            drv.act_current,
            12.4 + (idx as f64) * 0.4,
            ts,
            Quality::GOOD,
        ));
        init_writes.push(TagWrite::f64(
            drv.torque,
            46.0 + (idx as f64) * 1.5,
            ts,
            Quality::GOOD,
        ));
        init_writes.push(TagWrite::i64(drv.fault_code, 0, ts, Quality::GOOD));
        init_writes.push(TagWrite::i64(drv.status, 1, ts, Quality::GOOD));
    }

    engine.write_batch(&init_writes);
    let init_json = r#"{"device":"OVEN_Z1","readings":{"temp":182.3456,"fan_rpm":1180.25,"ok":true},"channels":[{"id":0,"value":62.5432}]}"#;
    let _ = engine.write_string(oven_z1.sensor_json, Arc::from(init_json), ts, Quality::GOOD);

    Ok(WorkshopTags {
        estop_ok,
        door_closed,
        sew_drives,
        oven_z1,
        oven_z2,
        weld_r01,
        weld_r02,
        conveyor_estop_tripped,
        conveyor_status_word,
        conveyor_mode_code,
    })
}

fn spawn_simulation_loop(
    tag_engine: Arc<TagEngine>,
    tags: Arc<WorkshopTags>,
    state: CollectorState,
    interval_ms: u64,
) -> tokio::task::JoinHandle<()> {
    let tick_ms = interval_ms.max(20);
    let mut sim_status = DriverStatus {
        id: "builtin-sim".to_string(),
        name: "Built-in Workshop Simulator".to_string(),
        protocol: "simulator".to_string(),
        endpoint: "sim://workshop".to_string(),
        tag_count: tag_engine.tag_count(),
        connected: true,
        polls: 0,
        last_error: None,
        last_poll_ms: Some(Utc::now().timestamp_millis()),
    };
    state.upsert_driver_status(sim_status.clone());

    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(tick_ms));
        let mut step: u64 = 0;
        let mut z1_temp = 182.345f64;
        let mut z2_temp = 176.125f64;
        let mut drive_speeds = [1450.0f64, 1465.0, 1480.0, 1495.0];
        let mut r01_spots = 1024i64;
        let mut r02_spots = 988i64;

        loop {
            ticker.tick().await;
            step = step.wrapping_add(1);
            let t = (step as f64) * (tick_ms as f64) / 1000.0;
            let ts = now_ns();

            let estop_tripped = tag_engine
                .read(tags.conveyor_estop_tripped)
                .and_then(|v| v.value.as_f64())
                .map(|n| n != 0.0)
                .unwrap_or(false);
            let estop_ok = tag_engine
                .read(tags.estop_ok)
                .and_then(|v| v.value.as_f64())
                .map(|n| n != 0.0)
                .unwrap_or(true);
            let door_closed = tag_engine
                .read(tags.door_closed)
                .and_then(|v| v.value.as_f64())
                .map(|n| n != 0.0)
                .unwrap_or(true);
            let running = !estop_tripped && estop_ok && door_closed;

            let mut writes = Vec::with_capacity(40);

            // 1. SEW3P_00..03 Trim conveyor drives
            for (idx, drv) in tags.sew_drives.iter().enumerate() {
                let sp = tag_engine
                    .read(drv.set_speed)
                    .and_then(|v| v.value.as_f64())
                    .unwrap_or(1450.0);
                let target_speed = if running {
                    sp + (t * (0.7 + idx as f64 * 0.15) + idx as f64).sin() * 6.5
                } else {
                    0.0
                };
                drive_speeds[idx] += (target_speed - drive_speeds[idx]) * 0.35;
                let act_speed = (drive_speeds[idx] * 1000.0).round() / 1000.0;

                let base_load = if running { 11.8 + idx as f64 * 0.45 } else { 0.4 };
                let speed_ratio = (act_speed / 1450.0).clamp(0.0, 1.5);
                let act_current = ((base_load * (0.4 + 0.6 * speed_ratio)
                    + (t * 1.1 + idx as f64 * 0.8).cos() * 0.65)
                    * 1000.0)
                    .round()
                    / 1000.0;
                let torque = ((act_current * 3.75 + (t * 0.9 + idx as f64).sin() * 1.2) * 1000.0)
                    .round()
                    / 1000.0;
                let status_val = if running { 1i64 } else { 2i64 };
                let fault_val = if estop_tripped { 101i64 } else { 0i64 };

                writes.push(TagWrite::f64(drv.act_speed, act_speed, ts, Quality::GOOD));
                writes.push(TagWrite::f64(
                    drv.act_current,
                    act_current,
                    ts,
                    Quality::GOOD,
                ));
                writes.push(TagWrite::f64(drv.torque, torque, ts, Quality::GOOD));
                writes.push(TagWrite::i64(drv.status, status_val, ts, Quality::GOOD));
                writes.push(TagWrite::i64(drv.fault_code, fault_val, ts, Quality::GOOD));
            }

            // 2. Paint Oven Zone 1 & Zone 2 thermal loops (keep 4 decimals to showcase round_decimals)
            let z1_sp = tag_engine
                .read(tags.oven_z1.set_temp)
                .and_then(|v| v.value.as_f64())
                .unwrap_or(185.0);
            let z1_target = z1_sp + (t * 0.22).sin() * 1.85;
            z1_temp += (z1_target - z1_temp) * 0.15;
            let z1_temp_r = (z1_temp * 10_000.0).round() / 10_000.0;
            let z1_fan = ((1180.0 + (t * 0.5).sin() * 14.37) * 100.0).round() / 100.0;
            let z1_valve =
                ((58.0 + (z1_sp - z1_temp) * 3.5 + (t * 0.4).cos() * 2.5).clamp(5.0, 100.0)
                    * 10_000.0)
                    .round()
                    / 10_000.0;

            writes.push(TagWrite::f64(
                tags.oven_z1.act_temp,
                z1_temp_r,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.oven_z1.fan_speed,
                z1_fan,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.oven_z1.burner_valve,
                z1_valve,
                ts,
                Quality::GOOD,
            ));

            let z2_sp = tag_engine
                .read(tags.oven_z2.set_temp)
                .and_then(|v| v.value.as_f64())
                .unwrap_or(178.0);
            let z2_target = z2_sp + (t * 0.18 + 1.0).sin() * 1.45;
            z2_temp += (z2_target - z2_temp) * 0.15;
            let z2_temp_r = (z2_temp * 10_000.0).round() / 10_000.0;
            let z2_fan = ((1120.0 + (t * 0.45 + 0.6).cos() * 12.0) * 100.0).round() / 100.0;

            writes.push(TagWrite::f64(
                tags.oven_z2.act_temp,
                z2_temp_r,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.oven_z2.fan_speed,
                z2_fan,
                ts,
                Quality::GOOD,
            ));

            // 3. KUKA_R01 & KUKA_R02 Spot Welding cells
            let weld_phase_1 = (t * 1.4).sin();
            let weld_phase_2 = (t * 1.3 + 1.5).sin();
            let r01_curr = if running && weld_phase_1 > 0.2 {
                ((11.4 + weld_phase_1 * 0.85) * 1000.0).round() / 1000.0
            } else {
                0.2
            };
            let r01_volt = if running && weld_phase_1 > 0.2 {
                ((24.1 + (t * 2.1).cos() * 0.4) * 1000.0).round() / 1000.0
            } else {
                1.1
            };
            let r01_cycle = ((3.8 + (t * 0.3).sin() * 0.18) * 1000.0).round() / 1000.0;
            if running && step % 8 == 0 {
                r01_spots += 1;
            }

            writes.push(TagWrite::f64(
                tags.weld_r01.weld_current,
                r01_curr,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.weld_r01.weld_voltage,
                r01_volt,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.weld_r01.cycle_time,
                r01_cycle,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::i64(
                tags.weld_r01.spot_count,
                r01_spots,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::i64(
                tags.weld_r01.status,
                if running { 1 } else { 0 },
                ts,
                Quality::GOOD,
            ));

            let r02_curr = if running && weld_phase_2 > 0.2 {
                ((11.1 + weld_phase_2 * 0.75) * 1000.0).round() / 1000.0
            } else {
                0.2
            };
            let r02_volt = if running && weld_phase_2 > 0.2 {
                ((23.8 + (t * 1.9).sin() * 0.35) * 1000.0).round() / 1000.0
            } else {
                1.0
            };
            let r02_cycle = ((4.0 + (t * 0.25 + 0.5).cos() * 0.2) * 1000.0).round() / 1000.0;
            if running && step % 9 == 0 {
                r02_spots += 1;
            }

            writes.push(TagWrite::f64(
                tags.weld_r02.weld_current,
                r02_curr,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.weld_r02.weld_voltage,
                r02_volt,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::f64(
                tags.weld_r02.cycle_time,
                r02_cycle,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::i64(
                tags.weld_r02.spot_count,
                r02_spots,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::i64(
                tags.weld_r02.status,
                if running { 1 } else { 0 },
                ts,
                Quality::GOOD,
            ));

            // 4. Conveyor StatusWord (bit0=ready, bit1=running, bit2=warning_pulse) & ModeCode
            let status_word = if running {
                0b0011 | if step % 6 == 0 { 0b0100 } else { 0 }
            } else {
                0b0100
            };
            let mode_code = if estop_tripped {
                2i64
            } else if running {
                1i64
            } else {
                0i64
            };
            writes.push(TagWrite::i64(
                tags.conveyor_status_word,
                status_word,
                ts,
                Quality::GOOD,
            ));
            writes.push(TagWrite::i64(
                tags.conveyor_mode_code,
                mode_code,
                ts,
                Quality::GOOD,
            ));

            tag_engine.write_batch(&writes);

            // 5. Update JSON-encoded sensor payload tag (triggers json_path derived rules!)
            let json_payload = format!(
                r#"{{"device":"OVEN_Z1","readings":{{"temp":{z1_temp_r:.4},"fan_rpm":{z1_fan:.2},"ok":{}}},"channels":[{{"id":0,"value":{z1_valve:.4}}}]}}"#,
                if running { "true" } else { "false" }
            );
            let _ = tag_engine.write_string(
                tags.oven_z1.sensor_json,
                Arc::from(json_payload),
                ts,
                Quality::GOOD,
            );

            sim_status.polls = step;
            sim_status.last_poll_ms = Some(Utc::now().timestamp_millis());
            state.upsert_driver_status(sim_status.clone());
        }
    })
}

/// Start the runnable headless SureMimi Collector Server and block until Ctrl-C.
pub fn run_serve(cfg: ServeConfig) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,tower_http=warn")),
        )
        .try_init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build Tokio runtime")?;

    rt.block_on(async move { run_serve_async(cfg).await })
}

async fn run_serve_async(cfg: ServeConfig) -> Result<()> {
    // 0. If running as a managed local sidecar (`--parent-stdin-watchdog`), immediately spawn
    //    the dedicated OS-thread stdin EOF watchdog before initializing any subsystems.
    let watchdog_notify = Arc::new(Notify::new());
    let watchdog_triggered = Arc::new(AtomicBool::new(false));
    if cfg.parent_stdin_watchdog {
        spawn_parent_stdin_watchdog(Arc::clone(&watchdog_notify), Arc::clone(&watchdog_triggered));
    }

    // 0. Load optional declarative YAML project + active profile overlays FIRST so runtime.yaml
    //    and profiles/<name>.yaml can provide bind/security/node/historian/mqtt/upstream defaults.
    let active_profiles = resolve_profiles_list(&cfg.profiles);
    let loaded_project = if let Some(dir) = &cfg.config_dir {
        let project = load_from_dir_with_profiles(dir, &active_profiles).with_context(|| {
            format!(
                "failed to load YAML project from {} (profiles: {:?})",
                dir.display(),
                active_profiles
            )
        })?;
        Some(project)
    } else {
        None
    };
    let default_rt = RuntimeConfig::default();
    let yaml_rt = loaded_project
        .as_ref()
        .map(|p| &p.runtime)
        .unwrap_or(&default_rt);

    // Resolve all runtime parameters via 4-layer precedence: CLI > ENV > YAML/Profile > Default
    let bind_str = resolve_str_4(
        cfg.bind.as_deref(),
        ENV_BIND,
        yaml_rt.server.bind.as_deref(),
        "127.0.0.1:8091",
    );
    let bind_addr: SocketAddr = bind_str
        .parse()
        .with_context(|| format!("invalid bind address `{bind_str}`"))?;

    let instance_id = resolve_str_4(
        cfg.instance_id.as_deref(),
        ENV_INSTANCE_ID,
        yaml_rt.node.instance_id.as_deref(),
        "mimi-edge-01",
    );
    let display_name = resolve_str_4(
        cfg.display_name.as_deref(),
        ENV_DISPLAY_NAME,
        yaml_rt.node.display_name.as_deref(),
        "SureMimi 边缘数采节点",
    );
    let site = resolve_str_4(
        cfg.site.as_deref(),
        ENV_SITE,
        yaml_rt.node.site.as_deref(),
        "Plant-A",
    );
    let workshop = resolve_str_4(
        cfg.workshop.as_deref(),
        ENV_WORKSHOP,
        yaml_rt.node.workshop.as_deref(),
        "General",
    );
    let wal_dir: PathBuf = cfg
        .wal_dir
        .clone()
        .or_else(|| {
            std::env::var(ENV_WAL_DIR)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .or_else(|| {
            yaml_rt
                .historian
                .wal_dir
                .as_deref()
                .or(yaml_rt.server.wal_dir.as_deref())
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| PathBuf::from("./.suremimi-wal"));

    let sim_interval_ms = resolve_u64_4(
        cfg.sim_interval_ms,
        ENV_SIM_INTERVAL_MS,
        yaml_rt.server.sim_interval_ms,
        250,
    );
    let no_sim = resolve_bool_4(cfg.no_sim, ENV_NO_SIM, yaml_rt.server.no_sim, false);
    let disable_python_worker = resolve_bool_4(
        cfg.disable_python_worker,
        ENV_DISABLE_PYTHON_WORKER,
        yaml_rt.server.disable_python_worker,
        false,
    );
    let python_bin = resolve_opt_4(
        cfg.python_bin.as_deref(),
        ENV_PYTHON_BIN,
        yaml_rt.server.python_bin.as_deref(),
    );

    let api_token = resolve_opt_4(
        cfg.api_token.as_deref(),
        ENV_API_TOKEN,
        yaml_rt.server.api_token.as_deref(),
    );
    let allow_anonymous_lan = resolve_bool_4(
        cfg.allow_anonymous_lan,
        ENV_ALLOW_ANONYMOUS_LAN,
        yaml_rt.server.allow_anonymous_lan,
        false,
    );
    let read_only = resolve_bool_4(
        cfg.read_only,
        ENV_READ_ONLY,
        yaml_rt.server.read_only,
        false,
    );
    validate_bind_security(bind_addr, api_token.as_deref(), allow_anonymous_lan)?;

    // 1. TagEngine + either YAML project (--config-dir), empty (--no-sim), or built-in workshop simulator
    let tag_engine = Arc::new(TagEngine::with_capacity(256, 48));
    let mut workshop_tags_opt = None;
    let (baseline_driver_count, mode_summary) = if let Some(project) = &loaded_project {
        let ids = load_project_into_engine(project, &tag_engine)?;
        let enabled_devices = project.devices.iter().filter(|d| d.enabled).count();
        let profile_note = if project.active_profiles.is_empty() {
            String::new()
        } else {
            format!(", profiles: {}", project.active_profiles.join(","))
        };
        let summary = format!(
            "YAML project `{}` ({} enabled devices, {} tags{})",
            project.name,
            enabled_devices,
            ids.len(),
            profile_note
        );
        (enabled_devices, summary)
    } else if no_sim {
        (
            0,
            "empty TagEngine (--no-sim; dynamic drivers / memory tags / scripts only)".to_string(),
        )
    } else {
        let workshop_tags = Arc::new(bootstrap_workshop_tags(&tag_engine)?);
        let summary = format!(
            "built-in workshop simulator ({} tags, {}ms tick)",
            tag_engine.tag_count(),
            sim_interval_ms.max(20)
        );
        workshop_tags_opt = Some(workshop_tags);
        (1, summary)
    };

    // 2. HistorianPipeline (SDT + segmented CRC32 Disk WAL + pluggable multi-supertable sink)
    let mut wal_cfg = WalConfig::new(wal_dir.clone());
    wal_cfg.max_total_bytes = resolve_u64_4(
        cfg.wal_max_total_bytes,
        ENV_WAL_MAX_TOTAL_BYTES,
        yaml_rt.historian.wal_max_total_bytes,
        DEFAULT_WAL_MAX_TOTAL_BYTES,
    );
    let wal_max_total_bytes = wal_cfg.max_total_bytes;
    let mut hist_cfg = HistorianPipelineConfig::new(wal_cfg);
    hist_cfg.enable_sdt = yaml_rt.historian.enable_sdt.unwrap_or(true);
    hist_cfg.default_sdt = SdtConfig {
        comp_dev: yaml_rt.historian.sdt_deviation.unwrap_or(0.15),
        comp_max_interval_ns: yaml_rt
            .historian
            .sdt_max_interval_ms
            .unwrap_or(10_000)
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
        comp_min_interval_ns: yaml_rt
            .historian
            .sdt_min_interval_ms
            .unwrap_or(0)
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
    };
    hist_cfg.default_policy = Some(resolve_tag_history_policy(
        &yaml_rt.historian,
        hist_cfg.enable_sdt,
        hist_cfg.default_sdt,
        None,
        None,
    ));
    if let Some(bs) = yaml_rt.historian.flush_batch_size {
        hist_cfg.flush_batch_size = bs.max(1);
    }
    hist_cfg.flush_interval_ms = yaml_rt.historian.flush_interval_ms.unwrap_or(200);
    let wired_hist = start_historian_pipeline(
        &cfg,
        yaml_rt,
        loaded_project.as_ref(),
        &site,
        &workshop,
        &wal_dir,
        hist_cfg.clone(),
    )?;
    let replayed_wal_points = wired_hist.replayed_wal_points;
    let historian_sink_summary = match &wired_hist.sink_target {
        Some(target) => format!(
            "{} ({target}; TSDB query + memory cache fallback active)",
            wired_hist.sink_name
        ),
        None => format!(
            "{} (bounded per-tag in-memory ring)",
            wired_hist.sink_name
        ),
    };

    // 2b. Optional Native HTTPS / WSS TLS Termination
    let tls_cert = resolve_opt_4(
        cfg.tls_cert.as_deref(),
        ENV_TLS_CERT,
        yaml_rt.server.tls_cert.as_deref(),
    );
    let tls_key = resolve_opt_4(
        cfg.tls_key.as_deref(),
        ENV_TLS_KEY,
        yaml_rt.server.tls_key.as_deref(),
    );
    let tls_acceptor: Option<TlsAcceptor> = match (tls_cert.as_deref(), tls_key.as_deref()) {
        (Some(cert_path), Some(key_path)) => {
            Some(build_server_tls_acceptor(cert_path, key_path)?)
        }
        (Some(_), None) | (None, Some(_)) => {
            anyhow::bail!("both `--tls-cert` and `--tls-key` must be provided together to enable HTTPS/WSS");
        }
        (None, None) => None,
    };
    let tls_enabled = tls_acceptor.is_some();

    // 3. Bind TCP listener first so NodeIdentity reports the true bound address (even with port 0)
    let listener = TcpListener::bind(bind_addr)
        .await
        .with_context(|| format!("failed to bind TCP listener on {bind_addr}"))?;
    let actual_addr = listener.local_addr()?;

    let core_url = resolve_opt_4(
        cfg.core_url.as_deref(),
        ENV_CORE_URL,
        yaml_rt.upstream.core_url.as_deref(),
    );

    let identity = NodeIdentity {
        instance_id: instance_id.clone(),
        display_name: display_name.clone(),
        role: "SURE_MIMI".to_string(),
        site: site.clone(),
        workshop: workshop.clone(),
        bind_addr: actual_addr.to_string(),
        core_url: core_url.clone(),
    };

    // 4. Wire CollectorState + Atomic State Store (`mimi-state.json`) + Restore Persisted State
    let state_path = wal_dir.join("mimi-state.json");
    let state_store = Arc::new(MimiStateStore::new(state_path.clone()));

    let yaml_driver_handles: Arc<AsyncMutex<Vec<JoinHandle<()>>>> =
        Arc::new(AsyncMutex::new(Vec::new()));
    let yaml_reloader: Option<Arc<YamlConfigReloader>> = cfg.config_dir.as_ref().map(|dir| {
        Arc::new(YamlConfigReloader {
            config_dir: dir.clone(),
            profiles: active_profiles.clone(),
            tag_engine: tag_engine.clone(),
            state_cell: OnceLock::new(),
            driver_handles: Arc::clone(&yaml_driver_handles),
        })
    });

    let mut state = CollectorState::new(tag_engine.clone())
        .with_identity(identity)
        .with_historian(wired_hist.pipeline)
        .with_history_sink(wired_hist.memory_cache)
        .with_historian_sink_meta(wired_hist.sink_name, wired_hist.sink_target)
        .with_state_store(state_store)
        .with_driver_count(baseline_driver_count)
        .with_api_token(api_token.clone())
        .with_read_only(read_only);
    if let Some(reader) = wired_hist.history_reader {
        state = state.with_history_reader(reader);
    }
    if let Some(reloader) = &yaml_reloader {
        state = state.with_config_reloader(Arc::clone(reloader) as Arc<dyn ConfigReloader>);
    }
    if let Some(reloader) = &yaml_reloader {
        // Detach config_reloader on the copy retained by YamlConfigReloader to avoid a strong
        // CollectorState <-> YamlConfigReloader Arc reference cycle that would block clean shutdown.
        let mut reloader_state = state.clone();
        reloader_state.clear_config_reloader();
        let _ = reloader.state_cell.set(reloader_state);
    }

    let restore_summary = state.restore_persisted_state().with_context(|| {
        format!(
            "failed to restore persisted SureMimi state from {}",
            state_path.display()
        )
    })?;

    // Seed baseline runtime config + bootstrap metadata so GET/PUT /api/v1/runtime/config
    // and optional SureCore Config Server sync have full context.
    let augen_urls = resolve_augen_urls(&cfg, yaml_rt);
    let gan_token = resolve_opt_4(
        cfg.gan_token.as_deref(),
        ENV_GAN_TOKEN,
        yaml_rt.upstream.gan_token.as_deref(),
    );
    let gan_tag_prefix = resolve_opt_4(
        cfg.gan_tag_prefix.as_deref(),
        ENV_GAN_TAG_PREFIX,
        yaml_rt.upstream.gan_tag_prefix.as_deref(),
    );
    let mut base_runtime = yaml_rt.clone();
    base_runtime.node.instance_id = Some(instance_id.clone());
    base_runtime.node.display_name = Some(display_name.clone());
    base_runtime.node.site = Some(site.clone());
    base_runtime.node.workshop = Some(workshop.clone());
    base_runtime.server.bind = Some(actual_addr.to_string());
    base_runtime.server.api_token = api_token.clone();
    base_runtime.server.allow_anonymous_lan = Some(allow_anonymous_lan);
    base_runtime.server.read_only = Some(read_only);
    base_runtime.server.wal_dir = Some(wal_dir.display().to_string());
    base_runtime.server.python_bin = python_bin.clone();
    base_runtime.server.disable_python_worker = Some(disable_python_worker);
    base_runtime.server.no_sim = Some(no_sim);
    base_runtime.server.sim_interval_ms = Some(sim_interval_ms);
    base_runtime.server.tls_cert = tls_cert.clone();
    base_runtime.server.tls_key = tls_key.clone();
    base_runtime.historian.sink = Some(
        resolve_str_4(
            cfg.historian_sink.as_deref(),
            ENV_HISTORIAN_SINK,
            yaml_rt.historian.sink.as_deref(),
            "memory",
        )
        .to_ascii_lowercase(),
    );
    base_runtime.historian.wal_max_total_bytes = Some(wal_max_total_bytes);
    base_runtime.historian.enable_sdt = Some(hist_cfg.enable_sdt);
    base_runtime.historian.sdt_deviation = Some(hist_cfg.default_sdt.comp_dev);
    base_runtime.historian.sdt_min_interval_ms =
        Some((hist_cfg.default_sdt.comp_min_interval_ns.max(0) / 1_000_000) as u64);
    base_runtime.historian.sdt_max_interval_ms =
        Some((hist_cfg.default_sdt.comp_max_interval_ns.max(0) / 1_000_000) as u64);
    base_runtime.historian.flush_batch_size = Some(hist_cfg.flush_batch_size);
    base_runtime.historian.flush_interval_ms = Some(hist_cfg.flush_interval_ms);
    if let Some(u) = resolve_opt_4(
        cfg.tdengine_url.as_deref(),
        ENV_TDENGINE_URL,
        yaml_rt.historian.tdengine.endpoint_url.as_deref(),
    ) {
        base_runtime.historian.tdengine.endpoint_url = Some(u);
    }
    if let Some(d) = resolve_opt_4(
        cfg.tdengine_db.as_deref(),
        ENV_TDENGINE_DB,
        yaml_rt.historian.tdengine.database.as_deref(),
    ) {
        base_runtime.historian.tdengine.database = Some(d);
    }
    if let Some(st) = resolve_opt_4(
        cfg.tdengine_supertable.as_deref(),
        ENV_TDENGINE_SUPERTABLE,
        yaml_rt.historian.tdengine.super_table.as_deref(),
    ) {
        base_runtime.historian.tdengine.super_table = Some(st);
    }
    if let Some(u) = resolve_opt_4(
        cfg.tdengine_user.as_deref(),
        ENV_TDENGINE_USER,
        yaml_rt.historian.tdengine.username.as_deref(),
    ) {
        base_runtime.historian.tdengine.username = Some(u);
    }
    if let Some(p) = resolve_opt_4(
        cfg.tdengine_pass.as_deref(),
        ENV_TDENGINE_PASS,
        yaml_rt.historian.tdengine.password.as_deref(),
    ) {
        base_runtime.historian.tdengine.password = Some(p);
    }
    if let Some(u) = resolve_opt_4(
        cfg.mqtt_url.as_deref(),
        ENV_MQTT_URL,
        yaml_rt.mqtt.url.as_deref(),
    ) {
        base_runtime.mqtt.url = Some(u);
    }
    base_runtime.upstream.core_url = core_url.clone();
    base_runtime.upstream.augen_urls = augen_urls.clone();
    base_runtime.upstream.gan_token = gan_token.clone();
    base_runtime.upstream.gan_tag_prefix = gan_tag_prefix.clone();

    let project_udts = loaded_project
        .as_ref()
        .map(|p| p.udts.clone())
        .unwrap_or_default();
    let project_tags = loaded_project
        .as_ref()
        .map(|p| expand_project_tags(p).unwrap_or_else(|_| p.tags.clone()))
        .unwrap_or_default();
    let project_scan_classes = loaded_project
        .as_ref()
        .map(|p| p.scan_classes.clone())
        .unwrap_or_default();
    state.configure_runtime_context(
        base_runtime.clone(),
        BootstrapRuntimeInfo {
            instance_id: instance_id.clone(),
            bind_addr: actual_addr.to_string(),
            wal_dir: Some(wal_dir.display().to_string()),
            augen_urls: augen_urls.clone(),
            core_url: core_url.clone(),
            config_dir: cfg.config_dir.as_ref().map(|p| p.display().to_string()),
        },
        Some(wal_dir.clone()),
        project_udts,
        project_tags,
        project_scan_classes,
    );

    // Apply any persisted visual runtime overrides from mimi-state.json right after boot
    let effective_after_restore = state.runtime_store.read().effective();
    if effective_after_restore != base_runtime {
        if let Err(err) =
            apply_effective_runtime_delta(&state, &base_runtime, &effective_after_restore).await
        {
            warn!(%err, "failed to apply persisted runtime overrides on boot; keeping startup baseline");
        }
    }
    sync_historian_tag_policies(&state);
    if restore_summary.memory_tags_restored > 0
        || restore_summary.derived_rules_restored > 0
        || restore_summary.sync_scopes_restored > 0
        || restore_summary.drivers_restored > 0
        || restore_summary.scripts_restored > 0
        || restore_summary.recovered_from_corrupt
    {
        info!(
            memory_tags = restore_summary.memory_tags_restored,
            derived_rules = restore_summary.derived_rules_restored,
            sync_scopes = restore_summary.sync_scopes_restored,
            drivers = restore_summary.drivers_restored,
            scripts = restore_summary.scripts_restored,
            recovered_from_corrupt = restore_summary.recovered_from_corrupt,
            path = %state_path.display(),
            "restored persisted SureMimi state"
        );
    }

    // Seed any declarative `ontology/*.ontology.yaml` OT contracts loaded from the project directory
    if let Some(project) = &loaded_project {
        if !project.ontology_types.is_empty() {
            let mut guard = state.ontology_types.write();
            for ot in &project.ontology_types {
                if !guard.contains_key(&ot.id) {
                    if let Ok(yaml) = serde_yaml::to_string(ot) {
                        guard.insert(ot.id.clone(), yaml);
                    }
                }
            }
        }
    }

    // 5. Wire live COV Bridge (TagEngine -> Binary WS Hub + DerivedTagEngine + Historian)
    //    and background Historian Scheduler (periodic groups + max-gap watchdog + scheduled cleanup)
    let cov_bridge = state.spawn_cov_bridge(256);
    let history_scheduler = state.spawn_history_scheduler();

    // 6. Start southbound drivers (YAML project devices or built-in workshop simulator + persisted dynamic drivers)
    let mut sim_handles = Vec::new();
    if let Some(project) = &loaded_project {
        let initial_handles = spawn_project_drivers(project, tag_engine.clone(), &state);
        *yaml_driver_handles.lock().await = initial_handles;
    } else if let Some(workshop_tags) = workshop_tags_opt {
        sim_handles.push(spawn_simulation_loop(
            tag_engine.clone(),
            workshop_tags,
            state.clone(),
            sim_interval_ms,
        ));
    }
    state.start_dynamic_drivers();

    // 7. Optional resilient non-blocking SureCore Control Plane heartbeat (15s) & Config Server sync (30s)
    let heartbeat_handle = core_url.as_ref().map(|url| {
        state.spawn_core_heartbeat(url.clone(), DEFAULT_HEARTBEAT_INTERVAL)
    });
    let core_config_url = std::env::var(ENV_CORE_CONFIG_SERVER_URL)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| core_url.clone());
    let core_internal_secret = std::env::var(ENV_CORE_INTERNAL_SECRET)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let core_config_sync_handle = core_config_url.map(|url| {
        spawn_core_config_sync(
            state.clone(),
            url,
            core_internal_secret,
            DEFAULT_CORE_CONFIG_SYNC_INTERVAL,
        )
    });

    // 8. Optional GAN-style edge-initiated full-duplex outgoing WS tunnel(s) to SureAugen (Dual-Homed HA)
    let gan_handles: Vec<JoinHandle<()>> = if !augen_urls.is_empty() {
        let configs: Vec<GanTunnelConfig> = augen_urls
            .iter()
            .map(|url| {
                let mut gan_cfg = GanTunnelConfig::new(url.clone());
                gan_cfg.gan_token = gan_token.clone();
                gan_cfg.tag_prefix = gan_tag_prefix.clone();
                gan_cfg
            })
            .collect();
        state.spawn_gan_tunnels(configs)
    } else {
        Vec::new()
    };

    // 8b. Optional Northbound MQTT 3.1.1 / Eclipse Sparkplug B v1.0 Publisher
    // (Skip if persisted runtime overrides already launched MQTT via `apply_effective_runtime_delta`)
    if state.mqtt_handle.lock().await.is_none() {
        let mqtt_url = resolve_opt_4(
            cfg.mqtt_url.as_deref(),
            ENV_MQTT_URL,
            yaml_rt.mqtt.url.as_deref(),
        );
        if let Some(broker_url) = mqtt_url {
            let fmt_str = resolve_str_4(
                cfg.mqtt_format.as_deref(),
                ENV_MQTT_FORMAT,
                yaml_rt.mqtt.format.as_deref(),
                "json",
            );
            let format = MqttPayloadFormat::parse(&fmt_str).map_err(|e| anyhow::anyhow!(e))?;
            let qos = cfg
                .mqtt_qos
                .or_else(|| {
                    std::env::var(ENV_MQTT_QOS)
                        .ok()
                        .and_then(|v| v.trim().parse::<u8>().ok())
                })
                .or(yaml_rt.mqtt.qos)
                .unwrap_or(0)
                .min(1);

            let mut mqtt_cfg = MqttBridgeConfig::new(broker_url);
            mqtt_cfg.format = format;
            mqtt_cfg.username = resolve_opt_4(
                cfg.mqtt_username.as_deref(),
                ENV_MQTT_USERNAME,
                yaml_rt.mqtt.username.as_deref(),
            );
            mqtt_cfg.password = resolve_opt_4(
                cfg.mqtt_password.as_deref(),
                ENV_MQTT_PASSWORD,
                yaml_rt.mqtt.password.as_deref(),
            );
            mqtt_cfg.topic_prefix = resolve_opt_4(
                cfg.mqtt_topic_prefix.as_deref(),
                ENV_MQTT_TOPIC_PREFIX,
                yaml_rt.mqtt.topic_prefix.as_deref(),
            )
            .unwrap_or_default();
            mqtt_cfg.group_id = resolve_opt_4(
                cfg.mqtt_group_id.as_deref(),
                ENV_MQTT_GROUP_ID,
                yaml_rt.mqtt.group_id.as_deref(),
            )
            .unwrap_or_default();
            mqtt_cfg.edge_node_id = resolve_opt_4(
                cfg.mqtt_node_id.as_deref(),
                ENV_MQTT_NODE_ID,
                yaml_rt.mqtt.node_id.as_deref(),
            )
            .unwrap_or_default();
            mqtt_cfg.qos = qos;
            mqtt_cfg.ca_cert_path = resolve_opt_4(
                cfg.mqtt_ca_cert.as_deref(),
                ENV_MQTT_CA_CERT,
                yaml_rt.mqtt.ca_cert_path.as_deref(),
            );
            mqtt_cfg.insecure_skip_verify = resolve_bool_4(
                cfg.mqtt_insecure_tls,
                ENV_MQTT_INSECURE_TLS,
                yaml_rt.mqtt.insecure_skip_verify,
                false,
            );
            mqtt_cfg.allow_write_back = resolve_bool_4(
                cfg.mqtt_allow_write_back,
                ENV_MQTT_ALLOW_WRITE_BACK,
                yaml_rt.mqtt.allow_write_back,
                false,
            );

            let (tx, rx) = tokio::sync::watch::channel(false);
            let join_handle = spawn_mqtt_bridge_with_shutdown(state.clone(), mqtt_cfg, rx);
            *state.mqtt_handle.lock().await = Some(RunningMqttHandle {
                shutdown_tx: tx,
                join_handle,
            });
        }
    }

    // 8c. Unix SIGHUP live YAML hot-reload listener (when --config-dir is configured)
    #[cfg(unix)]
    let sighup_handle = yaml_reloader.as_ref().map(|reloader| {
        let reloader_cloned = Arc::clone(reloader);
        tokio::spawn(async move {
            if let Ok(mut sighup) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            {
                while sighup.recv().await.is_some() {
                    info!("SIGHUP received; reloading declarative YAML project configuration");
                    match reloader_cloned.reload().await {
                        Ok(rep) => info!(
                            tags = rep.tags_registered,
                            drivers = rep.drivers_restarted,
                            "SIGHUP YAML hot-reload succeeded"
                        ),
                        Err(err) => warn!(%err, "SIGHUP YAML hot-reload failed; keeping previous live configuration"),
                    }
                }
            }
        })
    });

    // 9. Start Managed Python 3.11+ Sidecar Script Worker (unless `--disable-python-worker`)
    let loopback_host = if actual_addr.ip().is_ipv6() {
        if actual_addr.ip().is_unspecified() {
            "[::1]".to_string()
        } else {
            format!("[{}]", actual_addr.ip())
        }
    } else if actual_addr.ip().is_unspecified() {
        "127.0.0.1".to_string()
    } else {
        actual_addr.ip().to_string()
    };
    let worker_http_url = format!("http://{loopback_host}:{}", actual_addr.port());
    state.start_python_worker(
        worker_http_url,
        PythonWorkerConfig {
            python_bin,
            disabled: disable_python_worker,
            sdk_dir: None,
        },
    );

    let app = build_router(state.clone());

    println!("==================================================================");
    println!(
        "  SureMimi (烁耳) Collector Server  (v{})",
        env!("CARGO_PKG_VERSION")
    );
    println!("==================================================================");
    println!(
        "  Node Identity   : {} ({})  [{} / {}]",
        instance_id, display_name, site, workshop
    );
    let security_summary = match (api_token.is_some(), bind_addr.ip().is_loopback(), read_only) {
        (true, _, true) => "API token enforced (Bearer / X-API-Key) + READ-ONLY (PLC writes blocked)",
        (true, _, false) => "API token enforced (Bearer / X-API-Key)",
        (false, true, true) => "loopback-only (anonymous) + READ-ONLY (PLC writes blocked)",
        (false, true, false) => "loopback-only (anonymous)",
        (false, false, true) => "ANONYMOUS LAN (--allow-anonymous-lan) + READ-ONLY",
        (false, false, false) => "ANONYMOUS LAN (--allow-anonymous-lan)",
    };
    let http_scheme = if tls_enabled { "https" } else { "http" };
    let ws_scheme = if tls_enabled { "wss" } else { "ws" };
    println!("  API Security    : {security_summary}{}", if tls_enabled { " + TLS/WSS" } else { "" });
    println!("  HTTP REST API   : {http_scheme}://{actual_addr}");
    println!("  Binary WS Feed  : {ws_scheme}://{actual_addr}/ws/v1/tags  (8B SA + 23B/Δ)");
    println!("  Instance / Hlth : {http_scheme}://{actual_addr}/api/v1/instance  |  /health  |  /api/v1/metrics  |  /metrics");
    println!("  Drivers / Write : {http_scheme}://{actual_addr}/api/v1/drivers  |  POST /api/v1/tags/write");
    println!("  Memory Tags API : {http_scheme}://{actual_addr}/api/v1/memory-tags");
    println!("  Derived Tags API: {http_scheme}://{actual_addr}/api/v1/derived-tags  (preview: /preview)");
    println!("  Scripts API     : {http_scheme}://{actual_addr}/api/v1/scripts  (worker: /worker/status)");
    println!("  Historian API   : {http_scheme}://{actual_addr}/api/v1/historian/stats  |  /query  |  /groups  |  /cleanup");
    println!("  Config Reload   : POST /api/v1/config/reload (or SIGHUP on Unix)");
    println!("  Sync Receiver   : POST /api/v1/sync/apply  |  GET /api/v1/sync/status");
    if let Some(url) = &core_url {
        println!(
            "  Core Heartbeat  : {}/api/v1/platform/instances/heartbeat (every {}s)",
            url.trim_end_matches('/'),
            DEFAULT_HEARTBEAT_INTERVAL.as_secs()
        );
    }
    for gan_st in state.gan_tunnel_statuses() {
        let prefix_disp = gan_tag_prefix
            .as_deref()
            .map(|p| format!(" [prefix: {p}]"))
            .unwrap_or_default();
        println!(
            "  GAN Tunnel      : {}{}  (fp: {}..)",
            gan_st.augen_url,
            prefix_disp,
            &gan_st.fingerprint[..12.min(gan_st.fingerprint.len())]
        );
    }
    if let Some(mqtt_st) = state.mqtt_bridge_status() {
        println!(
            "  MQTT Northbound : {}  [format: {} | topics: {}]",
            mqtt_st.broker_url, mqtt_st.format, mqtt_st.topic_root
        );
    }
    println!("------------------------------------------------------------------");
    println!("  Source Mode     : {mode_summary}");
    println!("  Historian Sink  : {historian_sink_summary}");
    println!(
        "  Disk WAL Path   : {} (replayed {} points, quota: {})",
        wal_dir.display(),
        replayed_wal_points,
        if wal_max_total_bytes == 0 {
            "unlimited".to_string()
        } else {
            format!("{} MiB", wal_max_total_bytes / (1024 * 1024))
        }
    );
    println!(
        "  State Store     : {} (restored {} mem / {} derived / {} sync / {} drivers / {} scripts{})",
        state_path.display(),
        restore_summary.memory_tags_restored,
        restore_summary.derived_rules_restored,
        restore_summary.sync_scopes_restored,
        restore_summary.drivers_restored,
        restore_summary.scripts_restored,
        if restore_summary.recovered_from_corrupt {
            ", recovered from corrupt file"
        } else {
            ""
        }
    );
    if cfg.parent_stdin_watchdog {
        println!("  Sidecar Watchdog: parent stdin EOF enabled (700ms failsafe)");
    }
    println!("==================================================================");
    let _ = std::io::stdout().flush();

    let shutdown_state = state.clone();
    let shutdown_fut = async move {
        let wait_watchdog = async {
            let notified = watchdog_notify.notified();
            if watchdog_triggered.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        };

        #[cfg(unix)]
        {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    tokio::select! {
                        res = tokio::signal::ctrl_c() => {
                            if let Err(err) = res {
                                warn!(%err, "failed to listen for Ctrl-C");
                            }
                        }
                        _ = sigterm.recv() => {}
                        _ = wait_watchdog => {}
                    }
                }
                Err(_) => {
                    tokio::select! {
                        res = tokio::signal::ctrl_c() => {
                            if let Err(err) = res {
                                warn!(%err, "failed to listen for Ctrl-C");
                            }
                        }
                        _ = wait_watchdog => {}
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                res = tokio::signal::ctrl_c() => {
                    if let Err(err) = res {
                        warn!(%err, "failed to listen for Ctrl-C");
                    }
                }
                _ = wait_watchdog => {}
            }
        }
        shutdown_state.shutdown_python_worker().await;
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            info!("shutdown signal received, stopping SureMimi Collector...");
        }));
    };

    if let Some(acceptor) = tls_acceptor {
        serve_https_loop(listener, acceptor, app, shutdown_fut)
            .await
            .context("collector HTTPS server exited with error")?;
    } else {
        let listener = listener.tap_io(|tcp_stream| {
            let _ = tcp_stream.set_nodelay(true);
        });
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_fut)
            .await
            .context("collector HTTP server exited with error")?;
    }

    state.persist_state();
    state.shutdown_python_worker().await;
    state.shutdown_dynamic_drivers().await;
    if let Some(h) = heartbeat_handle {
        h.abort();
    }
    for h in gan_handles {
        h.abort();
    }
    if let Some(h) = core_config_sync_handle {
        h.abort();
    }
    if let Some(h) = state.mqtt_handle.lock().await.take() {
        h.stop().await;
    }
    #[cfg(unix)]
    if let Some(h) = sighup_handle {
        h.abort();
    }
    for h in sim_handles {
        h.abort();
    }
    for h in yaml_driver_handles.lock().await.drain(..) {
        h.abort();
    }
    if let Some(hist) = state.active_historian() {
        if let Err(err) = hist.flush_sdt() {
            warn!(%err, "failed to flush Historian SDT tails during shutdown");
        }
        if let Err(err) = hist.wait_until_drained(Duration::from_millis(200)).await {
            warn!(%err, "Historian WAL drain did not finish within shutdown grace window");
        }
    }
    // Drop all TagEngine COV senders so the spawn_blocking COV bridge exits rx.recv() immediately.
    history_scheduler.abort();
    state.tag_engine.clear_cov_sinks();
    cov_bridge.abort();
    let _ = tokio::time::timeout(Duration::from_millis(500), cov_bridge).await;
    Ok(())
}

/// Resolve all configured SureAugen GAN target URLs (CLI > Env > `runtime.yaml`), deduplicated.
fn resolve_augen_urls(cfg: &ServeConfig, yaml_rt: &RuntimeConfig) -> Vec<String> {
    let mut raw: Vec<String> = Vec::new();
    if !cfg.augen_urls.is_empty() {
        raw.extend(cfg.augen_urls.iter().cloned());
    } else if let Some(u) = &cfg.augen_url {
        raw.push(u.clone());
    } else if let Ok(env_multi) = std::env::var(ENV_AUGEN_URLS) {
        raw.push(env_multi);
    } else if let Ok(env_single) = std::env::var(ENV_AUGEN_URL) {
        raw.push(env_single);
    } else {
        if !yaml_rt.upstream.augen_urls.is_empty() {
            raw.extend(yaml_rt.upstream.augen_urls.iter().cloned());
        }
        if let Some(u) = &yaml_rt.upstream.augen_url {
            raw.push(u.clone());
        }
    }

    let mut out = Vec::new();
    for entry in raw {
        for part in entry.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && !out.iter().any(|x: &String| x == trimmed) {
                out.push(trimmed.to_string());
            }
        }
    }
    out
}

/// Build a `tokio_rustls::TlsAcceptor` from PEM certificate chain and private key files.
#[allow(deprecated)]
fn build_server_tls_acceptor(cert_path: &str, key_path: &str) -> Result<TlsAcceptor> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .with_context(|| format!("failed to open TLS certificate `{cert_path}`"))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("invalid PEM certificate in `{cert_path}`"))?;
    if certs.is_empty() {
        anyhow::bail!("no PEM certificates found in `{cert_path}`");
    }
    let key = PrivateKeyDer::from_pem_file(key_path)
        .with_context(|| format!("failed to load TLS private key `{key_path}`"))?;

    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to initialize rustls server protocol versions")?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("TLS certificate and private key do not match")?;

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Serve Axum HTTP/1.1 + WebSocket upgrades over native `tokio-rustls` TLS.
async fn serve_https_loop<F>(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    app: axum::Router,
    shutdown: F,
) -> Result<()>
where
    F: std::future::Future<Output = ()>,
{
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            accepted = listener.accept() => {
                let (tcp_stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        warn!(%err, "TLS TCP accept error");
                        continue;
                    }
                };
                let _ = tcp_stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let app = app.clone();
                tokio::spawn(async move {
                    let tls_stream = match acceptor.accept(tcp_stream).await {
                        Ok(s) => s,
                        Err(err) => {
                            warn!(%peer, %err, "HTTPS/WSS TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(tls_stream);
                    let service = TowerToHyperService::new(app);
                    if let Err(err) = http1::Builder::new()
                        .serve_connection(io, service)
                        .with_upgrades()
                        .await
                    {
                        tracing::debug!(%peer, %err, "HTTPS connection closed");
                    }
                });
            }
        }
    }
    Ok(())
}

/// Live declarative YAML project hot-reloader backing `POST /api/v1/config/reload` and `SIGHUP`.
struct YamlConfigReloader {
    config_dir: PathBuf,
    profiles: Vec<String>,
    tag_engine: Arc<TagEngine>,
    state_cell: OnceLock<CollectorState>,
    driver_handles: Arc<AsyncMutex<Vec<JoinHandle<()>>>>,
}

#[async_trait]
impl ConfigReloader for YamlConfigReloader {
    async fn reload(&self) -> std::result::Result<ConfigReloadReport, String> {
        let state = self
            .state_cell
            .get()
            .ok_or_else(|| "collector state not initialized yet".to_string())?;

        // 1. Atomic validate-first load of YAML directory + active profiles
        let project = load_from_dir_with_profiles(&self.config_dir, &self.profiles)
            .map_err(|e| format!("YAML validation failed (live config untouched): {e}"))?;

        // 2. Register any newly added tags & Ontology instances idempotently into TagEngine
        let ids = load_project_into_engine(&project, &self.tag_engine)
            .map_err(|e| format!("failed to register reloaded project tags: {e}"))?;
        let expanded_tags = expand_project_tags(&project).unwrap_or_else(|_| project.tags.clone());
        {
            let mut rt_store = state.runtime_store.write();
            rt_store.project_udts = project.udts.clone();
            rt_store.project_tags = expanded_tags;
            rt_store.base_runtime.historian.default_group =
                project.runtime.historian.default_group.clone();
            rt_store.base_runtime.historian.groups = project.runtime.historian.groups.clone();
            rt_store.base_runtime.historian.dirty_data =
                project.runtime.historian.dirty_data.clone();
            rt_store.base_runtime.historian.cleanup = project.runtime.historian.cleanup.clone();
        }
        if !project.ontology_types.is_empty() {
            let mut ont_guard = state.ontology_types.write();
            for ot in &project.ontology_types {
                if let Ok(yaml) = serde_yaml::to_string(ot) {
                    ont_guard.insert(ot.id.clone(), yaml);
                }
            }
        }
        sync_historian_tag_policies(state);

        // 3. Stop previous YAML driver tasks and spawn updated project drivers cleanly
        let mut handles_guard = self.driver_handles.lock().await;
        for h in handles_guard.drain(..) {
            h.abort();
        }
        let new_handles = spawn_project_drivers(&project, Arc::clone(&self.tag_engine), state);
        let drivers_restarted = new_handles.len();
        *handles_guard = new_handles;

        let derived_rules_updated = state.derived_engine.list_rules().len();

        Ok(ConfigReloadReport {
            reloaded_at_ms: Utc::now().timestamp_millis(),
            config_dir: self.config_dir.display().to_string(),
            profiles: self.profiles.clone(),
            tags_registered: ids.len(),
            drivers_restarted,
            derived_rules_updated,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_precedence_prefers_cli_then_env_then_yaml() {
        assert_eq!(
            resolve_opt_3(Some("  cli-secret  "), Some("env-secret"), Some("yaml-secret")),
            Some("cli-secret".to_string())
        );
        assert_eq!(
            resolve_opt_3(Some("   "), Some("  env-secret  "), Some("yaml-secret")),
            Some("env-secret".to_string())
        );
        assert_eq!(
            resolve_opt_3(None, Some("   "), Some("  yaml-secret ")),
            Some("yaml-secret".to_string())
        );
        assert_eq!(resolve_opt_3(None, Some("   "), Some("  ")), None);
        assert_eq!(resolve_opt_3(None, None, None), None);
    }

    fn base_serve_config(wal_dir: PathBuf) -> ServeConfig {
        ServeConfig {
            bind: Some("127.0.0.1:0".to_string()),
            instance_id: Some("test-mimi".to_string()),
            display_name: Some("Test Mimi".to_string()),
            site: Some("Plant-A".to_string()),
            workshop: Some("General".to_string()),
            sim_interval_ms: Some(250),
            wal_dir: Some(wal_dir),
            disable_python_worker: Some(true),
            no_sim: Some(true),
            allow_anonymous_lan: Some(false),
            read_only: Some(false),
            ..ServeConfig::default()
        }
    }

    #[test]
    fn validate_bind_security_enforces_lan_auth_policy() {
        let loopback: SocketAddr = "127.0.0.1:8091".parse().unwrap();
        let loopback_v6: SocketAddr = "[::1]:8091".parse().unwrap();
        let lan: SocketAddr = "0.0.0.0:8091".parse().unwrap();

        // Loopback is always permitted without token
        assert!(validate_bind_security(loopback, None, false).is_ok());
        assert!(validate_bind_security(loopback_v6, None, false).is_ok());

        // Non-loopback without token & without explicit override must fail
        assert!(validate_bind_security(lan, None, false).is_err());

        // Non-loopback with API token or explicit override succeeds
        assert!(validate_bind_security(lan, Some("s3cr3t"), false).is_ok());
        assert!(validate_bind_security(lan, None, true).is_ok());
    }

    #[test]
    fn questdb_url_parser_supports_http_and_tcp_transports() {
        let (t1, d1) = parse_questdb_transport("http://10.10.10.20:9000").unwrap();
        assert_eq!(d1, "http://10.10.10.20:9000/write");
        assert!(matches!(
            t1,
            QuestDbTransport::Http { ref url, .. } if url == "http://10.10.10.20:9000/write"
        ));

        let (t2, d2) = parse_questdb_transport("https://tsdb.local/api/write").unwrap();
        assert_eq!(d2, "https://tsdb.local/api/write");
        assert!(matches!(t2, QuestDbTransport::Http { .. }));

        let (t3, d3) = parse_questdb_transport("tcp://10.10.10.20:9009").unwrap();
        assert_eq!(d3, "tcp://10.10.10.20:9009");
        assert!(matches!(
            t3,
            QuestDbTransport::Tcp { ref addr } if addr == "10.10.10.20:9009"
        ));

        assert!(parse_questdb_transport("ftp://10.10.10.20:21").is_err());
    }

    #[tokio::test]
    async fn historian_sink_wiring_delivers_to_tdengine_and_questdb_mock_servers() {
        use axum::routing::post;
        use axum::Router;
        use std::sync::Mutex;
        use suremimi_core_types::TagValue;
        use suremimi_historian::HistoryPoint;

        let captured = Arc::new(Mutex::new(Vec::<(String, Option<String>, String)>::new()));
        let cap_td_root = Arc::clone(&captured);
        let cap_td = Arc::clone(&captured);
        let cap_qdb = Arc::clone(&captured);
        let cap_influx = Arc::clone(&captured);
        let mock_app = Router::new()
            .route(
                "/rest/sql",
                post(move |body: String| {
                    let cap = Arc::clone(&cap_td_root);
                    async move {
                        cap.lock().unwrap().push(("/rest/sql".into(), None, body));
                        r#"{"code":0,"column_meta":[],"data":[],"rows":0}"#
                    }
                }),
            )
            .route(
                "/rest/sql/{db}",
                post(move |body: String| {
                    let cap = Arc::clone(&cap_td);
                    async move {
                        cap.lock().unwrap().push(("/rest/sql/db".into(), None, body));
                        r#"{"code":0,"column_meta":[],"data":[],"rows":1}"#
                    }
                }),
            )
            .route(
                "/write",
                post(move |headers: axum::http::HeaderMap, body: String| {
                    let cap = Arc::clone(&cap_qdb);
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        cap.lock().unwrap().push(("/write".into(), auth, body));
                        ""
                    }
                }),
            )
            .route(
                "/api/v2/write",
                post(move |headers: axum::http::HeaderMap, body: String| {
                    let cap = Arc::clone(&cap_influx);
                    async move {
                        let auth = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned);
                        cap.lock()
                            .unwrap()
                            .push(("/api/v2/write".into(), auth, body));
                        axum::http::StatusCode::NO_CONTENT
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_app).await;
        });

        // 1. TDengine sink wiring
        let td_dir = std::env::temp_dir().join(format!(
            "suremimi-td-wire-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut td_cfg = base_serve_config(td_dir.clone());
        td_cfg.historian_sink = Some("tdengine".to_string());
        td_cfg.tdengine_url = Some(format!("http://{addr}"));
        td_cfg.tdengine_db = Some("factory_hist".to_string());

        let mut hcfg = HistorianPipelineConfig::new(WalConfig::new(td_dir.clone()));
        hcfg.enable_sdt = false;
        hcfg.flush_interval_ms = 20;
        let wired_td = start_historian_pipeline(
            &td_cfg,
            &RuntimeConfig::default(),
            None,
            "Plant-A",
            "General",
            &td_dir,
            hcfg,
        )
        .unwrap();
        assert_eq!(wired_td.sink_name, "tdengine");
        assert_eq!(
            wired_td.sink_target.as_deref(),
            Some(format!("http://{addr}/factory_hist").as_str())
        );
        wired_td
            .pipeline
            .ingest(HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(185.5),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ))
            .unwrap();
        wired_td
            .pipeline
            .wait_until_drained(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(
            wired_td
                .memory_cache
                .query("Plant/Oven/Temp", None, None, 10)
                .len(),
            1
        );

        // 2. QuestDB sink wiring
        let qdb_dir = std::env::temp_dir().join(format!(
            "suremimi-qdb-wire-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut qdb_cfg = base_serve_config(qdb_dir.clone());
        qdb_cfg.historian_sink = Some("questdb".to_string());
        qdb_cfg.questdb_url = Some(format!("http://{addr}"));
        qdb_cfg.questdb_token = Some("qdb-secret".to_string());

        let mut hcfg2 = HistorianPipelineConfig::new(WalConfig::new(qdb_dir.clone()));
        hcfg2.enable_sdt = false;
        hcfg2.flush_interval_ms = 20;
        let wired_qdb = start_historian_pipeline(
            &qdb_cfg,
            &RuntimeConfig::default(),
            None,
            "Plant-A",
            "General",
            &qdb_dir,
            hcfg2,
        )
        .unwrap();
        assert_eq!(wired_qdb.sink_name, "questdb");
        assert_eq!(
            wired_qdb.sink_target.as_deref(),
            Some(format!("http://{addr}/write").as_str())
        );
        wired_qdb
            .pipeline
            .ingest(HistoryPoint::new(
                TagId::new(2),
                "Plant/Weld/Current",
                TagValue::F64(11.4),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ))
            .unwrap();
        wired_qdb
            .pipeline
            .wait_until_drained(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(
            wired_qdb
                .memory_cache
                .query("Plant/Weld/Current", None, None, 10)
                .len(),
            1
        );

        // 3. InfluxDB v2 sink wiring
        let influx_dir = std::env::temp_dir().join(format!(
            "suremimi-influx-wire-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mut influx_cfg = base_serve_config(influx_dir.clone());
        influx_cfg.historian_sink = Some("influxdb".to_string());
        influx_cfg.influxdb_url = Some(format!("http://{addr}"));
        influx_cfg.influxdb_org = Some("plant-org".to_string());
        influx_cfg.influxdb_bucket = Some("paint-bucket".to_string());
        influx_cfg.influxdb_token = Some("influx-token-xyz".to_string());

        let mut hcfg3 = HistorianPipelineConfig::new(WalConfig::new(influx_dir.clone()));
        hcfg3.enable_sdt = false;
        hcfg3.flush_interval_ms = 20;
        let wired_influx = start_historian_pipeline(
            &influx_cfg,
            &RuntimeConfig::default(),
            None,
            "Plant-A",
            "General",
            &influx_dir,
            hcfg3,
        )
        .unwrap();
        assert_eq!(wired_influx.sink_name, "influxdb");
        wired_influx
            .pipeline
            .ingest(HistoryPoint::new(
                TagId::new(3),
                "Plant/Energy/PowerKW",
                TagValue::F64(412.8),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ))
            .unwrap();
        wired_influx
            .pipeline
            .wait_until_drained(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(
            wired_influx
                .memory_cache
                .query("Plant/Energy/PowerKW", None, None, 10)
                .len(),
            1
        );

        let reqs = captured.lock().unwrap().clone();
        // TDengine auto-DDL (CREATE DATABASE + CREATE STABLE) + INSERT INTO
        assert!(reqs
            .iter()
            .any(|(p, _, b)| p == "/rest/sql" && b.contains("CREATE DATABASE IF NOT EXISTS")));
        assert!(reqs
            .iter()
            .any(|(p, _, b)| p == "/rest/sql/db" && b.contains("CREATE STABLE IF NOT EXISTS")));
        assert!(reqs
            .iter()
            .any(|(p, _, b)| p == "/rest/sql/db" && b.contains("INSERT INTO")));
        // QuestDB HTTP ILP with Bearer auth
        assert!(reqs.iter().any(|(p, auth, b)| {
            p == "/write"
                && auth.as_deref() == Some("Bearer qdb-secret")
                && b.contains("suremimi_telemetry")
                && b.contains("Plant/Weld/Current")
        }));
        // InfluxDB v2 /api/v2/write with Token auth
        assert!(reqs.iter().any(|(p, auth, b)| {
            p == "/api/v2/write"
                && auth.as_deref() == Some("Token influx-token-xyz")
                && b.contains("suremimi_telemetry")
                && b.contains("Plant/Energy/PowerKW")
        }));

        // 4. Invalid sink is cleanly rejected
        let mut bad_cfg = base_serve_config(td_dir.clone());
        bad_cfg.historian_sink = Some("unsupported_db".to_string());
        assert!(start_historian_pipeline(
            &bad_cfg,
            &RuntimeConfig::default(),
            None,
            "Plant-A",
            "General",
            &td_dir,
            HistorianPipelineConfig::new(WalConfig::new(td_dir.clone()))
        )
        .is_err());

        drop(wired_td);
        drop(wired_qdb);
        drop(wired_influx);
        server_handle.abort();
        let _ = std::fs::remove_dir_all(&td_dir);
        let _ = std::fs::remove_dir_all(&qdb_dir);
        let _ = std::fs::remove_dir_all(&influx_dir);
    }

    #[tokio::test]
    async fn yaml_runtime_profile_and_multi_supertable_tdengine_end_to_end() {
        use axum::extract::Path as AxumPath;
        use axum::routing::post;
        use axum::Router;
        use std::sync::Mutex;
        use suremimi_core_types::TagValue;
        use suremimi_historian::HistoryPoint;
        use suremimi_storage_config::write_starter_project;

        let captured = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let cap_root = Arc::clone(&captured);
        let cap_db = Arc::clone(&captured);
        let mock_app = Router::new()
            .route(
                "/rest/sql",
                post(move |body: String| {
                    let cap = Arc::clone(&cap_root);
                    async move {
                        cap.lock().unwrap().push(("__root__".into(), body));
                        r#"{"code":0}"#
                    }
                }),
            )
            .route(
                "/rest/sql/{db}",
                post(move |AxumPath(db): AxumPath<String>, body: String| {
                    let cap = Arc::clone(&cap_db);
                    async move {
                        cap.lock().unwrap().push((db, body));
                        r#"{"code":0}"#
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_app).await;
        });

        let proj_dir = std::env::temp_dir().join(format!(
            "suremimi-yaml-multist-{}",
            uuid::Uuid::new_v4().simple()
        ));
        write_starter_project(&proj_dir).unwrap();
        let project = load_from_dir_with_profiles(&proj_dir, &["prod".to_string()]).unwrap();
        assert_eq!(project.runtime.historian.sink.as_deref(), Some("tdengine"));

        // CLI tdengine_url overrides YAML endpoint_url (4-layer precedence: CLI > YAML)
        let wal_dir = proj_dir.join(".wal");
        let mut cfg = base_serve_config(wal_dir.clone());
        cfg.historian_sink = None; // comes from profiles/prod.yaml!
        cfg.tdengine_url = Some(format!("http://{addr}")); // CLI overrides YAML!

        let mut hcfg = HistorianPipelineConfig::new(WalConfig::new(wal_dir.clone()));
        hcfg.enable_sdt = false;
        hcfg.flush_interval_ms = 20;

        let wired = start_historian_pipeline(
            &cfg,
            &project.runtime,
            Some(&project),
            "Plant-A",
            "WeldShop",
            &wal_dir,
            hcfg,
        )
        .unwrap();
        assert_eq!(wired.sink_name, "tdengine");
        assert!(wired
            .sink_target
            .as_deref()
            .unwrap()
            .contains("3 super-tables"));

        // Ingest both a standalone analog tag (suremimi.st_analog) and a UDT wide robot entity (suremimi_weld.st_weld_robot)
        wired
            .pipeline
            .ingest_batch(&[
                HistoryPoint::new(
                    TagId::new(1),
                    "Plant/Energy/MainIncomer/PowerKW",
                    TagValue::F64(512.4),
                    1_700_000_010_100_000_000,
                    Quality::GOOD,
                ),
                HistoryPoint::new(
                    TagId::new(2),
                    "Plant/Weld/Line01/St01/Rob01/Current",
                    TagValue::F64(14.8),
                    1_700_000_010_200_000_000,
                    Quality::GOOD,
                ),
                HistoryPoint::new(
                    TagId::new(3),
                    "Plant/Weld/Line01/St01/Rob01/CycleDone",
                    TagValue::Bool(true),
                    1_700_000_010_500_000_000,
                    Quality::GOOD,
                ),
            ])
            .unwrap();
        wired
            .pipeline
            .wait_until_drained(Duration::from_secs(3))
            .await
            .unwrap();

        let reqs = captured.lock().unwrap().clone();
        // 1. Default DB `suremimi` received narrow `st_analog`
        assert!(reqs
            .iter()
            .any(|(db, sql)| db == "suremimi" && sql.contains("CREATE STABLE IF NOT EXISTS `st_analog`")));
        assert!(reqs
            .iter()
            .any(|(db, sql)| db == "suremimi" && sql.contains("USING `st_analog`")));
        // 2. Separate DB `suremimi_weld` received auto-derived wide UDT table `st_weld_robot`
        assert!(reqs
            .iter()
            .any(|(db, sql)| db == "suremimi_weld" && sql.contains("CREATE STABLE IF NOT EXISTS `st_weld_robot`") && sql.contains("`current` DOUBLE") && sql.contains("`cycledone` BOOL")));
        assert!(reqs
            .iter()
            .any(|(db, sql)| db == "suremimi_weld" && sql.contains("USING `st_weld_robot` TAGS ('Plant/Weld/Line01/St01/Rob01', 'WeldShop', 'PLC_WELD_L1') VALUES (1700000010000, 14.8, NULL, true, NULL)")));

        drop(wired);
        server_handle.abort();
        let _ = std::fs::remove_dir_all(&proj_dir);
    }

    #[tokio::test]
    async fn yaml_hot_reload_validates_atomically_and_dual_homed_gan_urls_dedupe() {
        use suremimi_storage_config::write_starter_project;

        // 1. Dual-Homed GAN URL resolution & deduplication
        let mut cfg = ServeConfig::default();
        cfg.augen_urls = vec![
            "http://10.0.0.1:8090,http://10.0.0.2:8090".to_string(),
            "http://10.0.0.1:8090".to_string(),
        ];
        let urls = resolve_augen_urls(&cfg, &RuntimeConfig::default());
        assert_eq!(
            urls,
            vec![
                "http://10.0.0.1:8090".to_string(),
                "http://10.0.0.2:8090".to_string()
            ]
        );

        // 2. Live YAML hot-reload (`YamlConfigReloader`)
        let proj_dir = std::env::temp_dir().join(format!(
            "suremimi-hot-reload-{}",
            uuid::Uuid::new_v4().simple()
        ));
        write_starter_project(&proj_dir).unwrap();
        let project = load_from_dir_with_profiles(&proj_dir, &[]).unwrap();
        let tag_engine = Arc::new(TagEngine::new());
        let initial_ids = load_project_into_engine(&project, &tag_engine).unwrap();

        let driver_handles = Arc::new(AsyncMutex::new(Vec::new()));
        let reloader = Arc::new(YamlConfigReloader {
            config_dir: proj_dir.clone(),
            profiles: Vec::new(),
            tag_engine: Arc::clone(&tag_engine),
            state_cell: OnceLock::new(),
            driver_handles: Arc::clone(&driver_handles),
        });
        let state = CollectorState::new(Arc::clone(&tag_engine))
            .with_config_reloader(Arc::clone(&reloader) as Arc<dyn ConfigReloader>);
        let mut reloader_state = state.clone();
        reloader_state.clear_config_reloader();
        let _ = reloader.state_cell.set(reloader_state);

        // Append a brand-new tag to tags.yaml and hot-reload
        let tags_file = proj_dir.join("tags.yaml");
        let orig_tags = std::fs::read_to_string(&tags_file).unwrap();
        let added = format!(
            "{orig_tags}\n- path: \"Plant/HotReload/NewMetric\"\n  data_type: \"f64\"\n  unit: \"bar\"\n  scan_class: \"default_1000ms\"\n  deadband_mode: \"none\"\n  deadband_value: 0.0\n  writable: true\n  history_enabled: true\n"
        );
        std::fs::write(&tags_file, added).unwrap();

        let report = reloader.reload().await.unwrap();
        assert_eq!(report.tags_registered, initial_ids.len() + 1);
        assert!(tag_engine.lookup("Plant/HotReload/NewMetric").is_some());

        // Write invalid YAML -> reload MUST fail cleanly and keep live tags intact
        std::fs::write(&tags_file, "not: [valid: yaml").unwrap();
        assert!(reloader.reload().await.is_err());
        assert!(tag_engine.lookup("Plant/HotReload/NewMetric").is_some());

        for h in driver_handles.lock().await.drain(..) {
            h.abort();
        }
        let _ = std::fs::remove_dir_all(&proj_dir);
    }
}
