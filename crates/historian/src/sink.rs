//! Pluggable time-series database sinks: TDengine v3 REST SQL (with auto-schema DDL),
//! QuestDB ILP (HTTP/TCP), InfluxDB v2/v3 Line Protocol (`/api/v2/write` & `/api/v3/write_lp`),
//! and an in-memory sink with failure injection for deterministic outage recovery tests.

use crate::error::{HistorianError, Result};
use crate::point::HistoryPoint;
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::TagValue;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// Health snapshot reported by a [`HistorySink`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SinkHealth {
    pub sink_name: String,
    pub healthy: bool,
    pub detail: Option<String>,
}

/// Async destination for batches of archived [`HistoryPoint`]s.
#[async_trait]
pub trait HistorySink: Send + Sync {
    fn name(&self) -> &str;
    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()>;
    async fn health(&self) -> SinkHealth;
}

// ---------------------------------------------------------------------------
// 1. TDengine v3 REST SQL Sink
// ---------------------------------------------------------------------------

/// Configuration for [`TdengineSink`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TdengineConfig {
    /// Base REST endpoint URL, e.g. `http://127.0.0.1:6041`.
    pub endpoint_url: String,
    /// Target TDengine database name.
    pub database: String,
    /// Super-table name used for auto-created per-tag sub-tables.
    pub super_table: String,
    pub username: String,
    pub password: String,
    pub timeout_ms: u64,
    /// When `true` (default), automatically issues `CREATE DATABASE IF NOT EXISTS` and
    /// `CREATE STABLE IF NOT EXISTS` once before the first `INSERT INTO`.
    #[serde(default = "default_true")]
    pub auto_create_schema: bool,
}

fn default_true() -> bool {
    true
}

impl Default for TdengineConfig {
    fn default() -> Self {
        Self {
            endpoint_url: "http://127.0.0.1:6041".to_string(),
            database: "suremimi".to_string(),
            super_table: "tag_history".to_string(),
            username: "root".to_string(),
            password: "taosdata".to_string(),
            timeout_ms: 5_000,
            auto_create_schema: true,
        }
    }
}

/// TDengine v3 REST SQL API (`/rest/sql/{db}`) batch sink with super-table / auto sub-table SQL.
pub struct TdengineSink {
    config: TdengineConfig,
    client: reqwest::Client,
    schema_initialized: AtomicBool,
}

impl TdengineSink {
    pub fn new(config: TdengineConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        let schema_initialized = AtomicBool::new(!config.auto_create_schema);
        Ok(Self {
            config,
            client,
            schema_initialized,
        })
    }

    /// Build a TDengine v3 multi-table `INSERT INTO` statement with automatic sub-table creation
    /// via `USING {super_table} TAGS (tag_id, tag_path)`.
    pub fn build_insert_sql(&self, points: &[HistoryPoint]) -> String {
        if points.is_empty() {
            return String::new();
        }

        // Group rows by sub-table so each sub-table emits one compact VALUES list.
        let mut grouped: BTreeMap<String, (u32, String, Vec<&HistoryPoint>)> = BTreeMap::new();
        for pt in points {
            let subtable = sanitize_tdengine_ident(&format!("t_{}_{}", pt.tag_id.raw(), pt.tag_path));
            grouped
                .entry(subtable)
                .or_insert_with(|| (pt.tag_id.raw(), pt.tag_path.clone(), Vec::new()))
                .2
                .push(pt);
        }

        let mut sql = String::from("INSERT INTO");
        for (subtable, (tag_id, tag_path, rows)) in grouped {
            let escaped_path = escape_sql_string(&tag_path);
            sql.push_str(&format!(
                " `{subtable}` USING `{}` TAGS ({tag_id}, '{escaped_path}') VALUES",
                sanitize_tdengine_ident(&self.config.super_table)
            ));
            for pt in rows {
                let ts_ms = pt.timestamp_ns / 1_000_000;
                let (num_val, str_val) = match &pt.value {
                    TagValue::Null => ("NULL".to_string(), "NULL".to_string()),
                    TagValue::Bool(b) => (if *b { "1" } else { "0" }.to_string(), "NULL".to_string()),
                    TagValue::I32(v) => (v.to_string(), "NULL".to_string()),
                    TagValue::I64(v) => (v.to_string(), "NULL".to_string()),
                    TagValue::F32(v) if v.is_finite() => (format!("{v}"), "NULL".to_string()),
                    TagValue::F64(v) if v.is_finite() => (format!("{v}"), "NULL".to_string()),
                    TagValue::F32(_) | TagValue::F64(_) => ("NULL".to_string(), "NULL".to_string()),
                    TagValue::Str(s) => ("NULL".to_string(), format!("'{}'", escape_sql_string(s))),
                };
                sql.push_str(&format!(
                    " ({ts_ms}, {num_val}, {str_val}, {})",
                    pt.quality.code()
                ));
            }
        }
        sql
    }

    fn rest_sql_root_url(&self) -> String {
        format!("{}/rest/sql", self.config.endpoint_url.trim_end_matches('/'))
    }

    fn rest_sql_url(&self) -> String {
        format!(
            "{}/rest/sql/{}",
            self.config.endpoint_url.trim_end_matches('/'),
            sanitize_tdengine_ident(&self.config.database)
        )
    }

    async fn exec_rest_sql(&self, url: &str, sql: String) -> Result<()> {
        let resp = self
            .client
            .post(url)
            .basic_auth(&self.config.username, Some(&self.config.password))
            .body(sql)
            .send()
            .await
            .map_err(|e| HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!("HTTP request failed: {e}"),
            })?;

        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!("HTTP {status}: {body}"),
            });
        }

        if let Ok(parsed) = serde_json::from_str::<TdengineRestResponse>(&body) {
            if parsed.code != 0 {
                return Err(HistorianError::SinkWrite {
                    sink: self.name().to_string(),
                    reason: format!(
                        "TDengine error code {}: {}",
                        parsed.code,
                        parsed.desc.unwrap_or_default()
                    ),
                });
            }
        }
        Ok(())
    }

    /// Idempotently create the TDengine database and super-table before the first insert.
    pub async fn ensure_schema(&self) -> Result<()> {
        if self.schema_initialized.load(Ordering::Acquire) {
            return Ok(());
        }
        let db = sanitize_tdengine_ident(&self.config.database);
        let stable = sanitize_tdengine_ident(&self.config.super_table);
        let create_db = format!("CREATE DATABASE IF NOT EXISTS `{db}` PRECISION 'ms'");
        self.exec_rest_sql(&self.rest_sql_root_url(), create_db)
            .await?;

        let create_stable = format!(
            "CREATE STABLE IF NOT EXISTS `{stable}` \
             (ts TIMESTAMP, val DOUBLE, str_val NCHAR(1024), quality INT UNSIGNED) \
             TAGS (tag_id INT UNSIGNED, tag_path NCHAR(256))"
        );
        self.exec_rest_sql(&self.rest_sql_url(), create_stable)
            .await?;
        self.schema_initialized.store(true, Ordering::Release);
        Ok(())
    }
}

#[derive(Deserialize)]
struct TdengineRestResponse {
    code: i64,
    #[serde(default)]
    desc: Option<String>,
}

#[async_trait]
impl HistorySink for TdengineSink {
    fn name(&self) -> &str {
        "tdengine"
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        self.ensure_schema().await?;
        let sql = self.build_insert_sql(points);
        self.exec_rest_sql(&self.rest_sql_url(), sql).await
    }

    async fn health(&self) -> SinkHealth {
        let res = self
            .client
            .post(self.rest_sql_url())
            .basic_auth(&self.config.username, Some(&self.config.password))
            .body("SELECT SERVER_VERSION()")
            .send()
            .await;

        match res {
            Ok(resp) if resp.status().is_success() => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: true,
                detail: Some(format!("HTTP {}", resp.status().as_u16())),
            },
            Ok(resp) => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: false,
                detail: Some(format!("HTTP {}", resp.status().as_u16())),
            },
            Err(e) => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: false,
                detail: Some(e.to_string()),
            },
        }
    }
}

fn sanitize_tdengine_ident(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if out.len() >= 60 {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    if out.is_empty() || out.chars().next().unwrap().is_ascii_digit() {
        out.insert(0, 't');
    }
    out
}

fn escape_sql_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

// ---------------------------------------------------------------------------
// 2. QuestDB / InfluxDB Line Protocol (ILP) Sink
// ---------------------------------------------------------------------------

/// Transport mode for [`QuestDbSink`].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum QuestDbTransport {
    /// QuestDB HTTP ILP endpoint, e.g. `http://127.0.0.1:9000/write`.
    Http {
        url: String,
        #[serde(default)]
        auth_token: Option<String>,
    },
    /// QuestDB TCP ILP socket address, e.g. `127.0.0.1:9009`.
    Tcp { addr: String },
}

/// Configuration for [`QuestDbSink`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QuestDbConfig {
    pub transport: QuestDbTransport,
    pub measurement: String,
    pub timeout_ms: u64,
}

impl Default for QuestDbConfig {
    fn default() -> Self {
        Self {
            transport: QuestDbTransport::Http {
                url: "http://127.0.0.1:9000/write".to_string(),
                auth_token: None,
            },
            measurement: "suremimi_telemetry".to_string(),
            timeout_ms: 5_000,
        }
    }
}

/// QuestDB / InfluxDB Line Protocol (ILP) batch sink supporting both HTTP `/write` and TCP.
pub struct QuestDbSink {
    config: QuestDbConfig,
    client: reqwest::Client,
}

impl QuestDbSink {
    pub fn new(config: QuestDbConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        Ok(Self { config, client })
    }

    /// Encode a batch of [`HistoryPoint`]s into InfluxDB Line Protocol (nanosecond precision).
    pub fn encode_ilp_batch(&self, points: &[HistoryPoint]) -> String {
        encode_ilp_lines(&self.config.measurement, points)
    }
}

/// Shared nanosecond-precision InfluxDB Line Protocol encoder used by [`QuestDbSink`] & [`InfluxDbSink`].
pub fn encode_ilp_lines(measurement_name: &str, points: &[HistoryPoint]) -> String {
    let measurement = escape_ilp_measurement(measurement_name);
    let mut out = String::with_capacity(points.len() * 96);

    for pt in points {
        let tag_path = if pt.tag_path.is_empty() {
            format!("tag_{}", pt.tag_id.raw())
        } else {
            escape_ilp_tag(&pt.tag_path)
        };

        let value_field = match &pt.value {
            TagValue::Null => "is_null=t".to_string(),
            TagValue::Bool(b) => format!("value_bool={}", if *b { "t" } else { "f" }),
            TagValue::I32(v) => format!("value_i64={v}i"),
            TagValue::I64(v) => format!("value_i64={v}i"),
            TagValue::F32(v) if v.is_finite() => format!("value_f64={}", *v as f64),
            TagValue::F64(v) if v.is_finite() => format!("value_f64={v}"),
            TagValue::F32(_) | TagValue::F64(_) => "is_null=t".to_string(),
            TagValue::Str(s) => format!("value_str=\"{}\"", escape_ilp_string(s)),
        };

        out.push_str(&format!(
            "{measurement},tag_id={},tag_path={tag_path} {value_field},quality={}i {}\n",
            pt.tag_id.raw(),
            pt.quality.code(),
            pt.timestamp_ns
        ));
    }

    out
}

#[async_trait]
impl HistorySink for QuestDbSink {
    fn name(&self) -> &str {
        "questdb"
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let payload = self.encode_ilp_batch(points);

        match &self.config.transport {
            QuestDbTransport::Http { url, auth_token } => {
                let mut req = self.client.post(url).body(payload);
                if let Some(token) = auth_token {
                    req = req.bearer_auth(token);
                }
                let resp = req.send().await.map_err(|e| HistorianError::SinkWrite {
                    sink: self.name().to_string(),
                    reason: format!("HTTP ILP request failed: {e}"),
                })?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(HistorianError::SinkWrite {
                        sink: self.name().to_string(),
                        reason: format!("HTTP {status}: {body}"),
                    });
                }
                Ok(())
            }
            QuestDbTransport::Tcp { addr } => {
                let timeout = Duration::from_millis(self.config.timeout_ms.max(100));
                let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
                    .await
                    .map_err(|_| HistorianError::SinkWrite {
                        sink: self.name().to_string(),
                        reason: format!("TCP connect timeout to {addr}"),
                    })?
                    .map_err(|e| HistorianError::SinkWrite {
                        sink: self.name().to_string(),
                        reason: format!("TCP connect to {addr} failed: {e}"),
                    })?;

                tokio::time::timeout(timeout, stream.write_all(payload.as_bytes()))
                    .await
                    .map_err(|_| HistorianError::SinkWrite {
                        sink: self.name().to_string(),
                        reason: format!("TCP write timeout to {addr}"),
                    })?
                    .map_err(|e| HistorianError::SinkWrite {
                        sink: self.name().to_string(),
                        reason: format!("TCP write to {addr} failed: {e}"),
                    })?;
                stream.flush().await.map_err(|e| HistorianError::SinkWrite {
                    sink: self.name().to_string(),
                    reason: format!("TCP flush to {addr} failed: {e}"),
                })?;
                Ok(())
            }
        }
    }

    async fn health(&self) -> SinkHealth {
        match &self.config.transport {
            QuestDbTransport::Http { url, .. } => match self.client.get(url).send().await {
                Ok(resp) => SinkHealth {
                    sink_name: self.name().to_string(),
                    healthy: resp.status().as_u16() < 500,
                    detail: Some(format!("HTTP {}", resp.status().as_u16())),
                },
                Err(e) => SinkHealth {
                    sink_name: self.name().to_string(),
                    healthy: false,
                    detail: Some(e.to_string()),
                },
            },
            QuestDbTransport::Tcp { addr } => {
                let timeout = Duration::from_millis(self.config.timeout_ms.min(2_000));
                match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
                    Ok(Ok(_)) => SinkHealth {
                        sink_name: self.name().to_string(),
                        healthy: true,
                        detail: Some(format!("TCP connected {addr}")),
                    },
                    Ok(Err(e)) => SinkHealth {
                        sink_name: self.name().to_string(),
                        healthy: false,
                        detail: Some(e.to_string()),
                    },
                    Err(_) => SinkHealth {
                        sink_name: self.name().to_string(),
                        healthy: false,
                        detail: Some(format!("TCP connect timeout to {addr}")),
                    },
                }
            }
        }
    }
}

fn escape_ilp_measurement(s: &str) -> String {
    s.replace(',', "\\,").replace(' ', "\\ ")
}

fn escape_ilp_tag(s: &str) -> String {
    s.replace(',', "\\,")
        .replace('=', "\\=")
        .replace(' ', "\\ ")
}

fn escape_ilp_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn percent_encode_query(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 2b. InfluxDB v2 / v3 Line Protocol HTTP Sink
// ---------------------------------------------------------------------------

/// Configuration for [`InfluxDbSink`] (InfluxDB v2 `/api/v2/write` & v3 `/api/v3/write_lp`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InfluxDbConfig {
    /// Base InfluxDB HTTP URL (e.g. `http://127.0.0.1:8086`) or explicit write path.
    pub endpoint_url: String,
    /// InfluxDB organization name (used for `/api/v2/write`).
    pub org: String,
    /// Target bucket (v2) or database (v3).
    pub bucket: String,
    /// API write token sent via `Authorization: Token <token>` (or `Bearer` for `/api/v3/`).
    #[serde(default)]
    pub token: Option<String>,
    /// Line protocol measurement name.
    pub measurement: String,
    pub timeout_ms: u64,
}

impl Default for InfluxDbConfig {
    fn default() -> Self {
        Self {
            endpoint_url: "http://127.0.0.1:8086".to_string(),
            org: "suremimi".to_string(),
            bucket: "telemetry".to_string(),
            token: None,
            measurement: "suremimi_telemetry".to_string(),
            timeout_ms: 5_000,
        }
    }
}

/// First-class InfluxDB v2 / v3 HTTP Line Protocol batch sink.
pub struct InfluxDbSink {
    config: InfluxDbConfig,
    client: reqwest::Client,
}

impl InfluxDbSink {
    pub fn new(config: InfluxDbConfig) -> Result<Self> {
        let trimmed = config.endpoint_url.trim();
        if !trimmed.starts_with("http://") && !trimmed.starts_with("https://") {
            return Err(HistorianError::InvalidConfig(format!(
                "InfluxDB endpoint_url must start with http:// or https://, got `{trimmed}`"
            )));
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        Ok(Self { config, client })
    }

    /// Resolve the concrete InfluxDB write URL (`/api/v2/write?org=...&bucket=...&precision=ns`
    /// or `/api/v3/write_lp?db=...&precision=nanosecond`).
    pub fn write_url(&self) -> String {
        let base = self.config.endpoint_url.trim().trim_end_matches('/');
        if base.contains("/api/v3/") {
            if base.contains('?') {
                base.to_string()
            } else {
                format!(
                    "{base}?db={}&precision=nanosecond",
                    percent_encode_query(&self.config.bucket)
                )
            }
        } else if base.contains("/api/v2/write") {
            if base.contains('?') {
                base.to_string()
            } else {
                format!(
                    "{base}?org={}&bucket={}&precision=ns",
                    percent_encode_query(&self.config.org),
                    percent_encode_query(&self.config.bucket)
                )
            }
        } else {
            format!(
                "{base}/api/v2/write?org={}&bucket={}&precision=ns",
                percent_encode_query(&self.config.org),
                percent_encode_query(&self.config.bucket)
            )
        }
    }

    fn health_url(&self) -> String {
        let base = self.config.endpoint_url.trim().trim_end_matches('/');
        if let Some((prefix, _)) = base.split_once("/api/") {
            format!("{prefix}/health")
        } else {
            format!("{base}/health")
        }
    }

    pub fn encode_ilp_batch(&self, points: &[HistoryPoint]) -> String {
        encode_ilp_lines(&self.config.measurement, points)
    }
}

#[async_trait]
impl HistorySink for InfluxDbSink {
    fn name(&self) -> &str {
        "influxdb"
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let url = self.write_url();
        let payload = self.encode_ilp_batch(points);
        let mut req = self
            .client
            .post(&url)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(payload);
        if let Some(tok) = self
            .config
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if url.contains("/api/v3/") {
                req = req.header("Authorization", format!("Bearer {tok}"));
            } else {
                req = req.header("Authorization", format!("Token {tok}"));
            }
        }

        let resp = req.send().await.map_err(|e| HistorianError::SinkWrite {
            sink: self.name().to_string(),
            reason: format!("HTTP InfluxDB write failed: {e}"),
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!("HTTP {status}: {body}"),
            });
        }
        Ok(())
    }

    async fn health(&self) -> SinkHealth {
        match self.client.get(self.health_url()).send().await {
            Ok(resp) if resp.status().is_success() => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: true,
                detail: Some(format!("HTTP {}", resp.status().as_u16())),
            },
            Ok(resp) => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: false,
                detail: Some(format!("HTTP {}", resp.status().as_u16())),
            },
            Err(e) => SinkHealth {
                sink_name: self.name().to_string(),
                healthy: false,
                detail: Some(e.to_string()),
            },
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Thread-Safe Bounded Per-Tag MemorySink with Failure Injection
// ---------------------------------------------------------------------------

/// Default maximum number of historical points retained per tag in [`MemorySink`].
pub const DEFAULT_MAX_POINTS_PER_TAG: usize = 10_000;

struct MemorySinkInner {
    buckets: HashMap<String, VecDeque<HistoryPoint>>,
    total_points: usize,
}

impl MemorySinkInner {
    fn new() -> Self {
        Self {
            buckets: HashMap::new(),
            total_points: 0,
        }
    }

    fn push_point(&mut self, pt: HistoryPoint, max_points_per_tag: usize) -> u64 {
        let mut dropped = 0u64;
        let bucket = self
            .buckets
            .entry(pt.tag_path.clone())
            .or_insert_with(|| VecDeque::with_capacity(max_points_per_tag.min(256)));
        while bucket.len() >= max_points_per_tag {
            bucket.pop_front();
            self.total_points = self.total_points.saturating_sub(1);
            dropped += 1;
        }
        bucket.push_back(pt);
        self.total_points += 1;
        dropped
    }
}

/// Bounded per-tag ring-buffer in-memory [`HistorySink`] supporting live outage simulation
/// via [`MemorySink::set_failing`] and `O(1)` per-tag bucket lookup on [`MemorySink::query`].
pub struct MemorySink {
    inner: Mutex<MemorySinkInner>,
    max_points_per_tag: usize,
    failing: AtomicBool,
    attempts: AtomicUsize,
    dropped: AtomicU64,
}

impl Default for MemorySink {
    fn default() -> Self {
        Self::with_max_points_per_tag(DEFAULT_MAX_POINTS_PER_TAG)
    }
}

impl MemorySink {
    /// Construct a [`MemorySink`] with [`DEFAULT_MAX_POINTS_PER_TAG`] (10,000) points per tag.
    pub fn new() -> Self {
        Self::default()
    }

    /// Construct a [`MemorySink`] retaining at most `cap.max(1)` newest points per tag.
    pub fn with_max_points_per_tag(cap: usize) -> Self {
        Self {
            inner: Mutex::new(MemorySinkInner::new()),
            max_points_per_tag: cap.max(1),
            failing: AtomicBool::new(false),
            attempts: AtomicUsize::new(0),
            dropped: AtomicU64::new(0),
        }
    }

    /// Maximum number of points retained per tag before oldest-point ring eviction occurs.
    pub fn max_points_per_tag(&self) -> usize {
        self.max_points_per_tag
    }

    /// Total number of oldest points evicted across all tags due to per-tag capacity bounds.
    pub fn dropped_points(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn set_failing(&self, failing: bool) {
        self.failing.store(failing, Ordering::Release);
    }

    pub fn is_failing(&self) -> bool {
        self.failing.load(Ordering::Acquire)
    }

    /// Collect all retained points across every tag bucket sorted ascending by timestamp.
    pub fn snapshot(&self) -> Vec<HistoryPoint> {
        let guard = self.inner.lock();
        let mut all = Vec::with_capacity(guard.total_points);
        for bucket in guard.buckets.values() {
            all.extend(bucket.iter().cloned());
        }
        drop(guard);
        all.sort_by_key(|pt| pt.timestamp_ns);
        all
    }

    pub fn len(&self) -> usize {
        self.inner.lock().total_points
    }

    pub fn is_empty(&self) -> bool {
        self.inner.lock().total_points == 0
    }

    pub fn write_attempts(&self) -> usize {
        self.attempts.load(Ordering::Relaxed)
    }

    pub fn clear(&self) {
        let mut guard = self.inner.lock();
        guard.buckets.clear();
        guard.total_points = 0;
    }

    /// Preload replayed WAL points into the per-tag bounded history rings on startup.
    pub fn preload(&self, points: Vec<HistoryPoint>) {
        if points.is_empty() {
            return;
        }
        let mut guard = self.inner.lock();
        let mut dropped = 0u64;
        for pt in points {
            dropped += guard.push_point(pt, self.max_points_per_tag);
        }
        drop(guard);
        if dropped > 0 {
            self.dropped.fetch_add(dropped, Ordering::Relaxed);
        }
    }

    /// Query stored historical points for an exact `tag_path` (`O(1)` bucket lookup) within an
    /// optional millisecond time range `[from_ms, to_ms]`, sorted ascending by timestamp and
    /// capped at `limit`.
    ///
    /// Edge cases:
    /// - `from_ms > to_ms` returns an empty `Vec` immediately.
    /// - `limit == 0` returns all matching points currently held in that tag's bounded ring.
    /// - When `from_ms` is omitted and more than `limit` points match, the most recent `limit`
    ///   points are returned in ascending chronological order.
    pub fn query(
        &self,
        tag_path: &str,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
        limit: usize,
    ) -> Vec<HistoryPoint> {
        if let (Some(from), Some(to)) = (from_ms, to_ms) {
            if from > to {
                return Vec::new();
            }
        }

        let guard = self.inner.lock();
        let Some(bucket) = guard.buckets.get(tag_path) else {
            return Vec::new();
        };

        let mut out: Vec<HistoryPoint> = bucket
            .iter()
            .filter(|pt| {
                let ts_ms = pt.timestamp_ns.div_euclid(1_000_000);
                if let Some(from) = from_ms {
                    if ts_ms < from {
                        return false;
                    }
                }
                if let Some(to) = to_ms {
                    if ts_ms > to {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();
        drop(guard);

        out.sort_by_key(|pt| pt.timestamp_ns);

        if limit > 0 && out.len() > limit {
            if from_ms.is_some() {
                out.truncate(limit);
            } else {
                let drop_count = out.len() - limit;
                out.drain(0..drop_count);
            }
        }

        out
    }
}

#[async_trait]
impl HistorySink for MemorySink {
    fn name(&self) -> &str {
        "memory"
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        if self.failing.load(Ordering::Acquire) {
            return Err(HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: "injected outage failure".to_string(),
            });
        }
        if points.is_empty() {
            return Ok(());
        }
        let mut guard = self.inner.lock();
        let mut dropped = 0u64;
        for pt in points {
            dropped += guard.push_point(pt.clone(), self.max_points_per_tag);
        }
        drop(guard);
        if dropped > 0 {
            self.dropped.fetch_add(dropped, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn health(&self) -> SinkHealth {
        let failing = self.is_failing();
        SinkHealth {
            sink_name: self.name().to_string(),
            healthy: !failing,
            detail: if failing {
                Some("failure injection active".to_string())
            } else {
                Some(format!(
                    "{} points stored (cap {}/tag, {} dropped)",
                    self.len(),
                    self.max_points_per_tag,
                    self.dropped_points()
                ))
            },
        }
    }
}

/// Composite [`HistorySink`] that delivers every batch to a primary external TSDB sink
/// (such as [`TdengineSink`] or [`QuestDbSink`]) and mirrors successfully committed points
/// into a bounded local [`MemorySink`] query cache.
///
/// WAL acknowledgement strictly requires the primary TSDB write to succeed; errors propagate
/// untouched so the Disk WAL retains unacknowledged frames and backs off with zero data loss.
pub struct CachedHistorySink {
    primary: Arc<dyn HistorySink>,
    cache: Arc<MemorySink>,
}

impl CachedHistorySink {
    pub fn new(primary: Arc<dyn HistorySink>, cache: Arc<MemorySink>) -> Self {
        Self { primary, cache }
    }
}

#[async_trait]
impl HistorySink for CachedHistorySink {
    fn name(&self) -> &str {
        self.primary.name()
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        self.primary.write_batch(points).await?;
        let _ = self.cache.write_batch(points).await;
        Ok(())
    }

    async fn health(&self) -> SinkHealth {
        self.primary.health().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use suremimi_core_types::{Quality, TagId};

    #[test]
    fn tdengine_sql_builder_formats_numeric_and_string_batches() {
        let sink = TdengineSink::new(TdengineConfig::default()).unwrap();
        let pts = vec![
            HistoryPoint::new(
                TagId::new(1),
                "trim/sew3p_0/act_pos",
                TagValue::F64(1250.5),
                1_700_000_000_123_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(2),
                "weld/kuka_r01/state",
                TagValue::Str(Arc::from("AUTO_RUNNING")),
                1_700_000_000_456_000_000,
                Quality::GOOD,
            ),
        ];

        let sql = sink.build_insert_sql(&pts);
        assert!(sql.starts_with("INSERT INTO"));
        assert!(sql.contains("USING `tag_history` TAGS (1, 'trim/sew3p_0/act_pos')"));
        assert!(sql.contains("(1700000000123, 1250.5, NULL, 49152)"));
        assert!(sql.contains("(1700000000456, NULL, 'AUTO_RUNNING', 49152)"));
    }

    #[test]
    fn questdb_ilp_encoder_formats_valid_line_protocol() {
        let sink = QuestDbSink::new(QuestDbConfig::default()).unwrap();
        let pts = vec![
            HistoryPoint::new(
                TagId::new(7),
                "paint/oven zone1/temp",
                TagValue::F64(185.25),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(8),
                "weld/robot/cycles",
                TagValue::I32(42),
                1_700_000_000_000_000_001,
                Quality::GOOD,
            ),
        ];

        let ilp = sink.encode_ilp_batch(&pts);
        let lines: Vec<&str> = ilp.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            lines[0],
            "suremimi_telemetry,tag_id=7,tag_path=paint/oven\\ zone1/temp value_f64=185.25,quality=49152i 1700000000000000000"
        );
        assert_eq!(
            lines[1],
            "suremimi_telemetry,tag_id=8,tag_path=weld/robot/cycles value_i64=42i,quality=49152i 1700000000000000001"
        );
    }

    #[tokio::test]
    async fn memory_sink_bounded_eviction_under_25k_burst_keeps_newest_points() {
        let sink = MemorySink::new();
        assert_eq!(sink.max_points_per_tag(), DEFAULT_MAX_POINTS_PER_TAG);
        assert_eq!(sink.dropped_points(), 0);

        let base_ms: i64 = 1_730_000_000_000;
        let total: usize = 25_000;
        for chunk_start in (0..total).step_by(500) {
            let batch: Vec<HistoryPoint> = (chunk_start..chunk_start + 500)
                .map(|i| {
                    HistoryPoint::new(
                        TagId::new(1),
                        "Plant/Burst/HighFreq",
                        TagValue::F64(i as f64),
                        (base_ms + i as i64) * 1_000_000,
                        Quality::GOOD,
                    )
                })
                .collect();
            sink.write_batch(&batch).await.unwrap();
        }

        assert_eq!(sink.len(), DEFAULT_MAX_POINTS_PER_TAG);
        assert_eq!(sink.dropped_points(), (total - DEFAULT_MAX_POINTS_PER_TAG) as u64);

        // limit == 0 returns all retained points within the bounded ring in chronological order
        let retained = sink.query("Plant/Burst/HighFreq", None, None, 0);
        assert_eq!(retained.len(), DEFAULT_MAX_POINTS_PER_TAG);
        assert_eq!(retained.first().unwrap().value, TagValue::F64(15_000.0));
        assert_eq!(retained.last().unwrap().value, TagValue::F64(24_999.0));

        // Zero capacity clamps safely to 1
        let tiny = MemorySink::with_max_points_per_tag(0);
        assert_eq!(tiny.max_points_per_tag(), 1);
        tiny.preload(vec![
            HistoryPoint::new(TagId::new(1), "t", TagValue::I64(1), 1_000_000, Quality::GOOD),
            HistoryPoint::new(TagId::new(1), "t", TagValue::I64(2), 2_000_000, Quality::GOOD),
        ]);
        assert_eq!(tiny.len(), 1);
        assert_eq!(tiny.dropped_points(), 1);
        assert_eq!(tiny.query("t", None, None, 10)[0].value, TagValue::I64(2));
    }

    #[tokio::test]
    async fn memory_sink_o1_multi_tag_isolation_and_edge_case_queries() {
        let sink = MemorySink::with_max_points_per_tag(50);
        let base_ms: i64 = 1_730_000_000_000;

        // Noisy tag writes 200 points -> evicts 150, retains newest 50
        let noisy: Vec<HistoryPoint> = (0..200i64)
            .map(|i| {
                HistoryPoint::new(
                    TagId::new(1),
                    "Plant/Noisy/Sensor",
                    TagValue::I64(i),
                    (base_ms + i * 10) * 1_000_000,
                    Quality::GOOD,
                )
            })
            .collect();
        sink.write_batch(&noisy).await.unwrap();

        // Quiet tag writes 10 points -> completely unaffected by noisy tag's evictions
        let quiet: Vec<HistoryPoint> = (0..10i64)
            .map(|i| {
                HistoryPoint::new(
                    TagId::new(2),
                    "Plant/Quiet/Temp",
                    TagValue::F64(100.0 + i as f64),
                    (base_ms + i * 1_000) * 1_000_000,
                    Quality::GOOD,
                )
            })
            .collect();
        sink.write_batch(&quiet).await.unwrap();

        assert_eq!(sink.len(), 60);
        assert_eq!(sink.dropped_points(), 150);

        let noisy_res = sink.query("Plant/Noisy/Sensor", None, None, 0);
        assert_eq!(noisy_res.len(), 50);
        assert_eq!(noisy_res[0].value, TagValue::I64(150));
        assert_eq!(noisy_res[49].value, TagValue::I64(199));

        let quiet_res = sink.query("Plant/Quiet/Temp", None, None, 0);
        assert_eq!(quiet_res.len(), 10);
        assert_eq!(quiet_res[0].value, TagValue::F64(100.0));
        assert_eq!(quiet_res[9].value, TagValue::F64(109.0));

        // Unknown tag returns empty
        assert!(sink.query("Plant/Does/Not/Exist", None, None, 100).is_empty());

        // Inverted time range (from_ms > to_ms) returns empty cleanly
        let inverted = sink.query(
            "Plant/Quiet/Temp",
            Some(base_ms + 5_000),
            Some(base_ms + 1_000),
            100,
        );
        assert!(inverted.is_empty());

        // Recent tail when from_ms is omitted
        let tail = sink.query("Plant/Quiet/Temp", None, None, 3);
        assert_eq!(tail.len(), 3);
        assert_eq!(tail[0].value, TagValue::F64(107.0));
        assert_eq!(tail[2].value, TagValue::F64(109.0));

        // Clear empties all buckets cleanly
        sink.clear();
        assert!(sink.is_empty());
        assert_eq!(sink.len(), 0);
    }

    #[test]
    fn influxdb_write_url_and_ilp_encoding_cover_v2_and_v3() {
        let v2 = InfluxDbSink::new(InfluxDbConfig {
            endpoint_url: "http://10.10.10.30:8086".into(),
            org: "plant alpha".into(),
            bucket: "paint_shop".into(),
            token: Some("tok-123".into()),
            measurement: "suremimi_telemetry".into(),
            timeout_ms: 5_000,
        })
        .unwrap();
        assert_eq!(
            v2.write_url(),
            "http://10.10.10.30:8086/api/v2/write?org=plant%20alpha&bucket=paint_shop&precision=ns"
        );

        let v3 = InfluxDbSink::new(InfluxDbConfig {
            endpoint_url: "http://10.10.10.30:8181/api/v3/write_lp".into(),
            org: "unused".into(),
            bucket: "edge_db".into(),
            token: Some("apiv3_abc".into()),
            measurement: "suremimi_telemetry".into(),
            timeout_ms: 5_000,
        })
        .unwrap();
        assert_eq!(
            v3.write_url(),
            "http://10.10.10.30:8181/api/v3/write_lp?db=edge_db&precision=nanosecond"
        );

        // Non-finite float safely degrades to is_null=t instead of breaking ILP
        let line = v2.encode_ilp_batch(&[HistoryPoint::new(
            TagId::new(1),
            "Plant/NanTest",
            TagValue::F64(f64::NAN),
            1_700_000_000_000_000_000,
            Quality::BAD,
        )]);
        assert!(line.contains("is_null=t,quality=0i"));
    }
}
