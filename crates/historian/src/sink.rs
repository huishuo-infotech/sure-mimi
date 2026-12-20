//! Pluggable time-series database sinks: TDengine v3 REST SQL (with auto-schema DDL),
//! QuestDB ILP (HTTP/TCP), InfluxDB v2/v3 Line Protocol (`/api/v2/write` & `/api/v3/write_lp`),
//! and an in-memory sink with failure injection for deterministic outage recovery tests.

use crate::error::{HistorianError, Result};
use crate::point::HistoryPoint;
use crate::router::{HistoryRouter, ResolvedRoute};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::{
    DataType, HistoryRouteRule, NarrowValueSchema, SuperTableMode, TagValue,
    TdengineSuperTableSpec, WideColumnSpec,
};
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
    /// Target TDengine default database name.
    pub database: String,
    /// Default fallback super-table name used for auto-created per-tag sub-tables.
    pub super_table: String,
    pub username: String,
    pub password: String,
    pub timeout_ms: u64,
    /// When `true` (default), automatically issues `CREATE DATABASE IF NOT EXISTS` and
    /// `CREATE STABLE IF NOT EXISTS` once per `(database, super_table)` before the first `INSERT INTO`.
    #[serde(default = "default_true")]
    pub auto_create_schema: bool,
    /// Optional multiple super-table declarations (narrow specialized and/or UDT wide tables,
    /// each with optional per-super-table `database` override and `extra_tags`).
    #[serde(default)]
    pub super_tables: Vec<TdengineSuperTableSpec>,
    /// Optional routing rules mapping tags/UDTs/globs/types to super-table names.
    #[serde(default)]
    pub routing: Vec<HistoryRouteRule>,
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
            super_tables: Vec::new(),
            routing: Vec::new(),
        }
    }
}

type WideEntityCache = HashMap<(String, String, String), HashMap<String, TagValue>>;
type NarrowGroupRow<'a> = (u32, String, BTreeMap<String, String>, Vec<&'a HistoryPoint>);

/// TDengine v3 REST SQL API (`/rest/sql/{db}`) batch sink supporting:
/// - Multiple named super-tables (both `narrow` type-specialized tables & `wide` UDT multi-column tables)
/// - Per-super-table database isolation (different `KEEP`/`DURATION` retention policies)
/// - Custom TDengine `TAGS` metadata columns (`workshop`, `device`, `unit`, etc.)
/// - Lazy idempotent DDL creation (`CREATE DATABASE` + `CREATE STABLE`) per touched `(db, stable)`
pub struct TdengineSink {
    config: TdengineConfig,
    client: reqwest::Client,
    router: Arc<HistoryRouter>,
    stable_specs: HashMap<String, TdengineSuperTableSpec>,
    initialized_dbs: Mutex<HashSet<String>>,
    initialized_stables: Mutex<HashSet<(String, String)>>,
    /// Per `(db, stable, entity_path)` last-known column values for `wide` mode `carry_forward`.
    wide_cache: Mutex<WideEntityCache>,
}

impl TdengineSink {
    pub fn new(config: TdengineConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        let mut stable_specs = HashMap::with_capacity(config.super_tables.len());
        for spec in &config.super_tables {
            stable_specs.insert(spec.name.clone(), spec.clone());
        }
        let router = Arc::new(HistoryRouter::from_expanded_tags(
            config.super_table.clone(),
            config.routing.clone(),
            &[],
            HashMap::new(),
            BTreeMap::new(),
        ));
        Ok(Self {
            config,
            client,
            router,
            stable_specs,
            initialized_dbs: Mutex::new(HashSet::new()),
            initialized_stables: Mutex::new(HashSet::new()),
            wide_cache: Mutex::new(HashMap::new()),
        })
    }

    /// Attach a compiled [`HistoryRouter`] built from project UDTs, tags, and routing rules.
    pub fn with_router(mut self, router: Arc<HistoryRouter>) -> Self {
        self.router = router;
        self
    }

    fn resolve_spec(&self, target_name: &str) -> TdengineSuperTableSpec {
        if let Some(spec) = self.stable_specs.get(target_name) {
            return spec.clone();
        }
        TdengineSuperTableSpec {
            name: target_name.to_string(),
            database: None,
            mode: SuperTableMode::Narrow,
            value_schema: NarrowValueSchema::Universal,
            udt_name: None,
            columns: Vec::new(),
            align_window_ms: None,
            carry_forward: None,
            extra_tags: Vec::new(),
        }
    }

    fn effective_db_for(&self, spec: &TdengineSuperTableSpec) -> String {
        spec.database
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.database)
            .to_string()
    }

    /// Build the `CREATE STABLE IF NOT EXISTS` DDL statement for a super-table specification.
    pub fn build_stable_ddl(&self, spec: &TdengineSuperTableSpec) -> String {
        let stable = sanitize_tdengine_ident(&spec.name);
        match spec.mode {
            SuperTableMode::Narrow => {
                let data_cols = match spec.value_schema {
                    NarrowValueSchema::Universal => {
                        "ts TIMESTAMP, val DOUBLE, str_val NCHAR(1024), quality INT UNSIGNED"
                    }
                    NarrowValueSchema::Numeric => "ts TIMESTAMP, val DOUBLE, quality INT UNSIGNED",
                    NarrowValueSchema::Bool => "ts TIMESTAMP, val BOOL, quality INT UNSIGNED",
                    NarrowValueSchema::String => {
                        "ts TIMESTAMP, str_val NCHAR(1024), quality INT UNSIGNED"
                    }
                };
                let mut tag_cols =
                    vec!["tag_id INT UNSIGNED".to_string(), "tag_path NCHAR(256)".to_string()];
                for extra in &spec.extra_tags {
                    let col = sanitize_tdengine_ident(extra);
                    if col != "tag_id" && col != "tag_path" {
                        tag_cols.push(format!("`{col}` NCHAR(128)"));
                    }
                }
                format!(
                    "CREATE STABLE IF NOT EXISTS `{stable}` ({data_cols}) TAGS ({})",
                    tag_cols.join(", ")
                )
            }
            SuperTableMode::Wide => {
                let mut data_cols = vec!["ts TIMESTAMP".to_string()];
                if spec.columns.is_empty() {
                    data_cols.push("val DOUBLE".to_string());
                } else {
                    for col in &spec.columns {
                        let col_ident = sanitize_tdengine_ident(&col.name);
                        data_cols.push(format!(
                            "`{col_ident}` {}",
                            tdengine_sql_type(col.data_type)
                        ));
                    }
                }
                let mut tag_cols = vec!["entity_path NCHAR(256)".to_string()];
                for extra in &spec.extra_tags {
                    let col = sanitize_tdengine_ident(extra);
                    if col != "entity_path" {
                        tag_cols.push(format!("`{col}` NCHAR(128)"));
                    }
                }
                format!(
                    "CREATE STABLE IF NOT EXISTS `{stable}` ({}) TAGS ({})",
                    data_cols.join(", "),
                    tag_cols.join(", ")
                )
            }
        }
    }

    /// Build grouped TDengine v3 `INSERT INTO` statements partitioned by target database.
    ///
    /// Returns a list of `(database_name, touched_super_table_specs, sql_statement)` tuples.
    pub fn build_insert_batches(
        &self,
        points: &[HistoryPoint],
    ) -> Vec<(String, Vec<TdengineSuperTableSpec>, String)> {
        if points.is_empty() {
            return Vec::new();
        }

        struct DbBucket<'a> {
            specs: BTreeMap<String, TdengineSuperTableSpec>,
            narrow_groups: BTreeMap<(String, String), NarrowGroupRow<'a>>,
            wide_points: BTreeMap<String, Vec<(&'a HistoryPoint, ResolvedRoute)>>,
        }

        let mut by_db: BTreeMap<String, DbBucket<'_>> = BTreeMap::new();

        for pt in points {
            let route = self.router.resolve_point(pt);
            let spec = self.resolve_spec(&route.target);
            let db = self.effective_db_for(&spec);
            let db_bucket = by_db.entry(db).or_insert_with(|| DbBucket {
                specs: BTreeMap::new(),
                narrow_groups: BTreeMap::new(),
                wide_points: BTreeMap::new(),
            });
            db_bucket
                .specs
                .entry(spec.name.clone())
                .or_insert_with(|| spec.clone());

            match spec.mode {
                SuperTableMode::Narrow => {
                    let subtable =
                        sanitize_tdengine_ident(&format!("t_{}_{}", pt.tag_id.raw(), pt.tag_path));
                    let key = (spec.name.clone(), subtable);
                    let entry = db_bucket.narrow_groups.entry(key).or_insert_with(|| {
                        (
                            pt.tag_id.raw(),
                            pt.tag_path.clone(),
                            route.tags.clone(),
                            Vec::new(),
                        )
                    });
                    entry.3.push(pt);
                }
                SuperTableMode::Wide => {
                    db_bucket
                        .wide_points
                        .entry(spec.name.clone())
                        .or_default()
                        .push((pt, route));
                }
            }
        }

        let mut out = Vec::with_capacity(by_db.len());
        let mut wide_cache = self.wide_cache.lock();

        for (db, bucket) in by_db {
            let mut sql = String::from("INSERT INTO");
            let mut wrote_any = false;

            // 1. Emit narrow sub-table inserts
            for ((stable_name, subtable), (tag_id, tag_path, tag_meta, rows)) in
                bucket.narrow_groups
            {
                let spec = bucket.specs.get(&stable_name).unwrap();
                let stable_ident = sanitize_tdengine_ident(&spec.name);
                let escaped_path = escape_sql_string(&tag_path);
                let mut tag_vals = vec![tag_id.to_string(), format!("'{escaped_path}'")];
                for extra in &spec.extra_tags {
                    let col = sanitize_tdengine_ident(extra);
                    if col != "tag_id" && col != "tag_path" {
                        let v = lookup_tag_meta(&tag_meta, extra);
                        tag_vals.push(format!("'{}'", escape_sql_string(v)));
                    }
                }
                sql.push_str(&format!(
                    " `{subtable}` USING `{stable_ident}` TAGS ({}) VALUES",
                    tag_vals.join(", ")
                ));
                for pt in rows {
                    let ts_ms = pt.timestamp_ns / 1_000_000;
                    let q = pt.quality.code();
                    match spec.value_schema {
                        NarrowValueSchema::Universal => {
                            let (num_val, str_val) = format_universal_val(&pt.value);
                            sql.push_str(&format!(" ({ts_ms}, {num_val}, {str_val}, {q})"));
                        }
                        NarrowValueSchema::Numeric => {
                            let num_val = format_numeric_val(&pt.value);
                            sql.push_str(&format!(" ({ts_ms}, {num_val}, {q})"));
                        }
                        NarrowValueSchema::Bool => {
                            let b_val = format_bool_val(&pt.value);
                            sql.push_str(&format!(" ({ts_ms}, {b_val}, {q})"));
                        }
                        NarrowValueSchema::String => {
                            let s_val = format_string_val(&pt.value);
                            sql.push_str(&format!(" ({ts_ms}, {s_val}, {q})"));
                        }
                    }
                    wrote_any = true;
                }
            }

            // 2. Emit wide (UDT / equipment multi-column) sub-table inserts
            for (stable_name, pts_and_routes) in bucket.wide_points {
                let spec = bucket.specs.get(&stable_name).unwrap();
                if spec.columns.is_empty() {
                    continue;
                }
                let stable_ident = sanitize_tdengine_ident(&spec.name);
                let window_ms = spec.align_window_ms.unwrap_or(1_000);
                let carry_forward = spec.carry_forward.unwrap_or(true);

                type EntityBuckets = BTreeMap<i64, HashMap<String, TagValue>>;
                let mut entities: BTreeMap<String, (BTreeMap<String, String>, EntityBuckets)> =
                    BTreeMap::new();

                for (pt, route) in pts_and_routes {
                    let (entity_path, member_name) = resolve_entity_and_member(pt, &route);
                    let Some(col) = find_wide_column(&spec.columns, &member_name) else {
                        continue;
                    };
                    let ts_ms = pt.timestamp_ns / 1_000_000;
                    let bucket_ms = if window_ms > 1 {
                        ts_ms.div_euclid(window_ms as i64) * (window_ms as i64)
                    } else {
                        ts_ms
                    };
                    let ent = entities
                        .entry(entity_path)
                        .or_insert_with(|| (route.tags.clone(), BTreeMap::new()));
                    ent.1
                        .entry(bucket_ms)
                        .or_default()
                        .insert(col.name.clone(), pt.value.clone());
                }

                for (entity_path, (tag_meta, ts_buckets)) in entities {
                    if ts_buckets.is_empty() {
                        continue;
                    }
                    let subtable = sanitize_tdengine_ident(&format!("eq_{entity_path}"));
                    let escaped_ent = escape_sql_string(&entity_path);
                    let mut tag_vals = vec![format!("'{escaped_ent}'")];
                    for extra in &spec.extra_tags {
                        let col = sanitize_tdengine_ident(extra);
                        if col != "entity_path" {
                            let v = lookup_tag_meta(&tag_meta, extra);
                            tag_vals.push(format!("'{}'", escape_sql_string(v)));
                        }
                    }

                    sql.push_str(&format!(
                        " `{subtable}` USING `{stable_ident}` TAGS ({}) VALUES",
                        tag_vals.join(", ")
                    ));

                    let cache_key = (db.clone(), spec.name.clone(), entity_path);
                    for (bucket_ms, incoming_cols) in ts_buckets {
                        let row_vals: Vec<String> = if carry_forward {
                            let state = wide_cache.entry(cache_key.clone()).or_default();
                            for (k, v) in incoming_cols {
                                state.insert(k, v);
                            }
                            spec.columns
                                .iter()
                                .map(|c| {
                                    state
                                        .get(&c.name)
                                        .map(|v| format_typed_sql_val(v, c.data_type))
                                        .unwrap_or_else(|| "NULL".to_string())
                                })
                                .collect()
                        } else {
                            spec.columns
                                .iter()
                                .map(|c| {
                                    incoming_cols
                                        .get(&c.name)
                                        .map(|v| format_typed_sql_val(v, c.data_type))
                                        .unwrap_or_else(|| "NULL".to_string())
                                })
                                .collect()
                        };

                        sql.push_str(&format!(" ({bucket_ms}, {})", row_vals.join(", ")));
                        wrote_any = true;
                    }
                }
            }

            if wrote_any {
                let specs_vec: Vec<TdengineSuperTableSpec> = bucket.specs.into_values().collect();
                out.push((db, specs_vec, sql));
            }
        }

        out
    }

    /// Build a TDengine v3 multi-table `INSERT INTO` statement for a single-database batch
    /// (if points span multiple databases, returns the statements joined by `;\n`).
    pub fn build_insert_sql(&self, points: &[HistoryPoint]) -> String {
        let batches = self.build_insert_batches(points);
        if batches.is_empty() {
            return String::new();
        }
        if batches.len() == 1 {
            return batches.into_iter().next().unwrap().2;
        }
        batches
            .into_iter()
            .map(|(_, _, sql)| sql)
            .collect::<Vec<_>>()
            .join(";\n")
    }

    fn rest_sql_root_url(&self) -> String {
        format!("{}/rest/sql", self.config.endpoint_url.trim_end_matches('/'))
    }

    fn rest_sql_url_for(&self, database: &str) -> String {
        format!(
            "{}/rest/sql/{}",
            self.config.endpoint_url.trim_end_matches('/'),
            sanitize_tdengine_ident(database)
        )
    }

    fn rest_sql_url(&self) -> String {
        self.rest_sql_url_for(&self.config.database)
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

    /// Idempotently create the default TDengine database and default super-table.
    pub async fn ensure_schema(&self) -> Result<()> {
        let spec = self.resolve_spec(&self.config.super_table);
        let db = self.effective_db_for(&spec);
        self.ensure_schema_for(&db, &[spec]).await
    }

    /// Idempotently create `database` and any not-yet-initialized super-tables in `specs`.
    pub async fn ensure_schema_for(
        &self,
        database: &str,
        specs: &[TdengineSuperTableSpec],
    ) -> Result<()> {
        if !self.config.auto_create_schema {
            return Ok(());
        }
        let db_ident = sanitize_tdengine_ident(database);
        let need_db = !self.initialized_dbs.lock().contains(&db_ident);
        if need_db {
            let create_db = format!("CREATE DATABASE IF NOT EXISTS `{db_ident}` PRECISION 'ms'");
            self.exec_rest_sql(&self.rest_sql_root_url(), create_db)
                .await?;
            self.initialized_dbs.lock().insert(db_ident.clone());
        }

        for spec in specs {
            let st_ident = sanitize_tdengine_ident(&spec.name);
            let key = (db_ident.clone(), st_ident);
            let need_st = !self.initialized_stables.lock().contains(&key);
            if need_st {
                let ddl = self.build_stable_ddl(spec);
                self.exec_rest_sql(&self.rest_sql_url_for(&db_ident), ddl)
                    .await?;
                self.initialized_stables.lock().insert(key);
            }
        }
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
        let batches = self.build_insert_batches(points);
        for (db, specs, sql) in batches {
            self.ensure_schema_for(&db, &specs).await?;
            self.exec_rest_sql(&self.rest_sql_url_for(&db), sql).await?;
        }
        Ok(())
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

fn tdengine_sql_type(dt: DataType) -> &'static str {
    match dt {
        DataType::Bool => "BOOL",
        DataType::I32 => "INT",
        DataType::I64 => "BIGINT",
        DataType::F32 => "FLOAT",
        DataType::F64 | DataType::Null => "DOUBLE",
        DataType::Str => "NCHAR(1024)",
    }
}

fn format_universal_val(val: &TagValue) -> (String, String) {
    match val {
        TagValue::Null => ("NULL".to_string(), "NULL".to_string()),
        TagValue::Bool(b) => (
            if *b { "1" } else { "0" }.to_string(),
            "NULL".to_string(),
        ),
        TagValue::I32(v) => (v.to_string(), "NULL".to_string()),
        TagValue::I64(v) => (v.to_string(), "NULL".to_string()),
        TagValue::F32(v) if v.is_finite() => (format!("{v}"), "NULL".to_string()),
        TagValue::F64(v) if v.is_finite() => (format!("{v}"), "NULL".to_string()),
        TagValue::F32(_) | TagValue::F64(_) => ("NULL".to_string(), "NULL".to_string()),
        TagValue::Str(s) => ("NULL".to_string(), format!("'{}'", escape_sql_string(s))),
    }
}

fn format_numeric_val(val: &TagValue) -> String {
    match val {
        TagValue::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        TagValue::I32(v) => v.to_string(),
        TagValue::I64(v) => v.to_string(),
        TagValue::F32(v) if v.is_finite() => format!("{v}"),
        TagValue::F64(v) if v.is_finite() => format!("{v}"),
        TagValue::Str(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .map(|v| format!("{v}"))
            .unwrap_or_else(|| "NULL".to_string()),
        _ => "NULL".to_string(),
    }
}

fn format_bool_val(val: &TagValue) -> String {
    match val {
        TagValue::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        TagValue::I32(v) => if *v != 0 { "true" } else { "false" }.to_string(),
        TagValue::I64(v) => if *v != 0 { "true" } else { "false" }.to_string(),
        TagValue::F32(v) if v.is_finite() => if *v != 0.0 { "true" } else { "false" }.to_string(),
        TagValue::F64(v) if v.is_finite() => if *v != 0.0 { "true" } else { "false" }.to_string(),
        _ => "NULL".to_string(),
    }
}

fn format_string_val(val: &TagValue) -> String {
    match val {
        TagValue::Null => "NULL".to_string(),
        TagValue::Str(s) => format!("'{}'", escape_sql_string(s)),
        TagValue::Bool(b) => format!("'{b}'"),
        TagValue::I32(v) => format!("'{v}'"),
        TagValue::I64(v) => format!("'{v}'"),
        TagValue::F32(v) if v.is_finite() => format!("'{v}'"),
        TagValue::F64(v) if v.is_finite() => format!("'{v}'"),
        _ => "NULL".to_string(),
    }
}

fn format_typed_sql_val(val: &TagValue, target_type: DataType) -> String {
    match target_type {
        DataType::Bool => format_bool_val(val),
        DataType::I32 | DataType::I64 => match val {
            TagValue::I32(v) => v.to_string(),
            TagValue::I64(v) => v.to_string(),
            TagValue::Bool(b) => if *b { "1" } else { "0" }.to_string(),
            TagValue::F32(v) if v.is_finite() => format!("{}", *v as i64),
            TagValue::F64(v) if v.is_finite() => format!("{}", *v as i64),
            _ => "NULL".to_string(),
        },
        DataType::F32 | DataType::F64 | DataType::Null => format_numeric_val(val),
        DataType::Str => format_string_val(val),
    }
}

fn resolve_entity_and_member(pt: &HistoryPoint, route: &ResolvedRoute) -> (String, String) {
    if let (Some(ent), Some(mem)) = (&route.entity_path, &route.member_name) {
        return (ent.clone(), mem.clone());
    }
    match pt.tag_path.rsplit_once('/') {
        Some((parent, leaf)) if !parent.is_empty() && !leaf.is_empty() => {
            (parent.to_string(), leaf.to_string())
        }
        _ => (pt.tag_path.clone(), pt.tag_path.clone()),
    }
}

fn find_wide_column<'a>(cols: &'a [WideColumnSpec], member: &str) -> Option<&'a WideColumnSpec> {
    let mem_sanitized = sanitize_tdengine_ident(member);
    cols.iter().find(|c| {
        if let Some(m) = c.member.as_deref() {
            if m.eq_ignore_ascii_case(member) || sanitize_tdengine_ident(m) == mem_sanitized {
                return true;
            }
        }
        c.name.eq_ignore_ascii_case(member) || sanitize_tdengine_ident(&c.name) == mem_sanitized
    })
}

fn lookup_tag_meta<'a>(tags: &'a BTreeMap<String, String>, key: &str) -> &'a str {
    if let Some(v) = tags.get(key) {
        return v.as_str();
    }
    let key_lower = key.to_ascii_lowercase();
    for (k, v) in tags {
        if k.to_ascii_lowercase() == key_lower {
            return v.as_str();
        }
    }
    ""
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
    router: Arc<HistoryRouter>,
}

impl QuestDbSink {
    pub fn new(config: QuestDbConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        let router = Arc::new(HistoryRouter::single_target(config.measurement.clone()));
        Ok(Self {
            config,
            client,
            router,
        })
    }

    /// Attach a [`HistoryRouter`] so `history_target` and routing rules dispatch points to multiple
    /// QuestDB tables/measurements and emit custom metadata tags.
    pub fn with_router(mut self, router: Arc<HistoryRouter>) -> Self {
        self.router = router;
        self
    }

    /// Encode a batch of [`HistoryPoint`]s into InfluxDB Line Protocol (nanosecond precision).
    pub fn encode_ilp_batch(&self, points: &[HistoryPoint]) -> String {
        encode_ilp_lines_with_router(&self.router, points)
    }
}

/// Shared nanosecond-precision InfluxDB Line Protocol encoder targeting a single `measurement_name`.
pub fn encode_ilp_lines(measurement_name: &str, points: &[HistoryPoint]) -> String {
    let router = HistoryRouter::single_target(measurement_name);
    encode_ilp_lines_with_router(&router, points)
}

/// Nanosecond-precision InfluxDB Line Protocol encoder routing each point via [`HistoryRouter`]
/// into per-tag measurements with optional custom metadata tags.
pub fn encode_ilp_lines_with_router(router: &HistoryRouter, points: &[HistoryPoint]) -> String {
    let mut out = String::with_capacity(points.len() * 112);

    for pt in points {
        let route = router.resolve_point(pt);
        let measurement = escape_ilp_measurement(&route.target);
        let tag_path = if pt.tag_path.is_empty() {
            format!("tag_{}", pt.tag_id.raw())
        } else {
            escape_ilp_tag(&pt.tag_path)
        };

        let mut extra_ilp_tags = String::new();
        for (k, v) in &route.tags {
            if k != "tag_id" && k != "tag_path" && !k.is_empty() && !v.is_empty() {
                extra_ilp_tags.push(',');
                extra_ilp_tags.push_str(&escape_ilp_tag(k));
                extra_ilp_tags.push('=');
                extra_ilp_tags.push_str(&escape_ilp_tag(v));
            }
        }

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
            "{measurement},tag_id={},tag_path={tag_path}{extra_ilp_tags} {value_field},quality={}i {}\n",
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
    router: Arc<HistoryRouter>,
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
        let router = Arc::new(HistoryRouter::single_target(config.measurement.clone()));
        Ok(Self {
            config,
            client,
            router,
        })
    }

    /// Attach a [`HistoryRouter`] so `history_target` and routing rules dispatch points to multiple
    /// InfluxDB measurements with custom metadata tags.
    pub fn with_router(mut self, router: Arc<HistoryRouter>) -> Self {
        self.router = router;
        self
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
        encode_ilp_lines_with_router(&self.router, points)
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

    #[test]
    fn tdengine_multi_supertable_narrow_wide_and_multi_db_sql_generation() {
        use crate::router::resolve_super_table_specs;
        use suremimi_core_types::{DeadbandMode, TagDefinition, UdtDefinition, UdtMember};

        let udts = vec![UdtDefinition {
            name: "OvenZone".into(),
            description: None,
            parameters: vec![],
            history_target: None,
            history_tags: BTreeMap::new(),
            members: vec![
                UdtMember {
                    name: "ActTemp".into(),
                    data_type: DataType::F64,
                    unit: Some("C".into()),
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "default_1000ms".into(),
                    source_address_template: None,
                    expression: None,
                    writable: false,
                    history_enabled: true,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                },
                UdtMember {
                    name: "BurnerOn".into(),
                    data_type: DataType::Bool,
                    unit: None,
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "default_1000ms".into(),
                    source_address_template: None,
                    expression: None,
                    writable: false,
                    history_enabled: true,
                    history_target: None,
                    history_tags: BTreeMap::new(),
                },
            ],
        }];

        let raw_specs = vec![
            TdengineSuperTableSpec {
                name: "st_analog".into(),
                database: None,
                mode: SuperTableMode::Narrow,
                value_schema: NarrowValueSchema::Numeric,
                udt_name: None,
                columns: Vec::new(),
                align_window_ms: None,
                carry_forward: None,
                extra_tags: vec!["workshop".into(), "device".into(), "unit".into()],
            },
            TdengineSuperTableSpec {
                name: "st_discrete".into(),
                database: None,
                mode: SuperTableMode::Narrow,
                value_schema: NarrowValueSchema::Bool,
                udt_name: None,
                columns: Vec::new(),
                align_window_ms: None,
                carry_forward: None,
                extra_tags: vec!["workshop".into()],
            },
            TdengineSuperTableSpec {
                name: "st_string".into(),
                database: None,
                mode: SuperTableMode::Narrow,
                value_schema: NarrowValueSchema::String,
                udt_name: None,
                columns: Vec::new(),
                align_window_ms: None,
                carry_forward: None,
                extra_tags: Vec::new(),
            },
            TdengineSuperTableSpec {
                name: "st_oven_zone".into(),
                database: Some("suremimi_process".into()),
                mode: SuperTableMode::Wide,
                value_schema: NarrowValueSchema::Universal,
                udt_name: Some("OvenZone".into()),
                columns: Vec::new(),
                align_window_ms: Some(1000),
                carry_forward: Some(true),
                extra_tags: vec!["workshop".into(), "device".into()],
            },
        ];

        let (specs, udt_auto) = resolve_super_table_specs(&raw_specs, &udts);
        let oven_spec = specs.iter().find(|s| s.name == "st_oven_zone").unwrap();
        assert_eq!(oven_spec.columns.len(), 2);

        let expanded = vec![
            TagDefinition {
                path: "Plant/Paint/Oven/Zone1/ActTemp".into(),
                data_type: DataType::F64,
                unit: Some("C".into()),
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                device: Some("PLC_OVEN_01".into()),
                source_address: None,
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                entity_path: Some("Plant/Paint/Oven/Zone1".into()),
                member_name: Some("ActTemp".into()),
                udt_name: Some("OvenZone".into()),
                initial_value: None,
            },
            TagDefinition {
                path: "Plant/Paint/Oven/Zone1/BurnerOn".into(),
                data_type: DataType::Bool,
                unit: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                device: Some("PLC_OVEN_01".into()),
                source_address: None,
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                entity_path: Some("Plant/Paint/Oven/Zone1".into()),
                member_name: Some("BurnerOn".into()),
                udt_name: Some("OvenZone".into()),
                initial_value: None,
            },
            TagDefinition {
                path: "Plant/Energy/PowerKW".into(),
                data_type: DataType::F64,
                unit: Some("kW".into()),
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                device: Some("MODBUS_01".into()),
                source_address: None,
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: Some("st_analog".into()),
                history_tags: BTreeMap::new(),
                entity_path: None,
                member_name: None,
                udt_name: None,
                initial_value: None,
            },
        ];

        let rules = vec![
            HistoryRouteRule {
                match_udt: None,
                match_path: None,
                match_data_type: vec![DataType::Bool],
                target: "st_discrete".into(),
                extra_tags: BTreeMap::new(),
            },
            HistoryRouteRule {
                match_udt: None,
                match_path: None,
                match_data_type: vec![DataType::Str],
                target: "st_string".into(),
                extra_tags: BTreeMap::new(),
            },
        ];

        let router = Arc::new(HistoryRouter::from_expanded_tags(
            "st_analog",
            rules,
            &expanded,
            udt_auto,
            BTreeMap::from([("workshop".into(), "PaintShop".into())]),
        ));

        let sink = TdengineSink::new(TdengineConfig {
            super_table: "st_analog".into(),
            super_tables: specs.clone(),
            ..TdengineConfig::default()
        })
        .unwrap()
        .with_router(router.clone());

        let ddl_analog = sink.build_stable_ddl(&specs[0]);
        assert!(ddl_analog.contains("(ts TIMESTAMP, val DOUBLE, quality INT UNSIGNED)"));
        assert!(ddl_analog.contains("`workshop` NCHAR(128)"));
        assert!(ddl_analog.contains("`device` NCHAR(128)"));
        assert!(ddl_analog.contains("`unit` NCHAR(128)"));

        let ddl_wide = sink.build_stable_ddl(&specs[3]);
        assert!(ddl_wide.contains("`st_oven_zone`"));
        assert!(ddl_wide.contains("`acttemp` DOUBLE"));
        assert!(ddl_wide.contains("`burneron` BOOL"));
        assert!(ddl_wide.contains(
            "TAGS (entity_path NCHAR(256), `workshop` NCHAR(128), `device` NCHAR(128))"
        ));

        let pts = vec![
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Energy/PowerKW",
                TagValue::F64(42.5),
                1_700_000_001_100_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(2),
                "Plant/Conveyor/Running",
                TagValue::Bool(true),
                1_700_000_001_200_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(3),
                "Plant/AVI/VinCode",
                TagValue::Str(Arc::from("VIN-001")),
                1_700_000_001_300_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(4),
                "Plant/Paint/Oven/Zone1/ActTemp",
                TagValue::F64(185.2),
                1_700_000_001_150_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(5),
                "Plant/Paint/Oven/Zone1/BurnerOn",
                TagValue::Bool(true),
                1_700_000_001_850_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(4),
                "Plant/Paint/Oven/Zone1/ActTemp",
                TagValue::F64(186.0),
                1_700_000_002_250_000_000,
                Quality::GOOD,
            ),
        ];

        let batches = sink.build_insert_batches(&pts);
        assert_eq!(batches.len(), 2);

        let (_, _, sql_main) = batches.iter().find(|(db, _, _)| db == "suremimi").unwrap();
        let qg = Quality::GOOD.code();
        assert!(sql_main.contains(&format!(
            "USING `st_analog` TAGS (1, 'Plant/Energy/PowerKW', 'PaintShop', 'MODBUS_01', 'kW') VALUES (1700000001100, 42.5, {qg})"
        )));
        assert!(sql_main.contains(&format!(
            "USING `st_discrete` TAGS (2, 'Plant/Conveyor/Running', 'PaintShop') VALUES (1700000001200, true, {qg})"
        )));
        assert!(sql_main.contains(&format!(
            "USING `st_string` TAGS (3, 'Plant/AVI/VinCode') VALUES (1700000001300, 'VIN-001', {qg})"
        )));

        let (_, _, sql_proc) = batches
            .iter()
            .find(|(db, _, _)| db == "suremimi_process")
            .unwrap();
        assert!(sql_proc.contains(
            "USING `st_oven_zone` TAGS ('Plant/Paint/Oven/Zone1', 'PaintShop', 'PLC_OVEN_01') VALUES"
        ));
        assert!(sql_proc.contains("(1700000001000, 185.2, true)"));
        assert!(sql_proc.contains("(1700000002000, 186, true)"));

        let ilp = encode_ilp_lines_with_router(&router, &pts);
        assert!(ilp.contains("st_analog,tag_id=1,tag_path=Plant/Energy/PowerKW"));
        assert!(ilp.contains("device=MODBUS_01"));
        assert!(ilp.contains("st_discrete,tag_id=2,tag_path=Plant/Conveyor/Running"));
        assert!(ilp.contains("st_string,tag_id=3,tag_path=Plant/AVI/VinCode"));
        assert!(ilp.contains("st_oven_zone,tag_id=4,tag_path=Plant/Paint/Oven/Zone1/ActTemp"));
    }

    #[tokio::test]
    async fn tdengine_live_mock_multi_db_and_multi_supertable_delivery() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let cap_srv = Arc::clone(&captured);

        let srv = tokio::spawn(async move {
            for _ in 0..6 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]).to_string();
                let first_line = req_str.lines().next().unwrap_or("").to_string();
                let body = req_str
                    .split_once("\r\n\r\n")
                    .map(|(_, b)| b.to_string())
                    .unwrap_or_default();
                cap_srv.lock().push((first_line, body));

                let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 10\r\nConnection: close\r\n\r\n{\"code\":0}";
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let specs = vec![
            TdengineSuperTableSpec {
                name: "st_analog".into(),
                database: None,
                mode: SuperTableMode::Narrow,
                value_schema: NarrowValueSchema::Numeric,
                udt_name: None,
                columns: Vec::new(),
                align_window_ms: None,
                carry_forward: None,
                extra_tags: Vec::new(),
            },
            TdengineSuperTableSpec {
                name: "st_energy".into(),
                database: Some("suremimi_energy".into()),
                mode: SuperTableMode::Narrow,
                value_schema: NarrowValueSchema::Numeric,
                udt_name: None,
                columns: Vec::new(),
                align_window_ms: None,
                carry_forward: None,
                extra_tags: Vec::new(),
            },
        ];

        let router = Arc::new(HistoryRouter::from_expanded_tags(
            "st_analog",
            vec![HistoryRouteRule {
                match_udt: None,
                match_path: Some("Plant/Energy/**".into()),
                match_data_type: Vec::new(),
                target: "st_energy".into(),
                extra_tags: BTreeMap::new(),
            }],
            &[],
            HashMap::new(),
            BTreeMap::new(),
        ));

        let sink = TdengineSink::new(TdengineConfig {
            endpoint_url: format!("http://{addr}"),
            database: "suremimi".into(),
            super_table: "st_analog".into(),
            super_tables: specs,
            ..TdengineConfig::default()
        })
        .unwrap()
        .with_router(router);

        sink.write_batch(&[
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Line1/Speed",
                TagValue::F64(12.3),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(2),
                "Plant/Energy/Main/KW",
                TagValue::F64(88.5),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            ),
        ])
        .await
        .unwrap();

        srv.await.unwrap();
        let reqs = captured.lock().clone();
        assert_eq!(reqs.len(), 6);
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql ") && b.contains("CREATE DATABASE IF NOT EXISTS `suremimi`")));
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql ") && b.contains("CREATE DATABASE IF NOT EXISTS `suremimi_energy`")));
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql/suremimi ") && b.contains("CREATE STABLE IF NOT EXISTS `st_analog`")));
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql/suremimi_energy ") && b.contains("CREATE STABLE IF NOT EXISTS `st_energy`")));
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql/suremimi ") && b.contains("USING `st_analog`")));
        assert!(reqs
            .iter()
            .any(|(h, b)| h.contains("/rest/sql/suremimi_energy ") && b.contains("USING `st_energy`")));
    }
}
