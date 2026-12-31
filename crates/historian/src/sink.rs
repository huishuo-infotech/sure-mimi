//! Pluggable time-series database sinks: TDengine v3 REST SQL (with auto-schema DDL),
//! QuestDB ILP (HTTP/TCP), InfluxDB v2/v3 Line Protocol (`/api/v2/write` & `/api/v3/write_lp`),
//! and an in-memory sink with failure injection for deterministic outage recovery tests.

use crate::downsample::{downsample_points, DownsampleMode, HistoryQueryRequest};
use crate::error::{HistorianError, Result};
use crate::point::HistoryPoint;
use crate::policy::{HistoryCleanupReport, HistoryCleanupRequest};
use crate::router::{HistoryRouter, ResolvedRoute};
use async_trait::async_trait;
use chrono::DateTime;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suremimi_core_types::{
    DataType, HistoryRouteRule, NarrowValueSchema, Quality, SuperTableMode, TagId, TagValue,
    TdengineSuperTableSpec, WideColumnSpec,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// Maximum raw points fetched from an external TSDB before applying server-side downsampling.
const MAX_EXTERNAL_RAW_FETCH: usize = 50_000;

/// Health snapshot reported by a [`HistorySink`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SinkHealth {
    pub sink_name: String,
    pub healthy: bool,
    pub detail: Option<String>,
}

/// Async destination & reader for archived [`HistoryPoint`]s.
#[async_trait]
pub trait HistorySink: Send + Sync {
    fn name(&self) -> &str;
    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()>;
    async fn health(&self) -> SinkHealth;
    /// Query historical points from this backend (with optional server-side downsampling).
    async fn query_history(&self, _req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        Err(HistorianError::SinkQuery {
            sink: self.name().to_string(),
            reason: "history read query is not supported by this sink".to_string(),
        })
    }

    /// Execute retroactive dirty-data or retention cleanup against this backend.
    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        Ok(HistoryCleanupReport {
            sink: self.name().to_string(),
            dry_run: req.dry_run,
            matched_points: 0,
            deleted_points: 0,
            executed_statements: 0,
            note: Some(format!(
                "retroactive row-level cleanup is not supported by sink `{}`",
                self.name()
            )),
        })
    }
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
    #[serde(default)]
    data: Vec<Vec<JsonValue>>,
}

impl TdengineSink {
    /// Build a parameterized-safe `SELECT` SQL query for `req` against the routed super-table.
    pub fn build_query_sql(&self, req: &HistoryQueryRequest) -> (String, String, bool) {
        let route = self.router.resolve(&req.tag_path, req.data_type.unwrap_or(DataType::F64));
        let spec = self.resolve_spec(&route.target);
        let db = self.effective_db_for(&spec);
        let stable = sanitize_tdengine_ident(&spec.name);
        let fetch_limit = effective_fetch_limit(req);

        let mut where_parts = Vec::new();
        let (select_cols, is_wide) = match spec.mode {
            SuperTableMode::Wide => {
                let dummy =
                    HistoryPoint::new(TagId::new(0), &req.tag_path, TagValue::Null, 0, Quality::GOOD);
                let (entity_path, member_name) = resolve_entity_and_member(&dummy, &route);
                let col_name = find_wide_column(&spec.columns, &member_name)
                    .map(|c| sanitize_tdengine_ident(&c.name))
                    .unwrap_or_else(|| sanitize_tdengine_ident(&member_name));
                where_parts.push(format!("`entity_path` = '{}'", escape_sql_string(&entity_path)));
                where_parts.push(format!("`{col_name}` IS NOT NULL"));
                (format!("ts, `{col_name}`, quality"), true)
            }
            SuperTableMode::Narrow => {
                where_parts.push(format!("`tag_path` = '{}'", escape_sql_string(&req.tag_path)));
                let cols = match spec.value_schema {
                    NarrowValueSchema::Universal => "ts, val, str_val, quality".to_string(),
                    NarrowValueSchema::Numeric | NarrowValueSchema::Bool => {
                        "ts, val, quality".to_string()
                    }
                    NarrowValueSchema::String => "ts, str_val, quality".to_string(),
                };
                (cols, false)
            }
        };

        if let Some(from) = req.from_ms {
            where_parts.push(format!("ts >= {from}"));
        }
        if let Some(to) = req.to_ms {
            where_parts.push(format!("ts <= {to}"));
        }

        let order = if req.from_ms.is_none() { "DESC" } else { "ASC" };
        let sql = format!(
            "SELECT {select_cols} FROM `{db}`.`{stable}` WHERE {} ORDER BY ts {order} LIMIT {fetch_limit}",
            where_parts.join(" AND ")
        );
        (db, sql, is_wide)
    }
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let (db, sql, is_wide) = self.build_query_sql(req);
        let route = self.router.resolve(&req.tag_path, req.data_type.unwrap_or(DataType::F64));
        let spec = self.resolve_spec(&route.target);

        let resp = self
            .client
            .post(self.rest_sql_url_for(&db))
            .basic_auth(&self.config.username, Some(&self.config.password))
            .body(sql)
            .send()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "tdengine".to_string(), reason: format!("TDengine query request failed: {e}") })?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "tdengine".to_string(), reason: format!("TDengine query read failed: {e}") })?;
        if !status.is_success() {
            return Err(HistorianError::SinkQuery { sink: "tdengine".to_string(), reason: format!(
                "TDengine query HTTP {}: {}",
                status.as_u16(),
                body
            ) });
        }

        let parsed: TdengineRestResponse = serde_json::from_str(&body)
            .map_err(|e| HistorianError::SinkQuery { sink: "tdengine".to_string(), reason: format!("invalid TDengine JSON response: {e}") })?;
        if parsed.code != 0 {
            return Err(HistorianError::SinkQuery { sink: "tdengine".to_string(), reason: format!(
                "TDengine query error code {}: {}",
                parsed.code,
                parsed.desc.unwrap_or_default()
            ) });
        }

        let mut points = Vec::with_capacity(parsed.data.len());
        for row in parsed.data {
            let Some(ts_ns) = row.first().and_then(parse_json_timestamp_ns) else {
                continue;
            };
            let (value, quality_col) = if is_wide {
                let val = row.get(1).map(json_to_tag_value).unwrap_or(TagValue::Null);
                let q = row.get(2);
                (val, q)
            } else {
                match spec.value_schema {
                    NarrowValueSchema::Universal => {
                        let num_val = row.get(1).map(json_to_tag_value).unwrap_or(TagValue::Null);
                        let str_val = row.get(2).map(json_to_tag_value).unwrap_or(TagValue::Null);
                        let val = if !matches!(num_val, TagValue::Null) {
                            num_val
                        } else {
                            str_val
                        };
                        (val, row.get(3))
                    }
                    NarrowValueSchema::Numeric
                    | NarrowValueSchema::Bool
                    | NarrowValueSchema::String => {
                        let val = row.get(1).map(json_to_tag_value).unwrap_or(TagValue::Null);
                        (val, row.get(2))
                    }
                }
            };
            let quality = quality_col
                .and_then(|v| v.as_u64())
                .map(|c| Quality(c as u16))
                .unwrap_or(Quality::GOOD);

            points.push(HistoryPoint::new(
                TagId::new(0),
                req.tag_path.clone(),
                value,
                ts_ns,
                quality,
            ));
        }

        if req.from_ms.is_none() {
            points.reverse();
        }
        Ok(downsample_points(
            points,
            req.downsample,
            req.limit,
            req.bucket_ms,
        ))
    }

    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        if !req.has_any_predicate() {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some("no cleanup predicate specified".to_string()),
            });
        }

        let targets: Vec<(String, TdengineSuperTableSpec)> = if let Some(ref tp) = req.tag_path {
            let route = self.router.resolve(tp, DataType::F64);
            let spec = self.resolve_spec(&route.target);
            vec![(self.effective_db_for(&spec), spec)]
        } else {
            let mut seen = HashSet::new();
            let mut list = Vec::new();
            let default_spec = self.resolve_spec(&self.config.super_table);
            let default_db = self.effective_db_for(&default_spec);
            if seen.insert((default_db.clone(), default_spec.name.clone())) {
                list.push((default_db, default_spec));
            }
            for spec in self.stable_specs.values() {
                let db = self.effective_db_for(spec);
                if seen.insert((db.clone(), spec.name.clone())) {
                    list.push((db, spec.clone()));
                }
            }
            list
        };

        let mut total_matched = 0u64;
        let mut total_deleted = 0u64;
        let mut executed = 0usize;

        for (db, spec) in targets {
            let stable = sanitize_tdengine_ident(&spec.name);
            let mut and_parts = Vec::new();
            if let Some(ref tp) = req.tag_path {
                if spec.mode == SuperTableMode::Narrow {
                    and_parts.push(format!("`tag_path` = '{}'", escape_sql_string(tp)));
                }
            }
            if let Some(from) = req.from_ms {
                and_parts.push(format!("ts >= {from}"));
            }
            if let Some(to) = req.to_ms {
                and_parts.push(format!("ts <= {to}"));
            }

            let mut dirty_or_parts = Vec::new();
            if let Some(before) = req.before_ms {
                dirty_or_parts.push(format!("ts < {before}"));
            }
            if req.purge_bad_quality {
                dirty_or_parts.push("quality < 16384".to_string());
            }
            if spec.mode == SuperTableMode::Narrow
                && matches!(
                    spec.value_schema,
                    NarrowValueSchema::Universal | NarrowValueSchema::Numeric
                )
            {
                if let Some([a, b]) = req.valid_range {
                    if a.is_finite() && b.is_finite() {
                        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                        dirty_or_parts.push(format!("(val < {lo} OR val > {hi})"));
                    }
                }
                if !req.sentinel_values.is_empty() {
                    let eps = req
                        .sentinel_epsilon
                        .filter(|e| e.is_finite() && *e >= 0.0)
                        .unwrap_or(1e-6);
                    for &s in &req.sentinel_values {
                        if s.is_finite() {
                            dirty_or_parts
                                .push(format!("(val >= {} AND val <= {})", s - eps, s + eps));
                        }
                    }
                }
            }

            if !dirty_or_parts.is_empty() {
                and_parts.push(format!("({})", dirty_or_parts.join(" OR ")));
            }
            if and_parts.is_empty() {
                continue;
            }
            let where_sql = and_parts.join(" AND ");
            let sql = if req.dry_run {
                format!("SELECT COUNT(*) FROM `{db}`.`{stable}` WHERE {where_sql}")
            } else {
                format!("DELETE FROM `{db}`.`{stable}` WHERE {where_sql}")
            };

            let resp = self
                .client
                .post(self.rest_sql_url_for(&db))
                .basic_auth(&self.config.username, Some(&self.config.password))
                .body(sql)
                .send()
                .await
                .map_err(|e| HistorianError::SinkWrite {
                    sink: self.name().to_string(),
                    reason: format!("TDengine cleanup HTTP failed: {e}"),
                })?;
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(HistorianError::SinkWrite {
                    sink: self.name().to_string(),
                    reason: format!("TDengine cleanup HTTP {}: {body}", status.as_u16()),
                });
            }
            let json: JsonValue = serde_json::from_str(&body).unwrap_or(JsonValue::Null);
            let rows_val = json
                .get("data")
                .and_then(|d| d.as_array())
                .and_then(|rows| rows.first())
                .and_then(|r| r.as_array())
                .and_then(|cols| cols.first())
                .and_then(|v| v.as_u64())
                .or_else(|| json.get("rows").and_then(|v| v.as_u64()))
                .unwrap_or(0);
            executed += 1;
            total_matched = total_matched.saturating_add(rows_val);
            if !req.dry_run {
                total_deleted = total_deleted.saturating_add(rows_val);
            }
        }

        Ok(HistoryCleanupReport {
            sink: self.name().to_string(),
            dry_run: req.dry_run,
            matched_points: total_matched,
            deleted_points: total_deleted,
            executed_statements: executed,
            note: None,
        })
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let exec_url = match &self.config.transport {
            QuestDbTransport::Http { url, .. } => {
                let trimmed = url.trim_end_matches('/');
                if let Some(prefix) = trimmed.strip_suffix("/write") {
                    format!("{prefix}/exec")
                } else {
                    format!("{trimmed}/exec")
                }
            }
            QuestDbTransport::Tcp { addr } => {
                let host = addr.split(':').next().unwrap_or("127.0.0.1");
                format!("http://{host}:9000/exec")
            }
        };

        let table = self.router.resolve(&req.tag_path, req.data_type.unwrap_or(DataType::F64)).target;
        let fetch_limit = effective_fetch_limit(req);
        let mut where_parts = vec![format!("tag_path = '{}'", escape_sql_string(&req.tag_path))];
        if let Some(from_ms) = req.from_ms {
            let from_us = from_ms.saturating_mul(1_000);
            where_parts.push(format!("timestamp >= {from_us}"));
        }
        if let Some(to_ms) = req.to_ms {
            let to_us = to_ms.saturating_mul(1_000);
            where_parts.push(format!("timestamp <= {to_us}"));
        }
        let order = if req.from_ms.is_none() { "DESC" } else { "ASC" };
        let sql = format!(
            "SELECT timestamp, tag_id, value_f64, value_i64, value_bool, value_str, quality FROM \"{}\" WHERE {} ORDER BY timestamp {order} LIMIT {fetch_limit}",
            table.replace('"', "\"\""),
            where_parts.join(" AND ")
        );

        let full_url = format!("{exec_url}?query={}", percent_encode_query(&sql));
        let mut http_req = self.client.get(&full_url);
        if let QuestDbTransport::Http {
            auth_token: Some(tok),
            ..
        } = &self.config.transport
        {
            if !tok.trim().is_empty() {
                http_req = http_req.header("Authorization", format!("Bearer {}", tok.trim()));
            }
        }

        let resp = http_req
            .send()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "questdb".to_string(), reason: format!("QuestDB query failed: {e}") })?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "questdb".to_string(), reason: format!("QuestDB query read failed: {e}") })?;
        if !status.is_success() {
            return Err(HistorianError::SinkQuery { sink: "questdb".to_string(), reason: format!(
                "QuestDB query HTTP {}: {}",
                status.as_u16(),
                body
            ) });
        }

        #[derive(Deserialize)]
        struct QuestDbExecResp {
            #[serde(default)]
            dataset: Vec<Vec<JsonValue>>,
        }
        let parsed: QuestDbExecResp = serde_json::from_str(&body)
            .map_err(|e| HistorianError::SinkQuery { sink: "questdb".to_string(), reason: format!("invalid QuestDB JSON response: {e}") })?;

        let mut points = Vec::with_capacity(parsed.dataset.len());
        for row in parsed.dataset {
            let Some(ts_ns) = row.first().and_then(parse_json_timestamp_ns) else {
                continue;
            };
            let tag_id = row
                .get(1)
                .and_then(|v| v.as_u64())
                .map(|n| TagId::new(n as u32))
                .unwrap_or(TagId::new(0));
            let value = pick_typed_json_value(row.get(2), row.get(3), row.get(4), row.get(5));
            let quality = row
                .get(6)
                .and_then(|v| v.as_u64())
                .map(|c| Quality(c as u16))
                .unwrap_or(Quality::GOOD);
            points.push(HistoryPoint::new(
                tag_id,
                req.tag_path.clone(),
                value,
                ts_ns,
                quality,
            ));
        }

        if req.from_ms.is_none() {
            points.reverse();
        }
        Ok(downsample_points(
            points,
            req.downsample,
            req.limit,
            req.bucket_ms,
        ))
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let base_raw = self.config.endpoint_url.trim().trim_end_matches('/');
        let is_v3 = base_raw.contains("/api/v3/");
        let base = base_raw
            .split_once("/api/")
            .map(|(prefix, _)| prefix)
            .unwrap_or(base_raw);
        let table = self
            .router
            .resolve(&req.tag_path, req.data_type.unwrap_or(DataType::F64))
            .target;
        let fetch_limit = effective_fetch_limit(req);
        let tok_opt = self
            .config
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut points = if is_v3 {
            let mut where_parts = vec![format!("tag_path = '{}'", escape_sql_string(&req.tag_path))];
            if let Some(from_ms) = req.from_ms {
                where_parts.push(format!("time >= to_timestamp_millis({from_ms})"));
            }
            if let Some(to_ms) = req.to_ms {
                where_parts.push(format!("time <= to_timestamp_millis({to_ms})"));
            }
            let order = if req.from_ms.is_none() { "DESC" } else { "ASC" };
            let sql = format!(
                "SELECT time, tag_id, value_f64, value_i64, value_bool, value_str, quality FROM \"{}\" WHERE {} ORDER BY time {order} LIMIT {fetch_limit}",
                table.replace('"', "\"\""),
                where_parts.join(" AND ")
            );
            let mut http_req = self
                .client
                .post(format!("{base}/api/v3/query_sql"))
                .json(&serde_json::json!({ "db": self.config.bucket, "q": sql }));
            if let Some(tok) = tok_opt {
                http_req = http_req.header("Authorization", format!("Bearer {tok}"));
            }
            let resp = http_req
                .send()
                .await
                .map_err(|e| HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!("InfluxDB v3 query failed: {e}") })?;
            let status = resp.status();
            let body = resp
                .text()
                .await
                .map_err(|e| HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!("InfluxDB v3 read failed: {e}") })?;
            if !status.is_success() {
                return Err(HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!(
                    "InfluxDB v3 query HTTP {}: {}",
                    status.as_u16(),
                    body
                ) });
            }
            let rows: Vec<JsonValue> = serde_json::from_str(&body)
                .map_err(|e| HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!("invalid InfluxDB v3 JSON: {e}") })?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let Some(ts_ns) = row.get("time").and_then(parse_json_timestamp_ns) else {
                    continue;
                };
                let tag_id = row
                    .get("tag_id")
                    .and_then(|v| v.as_u64())
                    .map(|n| TagId::new(n as u32))
                    .unwrap_or(TagId::new(0));
                let value = pick_typed_json_value(
                    row.get("value_f64"),
                    row.get("value_i64"),
                    row.get("value_bool"),
                    row.get("value_str"),
                );
                let quality = row
                    .get("quality")
                    .and_then(|v| v.as_u64())
                    .map(|c| Quality(c as u16))
                    .unwrap_or(Quality::GOOD);
                out.push(HistoryPoint::new(
                    tag_id,
                    req.tag_path.clone(),
                    value,
                    ts_ns,
                    quality,
                ));
            }
            if req.from_ms.is_none() {
                out.reverse();
            }
            out
        } else {
            let start_expr = req
                .from_ms
                .map(|ms| format!("time(v: {})", ms.saturating_mul(1_000_000)))
                .unwrap_or_else(|| "-30d".to_string());
            let stop_clause = req
                .to_ms
                .map(|ms| format!(", stop: time(v: {})", ms.saturating_mul(1_000_000)))
                .unwrap_or_default();
            let escaped_bucket = self.config.bucket.replace('"', "\\\"");
            let escaped_table = table.replace('"', "\\\"");
            let escaped_path = req.tag_path.replace('"', "\\\"");
            let flux = format!(
                "from(bucket: \"{escaped_bucket}\")\n  |> range(start: {start_expr}{stop_clause})\n  |> filter(fn: (r) => r._measurement == \"{escaped_table}\" and r.tag_path == \"{escaped_path}\")\n  |> pivot(rowKey:[\"_time\"], columnKey: [\"_field\"], valueColumn: \"_value\")\n  |> sort(columns: [\"_time\"])\n  |> tail(n: {fetch_limit})"
            );
            let url = format!(
                "{base}/api/v2/query?org={}",
                percent_encode_query(&self.config.org)
            );
            let mut http_req = self
                .client
                .post(&url)
                .header("Content-Type", "application/vnd.flux")
                .header("Accept", "application/csv")
                .body(flux);
            if let Some(tok) = tok_opt {
                http_req = http_req.header("Authorization", format!("Token {tok}"));
            }
            let resp = http_req
                .send()
                .await
                .map_err(|e| HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!("InfluxDB v2 query failed: {e}") })?;
            let status = resp.status();
            let body = resp
                .text()
                .await
                .map_err(|e| HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!("InfluxDB v2 read failed: {e}") })?;
            if !status.is_success() {
                return Err(HistorianError::SinkQuery { sink: "influxdb".to_string(), reason: format!(
                    "InfluxDB v2 query HTTP {}: {}",
                    status.as_u16(),
                    body
                ) });
            }
            parse_influx_v2_flux_csv(&body, &req.tag_path)
        };

        points.sort_by_key(|p| p.timestamp_ns);
        Ok(downsample_points(
            points,
            req.downsample,
            req.limit,
            req.bucket_ms,
        ))
    }

    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        if !req.has_any_predicate() {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some("no cleanup predicate specified".to_string()),
            });
        }
        if req.dry_run {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: true,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some(
                    "InfluxDB /api/v2/delete does not report dry-run row counts; set dry_run=false to execute time/tag deletion."
                        .to_string(),
                ),
            });
        }

        let start_ms = req.from_ms.unwrap_or(0);
        let stop_ms = req
            .before_ms
            .or(req.to_ms)
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
        let start_iso = DateTime::from_timestamp_millis(start_ms)
            .unwrap_or(DateTime::UNIX_EPOCH)
            .to_rfc3339();
        let stop_iso = DateTime::from_timestamp_millis(stop_ms)
            .unwrap_or_else(chrono::Utc::now)
            .to_rfc3339();

        let mut predicate_parts = Vec::new();
        if let Some(ref tp) = req.tag_path {
            let meas = self.router.resolve(tp, DataType::F64).target;
            predicate_parts.push(format!("_measurement=\"{}\"", meas.replace('"', "\\\"")));
            predicate_parts.push(format!("tag_path=\"{}\"", tp.replace('"', "\\\"")));
        }
        let body = serde_json::json!({
            "start": start_iso,
            "stop": stop_iso,
            "predicate": predicate_parts.join(" AND "),
        });

        let base = self.config.endpoint_url.trim_end_matches('/');
        let del_url = format!(
            "{base}/api/v2/delete?org={}&bucket={}",
            percent_encode_query(&self.config.org),
            percent_encode_query(&self.config.bucket),
        );
        let mut http_req = self.client.post(&del_url).json(&body);
        if let Some(tok) = self
            .config
            .token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            http_req = http_req.header("Authorization", format!("Token {tok}"));
        }
        let resp = http_req.send().await.map_err(|e| HistorianError::SinkWrite {
            sink: self.name().to_string(),
            reason: format!("InfluxDB delete HTTP failed: {e}"),
        })?;
        let status = resp.status();
        if !status.is_success() {
            let txt = resp.text().await.unwrap_or_default();
            return Err(HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!("InfluxDB delete HTTP {}: {txt}", status.as_u16()),
            });
        }

        Ok(HistoryCleanupReport {
            sink: self.name().to_string(),
            dry_run: false,
            matched_points: 0,
            deleted_points: 0,
            executed_statements: 1,
            note: Some("InfluxDB /api/v2/delete accepted (asynchronous bucket compaction).".to_string()),
        })
    }
}

// ---------------------------------------------------------------------------
// 2c. ClickHouse HTTP Sink (JSONEachRow + Auto MergeTree DDL + SQL Reader)
// ---------------------------------------------------------------------------

/// Configuration for [`ClickHouseSink`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClickHouseConfig {
    /// Base ClickHouse HTTP URL, e.g. `http://127.0.0.1:8123`.
    pub endpoint_url: String,
    pub database: String,
    pub table: String,
    pub username: String,
    pub password: String,
    #[serde(default = "default_true")]
    pub auto_create_table: bool,
    pub timeout_ms: u64,
    #[serde(default)]
    pub routing: Vec<HistoryRouteRule>,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            endpoint_url: "http://127.0.0.1:8123".to_string(),
            database: "default".to_string(),
            table: "suremimi_telemetry".to_string(),
            username: "default".to_string(),
            password: String::new(),
            auto_create_table: true,
            timeout_ms: 5_000,
            routing: Vec::new(),
        }
    }
}

/// ClickHouse HTTP batch sink & reader supporting multi-table routing via [`HistoryRouter`],
/// lazy `CREATE TABLE IF NOT EXISTS ... ENGINE = MergeTree()`, `JSONEachRow` ingestion, and
/// SQL `SELECT ... FORMAT JSONEachRow` read queries.
pub struct ClickHouseSink {
    config: ClickHouseConfig,
    client: reqwest::Client,
    router: Arc<HistoryRouter>,
    initialized_tables: Mutex<HashSet<String>>,
}

impl ClickHouseSink {
    pub fn new(config: ClickHouseConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms.max(100)))
            .build()
            .map_err(|e| HistorianError::InvalidConfig(format!("reqwest client error: {e}")))?;
        let router = Arc::new(HistoryRouter::from_expanded_tags(
            config.table.clone(),
            config.routing.clone(),
            &[],
            HashMap::new(),
            BTreeMap::new(),
        ));
        Ok(Self {
            config,
            client,
            router,
            initialized_tables: Mutex::new(HashSet::new()),
        })
    }

    pub fn with_router(mut self, router: Arc<HistoryRouter>) -> Self {
        self.router = router;
        self
    }

    fn base_url(&self) -> String {
        self.config.endpoint_url.trim_end_matches('/').to_string()
    }

    fn auth_headers(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = if !self.config.username.trim().is_empty() {
            req.header("X-ClickHouse-User", &self.config.username)
        } else {
            req
        };
        if !self.config.password.is_empty() {
            req.header("X-ClickHouse-Key", &self.config.password)
        } else {
            req
        }
    }

    pub fn build_table_ddl(&self, table: &str) -> String {
        let db = sanitize_tdengine_ident(&self.config.database);
        let tbl = sanitize_tdengine_ident(table);
        format!(
            "CREATE TABLE IF NOT EXISTS `{db}`.`{tbl}` (\
             ts DateTime64(9, 'UTC'), \
             tag_id UInt32, \
             tag_path LowCardinality(String), \
             value_f64 Nullable(Float64), \
             value_i64 Nullable(Int64), \
             value_bool Nullable(UInt8), \
             value_str Nullable(String), \
             quality UInt16\
             ) ENGINE = MergeTree() ORDER BY (tag_path, ts)"
        )
    }

    pub fn encode_json_each_row(points: &[HistoryPoint]) -> String {
        let mut out = String::with_capacity(points.len() * 128);
        for pt in points {
            let (vf64, vi64, vbool, vstr) = match &pt.value {
                TagValue::F64(v) => (Some(*v), None, None, None),
                TagValue::F32(v) => (Some(f64::from(*v)), None, None, None),
                TagValue::I64(v) => (None, Some(*v), None, None),
                TagValue::I32(v) => (None, Some(i64::from(*v)), None, None),
                TagValue::Bool(b) => (None, None, Some(u8::from(*b)), None),
                TagValue::Str(s) => (None, None, None, Some(s.as_ref())),
                TagValue::Null => (None, None, None, None),
            };
            let secs = pt.timestamp_ns.div_euclid(1_000_000_000);
            let nanos = pt.timestamp_ns.rem_euclid(1_000_000_000) as u32;
            let ts_str = DateTime::from_timestamp(secs, nanos)
                .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.9f").to_string())
                .unwrap_or_else(|| "1970-01-01 00:00:00.000000000".to_string());
            let row = serde_json::json!({
                "ts": ts_str,
                "tag_id": pt.tag_id.raw(),
                "tag_path": pt.tag_path,
                "value_f64": vf64,
                "value_i64": vi64,
                "value_bool": vbool,
                "value_str": vstr,
                "quality": pt.quality.code(),
            });
            out.push_str(&row.to_string());
            out.push('\n');
        }
        out
    }

    async fn ensure_table(&self, table: &str) -> Result<()> {
        if !self.config.auto_create_table {
            return Ok(());
        }
        if self.initialized_tables.lock().contains(table) {
            return Ok(());
        }
        let ddl = self.build_table_ddl(table);
        let url = format!(
            "{}/?database={}",
            self.base_url(),
            percent_encode_query(&self.config.database)
        );
        let resp = self
            .auth_headers(self.client.post(&url).body(ddl))
            .send()
            .await
            .map_err(|e| HistorianError::SinkWrite { sink: "clickhouse".to_string(), reason: format!("ClickHouse DDL request failed: {e}") })?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(HistorianError::SinkWrite { sink: "clickhouse".to_string(), reason: format!(
                "ClickHouse DDL HTTP {}: {}",
                status.as_u16(),
                body
            ) });
        }
        self.initialized_tables.lock().insert(table.to_string());
        Ok(())
    }
}

#[async_trait]
impl HistorySink for ClickHouseSink {
    fn name(&self) -> &str {
        "clickhouse"
    }

    async fn write_batch(&self, points: &[HistoryPoint]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let mut by_table: BTreeMap<String, Vec<HistoryPoint>> = BTreeMap::new();
        for pt in points {
            let table = self.router.resolve(&pt.tag_path, pt.value.data_type()).target;
            by_table.entry(table).or_default().push(pt.clone());
        }

        for (table, batch) in by_table {
            self.ensure_table(&table).await?;
            let tbl = sanitize_tdengine_ident(&table);
            let query = format!("INSERT INTO `{tbl}` FORMAT JSONEachRow");
            let url = format!(
                "{}/?database={}&query={}",
                self.base_url(),
                percent_encode_query(&self.config.database),
                percent_encode_query(&query)
            );
            let payload = Self::encode_json_each_row(&batch);
            let resp = self
                .auth_headers(self.client.post(&url).body(payload))
                .send()
                .await
                .map_err(|e| HistorianError::SinkWrite { sink: "clickhouse".to_string(), reason: format!("ClickHouse write failed: {e}") })?;
            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                return Err(HistorianError::SinkWrite { sink: "clickhouse".to_string(), reason: format!(
                    "ClickHouse write HTTP {}: {}",
                    status.as_u16(),
                    body
                ) });
            }
        }
        Ok(())
    }

    async fn health(&self) -> SinkHealth {
        let url = format!("{}/ping", self.base_url());
        match self.client.get(&url).send().await {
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let table = sanitize_tdengine_ident(&self.router.resolve(&req.tag_path, req.data_type.unwrap_or(DataType::F64)).target);
        let fetch_limit = effective_fetch_limit(req);
        let mut where_parts = vec![format!("tag_path = '{}'", escape_sql_string(&req.tag_path))];
        if let Some(from_ms) = req.from_ms {
            where_parts.push(format!("ts >= fromUnixTimestamp64Milli({from_ms})"));
        }
        if let Some(to_ms) = req.to_ms {
            where_parts.push(format!("ts <= fromUnixTimestamp64Milli({to_ms})"));
        }
        let order = if req.from_ms.is_none() { "DESC" } else { "ASC" };
        let sql = format!(
            "SELECT toUnixTimestamp64Nano(ts) AS ts_ns, tag_id, value_f64, value_i64, value_bool, value_str, quality FROM `{table}` WHERE {} ORDER BY ts {order} LIMIT {fetch_limit} FORMAT JSONEachRow",
            where_parts.join(" AND ")
        );
        let url = format!(
            "{}/?database={}",
            self.base_url(),
            percent_encode_query(&self.config.database)
        );
        let resp = self
            .auth_headers(self.client.post(&url).body(sql))
            .send()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "clickhouse".to_string(), reason: format!("ClickHouse query failed: {e}") })?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| HistorianError::SinkQuery { sink: "clickhouse".to_string(), reason: format!("ClickHouse query read failed: {e}") })?;
        if !status.is_success() {
            return Err(HistorianError::SinkQuery { sink: "clickhouse".to_string(), reason: format!(
                "ClickHouse query HTTP {}: {}",
                status.as_u16(),
                body
            ) });
        }

        let mut points = Vec::new();
        for line in body.lines().map(str::trim).filter(|l| !l.is_empty()) {
            let row: JsonValue = serde_json::from_str(line).map_err(|e| {
                HistorianError::SinkQuery { sink: "clickhouse".to_string(), reason: format!("invalid ClickHouse JSONEachRow line: {e}") }
            })?;
            let Some(ts_ns) = row
                .get("ts_ns")
                .or_else(|| row.get("ts"))
                .and_then(parse_json_timestamp_ns)
            else {
                continue;
            };
            let tag_id = row
                .get("tag_id")
                .and_then(|v| v.as_u64())
                .map(|n| TagId::new(n as u32))
                .unwrap_or(TagId::new(0));
            let value = pick_typed_json_value(
                row.get("value_f64"),
                row.get("value_i64"),
                row.get("value_bool"),
                row.get("value_str"),
            );
            let quality = row
                .get("quality")
                .and_then(|v| v.as_u64())
                .map(|c| Quality(c as u16))
                .unwrap_or(Quality::GOOD);
            points.push(HistoryPoint::new(
                tag_id,
                req.tag_path.clone(),
                value,
                ts_ns,
                quality,
            ));
        }

        if req.from_ms.is_none() {
            points.reverse();
        }
        Ok(downsample_points(
            points,
            req.downsample,
            req.limit,
            req.bucket_ms,
        ))
    }

    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        if !req.has_any_predicate() {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some("no cleanup predicate specified".to_string()),
            });
        }

        let tbl = if let Some(ref tp) = req.tag_path {
            sanitize_tdengine_ident(&self.router.resolve(tp, DataType::F64).target)
        } else {
            sanitize_tdengine_ident(&self.config.table)
        };

        let mut and_parts = Vec::new();
        if let Some(ref tp) = req.tag_path {
            and_parts.push(format!("tag_path = '{}'", escape_sql_string(tp)));
        }
        if let Some(from) = req.from_ms {
            and_parts.push(format!("ts >= fromUnixTimestamp64Milli({from})"));
        }
        if let Some(to) = req.to_ms {
            and_parts.push(format!("ts <= fromUnixTimestamp64Milli({to})"));
        }

        let mut dirty_or_parts = Vec::new();
        if let Some(before) = req.before_ms {
            dirty_or_parts.push(format!("ts < fromUnixTimestamp64Milli({before})"));
        }
        if req.purge_bad_quality {
            dirty_or_parts.push("quality < 16384".to_string());
        }
        if req.purge_non_finite {
            dirty_or_parts.push("(isNaN(value_f64) OR isInfinite(value_f64))".to_string());
        }
        if let Some([a, b]) = req.valid_range {
            if a.is_finite() && b.is_finite() {
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                dirty_or_parts.push(format!(
                    "(value_f64 IS NOT NULL AND (value_f64 < {lo} OR value_f64 > {hi}))"
                ));
            }
        }
        if !req.sentinel_values.is_empty() {
            let eps = req
                .sentinel_epsilon
                .filter(|e| e.is_finite() && *e >= 0.0)
                .unwrap_or(1e-6);
            for &s in &req.sentinel_values {
                if s.is_finite() {
                    dirty_or_parts.push(format!(
                        "(value_f64 IS NOT NULL AND abs(value_f64 - {s}) <= {eps})"
                    ));
                }
            }
        }

        if !dirty_or_parts.is_empty() {
            and_parts.push(format!("({})", dirty_or_parts.join(" OR ")));
        }
        if and_parts.is_empty() {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some("no applicable ClickHouse cleanup predicate".to_string()),
            });
        }
        let where_sql = and_parts.join(" AND ");

        let count_query =
            format!("SELECT count() FROM `{tbl}` WHERE {where_sql} FORMAT TabSeparated");
        let count_url = format!(
            "{}/?database={}&query={}",
            self.base_url(),
            percent_encode_query(&self.config.database),
            percent_encode_query(&count_query),
        );
        let resp = self
            .auth_headers(self.client.get(&count_url))
            .send()
            .await
            .map_err(|e| HistorianError::SinkQuery {
                sink: self.name().to_string(),
                reason: format!("ClickHouse cleanup count failed: {e}"),
            })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(HistorianError::SinkQuery {
                sink: self.name().to_string(),
                reason: format!("ClickHouse cleanup count HTTP {}: {body}", status.as_u16()),
            });
        }
        let matched = body.trim().parse::<u64>().unwrap_or(0);
        if req.dry_run || matched == 0 {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: matched,
                deleted_points: 0,
                executed_statements: 1,
                note: None,
            });
        }

        let delete_query = format!(
            "ALTER TABLE `{tbl}` DELETE WHERE {where_sql} SETTINGS mutations_sync = 1"
        );
        let delete_url = format!(
            "{}/?database={}&query={}",
            self.base_url(),
            percent_encode_query(&self.config.database),
            percent_encode_query(&delete_query),
        );
        let del_resp = self
            .auth_headers(self.client.post(&delete_url))
            .send()
            .await
            .map_err(|e| HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!("ClickHouse cleanup delete failed: {e}"),
            })?;
        let del_status = del_resp.status();
        if !del_status.is_success() {
            let err_body = del_resp.text().await.unwrap_or_default();
            return Err(HistorianError::SinkWrite {
                sink: self.name().to_string(),
                reason: format!(
                    "ClickHouse cleanup delete HTTP {}: {err_body}",
                    del_status.as_u16()
                ),
            });
        }

        Ok(HistoryCleanupReport {
            sink: self.name().to_string(),
            dry_run: false,
            matched_points: matched,
            deleted_points: matched,
            executed_statements: 2,
            note: None,
        })
    }
}

fn effective_fetch_limit(req: &HistoryQueryRequest) -> usize {
    if req.downsample == DownsampleMode::None {
        req.limit.clamp(1, MAX_EXTERNAL_RAW_FETCH)
    } else {
        (req.limit.saturating_mul(16)).clamp(1_000, MAX_EXTERNAL_RAW_FETCH)
    }
}

fn parse_json_timestamp_ns(val: &JsonValue) -> Option<i64> {
    if let Some(n) = val.as_i64() {
        let abs = n.abs();
        if abs >= 100_000_000_000_000_000 {
            return Some(n);
        } else if abs >= 100_000_000_000_000 {
            return Some(n.saturating_mul(1_000));
        } else if abs >= 100_000_000_000 {
            return Some(n.saturating_mul(1_000_000));
        } else {
            return Some(n.saturating_mul(1_000_000_000));
        }
    }
    if let Some(s) = val.as_str() {
        if let Ok(n) = s.trim().parse::<i64>() {
            return parse_json_timestamp_ns(&JsonValue::from(n));
        }
        if let Ok(dt) = DateTime::parse_from_rfc3339(s.trim()) {
            return dt.timestamp_nanos_opt();
        }
    }
    None
}

fn json_to_tag_value(val: &JsonValue) -> TagValue {
    match val {
        JsonValue::Null => TagValue::Null,
        JsonValue::Bool(b) => TagValue::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_v) = i32::try_from(i) {
                    TagValue::I32(i32_v)
                } else {
                    TagValue::I64(i)
                }
            } else if let Some(f) = n.as_f64() {
                TagValue::F64(f)
            } else {
                TagValue::Null
            }
        }
        JsonValue::String(s) => TagValue::Str(Arc::from(s.as_str())),
        other => TagValue::Str(Arc::from(other.to_string().as_str())),
    }
}

fn pick_typed_json_value(
    vf64: Option<&JsonValue>,
    vi64: Option<&JsonValue>,
    vbool: Option<&JsonValue>,
    vstr: Option<&JsonValue>,
) -> TagValue {
    if let Some(v) = vf64.filter(|v| !v.is_null()) {
        if let Some(f) = v.as_f64() {
            return TagValue::F64(f);
        }
    }
    if let Some(v) = vi64.filter(|v| !v.is_null()) {
        if let Some(i) = v.as_i64() {
            return TagValue::I64(i);
        }
    }
    if let Some(v) = vbool.filter(|v| !v.is_null()) {
        if let Some(b) = v.as_bool() {
            return TagValue::Bool(b);
        }
        if let Some(i) = v.as_i64() {
            return TagValue::Bool(i != 0);
        }
    }
    if let Some(v) = vstr.filter(|v| !v.is_null()) {
        if let Some(s) = v.as_str() {
            return TagValue::Str(Arc::from(s));
        }
    }
    TagValue::Null
}

fn parse_influx_v2_flux_csv(csv: &str, tag_path: &str) -> Vec<HistoryPoint> {
    let mut header: Option<Vec<String>> = None;
    let mut points = Vec::new();
    for line in csv.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let cols: Vec<&str> = trimmed.split(',').collect();
        if header.is_none() || cols.iter().any(|c| *c == "_time") {
            header = Some(cols.iter().map(|s| (*s).to_string()).collect());
            continue;
        }
        let Some(ref hdr) = header else {
            continue;
        };
        let col_val = |name: &str| -> Option<&str> {
            hdr.iter()
                .position(|h| h == name)
                .and_then(|idx| cols.get(idx).copied())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let Some(ts_ns) = col_val("_time")
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .and_then(|dt| dt.timestamp_nanos_opt())
        else {
            continue;
        };
        let tag_id = col_val("tag_id")
            .and_then(|s| s.parse::<u32>().ok())
            .map(TagId::new)
            .unwrap_or(TagId::new(0));
        let value = if let Some(f) = col_val("value_f64").and_then(|s| s.parse::<f64>().ok()) {
            TagValue::F64(f)
        } else if let Some(i) = col_val("value_i64").and_then(|s| s.parse::<i64>().ok()) {
            TagValue::I64(i)
        } else if let Some(b) = col_val("value_bool").and_then(|s| s.parse::<bool>().ok()) {
            TagValue::Bool(b)
        } else if let Some(s) = col_val("value_str") {
            TagValue::Str(Arc::from(s))
        } else {
            TagValue::Null
        };
        let quality = col_val("quality")
            .and_then(|s| s.parse::<u16>().ok())
            .map(Quality)
            .unwrap_or(Quality::GOOD);
        points.push(HistoryPoint::new(
            tag_id,
            tag_path.to_string(),
            value,
            ts_ns,
            quality,
        ));
    }
    points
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let raw_limit = effective_fetch_limit(req);
        let raw = self.query(&req.tag_path, req.from_ms, req.to_ms, raw_limit);
        Ok(downsample_points(
            raw,
            req.downsample,
            req.limit,
            req.bucket_ms,
        ))
    }

    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        if !req.has_any_predicate() {
            return Ok(HistoryCleanupReport {
                sink: self.name().to_string(),
                dry_run: req.dry_run,
                matched_points: 0,
                deleted_points: 0,
                executed_statements: 0,
                note: Some("no cleanup predicate specified".to_string()),
            });
        }
        let mut guard = self.inner.lock();
        let mut matched = 0u64;
        let mut deleted = 0u64;
        if let Some(ref target) = req.tag_path {
            if let Some(bucket) = guard.buckets.get_mut(target) {
                let before_len = bucket.len();
                if req.dry_run {
                    matched = bucket.iter().filter(|pt| req.matches_point(pt)).count() as u64;
                } else {
                    bucket.retain(|pt| !req.matches_point(pt));
                    let removed = before_len.saturating_sub(bucket.len());
                    matched = removed as u64;
                    deleted = removed as u64;
                    guard.total_points = guard.total_points.saturating_sub(removed);
                }
            }
        } else {
            let mut total_removed = 0usize;
            for bucket in guard.buckets.values_mut() {
                let before_len = bucket.len();
                if req.dry_run {
                    matched += bucket.iter().filter(|pt| req.matches_point(pt)).count() as u64;
                } else {
                    bucket.retain(|pt| !req.matches_point(pt));
                    let removed = before_len.saturating_sub(bucket.len());
                    total_removed += removed;
                    matched += removed as u64;
                    deleted += removed as u64;
                }
            }
            if !req.dry_run {
                guard.total_points = guard.total_points.saturating_sub(total_removed);
            }
        }
        Ok(HistoryCleanupReport {
            sink: self.name().to_string(),
            dry_run: req.dry_run,
            matched_points: matched,
            deleted_points: deleted,
            executed_statements: 1,
            note: None,
        })
    }
}

/// Composite [`HistorySink`] that delivers every batch to a primary external TSDB sink
/// (such as [`TdengineSink`], [`QuestDbSink`], [`InfluxDbSink`], or [`ClickHouseSink`])
/// and mirrors successfully committed points into a bounded local [`MemorySink`] query cache.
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

    pub fn primary(&self) -> &Arc<dyn HistorySink> {
        &self.primary
    }

    pub fn cache(&self) -> &Arc<MemorySink> {
        &self.cache
    }

    /// Query historical points from the backing TSDB when `prefer_cache` is `false`, falling
    /// back transparently to the local bounded memory cache if the external TSDB is unreachable.
    /// Returns `(points, query_source, optional_note)`.
    pub async fn query_with_source(
        &self,
        req: &HistoryQueryRequest,
        prefer_cache: bool,
    ) -> (Vec<HistoryPoint>, String, Option<String>) {
        if prefer_cache {
            let pts = self.cache.query_history(req).await.unwrap_or_default();
            return (pts, "memory_cache".to_string(), None);
        }

        match self.primary.query_history(req).await {
            Ok(pts) => (pts, self.primary.name().to_string(), None),
            Err(err) => {
                let pts = self.cache.query_history(req).await.unwrap_or_default();
                let note = format!(
                    "External `{}` TSDB query failed ({err}); fell back to local bounded in-memory cache.",
                    self.primary.name()
                );
                (pts, "memory_cache".to_string(), Some(note))
            }
        }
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

    async fn query_history(&self, req: &HistoryQueryRequest) -> Result<Vec<HistoryPoint>> {
        let (pts, _, _) = self.query_with_source(req, false).await;
        Ok(pts)
    }

    async fn cleanup(&self, req: &HistoryCleanupRequest) -> Result<HistoryCleanupReport> {
        let report = self.primary.cleanup(req).await?;
        if !req.dry_run {
            let _ = self.cache.cleanup(req).await;
        }
        Ok(report)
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
            history_group: None,
            history_policy: None,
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
                    history_group: None,
                    history_policy: None,
                    initial_value: None,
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
                    history_group: None,
                    history_policy: None,
                    initial_value: None,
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
                history_group: None,
                history_policy: None,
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
                history_group: None,
                history_policy: None,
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
                history_group: None,
                history_policy: None,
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

    #[tokio::test]
    async fn clickhouse_sink_ddl_write_and_query_with_lttb_and_cached_fallback() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let cap_srv = Arc::clone(&captured);

        let srv = tokio::spawn(async move {
            for i in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 16384];
                let n = sock.read(&mut buf).await.unwrap();
                let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                cap_srv.lock().push(raw);
                let body = if i == 2 {
                    // Query response: 6 JSONEachRow lines in DESC order (reversed by reader)
                    [
                        r#"{"ts_ns":1700000005000000000,"tag_id":1,"value_f64":25.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                        r#"{"ts_ns":1700000004000000000,"tag_id":1,"value_f64":24.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                        r#"{"ts_ns":1700000003000000000,"tag_id":1,"value_f64":99.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                        r#"{"ts_ns":1700000002000000000,"tag_id":1,"value_f64":22.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                        r#"{"ts_ns":1700000001000000000,"tag_id":1,"value_f64":21.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                        r#"{"ts_ns":1700000000000000000,"tag_id":1,"value_f64":20.0,"value_i64":null,"value_bool":null,"value_str":null,"quality":49152}"#,
                    ]
                    .join("\n")
                } else {
                    String::new()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let ch = Arc::new(
            ClickHouseSink::new(ClickHouseConfig {
                endpoint_url: format!("http://{addr}"),
                database: "factory".into(),
                table: "telemetry".into(),
                ..ClickHouseConfig::default()
            })
            .unwrap(),
        );
        let cache = Arc::new(MemorySink::new());
        let cached = CachedHistorySink::new(ch, Arc::clone(&cache));

        cached
            .write_batch(&[HistoryPoint::new(
                TagId::new(1),
                "Plant/Line1/Temp",
                TagValue::F64(20.0),
                1_700_000_000_000_000_000,
                Quality::GOOD,
            )])
            .await
            .unwrap();

        let mut req = HistoryQueryRequest::new("Plant/Line1/Temp");
        req.limit = 4;
        req.downsample = DownsampleMode::Lttb;
        let (pts, source, note) = cached.query_with_source(&req, false).await;
        assert_eq!(source, "clickhouse");
        assert!(note.is_none());
        assert_eq!(pts.len(), 4);
        assert!(pts.iter().any(|p| p.value == TagValue::F64(99.0)));

        srv.await.unwrap();
        let reqs = captured.lock().clone();
        assert_eq!(reqs.len(), 3);
        assert!(reqs[0].contains("CREATE TABLE IF NOT EXISTS"));
        assert!(reqs[1].contains("INSERT%20INTO"));
        assert!(reqs[2].contains("FORMAT JSONEachRow"));

        // After server stops, CachedHistorySink must gracefully fall back to memory_cache
        let (fallback_pts, fb_source, fb_note) = cached.query_with_source(&req, false).await;
        assert_eq!(fb_source, "memory_cache");
        assert!(fb_note.is_some());
        assert_eq!(fallback_pts.len(), 1);
        assert_eq!(fallback_pts[0].value, TagValue::F64(20.0));
    }

    #[tokio::test]
    async fn tdengine_and_questdb_query_history_parse_responses() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for i in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await.unwrap();
                let body = if i == 0 {
                    // TDengine v3 REST JSON response
                    r#"{"code":0,"column_meta":[["ts","TIMESTAMP",8],["val","DOUBLE",8],["str_val","NCHAR",1024],["quality","INT UNSIGNED",4]],"data":[["2026-12-20T10:00:01.000Z",42.5,null,49152],["2026-12-20T10:00:00.000Z",41.0,null,49152]]}"#
                } else {
                    // QuestDB /exec JSON response
                    r#"{"columns":[{"name":"timestamp","type":"TIMESTAMP"},{"name":"tag_id","type":"LONG"},{"name":"value_f64","type":"DOUBLE"},{"name":"value_i64","type":"LONG"},{"name":"value_bool","type":"BOOLEAN"},{"name":"value_str","type":"STRING"},{"name":"quality","type":"LONG"}],"dataset":[["2026-12-20T10:00:01.000000Z",7,188.5,null,null,null,49152]]}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let td = TdengineSink::new(TdengineConfig {
            endpoint_url: format!("http://{addr}"),
            ..TdengineConfig::default()
        })
        .unwrap();
        let td_pts = td
            .query_history(&HistoryQueryRequest::new("Plant/Line1/Temp"))
            .await
            .unwrap();
        assert_eq!(td_pts.len(), 2);
        assert_eq!(td_pts[0].value, TagValue::F64(41.0));
        assert_eq!(td_pts[1].value, TagValue::F64(42.5));

        let qdb = QuestDbSink::new(QuestDbConfig {
            transport: QuestDbTransport::Http {
                url: format!("http://{addr}/write"),
                auth_token: None,
            },
            ..QuestDbConfig::default()
        })
        .unwrap();
        let qdb_pts = qdb
            .query_history(&HistoryQueryRequest::new("Plant/Oven/Temp"))
            .await
            .unwrap();
        assert_eq!(qdb_pts.len(), 1);
        assert_eq!(qdb_pts[0].value, TagValue::F64(188.5));

        srv.await.unwrap();
    }

    #[tokio::test]
    async fn memory_sink_cleanup_supports_dry_run_and_dirty_predicates() {
        let sink = MemorySink::new();
        sink.write_batch(&[
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(180.0),
                1_000_000_000, // 1000ms (old)
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(185.0),
                5_000_000_000, // 5000ms (good)
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(32767.0),
                6_000_000_000, // 6000ms (sentinel)
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(999.0),
                7_000_000_000, // 7000ms (out of range)
                Quality::GOOD,
            ),
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(186.0),
                8_000_000_000, // 8000ms (bad quality)
                Quality::BAD,
            ),
            HistoryPoint::new(
                TagId::new(1),
                "Plant/Oven/Temp",
                TagValue::F64(f64::NAN),
                9_000_000_000, // 9000ms (NaN)
                Quality::GOOD,
            ),
        ])
        .await
        .unwrap();
        assert_eq!(sink.len(), 6);

        let mut req = HistoryCleanupRequest {
            tag_path: Some("Plant/Oven/Temp".into()),
            from_ms: None,
            to_ms: None,
            before_ms: Some(2_000),
            purge_bad_quality: true,
            purge_non_finite: true,
            valid_range: Some([0.0, 300.0]),
            sentinel_values: vec![32767.0],
            sentinel_epsilon: None,
            dry_run: true,
        };

        // Dry run counts all 5 dirty/expired points without deleting anything
        let dry = sink.cleanup(&req).await.unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.matched_points, 5);
        assert_eq!(dry.deleted_points, 0);
        assert_eq!(sink.len(), 6);

        // Live cleanup removes the 5 bad/dirty/expired points, keeping only the clean 185.0 sample
        req.dry_run = false;
        let live = sink.cleanup(&req).await.unwrap();
        assert!(!live.dry_run);
        assert_eq!(live.matched_points, 5);
        assert_eq!(live.deleted_points, 5);
        assert_eq!(sink.len(), 1);
        let remaining = sink.query("Plant/Oven/Temp", None, None, 10);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].value, TagValue::F64(185.0));
    }

    #[tokio::test]
    async fn tdengine_and_clickhouse_cleanup_generate_sql_for_dry_run_and_delete() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap_srv = Arc::clone(&captured);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            // 1. TDengine dry-run SELECT COUNT(*)
            // 2. TDengine live DELETE FROM
            // 3. ClickHouse dry-run SELECT count()
            // 4. ClickHouse live pre-count SELECT count()
            // 5. ClickHouse live ALTER TABLE DELETE
            for i in 0..5 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let raw = String::from_utf8_lossy(&buf[..n]).to_string();
                cap_srv.lock().push(raw);
                let body = match i {
                    0 => r#"{"code":0,"column_meta":[["count(*)",5,8]],"data":[[42]],"rows":1}"#,
                    1 => r#"{"code":0,"column_meta":[],"data":[],"rows":42}"#,
                    2 | 3 => "17\n",
                    _ => "",
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let td = TdengineSink::new(TdengineConfig {
            endpoint_url: format!("http://{addr}"),
            database: "suremimi".into(),
            super_table: "st_analog".into(),
            ..TdengineConfig::default()
        })
        .unwrap();

        let mut req = HistoryCleanupRequest {
            tag_path: Some("Plant/Oven/Temp".into()),
            from_ms: None,
            to_ms: None,
            before_ms: Some(1_700_000_000_000),
            purge_bad_quality: true,
            purge_non_finite: false,
            valid_range: Some([0.0, 300.0]),
            sentinel_values: vec![32767.0],
            sentinel_epsilon: None,
            dry_run: true,
        };
        let td_dry = td.cleanup(&req).await.unwrap();
        assert_eq!(td_dry.matched_points, 42);
        assert_eq!(td_dry.deleted_points, 0);

        req.dry_run = false;
        let td_live = td.cleanup(&req).await.unwrap();
        assert_eq!(td_live.deleted_points, 42);

        let ch = ClickHouseSink::new(ClickHouseConfig {
            endpoint_url: format!("http://{addr}"),
            database: "default".into(),
            table: "suremimi_telemetry".into(),
            ..ClickHouseConfig::default()
        })
        .unwrap();
        req.dry_run = true;
        let ch_dry = ch.cleanup(&req).await.unwrap();
        assert_eq!(ch_dry.matched_points, 17);
        assert_eq!(ch_dry.deleted_points, 0);

        req.dry_run = false;
        let ch_live = ch.cleanup(&req).await.unwrap();
        assert_eq!(ch_live.deleted_points, 17);
        assert_eq!(ch_live.executed_statements, 2);

        srv.await.unwrap();
        let reqs = captured.lock().clone();
        assert!(reqs[0].contains("SELECT COUNT(*) FROM `suremimi`.`st_analog` WHERE"));
        assert!(reqs[0].contains("quality"));
        assert!(reqs[1].contains("DELETE FROM `suremimi`.`st_analog` WHERE"));
        assert!(reqs[2].contains("SELECT%20count") && reqs[2].contains("suremimi_telemetry"));
        assert!(reqs[4].contains("ALTER%20TABLE") && reqs[4].contains("DELETE%20WHERE"));
    }
}
