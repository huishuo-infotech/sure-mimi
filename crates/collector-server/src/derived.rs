//! Derived Tag & Secondary Tag Configuration Processing Pipeline.
//!
//! Execution order on every source tag COV event:
//! `Source VTQ`
//!   -> [1. `json_path` extract (JSON String) and/or `bit_index` extract (PLC status word)]
//!   -> [2. `value_map` discrete code lookup]
//!   -> [3. Rhai `expression` OR linear `scale * x + offset`]
//!   -> [4. `clamp_min` / `clamp_max`]
//!   -> [5. `round_decimals` (alias `decimal_places`)]
//!   -> [6. `deadband` filter]
//!   -> Write to `target_path` in `TagEngine` (auto-fans out to Binary WS + Historian WAL).
//!
//! When `target_path` is omitted/empty, operates in **In-Place Metadata / Historian Override**
//! mode: attaches `alias`, `unit`, `deadband`, `record_history`, and `sdt_deviation` directly
//! onto `source_path` without creating a separate derived point.

use crate::fanout::SubscriptionHub;
use crate::memory_tags::{coerce_tag_value, MemoryTagRegistry, TagKind};
use chrono::Utc;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use suremimi_core_types::{CovEvent, DataType, DeadbandMode, Quality, TagId, TagValue};
use suremimi_historian::{HistorianPipeline, SdtConfig};
use suremimi_tag_engine::{CompiledExpression, ExpressionEngine, TagEngine};
use thiserror::Error;

const MAX_DAG_DEPTH: usize = 16;
const MAX_ROUND_DECIMALS: u32 = 12;
const NON_FINITE_OUTPUT_ERR: &str = "non-finite numeric output (NaN/Infinity)";

#[allow(clippy::too_many_arguments)]
fn validate_rule_params(
    bit_index: Option<u8>,
    round_decimals: Option<u32>,
    scale: f64,
    offset: f64,
    clamp_min: Option<f64>,
    clamp_max: Option<f64>,
    deadband: Option<f64>,
    sdt_deviation: Option<f64>,
) -> Result<(), DerivedTagError> {
    if let Some(bit) = bit_index {
        if bit >= 64 {
            return Err(DerivedTagError::Validation(format!(
                "`bit_index` ({bit}) must be between 0 and 63"
            )));
        }
    }
    if let Some(d) = round_decimals {
        if d > MAX_ROUND_DECIMALS {
            return Err(DerivedTagError::Validation(format!(
                "`round_decimals` ({d}) must be <= {MAX_ROUND_DECIMALS}"
            )));
        }
    }
    if !scale.is_finite() {
        return Err(DerivedTagError::Validation(
            "`scale` must be a finite number".into(),
        ));
    }
    if !offset.is_finite() {
        return Err(DerivedTagError::Validation(
            "`offset` must be a finite number".into(),
        ));
    }
    if let Some(lo) = clamp_min {
        if !lo.is_finite() {
            return Err(DerivedTagError::Validation(
                "`clamp_min` must be a finite number".into(),
            ));
        }
    }
    if let Some(hi) = clamp_max {
        if !hi.is_finite() {
            return Err(DerivedTagError::Validation(
                "`clamp_max` must be a finite number".into(),
            ));
        }
    }
    if let (Some(lo), Some(hi)) = (clamp_min, clamp_max) {
        if lo > hi {
            return Err(DerivedTagError::Validation(format!(
                "`clamp_min` ({lo}) cannot exceed `clamp_max` ({hi})"
            )));
        }
    }
    if let Some(db) = deadband {
        if !db.is_finite() || db < 0.0 {
            return Err(DerivedTagError::Validation(
                "`deadband` must be a finite non-negative number".into(),
            ));
        }
    }
    if let Some(dev) = sdt_deviation {
        if !dev.is_finite() || dev < 0.0 {
            return Err(DerivedTagError::Validation(
                "`sdt_deviation` must be a finite non-negative number".into(),
            ));
        }
    }
    Ok(())
}

fn ensure_finite(val: &TagValue) -> Result<(), String> {
    match val {
        TagValue::F32(v) if !v.is_finite() => Err(NON_FINITE_OUTPUT_ERR.to_string()),
        TagValue::F64(v) if !v.is_finite() => Err(NON_FINITE_OUTPUT_ERR.to_string()),
        _ => Ok(()),
    }
}

/// Errors raised when registering or validating a derived tag / secondary tag config rule.
#[derive(Debug, Error)]
pub enum DerivedTagError {
    #[error("validation error: {0}")]
    Validation(String),
    #[error("cycle detected: {0}")]
    CycleDetected(String),
    #[error("invalid json_path `{path}`: {reason}")]
    InvalidJsonPath { path: String, reason: String },
    #[error("invalid expression `{expr}`: {reason}")]
    InvalidExpression { expr: String, reason: String },
    #[error("tag engine error: {0}")]
    TagEngine(String),
}

/// Request payload for `POST /api/v1/derived-tags` and `POST /api/v1/tag-configs`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertDerivedTagRequest {
    pub id: String,
    pub source_path: String,
    #[serde(default)]
    pub target_path: Option<String>,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub unit: String,
    /// Extract a nested field or array element from a JSON-encoded String source tag
    /// (e.g. `"$.sensor.temp"`, `"sensor.temp"`, `"channels[0].value"`, `"data.metrics[2]"`).
    #[serde(default)]
    pub json_path: Option<String>,
    /// Extract a single boolean bit `(val >> bit_index) & 1 != 0` from integer PLC status words.
    #[serde(default)]
    pub bit_index: Option<u8>,
    /// Map discrete raw codes to engineering strings, numbers, or booleans
    /// (e.g. `{"0": "IDLE", "1": "RUNNING", "2": "FAULT"}`).
    #[serde(default)]
    pub value_map: Option<HashMap<String, serde_json::Value>>,
    #[serde(default = "default_scale")]
    pub scale: f64,
    #[serde(default)]
    pub offset: f64,
    #[serde(default)]
    pub clamp_min: Option<f64>,
    #[serde(default)]
    pub clamp_max: Option<f64>,
    /// Round numeric float outputs to N decimal places (accepts JSON alias `decimal_places`).
    #[serde(default, alias = "decimal_places")]
    pub round_decimals: Option<u32>,
    #[serde(default)]
    pub deadband: Option<f64>,
    /// Embedded Rhai expression receiving `x` and `value` in scope.
    #[serde(default)]
    pub expression: Option<String>,
    /// Optional explicit target data type override.
    #[serde(default, alias = "data_type")]
    pub target_data_type: Option<DataType>,
    #[serde(default = "default_true")]
    pub record_history: bool,
    #[serde(default)]
    pub sdt_deviation: Option<f64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_scale() -> f64 {
    1.0
}

fn default_true() -> bool {
    true
}

/// Public snapshot of a configured derived tag / secondary tag config rule plus execution stats.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DerivedTagView {
    pub id: String,
    pub source_path: String,
    pub source_tag_id: Option<TagId>,
    pub target_path: Option<String>,
    pub target_tag_id: Option<TagId>,
    pub alias: String,
    pub unit: String,
    pub json_path: Option<String>,
    pub bit_index: Option<u8>,
    pub value_map: Option<HashMap<String, serde_json::Value>>,
    pub scale: f64,
    pub offset: f64,
    pub clamp_min: Option<f64>,
    pub clamp_max: Option<f64>,
    pub round_decimals: Option<u32>,
    pub deadband: Option<f64>,
    pub expression: Option<String>,
    pub target_data_type: Option<DataType>,
    pub record_history: bool,
    pub sdt_deviation: Option<f64>,
    pub enabled: bool,
    pub eval_count: u64,
    pub filtered_count: u64,
    pub error_count: u64,
    pub last_output: Option<TagValue>,
    pub last_eval_ns: Option<i64>,
    pub last_error: Option<String>,
    pub updated_at_ms: i64,
}

/// In-place display/engineering metadata attached directly to an existing source tag.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TagMetadataOverride {
    pub alias: String,
    pub unit: String,
}

/// Request payload for `POST /api/v1/derived-tags/preview` dry-run evaluation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreviewDerivedTagRequest {
    /// Sample input value (JSON string, object, number, or bool). If omitted, reads current live value of `source_path`.
    #[serde(default, alias = "input", alias = "sample_input")]
    pub sample_value: Option<serde_json::Value>,
    /// Optional source tag path used as fallback input when `sample_value` is omitted.
    #[serde(default)]
    pub source_path: Option<String>,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub json_path: Option<String>,
    #[serde(default)]
    pub bit_index: Option<u8>,
    #[serde(default)]
    pub value_map: Option<HashMap<String, serde_json::Value>>,
    #[serde(default = "default_scale")]
    pub scale: f64,
    #[serde(default)]
    pub offset: f64,
    #[serde(default)]
    pub clamp_min: Option<f64>,
    #[serde(default)]
    pub clamp_max: Option<f64>,
    #[serde(default, alias = "decimal_places")]
    pub round_decimals: Option<u32>,
    #[serde(default)]
    pub expression: Option<String>,
    #[serde(default, alias = "data_type")]
    pub target_data_type: Option<DataType>,
}

/// Intermediate transformation result recorded per pipeline stage during dry-run preview.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreviewStageTrace {
    pub stage: String,
    pub value: TagValue,
    pub data_type: DataType,
}

/// Response returned by `POST /api/v1/derived-tags/preview`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PreviewDerivedTagResponse {
    pub ok: bool,
    pub input_value: TagValue,
    pub input_data_type: DataType,
    pub output_value: Option<TagValue>,
    pub output_data_type: Option<DataType>,
    pub unit: String,
    pub alias: String,
    pub stages: Vec<PreviewStageTrace>,
    pub error: Option<String>,
}

/// Parsed JSON path segment compiled once when a rule is registered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JsonPathSegment {
    Field(String),
    Index(usize),
}

/// Compile a JSON path expression such as `"$.readings.temp"`, `"channels[0].value"`,
/// `"data.metrics[2]"`, or `"$['sensor']['temp']"`.
pub fn compile_json_path(raw: &str) -> Result<Vec<JsonPathSegment>, DerivedTagError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DerivedTagError::InvalidJsonPath {
            path: raw.to_string(),
            reason: "json_path cannot be empty".to_string(),
        });
    }

    let mut rest = trimmed;
    if let Some(after_dollar) = rest.strip_prefix('$') {
        rest = after_dollar;
        if rest.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(after_dot) = rest.strip_prefix('.') {
            rest = after_dot;
        }
    }

    let mut segments = Vec::new();
    let chars: Vec<char> = rest.chars().collect();
    let mut i = 0usize;

    while i < chars.len() {
        if chars[i] == '.' {
            i += 1;
            if i >= chars.len() || chars[i] == '.' {
                return Err(DerivedTagError::InvalidJsonPath {
                    path: raw.to_string(),
                    reason: "unexpected empty field segment".to_string(),
                });
            }
            continue;
        }

        if chars[i] == '[' {
            i += 1;
            let start = i;
            if i < chars.len() && (chars[i] == '\'' || chars[i] == '"') {
                let quote = chars[i];
                i += 1;
                let key_start = i;
                while i < chars.len() && chars[i] != quote {
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(DerivedTagError::InvalidJsonPath {
                        path: raw.to_string(),
                        reason: "unterminated quoted bracket key".to_string(),
                    });
                }
                let key: String = chars[key_start..i].iter().collect();
                i += 1; // closing quote
                if i >= chars.len() || chars[i] != ']' {
                    return Err(DerivedTagError::InvalidJsonPath {
                        path: raw.to_string(),
                        reason: "expected `]` after quoted key".to_string(),
                    });
                }
                i += 1; // closing bracket
                segments.push(JsonPathSegment::Field(key));
            } else {
                while i < chars.len() && chars[i] != ']' {
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(DerivedTagError::InvalidJsonPath {
                        path: raw.to_string(),
                        reason: "unterminated `[` index".to_string(),
                    });
                }
                let idx_str: String = chars[start..i].iter().collect();
                let idx = idx_str.trim().parse::<usize>().map_err(|_| {
                    DerivedTagError::InvalidJsonPath {
                        path: raw.to_string(),
                        reason: format!("invalid array index `{idx_str}`"),
                    }
                })?;
                i += 1; // closing bracket
                segments.push(JsonPathSegment::Index(idx));
            }
            continue;
        }

        let start = i;
        while i < chars.len() && chars[i] != '.' && chars[i] != '[' {
            i += 1;
        }
        let field: String = chars[start..i].iter().collect();
        if field.is_empty() {
            return Err(DerivedTagError::InvalidJsonPath {
                path: raw.to_string(),
                reason: "empty field name".to_string(),
            });
        }
        segments.push(JsonPathSegment::Field(field));
    }

    Ok(segments)
}

/// Evaluate pre-compiled JSON path segments against a parsed `serde_json::Value`.
pub fn eval_json_path<'a>(
    root: &'a serde_json::Value,
    segments: &[JsonPathSegment],
) -> Option<&'a serde_json::Value> {
    let mut cur = root;
    for seg in segments {
        match seg {
            JsonPathSegment::Field(key) => cur = cur.get(key)?,
            JsonPathSegment::Index(idx) => cur = cur.get(*idx)?,
        }
    }
    Some(cur)
}

/// Convert a JSON value into a native `TagValue`.
pub fn json_value_to_tag_value(v: &serde_json::Value) -> TagValue {
    match v {
        serde_json::Value::Null => TagValue::Null,
        serde_json::Value::Bool(b) => TagValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                TagValue::I64(i)
            } else if let Some(u) = n.as_u64() {
                if let Ok(i) = i64::try_from(u) {
                    TagValue::I64(i)
                } else {
                    TagValue::F64(u as f64)
                }
            } else if let Some(f) = n.as_f64() {
                TagValue::F64(f)
            } else {
                TagValue::Null
            }
        }
        serde_json::Value::String(s) => TagValue::Str(Arc::from(s.as_str())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            TagValue::Str(Arc::from(v.to_string()))
        }
    }
}

fn round_f64(v: f64, decimals: u32) -> f64 {
    if !v.is_finite() {
        return v;
    }
    let d = decimals.min(MAX_ROUND_DECIMALS) as i32;
    let factor = 10_f64.powi(d);
    let rounded = (v * factor).round() / factor;
    if rounded == 0.0 {
        0.0
    } else {
        rounded
    }
}

fn infer_target_data_type(req: &UpsertDerivedTagRequest) -> DataType {
    if let Some(dt) = req.target_data_type {
        return dt;
    }
    if let Some(map) = &req.value_map {
        if let Some(sample) = map.values().next() {
            return json_value_to_tag_value(sample).data_type();
        }
    }
    if req.bit_index.is_some() && req.expression.is_none() {
        return DataType::Bool;
    }
    DataType::F64
}

struct CompiledRule {
    req: UpsertDerivedTagRequest,
    source_tag_id: Option<TagId>,
    target_tag_id: Option<TagId>,
    compiled_json_path: Option<Vec<JsonPathSegment>>,
    compiled_expr: Option<CompiledExpression>,
    eval_count: u64,
    filtered_count: u64,
    error_count: u64,
    last_output: Option<TagValue>,
    last_quality: Option<Quality>,
    last_eval_ns: Option<i64>,
    last_error: Option<String>,
    updated_at_ms: i64,
}

struct PipelineParams<'a> {
    json_path_raw: Option<&'a str>,
    compiled_json_path: Option<&'a [JsonPathSegment]>,
    bit_index: Option<u8>,
    value_map: Option<&'a HashMap<String, serde_json::Value>>,
    compiled_expr: Option<&'a CompiledExpression>,
    scale: f64,
    offset: f64,
    clamp_min: Option<f64>,
    clamp_max: Option<f64>,
    round_decimals: Option<u32>,
    target_data_type: Option<DataType>,
}

fn eval_pipeline_stages(
    params: &PipelineParams<'_>,
    expr_engine: &ExpressionEngine,
    input: &TagValue,
    mut trace: Option<&mut Vec<PreviewStageTrace>>,
) -> Result<TagValue, String> {
    let mut current = input.clone();

    // Stage 1a: JSON field/array extraction from String source tags
    if let Some(segments) = params.compiled_json_path {
        let raw_str = match &current {
            TagValue::Str(s) => s.as_ref(),
            other => {
                return Err(format!(
                    "json_path requires String source tag, got {:?}",
                    other.data_type()
                ))
            }
        };
        let parsed: serde_json::Value = serde_json::from_str(raw_str)
            .map_err(|e| format!("failed to parse JSON payload: {e}"))?;
        let extracted = eval_json_path(&parsed, segments).ok_or_else(|| {
            format!(
                "json_path `{}` did not match payload",
                params.json_path_raw.unwrap_or("")
            )
        })?;
        current = json_value_to_tag_value(extracted);
        if let Some(stages) = trace.as_deref_mut() {
            stages.push(PreviewStageTrace {
                stage: "json_path".to_string(),
                data_type: current.data_type(),
                value: current.clone(),
            });
        }
    }

    // Stage 1b: Bit extraction from integer PLC status word
    if let Some(bit) = params.bit_index {
        if bit >= 64 {
            return Err(format!("`bit_index` ({bit}) must be between 0 and 63"));
        }
        let raw_bits: u64 = match &current {
            TagValue::I32(v) => (*v as u32) as u64,
            TagValue::I64(v) => *v as u64,
            TagValue::Bool(b) => u64::from(*b),
            TagValue::F32(v) => {
                if !v.is_finite() {
                    return Err(NON_FINITE_OUTPUT_ERR.to_string());
                }
                (*v as i64) as u64
            }
            TagValue::F64(v) => {
                if !v.is_finite() {
                    return Err(NON_FINITE_OUTPUT_ERR.to_string());
                }
                (*v as i64) as u64
            }
            other => {
                return Err(format!(
                    "bit_index requires numeric source value, got {:?}",
                    other.data_type()
                ))
            }
        };
        current = TagValue::Bool(((raw_bits >> bit) & 1) != 0);
        if let Some(stages) = trace.as_deref_mut() {
            stages.push(PreviewStageTrace {
                stage: "bit_index".to_string(),
                data_type: current.data_type(),
                value: current.clone(),
            });
        }
    }

    // Stage 2: Discrete value_map lookup
    if let Some(map) = params.value_map {
        if let Some(mapped) = lookup_value_map(map, &current) {
            current = json_value_to_tag_value(mapped);
            if let Some(stages) = trace.as_deref_mut() {
                stages.push(PreviewStageTrace {
                    stage: "value_map".to_string(),
                    data_type: current.data_type(),
                    value: current.clone(),
                });
            }
        }
    }

    // Stage 3: Rhai expression OR linear scale * x + offset
    if let Some(compiled) = params.compiled_expr {
        match expr_engine.eval(compiled, &[("x", current.clone()), ("value", current.clone())]) {
            Ok(v) => current = v,
            Err(err) => {
                // Ergonomic fallback: if an integer tag is used in a float Rhai formula like `x * 1.8`,
                // retry once with `f64` promotion so engineers do not need `.to_float()`.
                if matches!(current, TagValue::I32(_) | TagValue::I64(_)) {
                    if let Some(f) = current.as_f64() {
                        let fv = TagValue::F64(f);
                        current = expr_engine
                            .eval(compiled, &[("x", fv.clone()), ("value", fv)])
                            .map_err(|e2| e2.to_string())?;
                    } else {
                        return Err(err.to_string());
                    }
                } else {
                    return Err(err.to_string());
                }
            }
        }
        ensure_finite(&current)?;
        if let Some(stages) = trace.as_deref_mut() {
            stages.push(PreviewStageTrace {
                stage: "expression".to_string(),
                data_type: current.data_type(),
                value: current.clone(),
            });
        }
    } else {
        let linear_active =
            (params.scale - 1.0).abs() > f64::EPSILON || params.offset.abs() > f64::EPSILON;
        if linear_active {
            let x = match &current {
                TagValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
                other => other.as_f64(),
            };
            if let Some(xv) = x {
                let candidate = xv * params.scale + params.offset;
                current = TagValue::F64(candidate);
                ensure_finite(&current)?;
                if let Some(stages) = trace.as_deref_mut() {
                    stages.push(PreviewStageTrace {
                        stage: "linear".to_string(),
                        data_type: current.data_type(),
                        value: current.clone(),
                    });
                }
            }
        }
    }

    // Guard non-finite inputs before clamping (`f64::NAN.max(lo)` would otherwise mask NaN).
    ensure_finite(&current)?;

    // Stage 4: Clamping
    if params.clamp_min.is_some() || params.clamp_max.is_some() {
        if let Some(mut v) = current.as_f64() {
            if let Some(lo) = params.clamp_min {
                v = v.max(lo);
            }
            if let Some(hi) = params.clamp_max {
                v = v.min(hi);
            }
            current = TagValue::F64(v);
            ensure_finite(&current)?;
            if let Some(stages) = trace.as_deref_mut() {
                stages.push(PreviewStageTrace {
                    stage: "clamp".to_string(),
                    data_type: current.data_type(),
                    value: current.clone(),
                });
            }
        }
    }

    // Stage 5: Round decimals
    if let Some(decimals) = params.round_decimals {
        if let Some(v) = current.as_f64() {
            current = TagValue::F64(round_f64(v, decimals));
            ensure_finite(&current)?;
            if let Some(stages) = trace.as_deref_mut() {
                stages.push(PreviewStageTrace {
                    stage: "round_decimals".to_string(),
                    data_type: current.data_type(),
                    value: current.clone(),
                });
            }
        }
    }

    // Stage 5b: Explicit target_data_type coercion (if configured)
    if let Some(target_dt) = params.target_data_type {
        current = coerce_tag_value(&current, target_dt)?;
        ensure_finite(&current)?;
        if let Some(stages) = trace.as_deref_mut() {
            stages.push(PreviewStageTrace {
                stage: "coerce".to_string(),
                data_type: current.data_type(),
                value: current.clone(),
            });
        }
    }

    ensure_finite(&current)?;
    Ok(current)
}

impl CompiledRule {
    fn to_view(&self) -> DerivedTagView {
        DerivedTagView {
            id: self.req.id.clone(),
            source_path: self.req.source_path.clone(),
            source_tag_id: self.source_tag_id,
            target_path: self.req.target_path.clone(),
            target_tag_id: self.target_tag_id,
            alias: self.req.alias.clone(),
            unit: self.req.unit.clone(),
            json_path: self.req.json_path.clone(),
            bit_index: self.req.bit_index,
            value_map: self.req.value_map.clone(),
            scale: self.req.scale,
            offset: self.req.offset,
            clamp_min: self.req.clamp_min,
            clamp_max: self.req.clamp_max,
            round_decimals: self.req.round_decimals,
            deadband: self.req.deadband,
            expression: self.req.expression.clone(),
            target_data_type: self.req.target_data_type,
            record_history: self.req.record_history,
            sdt_deviation: self.req.sdt_deviation,
            enabled: self.req.enabled,
            eval_count: self.eval_count,
            filtered_count: self.filtered_count,
            error_count: self.error_count,
            last_output: self.last_output.clone(),
            last_eval_ns: self.last_eval_ns,
            last_error: self.last_error.clone(),
            updated_at_ms: self.updated_at_ms,
        }
    }

    fn eval_pipeline(
        &self,
        expr_engine: &ExpressionEngine,
        input: &TagValue,
    ) -> Result<TagValue, String> {
        let params = PipelineParams {
            json_path_raw: self.req.json_path.as_deref(),
            compiled_json_path: self.compiled_json_path.as_deref(),
            bit_index: self.req.bit_index,
            value_map: self.req.value_map.as_ref(),
            compiled_expr: self.compiled_expr.as_ref(),
            scale: self.req.scale,
            offset: self.req.offset,
            clamp_min: self.req.clamp_min,
            clamp_max: self.req.clamp_max,
            round_decimals: self.req.round_decimals,
            target_data_type: self.req.target_data_type,
        };
        eval_pipeline_stages(&params, expr_engine, input, None)
    }

    fn passes_deadband(&self, candidate: &TagValue, quality: Quality) -> bool {
        let Some(db) = self.req.deadband else {
            return true;
        };
        if db <= 0.0 {
            return true;
        }
        let (Some(prev), Some(prev_q)) = (&self.last_output, self.last_quality) else {
            return true;
        };
        if prev_q != quality {
            return true;
        }
        match (candidate.as_f64(), prev.as_f64()) {
            (Some(new_f), Some(old_f)) => (new_f - old_f).abs() >= db,
            _ => candidate != prev,
        }
    }
}

fn lookup_value_map<'a>(
    map: &'a HashMap<String, serde_json::Value>,
    val: &TagValue,
) -> Option<&'a serde_json::Value> {
    match val {
        TagValue::Bool(true) => map
            .get("true")
            .or_else(|| map.get("1"))
            .or_else(|| map.get("*")),
        TagValue::Bool(false) => map
            .get("false")
            .or_else(|| map.get("0"))
            .or_else(|| map.get("*")),
        TagValue::I32(n) => map.get(&n.to_string()).or_else(|| map.get("*")),
        TagValue::I64(n) => map.get(&n.to_string()).or_else(|| map.get("*")),
        TagValue::F32(f) => {
            if f.is_finite() && f.fract() == 0.0 {
                map.get(&(*f as i64).to_string())
                    .or_else(|| map.get(&f.to_string()))
                    .or_else(|| map.get("*"))
            } else {
                map.get(&f.to_string()).or_else(|| map.get("*"))
            }
        }
        TagValue::F64(f) => {
            if f.is_finite() && f.fract() == 0.0 {
                map.get(&(*f as i64).to_string())
                    .or_else(|| map.get(&f.to_string()))
                    .or_else(|| map.get("*"))
            } else {
                map.get(&f.to_string()).or_else(|| map.get("*"))
            }
        }
        TagValue::Str(s) => map.get(s.as_ref()).or_else(|| map.get("*")),
        TagValue::Null => map.get("null").or_else(|| map.get("*")),
    }
}

#[derive(Default)]
struct EngineInner {
    rules: FxHashMap<String, CompiledRule>,
    by_source_id: FxHashMap<TagId, Vec<String>>,
    unresolved_by_source_path: FxHashMap<String, Vec<String>>,
    in_place_overrides: FxHashMap<TagId, TagMetadataOverride>,
}

impl EngineInner {
    fn rebuild_indices(&mut self) {
        self.by_source_id.clear();
        self.unresolved_by_source_path.clear();
        self.in_place_overrides.clear();

        for (id, rule) in &self.rules {
            if !rule.req.enabled {
                continue;
            }
            if let Some(tgt_id) = rule.target_tag_id {
                if !rule.req.alias.is_empty() || !rule.req.unit.is_empty() {
                    self.in_place_overrides.insert(
                        tgt_id,
                        TagMetadataOverride {
                            alias: rule.req.alias.clone(),
                            unit: rule.req.unit.clone(),
                        },
                    );
                }
                if let Some(src_id) = rule.source_tag_id {
                    self.by_source_id
                        .entry(src_id)
                        .or_default()
                        .push(id.clone());
                } else {
                    self.unresolved_by_source_path
                        .entry(rule.req.source_path.clone())
                        .or_default()
                        .push(id.clone());
                }
            } else if let Some(src_id) = rule.source_tag_id {
                self.in_place_overrides.insert(
                    src_id,
                    TagMetadataOverride {
                        alias: rule.req.alias.clone(),
                        unit: rule.req.unit.clone(),
                    },
                );
            }
        }
    }

    /// Check whether inserting `source_path -> target_path` introduces a cycle or exceeds max depth.
    fn validate_acyclic(
        &self,
        rule_id: &str,
        source_path: &str,
        target_path: &str,
    ) -> Result<(), DerivedTagError> {
        if source_path == target_path {
            return Err(DerivedTagError::CycleDetected(format!(
                "source_path and target_path cannot be identical (`{source_path}`)"
            )));
        }

        // Build adjacency map `src -> [targets]` including the proposed edge.
        let mut adj: FxHashMap<&str, Vec<&str>> = FxHashMap::default();
        for (existing_id, rule) in &self.rules {
            if existing_id == rule_id || !rule.req.enabled {
                continue;
            }
            if let Some(tp) = rule.req.target_path.as_deref().filter(|s| !s.is_empty()) {
                adj.entry(rule.req.source_path.as_str())
                    .or_default()
                    .push(tp);
            }
        }
        adj.entry(source_path).or_default().push(target_path);

        // DFS from target_path: if we can reach source_path, we have a cycle.
        let mut stack: Vec<(&str, usize)> = vec![(target_path, 1)];
        let mut visited: FxHashSet<&str> = FxHashSet::default();
        while let Some((node, depth)) = stack.pop() {
            if node == source_path {
                return Err(DerivedTagError::CycleDetected(format!(
                    "derived rule `{source_path}` -> `{target_path}` forms a cyclic dependency"
                )));
            }
            if depth > MAX_DAG_DEPTH {
                return Err(DerivedTagError::CycleDetected(format!(
                    "derived tag chain depth exceeds safety limit ({MAX_DAG_DEPTH})"
                )));
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(nexts) = adj.get(node) {
                for &nxt in nexts {
                    stack.push((nxt, depth + 1));
                }
            }
        }
        Ok(())
    }
}

/// Real-time evaluator and rule registry for Derived Tags & Secondary Tag Configurations.
pub struct DerivedTagEngine {
    expr_engine: ExpressionEngine,
    inner: RwLock<EngineInner>,
}

impl Default for DerivedTagEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl DerivedTagEngine {
    pub fn new() -> Self {
        Self {
            expr_engine: ExpressionEngine::new(),
            inner: RwLock::new(EngineInner::default()),
        }
    }

    /// Hot-register or update a derived tag / secondary tag config rule without restarting drivers.
    pub fn upsert_rule(
        &self,
        req: UpsertDerivedTagRequest,
        tag_engine: &TagEngine,
        memory_registry: &MemoryTagRegistry,
        historian: Option<&HistorianPipeline>,
    ) -> Result<DerivedTagView, DerivedTagError> {
        self.upsert_rule_with_hub(req, tag_engine, memory_registry, historian, None)
    }

    /// Hot-register or update a derived tag rule and notify `SubscriptionHub` before initial write
    /// so pending/wildcard WebSocket subscribers receive even the very first derived delta frame.
    pub fn upsert_rule_with_hub(
        &self,
        mut req: UpsertDerivedTagRequest,
        tag_engine: &TagEngine,
        memory_registry: &MemoryTagRegistry,
        historian: Option<&HistorianPipeline>,
        subscription_hub: Option<&SubscriptionHub>,
    ) -> Result<DerivedTagView, DerivedTagError> {
        req.id = req.id.trim().to_string();
        req.source_path = req.source_path.trim().to_string();
        req.target_path = req
            .target_path
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if req.id.is_empty() {
            return Err(DerivedTagError::Validation("rule `id` cannot be empty".into()));
        }
        if req.source_path.is_empty() {
            return Err(DerivedTagError::Validation(
                "`source_path` cannot be empty".into(),
            ));
        }
        validate_rule_params(
            req.bit_index,
            req.round_decimals,
            req.scale,
            req.offset,
            req.clamp_min,
            req.clamp_max,
            req.deadband,
            req.sdt_deviation,
        )?;

        let compiled_json_path = match req.json_path.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(jp) => Some(compile_json_path(jp)?),
            None => None,
        };

        let compiled_expr = match req.expression.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(expr_src) => Some(self.expr_engine.compile(expr_src).map_err(|e| {
                DerivedTagError::InvalidExpression {
                    expr: expr_src.to_string(),
                    reason: e.to_string(),
                }
            })?),
            None => None,
        };

        // Cycle check for derived rules
        if let Some(tp) = req.target_path.as_deref() {
            let guard = self.inner.read();
            guard.validate_acyclic(&req.id, &req.source_path, tp)?;
        }

        let source_tag_id = tag_engine.lookup(&req.source_path);
        let mut target_tag_id: Option<TagId> = None;

        if let Some(tp) = req.target_path.as_deref() {
            let target_dt = infer_target_data_type(&req);
            let (tid, _is_new) = tag_engine
                .register_derived_tag(tp, target_dt, req.record_history)
                .map_err(|e| DerivedTagError::TagEngine(e.to_string()))?;
            target_tag_id = Some(tid);

            let desc = if !req.alias.is_empty() {
                req.alias.clone()
            } else {
                format!("Derived from {} (rule {})", req.source_path, req.id)
            };
            memory_registry.upsert(
                tid,
                tp.to_string(),
                TagKind::Derived,
                target_dt,
                req.alias.clone(),
                req.unit.clone(),
                desc,
                req.record_history,
                req.sdt_deviation,
            );
            if let Some(hub) = subscription_hub {
                hub.notify_tag_registered(tid, tp);
            }
            if let (Some(dev), Some(hist)) = (req.sdt_deviation, historian) {
                hist.configure_tag_sdt(
                    tid,
                    SdtConfig {
                        comp_dev: dev,
                        ..SdtConfig::default()
                    },
                );
            }
        } else {
            // In-place override on source_path
            if let Some(src_id) = source_tag_id {
                let (db_mode, db_val) = match req.deadband {
                    Some(db) if db > 0.0 => (Some(DeadbandMode::Absolute), Some(db as f32)),
                    Some(_) => (Some(DeadbandMode::None), Some(0.0)),
                    None => (None, None),
                };
                tag_engine
                    .update_tag_meta(src_id, db_mode, db_val, Some(req.record_history))
                    .map_err(|e| DerivedTagError::TagEngine(e.to_string()))?;
                if let (Some(dev), Some(hist)) = (req.sdt_deviation, historian) {
                    hist.configure_tag_sdt(
                        src_id,
                        SdtConfig {
                            comp_dev: dev,
                            ..SdtConfig::default()
                        },
                    );
                }
            }
        }

        // Preserve rule execution if source already has an initialized value
        let mut rule = CompiledRule {
            req: req.clone(),
            source_tag_id,
            target_tag_id,
            compiled_json_path,
            compiled_expr,
            eval_count: 0,
            filtered_count: 0,
            error_count: 0,
            last_output: None,
            last_quality: None,
            last_eval_ns: None,
            last_error: None,
            updated_at_ms: Utc::now().timestamp_millis(),
        };

        // If derived & enabled & source already initialized, perform immediate initial evaluation
        let mut initial_write: Option<(TagId, TagValue, i64, Quality)> = None;
        if rule.req.enabled {
            if let (Some(src_id), Some(tgt_id)) = (rule.source_tag_id, rule.target_tag_id) {
                if tag_engine.is_initialized(src_id) {
                    if let Some(vtq) = tag_engine.read(src_id) {
                        match rule.eval_pipeline(&self.expr_engine, &vtq.value) {
                            Ok(val) => {
                                rule.eval_count += 1;
                                rule.last_output = Some(val.clone());
                                rule.last_quality = Some(vtq.quality);
                                rule.last_eval_ns = Some(vtq.timestamp_ns);
                                rule.last_error = None;
                                initial_write = Some((tgt_id, val, vtq.timestamp_ns, vtq.quality));
                            }
                            Err(err) => {
                                rule.error_count += 1;
                                rule.last_error = Some(err);
                            }
                        }
                    }
                }
            }
        }

        let view = rule.to_view();
        {
            let mut inner = self.inner.write();
            inner.rules.insert(req.id.clone(), rule);
            inner.rebuild_indices();
        }

        // Write outside the `DerivedTagEngine` write lock to avoid lock inversion with COV bridge.
        if let Some((tgt_id, val, ts, q)) = initial_write {
            let _ = tag_engine.write_value(tgt_id, &val, ts, q);
            memory_registry.record_write(tgt_id);
        }

        Ok(view)
    }

    /// Delete a secondary tag config / derived rule by `id`.
    pub fn delete_rule(&self, id: &str) -> Option<DerivedTagView> {
        let mut inner = self.inner.write();
        let removed = inner.rules.remove(id)?;
        inner.rebuild_indices();
        Some(removed.to_view())
    }

    /// List all configured rules with live execution statistics.
    pub fn list_rules(&self) -> Vec<DerivedTagView> {
        let inner = self.inner.read();
        let mut out: Vec<DerivedTagView> = inner.rules.values().map(CompiledRule::to_view).collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Snapshot the deterministic list of [`UpsertDerivedTagRequest`] rules for state persistence.
    pub fn list_rule_requests(&self) -> Vec<UpsertDerivedTagRequest> {
        let inner = self.inner.read();
        let mut out: Vec<UpsertDerivedTagRequest> =
            inner.rules.values().map(|r| r.req.clone()).collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Re-resolve any rules whose `source_path` was created after rule registration (e.g. chained
    /// derived rules restored on startup) and evaluate initial outputs where sources are ready.
    pub fn resolve_and_evaluate_pending(
        &self,
        tag_engine: &TagEngine,
        memory_registry: &MemoryTagRegistry,
    ) {
        for _pass in 0..MAX_DAG_DEPTH {
            let mut pending_writes: Vec<(TagId, TagValue, i64, Quality)> = Vec::new();
            {
                let mut inner = self.inner.write();
                let mut newly_resolved = false;
                for rule in inner.rules.values_mut() {
                    if rule.source_tag_id.is_none() {
                        if let Some(id) = tag_engine.lookup(&rule.req.source_path) {
                            rule.source_tag_id = Some(id);
                            newly_resolved = true;
                        }
                    }
                }
                if newly_resolved {
                    inner.rebuild_indices();
                }

                for rule in inner.rules.values_mut() {
                    if !rule.req.enabled || rule.eval_count > 0 {
                        continue;
                    }
                    let (Some(src_id), Some(tgt_id)) = (rule.source_tag_id, rule.target_tag_id)
                    else {
                        continue;
                    };
                    if !tag_engine.is_initialized(src_id) {
                        continue;
                    }
                    if let Some(vtq) = tag_engine.read(src_id) {
                        match rule.eval_pipeline(&self.expr_engine, &vtq.value) {
                            Ok(val) => {
                                rule.eval_count = rule.eval_count.saturating_add(1);
                                rule.last_output = Some(val.clone());
                                rule.last_quality = Some(vtq.quality);
                                rule.last_eval_ns = Some(vtq.timestamp_ns);
                                rule.last_error = None;
                                pending_writes.push((tgt_id, val, vtq.timestamp_ns, vtq.quality));
                            }
                            Err(err) => {
                                rule.error_count = rule.error_count.saturating_add(1);
                                rule.last_error = Some(err);
                            }
                        }
                    }
                }
            }

            if pending_writes.is_empty() {
                break;
            }
            for (tgt_id, val, ts, q) in pending_writes {
                if tag_engine.write_value(tgt_id, &val, ts, q).is_ok() {
                    memory_registry.record_write(tgt_id);
                }
            }
        }
    }

    pub fn rule_count(&self) -> usize {
        self.inner.read().rules.len()
    }

    /// Retrieve optional display/engineering metadata (`alias`, `unit`) attached to a tag
    /// (both in-place overrides on source tags and derived target tag metadata).
    pub fn in_place_override(&self, tag_id: TagId) -> Option<TagMetadataOverride> {
        self.inner.read().in_place_overrides.get(&tag_id).cloned()
    }

    /// Dry-run a derived tag transformation pipeline against a sample input value (or live
    /// `source_path` value) without persisting any rule or mutating `TagEngine`.
    pub fn preview_rule(
        &self,
        req: PreviewDerivedTagRequest,
        tag_engine: &TagEngine,
    ) -> Result<PreviewDerivedTagResponse, DerivedTagError> {
        validate_rule_params(
            req.bit_index,
            req.round_decimals,
            req.scale,
            req.offset,
            req.clamp_min,
            req.clamp_max,
            None,
            None,
        )?;

        let input_value = if let Some(sample) = &req.sample_value {
            json_value_to_tag_value(sample)
        } else if let Some(sp) = req.source_path.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            match tag_engine.read_by_path(sp) {
                Some(vtq) => vtq.value,
                None => {
                    return Err(DerivedTagError::Validation(format!(
                        "source_path `{sp}` was not found or has no initialized value; pass `sample_value` to preview"
                    )));
                }
            }
        } else {
            return Err(DerivedTagError::Validation(
                "either `sample_value` or an initialized `source_path` is required for preview"
                    .into(),
            ));
        };

        let input_data_type = input_value.data_type();
        let make_err = |msg: String| {
            Ok(PreviewDerivedTagResponse {
                ok: false,
                input_value: input_value.clone(),
                input_data_type,
                output_value: None,
                output_data_type: None,
                unit: req.unit.clone(),
                alias: req.alias.clone(),
                stages: Vec::new(),
                error: Some(msg),
            })
        };

        let compiled_json_path = match req
            .json_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(jp) => match compile_json_path(jp) {
                Ok(segs) => Some(segs),
                Err(err) => return make_err(err.to_string()),
            },
            None => None,
        };

        let compiled_expr = match req
            .expression
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(expr_src) => match self.expr_engine.compile(expr_src) {
                Ok(compiled) => Some(compiled),
                Err(err) => return make_err(format!("invalid expression `{expr_src}`: {err}")),
            },
            None => None,
        };

        let params = PipelineParams {
            json_path_raw: req.json_path.as_deref(),
            compiled_json_path: compiled_json_path.as_deref(),
            bit_index: req.bit_index,
            value_map: req.value_map.as_ref(),
            compiled_expr: compiled_expr.as_ref(),
            scale: req.scale,
            offset: req.offset,
            clamp_min: req.clamp_min,
            clamp_max: req.clamp_max,
            round_decimals: req.round_decimals,
            target_data_type: req.target_data_type,
        };

        let mut stages = Vec::new();
        match eval_pipeline_stages(&params, &self.expr_engine, &input_value, Some(&mut stages)) {
            Ok(out) => Ok(PreviewDerivedTagResponse {
                ok: true,
                input_value,
                input_data_type,
                output_data_type: Some(out.data_type()),
                output_value: Some(out),
                unit: req.unit,
                alias: req.alias,
                stages,
                error: None,
            }),
            Err(err) => Ok(PreviewDerivedTagResponse {
                ok: false,
                input_value,
                input_data_type,
                output_value: None,
                output_data_type: None,
                unit: req.unit,
                alias: req.alias,
                stages,
                error: Some(err),
            }),
        }
    }

    /// Evaluate all enabled derived tag rules triggered by a batch of `CovEvent`s.
    ///
    /// Writes resulting values back into `TagEngine` (outside locks), which automatically
    /// emits downstream COV events to Binary WS subscribers and the Historian WAL.
    pub fn evaluate_cov_batch(
        &self,
        events: &[CovEvent],
        tag_engine: &TagEngine,
        memory_registry: &MemoryTagRegistry,
    ) -> usize {
        if events.is_empty() {
            return 0;
        }

        // Fast-path check before acquiring write lock
        {
            let inner = self.inner.read();
            if inner.by_source_id.is_empty() && inner.unresolved_by_source_path.is_empty() {
                return 0;
            }
        }

        let mut pending_writes: Vec<(TagId, TagValue, i64, Quality)> = Vec::new();

        {
            let mut inner = self.inner.write();

            // Lazily resolve any rules whose source_path was created dynamically after rule upsert.
            if !inner.unresolved_by_source_path.is_empty() {
                let mut newly_resolved = false;
                for rule in inner.rules.values_mut() {
                    if rule.source_tag_id.is_none() {
                        if let Some(id) = tag_engine.lookup(&rule.req.source_path) {
                            rule.source_tag_id = Some(id);
                            newly_resolved = true;
                        }
                    }
                }
                if newly_resolved {
                    inner.rebuild_indices();
                }
            }

            for ev in events {
                let Some(rule_ids) = inner.by_source_id.get(&ev.tag_id).cloned() else {
                    continue;
                };

                // Reconstruct full TagValue (reading string side-table if DataType::Str)
                let src_val = if ev.data_type == DataType::Str {
                    match tag_engine.read(ev.tag_id) {
                        Some(vtq) => vtq.value,
                        None => continue,
                    }
                } else {
                    TagValue::from_scalar_bits(ev.data_type, ev.value_bits)
                };

                for rid in rule_ids {
                    let Some(rule) = inner.rules.get_mut(&rid) else {
                        continue;
                    };
                    if !rule.req.enabled {
                        continue;
                    }
                    let Some(target_id) = rule.target_tag_id else {
                        continue;
                    };

                    match rule.eval_pipeline(&self.expr_engine, &src_val) {
                        Ok(out_val) => {
                            if !rule.passes_deadband(&out_val, ev.quality) {
                                rule.filtered_count = rule.filtered_count.saturating_add(1);
                                continue;
                            }
                            rule.eval_count = rule.eval_count.saturating_add(1);
                            rule.last_output = Some(out_val.clone());
                            rule.last_quality = Some(ev.quality);
                            rule.last_eval_ns = Some(ev.timestamp_ns);
                            rule.last_error = None;
                            pending_writes.push((target_id, out_val, ev.timestamp_ns, ev.quality));
                        }
                        Err(err) => {
                            rule.error_count = rule.error_count.saturating_add(1);
                            rule.last_error = Some(err);
                        }
                    }
                }
            }
        }

        let mut emitted = 0usize;
        for (target_id, val, ts, q) in pending_writes {
            if tag_engine.write_value(target_id, &val, ts, q).is_ok() {
                memory_registry.record_write(target_id);
                emitted += 1;
            }
        }
        emitted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_path_compiler_and_evaluator_handles_nested_fields_and_arrays() {
        let payload: serde_json::Value = serde_json::json!({
            "device": "OVEN1",
            "readings": {
                "temp": 188.4567,
                "ok": true
            },
            "channels": [
                { "value": 62.5432 },
                { "value": 41.2 }
            ],
            "data": {
                "metrics": [10, 20, 30.987]
            }
        });

        let s1 = compile_json_path("$.readings.temp").unwrap();
        assert_eq!(eval_json_path(&payload, &s1), Some(&serde_json::json!(188.4567)));

        let s2 = compile_json_path("readings.ok").unwrap();
        assert_eq!(eval_json_path(&payload, &s2), Some(&serde_json::json!(true)));

        let s3 = compile_json_path("channels[0].value").unwrap();
        assert_eq!(eval_json_path(&payload, &s3), Some(&serde_json::json!(62.5432)));

        let s4 = compile_json_path("$.data.metrics[2]").unwrap();
        assert_eq!(eval_json_path(&payload, &s4), Some(&serde_json::json!(30.987)));

        let s5 = compile_json_path("$['readings']['temp']").unwrap();
        assert_eq!(eval_json_path(&payload, &s5), Some(&serde_json::json!(188.4567)));

        assert!(compile_json_path("").is_err());
        assert!(compile_json_path("channels[abc].value").is_err());
        assert!(compile_json_path("channels[0").is_err());
    }

    #[test]
    fn rounding_matches_engineering_expectations() {
        assert_eq!(round_f64(188.45678, 2), 188.46);
        assert_eq!(round_f64(24.149, 1), 24.1);
        assert_eq!(round_f64(188.4567, 2), 188.46);
        assert_eq!(round_f64(-0.0001, 2), 0.0);
    }

    #[test]
    fn rejects_direct_and_transitive_cycles() {
        let te = TagEngine::new();
        let mem = MemoryTagRegistry::new();
        let eng = DerivedTagEngine::new();

        // Direct self-loop A -> A
        let self_loop = UpsertDerivedTagRequest {
            id: "self".into(),
            source_path: "A".into(),
            target_path: Some("A".into()),
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: None,
            expression: None,
            target_data_type: None,
            record_history: true,
            sdt_deviation: None,
            enabled: true,
        };
        assert!(matches!(
            eng.upsert_rule(self_loop, &te, &mem, None),
            Err(DerivedTagError::CycleDetected(_))
        ));

        // A -> B ok
        let ab = UpsertDerivedTagRequest {
            id: "ab".into(),
            source_path: "A".into(),
            target_path: Some("B".into()),
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: None,
            expression: None,
            target_data_type: None,
            record_history: true,
            sdt_deviation: None,
            enabled: true,
        };
        eng.upsert_rule(ab, &te, &mem, None).unwrap();

        // B -> C ok
        let bc = UpsertDerivedTagRequest {
            id: "bc".into(),
            source_path: "B".into(),
            target_path: Some("C".into()),
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: None,
            expression: None,
            target_data_type: None,
            record_history: true,
            sdt_deviation: None,
            enabled: true,
        };
        eng.upsert_rule(bc, &te, &mem, None).unwrap();

        // C -> A cycle rejected!
        let ca = UpsertDerivedTagRequest {
            id: "ca".into(),
            source_path: "C".into(),
            target_path: Some("A".into()),
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: None,
            expression: None,
            target_data_type: None,
            record_history: true,
            sdt_deviation: None,
            enabled: true,
        };
        assert!(matches!(
            eng.upsert_rule(ca, &te, &mem, None),
            Err(DerivedTagError::CycleDetected(_))
        ));
    }

    #[test]
    fn preview_rule_evaluates_full_pipeline_and_reports_errors_cleanly() {
        let te = TagEngine::new();
        let eng = DerivedTagEngine::new();

        // 1. JSON extract + linear scale/offset + round_decimals
        let res = eng
            .preview_rule(
                PreviewDerivedTagRequest {
                    sample_value: Some(serde_json::json!({"readings": {"temp": 100.1234}})),
                    source_path: None,
                    alias: "炉温华氏".into(),
                    unit: "°F".into(),
                    json_path: Some("$.readings.temp".into()),
                    bit_index: None,
                    value_map: None,
                    scale: 1.8,
                    offset: 32.0,
                    clamp_min: None,
                    clamp_max: None,
                    round_decimals: Some(2),
                    expression: None,
                    target_data_type: None,
                },
                &te,
            )
            .unwrap();
        assert!(res.ok);
        assert_eq!(res.output_value, Some(TagValue::F64(212.22)));
        assert_eq!(res.stages.len(), 3);

        // 2. bit_index + value_map
        let mut vmap = HashMap::new();
        vmap.insert("true".into(), serde_json::json!("FAULT"));
        vmap.insert("false".into(), serde_json::json!("OK"));
        let res_bit = eng
            .preview_rule(
                PreviewDerivedTagRequest {
                    sample_value: Some(serde_json::json!(0b0100)),
                    source_path: None,
                    alias: String::new(),
                    unit: String::new(),
                    json_path: None,
                    bit_index: Some(2),
                    value_map: Some(vmap),
                    scale: 1.0,
                    offset: 0.0,
                    clamp_min: None,
                    clamp_max: None,
                    round_decimals: None,
                    expression: None,
                    target_data_type: None,
                },
                &te,
            )
            .unwrap();
        assert!(res_bit.ok);
        assert_eq!(res_bit.output_value, Some(TagValue::Str(Arc::from("FAULT"))));

        // 3. Rhai expression + clamp
        let res_expr = eng
            .preview_rule(
                PreviewDerivedTagRequest {
                    sample_value: Some(serde_json::json!(200.0)),
                    source_path: None,
                    alias: String::new(),
                    unit: String::new(),
                    json_path: None,
                    bit_index: None,
                    value_map: None,
                    scale: 1.0,
                    offset: 0.0,
                    clamp_min: Some(0.0),
                    clamp_max: Some(100.0),
                    round_decimals: Some(1),
                    expression: Some("x * 0.75".into()),
                    target_data_type: None,
                },
                &te,
            )
            .unwrap();
        assert!(res_expr.ok);
        assert_eq!(res_expr.output_value, Some(TagValue::F64(100.0)));

        // 4. Unmatched json_path returns ok=false with error message
        let res_err = eng
            .preview_rule(
                PreviewDerivedTagRequest {
                    sample_value: Some(serde_json::json!(r#"{"a":1}"#)),
                    source_path: None,
                    alias: String::new(),
                    unit: String::new(),
                    json_path: Some("$.missing.field".into()),
                    bit_index: None,
                    value_map: None,
                    scale: 1.0,
                    offset: 0.0,
                    clamp_min: None,
                    clamp_max: None,
                    round_decimals: None,
                    expression: None,
                    target_data_type: None,
                },
                &te,
            )
            .unwrap();
        assert!(!res_err.ok);
        assert!(res_err.error.is_some());
    }

    fn base_upsert(id: &str, src: &str, tgt: &str) -> UpsertDerivedTagRequest {
        UpsertDerivedTagRequest {
            id: id.into(),
            source_path: src.into(),
            target_path: Some(tgt.into()),
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            deadband: None,
            expression: None,
            target_data_type: None,
            record_history: true,
            sdt_deviation: None,
            enabled: true,
        }
    }

    fn base_preview(val: serde_json::Value) -> PreviewDerivedTagRequest {
        PreviewDerivedTagRequest {
            sample_value: Some(val),
            source_path: None,
            alias: String::new(),
            unit: String::new(),
            json_path: None,
            bit_index: None,
            value_map: None,
            scale: 1.0,
            offset: 0.0,
            clamp_min: None,
            clamp_max: None,
            round_decimals: None,
            expression: None,
            target_data_type: None,
        }
    }

    #[test]
    fn rejects_invalid_numeric_bit_and_rounding_guardrails_on_upsert_and_preview() {
        let te = TagEngine::new();
        let mem = MemoryTagRegistry::new();
        let eng = DerivedTagEngine::new();

        // bit_index >= 64 rejected on upsert & preview
        let mut r_bit = base_upsert("bad_bit", "Src", "Tgt");
        r_bit.bit_index = Some(64);
        assert!(matches!(
            eng.upsert_rule(r_bit, &te, &mem, None),
            Err(DerivedTagError::Validation(_))
        ));
        let mut p_bit = base_preview(serde_json::json!(1));
        p_bit.bit_index = Some(64);
        assert!(matches!(
            eng.preview_rule(p_bit, &te),
            Err(DerivedTagError::Validation(_))
        ));

        // round_decimals > 12 rejected on upsert & preview
        let mut r_dec = base_upsert("bad_dec", "Src", "Tgt");
        r_dec.round_decimals = Some(13);
        assert!(matches!(
            eng.upsert_rule(r_dec, &te, &mem, None),
            Err(DerivedTagError::Validation(_))
        ));
        let mut p_dec = base_preview(serde_json::json!(1.23));
        p_dec.round_decimals = Some(99);
        assert!(matches!(
            eng.preview_rule(p_dec, &te),
            Err(DerivedTagError::Validation(_))
        ));

        // clamp_min > clamp_max rejected on upsert & preview
        let mut r_clamp = base_upsert("bad_clamp", "Src", "Tgt");
        r_clamp.clamp_min = Some(100.0);
        r_clamp.clamp_max = Some(50.0);
        assert!(matches!(
            eng.upsert_rule(r_clamp, &te, &mem, None),
            Err(DerivedTagError::Validation(_))
        ));
        let mut p_clamp = base_preview(serde_json::json!(75.0));
        p_clamp.clamp_min = Some(100.0);
        p_clamp.clamp_max = Some(50.0);
        assert!(matches!(
            eng.preview_rule(p_clamp, &te),
            Err(DerivedTagError::Validation(_))
        ));

        // Non-finite scale / offset / clamp_min / clamp_max / deadband rejected
        for mut req in [
            {
                let mut r = base_upsert("nan_scale", "Src", "Tgt");
                r.scale = f64::NAN;
                r
            },
            {
                let mut r = base_upsert("inf_offset", "Src", "Tgt");
                r.offset = f64::INFINITY;
                r
            },
            {
                let mut r = base_upsert("nan_cmin", "Src", "Tgt");
                r.clamp_min = Some(f64::NAN);
                r
            },
            {
                let mut r = base_upsert("inf_cmax", "Src", "Tgt");
                r.clamp_max = Some(f64::NEG_INFINITY);
                r
            },
            {
                let mut r = base_upsert("nan_db", "Src", "Tgt");
                r.deadband = Some(f64::NAN);
                r
            },
            {
                let mut r = base_upsert("neg_db", "Src", "Tgt");
                r.deadband = Some(-1.0);
                r
            },
        ] {
            assert!(
                matches!(
                    eng.upsert_rule(req.clone(), &te, &mem, None),
                    Err(DerivedTagError::Validation(_))
                ),
                "expected Validation error for rule {}",
                req.id
            );
            req.id.push_str("_p");
        }

        let mut p_inf = base_preview(serde_json::json!(1.0));
        p_inf.scale = f64::INFINITY;
        assert!(matches!(
            eng.preview_rule(p_inf, &te),
            Err(DerivedTagError::Validation(_))
        ));
    }

    #[test]
    fn guards_nan_infinity_rhai_and_malformed_json_without_poisoning_tag_engine() {
        let te = TagEngine::new();
        let mem = MemoryTagRegistry::new();
        let eng = DerivedTagEngine::new();

        let src_num = te
            .register_tag(&suremimi_tag_engine::TagRegistration::simple(
                "Src/Num",
                DataType::F64,
            ))
            .unwrap();
        let src_json = te
            .register_tag(&suremimi_tag_engine::TagRegistration::simple(
                "Src/Json",
                DataType::Str,
            ))
            .unwrap();

        // 1. Rhai division-by-zero (`x / 0.0` -> Infinity; `0.0 / 0.0` -> NaN)
        let mut r_div0 = base_upsert("div_zero_guard", "Src/Num", "Tgt/SafeDiv");
        r_div0.expression = Some("if x > 0.0 { x * 2.0 } else { x / 0.0 }".into());
        eng.upsert_rule(r_div0, &te, &mem, None).unwrap();

        // Valid write -> writes 20.0
        let ev_ok = CovEvent {
            value_bits: 10.0_f64.to_bits(),
            timestamp_ns: 1_000,
            tag_id: src_num,
            quality: Quality::GOOD,
            data_type: DataType::F64,
            _reserved: 0,
        };
        assert_eq!(eng.evaluate_cov_batch(&[ev_ok], &te, &mem), 1);
        assert_eq!(
            te.read_by_path("Tgt/SafeDiv").unwrap().value,
            TagValue::F64(20.0)
        );

        // Zero write -> `0.0 / 0.0` produces NaN -> MUST NOT write NaN to TagEngine!
        let ev_nan = CovEvent {
            value_bits: 0.0_f64.to_bits(),
            timestamp_ns: 2_000,
            tag_id: src_num,
            quality: Quality::GOOD,
            data_type: DataType::F64,
            _reserved: 0,
        };
        assert_eq!(eng.evaluate_cov_batch(&[ev_nan], &te, &mem), 0);
        // Previous valid value 20.0 is preserved intact!
        assert_eq!(
            te.read_by_path("Tgt/SafeDiv").unwrap().value,
            TagValue::F64(20.0)
        );
        let div_view = eng
            .list_rules()
            .into_iter()
            .find(|r| r.id == "div_zero_guard")
            .unwrap();
        assert_eq!(div_view.error_count, 1);
        assert_eq!(
            div_view.last_error.as_deref(),
            Some("non-finite numeric output (NaN/Infinity)")
        );

        // Negative write -> `-5.0 / 0.0` produces -Infinity -> also blocked!
        let ev_inf = CovEvent {
            value_bits: (-5.0_f64).to_bits(),
            timestamp_ns: 3_000,
            tag_id: src_num,
            quality: Quality::GOOD,
            data_type: DataType::F64,
            _reserved: 0,
        };
        assert_eq!(eng.evaluate_cov_batch(&[ev_inf], &te, &mem), 0);
        assert_eq!(
            te.read_by_path("Tgt/SafeDiv").unwrap().value,
            TagValue::F64(20.0)
        );

        // 2. Malformed / non-JSON string into json_path rule keeps previous valid state cleanly
        let mut r_json = base_upsert("json_guard", "Src/Json", "Tgt/JsonTemp");
        r_json.json_path = Some("$.temp".into());
        eng.upsert_rule(r_json, &te, &mem, None).unwrap();

        te.write_string(src_json, Arc::from(r#"{"temp": 42.5}"#), 4_000, Quality::GOOD)
            .unwrap();
        let ev_j1 = CovEvent {
            value_bits: 0,
            timestamp_ns: 4_000,
            tag_id: src_json,
            quality: Quality::GOOD,
            data_type: DataType::Str,
            _reserved: 0,
        };
        assert_eq!(eng.evaluate_cov_batch(&[ev_j1], &te, &mem), 1);
        assert_eq!(
            te.read_by_path("Tgt/JsonTemp").unwrap().value,
            TagValue::F64(42.5)
        );

        // Feed malformed non-JSON string
        te.write_string(src_json, Arc::from("NOT_JSON{{{broken"), 5_000, Quality::GOOD)
            .unwrap();
        let ev_j2 = CovEvent {
            value_bits: 0,
            timestamp_ns: 5_000,
            tag_id: src_json,
            quality: Quality::GOOD,
            data_type: DataType::Str,
            _reserved: 0,
        };
        assert_eq!(eng.evaluate_cov_batch(&[ev_j2], &te, &mem), 0);
        // Previous valid value 42.5 preserved; error_count incremented
        assert_eq!(
            te.read_by_path("Tgt/JsonTemp").unwrap().value,
            TagValue::F64(42.5)
        );
        let j_view = eng
            .list_rules()
            .into_iter()
            .find(|r| r.id == "json_guard")
            .unwrap();
        assert_eq!(j_view.error_count, 1);
        assert!(j_view.last_error.as_deref().unwrap().contains("parse JSON"));
    }
}
