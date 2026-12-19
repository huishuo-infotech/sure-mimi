//! Script Memory Tag registry, value coercion helpers, and quality parsing.

use chrono::Utc;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use suremimi_core_types::{DataType, Quality, TagId, TagValue};

/// Classification of a tag inside SureMimi.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TagKind {
    Device,
    Memory,
    Derived,
}

impl TagKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Device => "device",
            Self::Memory => "memory",
            Self::Derived => "derived",
        }
    }
}

/// Request payload for `POST /api/v1/memory-tags`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeclareMemoryTagRequest {
    pub path: String,
    #[serde(default = "default_f64")]
    pub data_type: DataType,
    #[serde(default)]
    pub initial_value: Option<serde_json::Value>,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub unit: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub record_history: bool,
    #[serde(default)]
    pub sdt_deviation: Option<f64>,
}

fn default_f64() -> DataType {
    DataType::F64
}

fn default_true() -> bool {
    true
}

/// Flexible quality input accepted by REST write endpoints (`"Good"`, `"Uncertain"`, `"Bad"`, or raw `u16`).
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum QualityInput {
    Name(String),
    Code(u16),
}

impl QualityInput {
    pub fn to_quality(&self) -> Result<Quality, String> {
        match self {
            Self::Code(code) => Ok(Quality(*code)),
            Self::Name(s) => match s.trim().to_ascii_lowercase().as_str() {
                "good" => Ok(Quality::GOOD),
                "good_local_override" | "good(localoverride)" | "local_override" => {
                    Ok(Quality::GOOD_LOCAL_OVERRIDE)
                }
                "uncertain" => Ok(Quality::UNCERTAIN),
                "uncertain_initial" | "uncertain(initial)" => Ok(Quality::UNCERTAIN_INITIAL),
                "uncertain_last_usable" | "uncertain(lastusable)" => {
                    Ok(Quality::UNCERTAIN_LAST_USABLE)
                }
                "bad" => Ok(Quality::BAD),
                "bad_comm_failure" | "bad(commfailure)" => Ok(Quality::BAD_COMM_FAILURE),
                "bad_config_error" | "bad(configerror)" => Ok(Quality::BAD_CONFIG_ERROR),
                "bad_stale" | "bad(stale)" => Ok(Quality::BAD_STALE),
                "bad_type_mismatch" | "bad(typemismatch)" => Ok(Quality::BAD_TYPE_MISMATCH),
                other => {
                    if let Some(hex) = other.strip_prefix("0x") {
                        u16::from_str_radix(hex, 16)
                            .map(Quality)
                            .map_err(|_| format!("invalid quality value `{s}`"))
                    } else {
                        other
                            .parse::<u16>()
                            .map(Quality)
                            .map_err(|_| format!("invalid quality value `{s}`"))
                    }
                }
            },
        }
    }
}

/// Single item for `POST /api/v1/memory-tags/write`.
#[derive(Clone, Debug, Deserialize)]
pub struct SingleMemoryWrite {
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

/// Supports both single `{ "path", "value", ... }` and batch `{ "writes": [...] }`.
#[derive(Clone, Debug, Deserialize)]
#[serde(untagged)]
pub enum MemoryWriteRequest {
    Batch { writes: Vec<SingleMemoryWrite> },
    Single(SingleMemoryWrite),
}

/// Metadata record tracked for every active virtual Memory or Derived tag.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MemoryTagMeta {
    pub tag_id: TagId,
    pub path: String,
    pub kind: TagKind,
    pub data_type: DataType,
    #[serde(default)]
    pub alias: String,
    pub unit: String,
    pub description: String,
    pub record_history: bool,
    pub sdt_deviation: Option<f64>,
    pub disabled: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub write_count: u64,
}

/// Coerce a raw `serde_json::Value` into a strongly typed `TagValue` without losing f64 precision.
pub fn coerce_json_value(val: &serde_json::Value, target: DataType) -> Result<TagValue, String> {
    let tv = match val {
        serde_json::Value::Null => TagValue::Null,
        serde_json::Value::Bool(b) => TagValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                TagValue::I64(i)
            } else if let Some(f) = n.as_f64() {
                TagValue::F64(f)
            } else {
                return Err(format!("unsupported JSON number `{n}`"));
            }
        }
        serde_json::Value::String(s) => TagValue::Str(Arc::from(s.as_str())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            if target == DataType::Str {
                return Ok(TagValue::Str(Arc::from(val.to_string())));
            }
            return Err(format!("cannot coerce JSON object/array to {target:?}"));
        }
    };
    coerce_tag_value(&tv, target)
}

/// Coerce a JSON-decoded `TagValue` to match a tag's declared [`DataType`].
pub fn coerce_tag_value(val: &TagValue, target: DataType) -> Result<TagValue, String> {
    if matches!(val, TagValue::Null) {
        return Ok(TagValue::Null);
    }
    match target {
        DataType::Null => Ok(TagValue::Null),
        DataType::Bool => match val {
            TagValue::Bool(b) => Ok(TagValue::Bool(*b)),
            TagValue::I32(n) => Ok(TagValue::Bool(*n != 0)),
            TagValue::I64(n) => Ok(TagValue::Bool(*n != 0)),
            TagValue::F32(f) => Ok(TagValue::Bool(*f != 0.0)),
            TagValue::F64(f) => Ok(TagValue::Bool(*f != 0.0)),
            TagValue::Str(s) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "on" | "yes" => Ok(TagValue::Bool(true)),
                "false" | "0" | "off" | "no" => Ok(TagValue::Bool(false)),
                _ => Err(format!("cannot coerce string `{s}` to bool")),
            },
            TagValue::Null => Ok(TagValue::Null),
        },
        DataType::I32 => match val {
            TagValue::I32(n) => Ok(TagValue::I32(*n)),
            TagValue::I64(n) => i32::try_from(*n)
                .map(TagValue::I32)
                .map_err(|_| format!("integer {n} out of i32 range")),
            TagValue::F32(f) => {
                if !f.is_finite() {
                    return Err("cannot coerce non-finite float to i32".to_string());
                }
                Ok(TagValue::I32(*f as i32))
            }
            TagValue::F64(f) => {
                if !f.is_finite() {
                    return Err("cannot coerce non-finite float to i32".to_string());
                }
                Ok(TagValue::I32(*f as i32))
            }
            TagValue::Bool(b) => Ok(TagValue::I32(i32::from(*b))),
            TagValue::Str(s) => s
                .trim()
                .parse::<i32>()
                .map(TagValue::I32)
                .map_err(|_| format!("cannot coerce string `{s}` to i32")),
            TagValue::Null => Ok(TagValue::Null),
        },
        DataType::I64 => match val {
            TagValue::I32(n) => Ok(TagValue::I64(i64::from(*n))),
            TagValue::I64(n) => Ok(TagValue::I64(*n)),
            TagValue::F32(f) => {
                if !f.is_finite() {
                    return Err("cannot coerce non-finite float to i64".to_string());
                }
                Ok(TagValue::I64(*f as i64))
            }
            TagValue::F64(f) => {
                if !f.is_finite() {
                    return Err("cannot coerce non-finite float to i64".to_string());
                }
                Ok(TagValue::I64(*f as i64))
            }
            TagValue::Bool(b) => Ok(TagValue::I64(i64::from(*b))),
            TagValue::Str(s) => s
                .trim()
                .parse::<i64>()
                .map(TagValue::I64)
                .map_err(|_| format!("cannot coerce string `{s}` to i64")),
            TagValue::Null => Ok(TagValue::Null),
        },
        DataType::F32 => match val {
            TagValue::F32(f) => {
                if !f.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F32(*f))
            }
            TagValue::F64(f) => {
                let narrowed = *f as f32;
                if !f.is_finite() || !narrowed.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F32(narrowed))
            }
            TagValue::I32(n) => Ok(TagValue::F32(*n as f32)),
            TagValue::I64(n) => Ok(TagValue::F32(*n as f32)),
            TagValue::Bool(b) => Ok(TagValue::F32(if *b { 1.0 } else { 0.0 })),
            TagValue::Str(s) => {
                let parsed = s
                    .trim()
                    .parse::<f32>()
                    .map_err(|_| format!("cannot coerce string `{s}` to f32"))?;
                if !parsed.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F32(parsed))
            }
            TagValue::Null => Ok(TagValue::Null),
        },
        DataType::F64 => match val {
            TagValue::F64(f) => {
                if !f.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F64(*f))
            }
            TagValue::F32(f) => {
                if !f.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F64(f64::from(*f)))
            }
            TagValue::I32(n) => Ok(TagValue::F64(f64::from(*n))),
            TagValue::I64(n) => Ok(TagValue::F64(*n as f64)),
            TagValue::Bool(b) => Ok(TagValue::F64(if *b { 1.0 } else { 0.0 })),
            TagValue::Str(s) => {
                let parsed = s
                    .trim()
                    .parse::<f64>()
                    .map_err(|_| format!("cannot coerce string `{s}` to f64"))?;
                if !parsed.is_finite() {
                    return Err("non-finite numeric output (NaN/Infinity)".to_string());
                }
                Ok(TagValue::F64(parsed))
            }
            TagValue::Null => Ok(TagValue::Null),
        },
        DataType::Str => match val {
            TagValue::Str(s) => Ok(TagValue::Str(Arc::clone(s))),
            TagValue::Bool(b) => Ok(TagValue::Str(Arc::from(b.to_string()))),
            TagValue::I32(n) => Ok(TagValue::Str(Arc::from(n.to_string()))),
            TagValue::I64(n) => Ok(TagValue::Str(Arc::from(n.to_string()))),
            TagValue::F32(f) => Ok(TagValue::Str(Arc::from(f.to_string()))),
            TagValue::F64(f) => Ok(TagValue::Str(Arc::from(f.to_string()))),
            TagValue::Null => Ok(TagValue::Null),
        },
    }
}

#[derive(Default)]
struct RegistryInner {
    by_id: FxHashMap<TagId, MemoryTagMeta>,
    by_path: FxHashMap<String, TagId>,
}

/// Thread-safe registry tracking all virtual script Memory Tags and Derived Tags.
pub struct MemoryTagRegistry {
    inner: RwLock<RegistryInner>,
}

impl Default for MemoryTagRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryTagRegistry {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(RegistryInner::default()),
        }
    }

    /// Upsert metadata for a memory or derived tag (re-enables if previously disabled).
    #[allow(clippy::too_many_arguments)]
    pub fn upsert(
        &self,
        tag_id: TagId,
        path: String,
        kind: TagKind,
        data_type: DataType,
        alias: String,
        unit: String,
        description: String,
        record_history: bool,
        sdt_deviation: Option<f64>,
    ) -> MemoryTagMeta {
        let now = Utc::now().timestamp_millis();
        let mut inner = self.inner.write();
        inner.by_path.insert(path.clone(), tag_id);
        let entry = inner.by_id.entry(tag_id).or_insert_with(|| MemoryTagMeta {
            tag_id,
            path: path.clone(),
            kind,
            data_type,
            alias: alias.clone(),
            unit: unit.clone(),
            description: description.clone(),
            record_history,
            sdt_deviation,
            disabled: false,
            created_at_ms: now,
            updated_at_ms: now,
            write_count: 0,
        });
        entry.path = path;
        entry.kind = kind;
        entry.data_type = data_type;
        entry.alias = alias;
        entry.unit = unit;
        entry.description = description;
        entry.record_history = record_history;
        entry.sdt_deviation = sdt_deviation;
        entry.disabled = false;
        entry.updated_at_ms = now;
        entry.clone()
    }

    pub fn get_by_id(&self, tag_id: TagId) -> Option<MemoryTagMeta> {
        self.inner.read().by_id.get(&tag_id).cloned()
    }

    pub fn get_by_path(&self, path: &str) -> Option<MemoryTagMeta> {
        let inner = self.inner.read();
        let id = inner.by_path.get(path)?;
        inner.by_id.get(id).cloned()
    }

    pub fn kind_of(&self, tag_id: TagId) -> TagKind {
        self.inner
            .read()
            .by_id
            .get(&tag_id)
            .filter(|m| !m.disabled)
            .map(|m| m.kind)
            .unwrap_or(TagKind::Device)
    }

    pub fn record_write(&self, tag_id: TagId) {
        let mut inner = self.inner.write();
        if let Some(meta) = inner.by_id.get_mut(&tag_id) {
            meta.write_count = meta.write_count.saturating_add(1);
            meta.updated_at_ms = Utc::now().timestamp_millis();
        }
    }

    /// Disable/remove a memory tag by `TagId`. Returns the previous metadata if it existed and was active.
    pub fn disable_by_id(&self, tag_id: TagId) -> Option<MemoryTagMeta> {
        let mut inner = self.inner.write();
        let meta = inner.by_id.get_mut(&tag_id)?;
        if meta.disabled {
            return None;
        }
        meta.disabled = true;
        meta.record_history = false;
        meta.updated_at_ms = Utc::now().timestamp_millis();
        Some(meta.clone())
    }

    /// Disable/remove a memory tag by `path`.
    pub fn disable_by_path(&self, path: &str) -> Option<MemoryTagMeta> {
        let id = { self.inner.read().by_path.get(path).copied() }?;
        self.disable_by_id(id)
    }

    /// List all active virtual tags, optionally filtered by `TagKind`.
    pub fn list_active(&self, filter: Option<TagKind>) -> Vec<MemoryTagMeta> {
        let inner = self.inner.read();
        let mut items: Vec<MemoryTagMeta> = inner
            .by_id
            .values()
            .filter(|m| !m.disabled && filter.map(|k| m.kind == k).unwrap_or(true))
            .cloned()
            .collect();
        items.sort_by_key(|m| m.tag_id.raw());
        items
    }

    /// Return `(memory_count, derived_count)` for active virtual tags.
    pub fn counts(&self) -> (usize, usize) {
        let inner = self.inner.read();
        let mut mem = 0usize;
        let mut der = 0usize;
        for m in inner.by_id.values() {
            if m.disabled {
                continue;
            }
            match m.kind {
                TagKind::Memory => mem += 1,
                TagKind::Derived => der += 1,
                TagKind::Device => {}
            }
        }
        (mem, der)
    }

    /// Return the number of disabled virtual tags (used to keep browse pagination accurate).
    pub fn disabled_count(&self) -> usize {
        self.inner
            .read()
            .by_id
            .values()
            .filter(|m| m.disabled)
            .count()
    }
}
