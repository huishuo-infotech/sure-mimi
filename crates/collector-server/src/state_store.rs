//! Atomic JSON state persistence (`mimi-state.json`) for SureMimi collector runtime state.
//!
//! Persists dynamically declared Memory Tags (definition + latest value), Derived Tag /
//! Secondary Tag Configuration rules, and applied SureCore sync revisions using atomic
//! `.tmp` + `sync_data` + `fs::rename` writes so restarts never lose user-configured state.

use crate::derived::UpsertDerivedTagRequest;
use crate::drivers::DynamicDriverSpec;
use crate::scripts::PersistedScriptMeta;
use chrono::Utc;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use suremimi_core_types::{
    DataType, DeadbandMode, HistoryPolicyOverride, Quality, RuntimeConfig, ScanClassConfig,
    TagValue,
};
use tracing::warn;

const SCHEMA_VERSION: u32 = 1;

fn default_schema_version() -> u32 {
    SCHEMA_VERSION
}

fn default_true() -> bool {
    true
}

/// Alias for persisted derived tag / secondary tag configuration rules.
pub type DerivedTagRule = UpsertDerivedTagRequest;

/// Persisted definition and latest value snapshot of a dynamically declared script Memory Tag.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MemoryTagDefinition {
    pub path: String,
    pub data_type: DataType,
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
    #[serde(default)]
    pub latest_value: Option<TagValue>,
    #[serde(default)]
    pub latest_quality: Option<Quality>,
    #[serde(default)]
    pub latest_timestamp_ns: Option<i64>,
}

/// Persisted record of the latest applied SureCore control-plane sync manifest per scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppliedSyncRevision {
    pub scope: String,
    pub manifest_revision: serde_json::Value,
    #[serde(default)]
    pub sync_id: String,
    pub applied_at_ms: i64,
}

/// Policy governing whether a SureMimi node inherits factory-wide Historian / MQTT defaults
/// from SureCore Config Server (`GET /api/v1/platform/config/runtime?service=suremimi`) or
/// uses node-local explicit settings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeControlPolicy {
    #[serde(default = "default_true")]
    pub inherit_core_historian: bool,
    #[serde(default = "default_true")]
    pub inherit_core_mqtt: bool,
}

impl Default for RuntimeControlPolicy {
    fn default() -> Self {
        Self {
            inherit_core_historian: true,
            inherit_core_mqtt: true,
        }
    }
}

/// Persisted per-tag runtime configuration override (applied dynamically via `PATCH /api/v1/tags/config`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TagRuntimePatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub history_tags: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sdt_deviation: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadband_mode: Option<DeadbandMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadband_value: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_policy: Option<HistoryPolicyOverride>,
}

/// Complete durable runtime state stored in `{state_dir}/mimi-state.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PersistedState {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub updated_at_ms: i64,
    #[serde(default)]
    pub memory_tags: Vec<MemoryTagDefinition>,
    #[serde(default)]
    pub derived_rules: Vec<DerivedTagRule>,
    #[serde(default)]
    pub applied_revisions: BTreeMap<String, AppliedSyncRevision>,
    #[serde(default)]
    pub drivers: Vec<DynamicDriverSpec>,
    #[serde(default)]
    pub scripts: Vec<PersistedScriptMeta>,
    /// Unified Equipment Ontology YAML definitions (`id -> *.ontology.yaml`).
    #[serde(default)]
    pub ontology_types: BTreeMap<String, String>,
    /// Node-local declarative runtime overrides managed via `PUT /api/v1/runtime/config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_override: Option<RuntimeConfig>,
    /// Core Config Server inheritance policy.
    #[serde(default)]
    pub runtime_policy: RuntimeControlPolicy,
    /// Visual/YAML-managed multi-framing TCP protocol channels (`tcp_protocols.yaml`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp_protocols_yaml: Option<String>,
    /// Global scan classes managed via `PUT /api/v1/scan-classes`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scan_classes: Vec<ScanClassConfig>,
    /// Per-tag history / deadband / routing overrides managed via `PATCH /api/v1/tags/config`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tag_config_overrides: BTreeMap<String, TagRuntimePatch>,
}

impl Default for PersistedState {
    fn default() -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            updated_at_ms: 0,
            memory_tags: Vec::new(),
            derived_rules: Vec::new(),
            applied_revisions: BTreeMap::new(),
            drivers: Vec::new(),
            scripts: Vec::new(),
            ontology_types: BTreeMap::new(),
            runtime_override: None,
            runtime_policy: RuntimeControlPolicy::default(),
            tcp_protocols_yaml: None,
            scan_classes: Vec::new(),
            tag_config_overrides: BTreeMap::new(),
        }
    }
}

/// Summary returned after restoring persisted state into a fresh `CollectorState`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RestoreSummary {
    pub memory_tags_restored: usize,
    pub derived_rules_restored: usize,
    pub sync_scopes_restored: usize,
    pub drivers_restored: usize,
    #[serde(default)]
    pub scripts_restored: usize,
    #[serde(default)]
    pub ontology_types_restored: usize,
    pub recovered_from_corrupt: bool,
}

/// Thread-safe atomic JSON store backed by a single file (e.g. `{wal_dir}/mimi-state.json`).
pub struct MimiStateStore {
    path: PathBuf,
    io_lock: Mutex<()>,
}

impl MimiStateStore {
    /// Construct a new store targeting `path` (creates parent directories on first save).
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            io_lock: Mutex::new(()),
        }
    }

    /// Return the target state file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Load persisted state from disk, returning an empty [`PersistedState`] when the file does not exist yet.
    pub fn load(&self) -> io::Result<PersistedState> {
        let _guard = self.io_lock.lock();
        if !self.path.exists() {
            return Ok(PersistedState::default());
        }
        let raw = fs::read_to_string(&self.path)?;
        if raw.trim().is_empty() {
            return Ok(PersistedState::default());
        }
        serde_json::from_str::<PersistedState>(&raw).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("failed to parse {}: {err}", self.path.display()),
            )
        })
    }

    /// Load persisted state from disk, automatically quarantining a corrupt or truncated JSON
    /// file to `<path>.corrupt.<ts_ms>` and booting cleanly with empty default state instead of
    /// crash-looping.
    ///
    /// Returns `(state, Some(quarantined_path))` when recovery occurred, or `(state, None)` on a
    /// normal load or missing/empty file.
    pub fn load_or_recover(&self) -> (PersistedState, Option<PathBuf>) {
        let _guard = self.io_lock.lock();
        if !self.path.exists() {
            return (PersistedState::default(), None);
        }

        let parse_err = match fs::read_to_string(&self.path) {
            Ok(raw) => {
                if raw.trim().is_empty() {
                    return (PersistedState::default(), None);
                }
                match serde_json::from_str::<PersistedState>(&raw) {
                    Ok(state) => return (state, None),
                    Err(err) => format!("invalid JSON: {err}"),
                }
            }
            Err(err) => format!("unreadable state file: {err}"),
        };

        let mut ts_ms = Utc::now().timestamp_millis();
        let quarantine_path = loop {
            let mut os = self.path.as_os_str().to_os_string();
            os.push(format!(".corrupt.{ts_ms}"));
            let candidate = PathBuf::from(os);
            if !candidate.exists() {
                break candidate;
            }
            ts_ms += 1;
        };

        match fs::rename(&self.path, &quarantine_path) {
            Ok(()) => {
                warn!(
                    path = %self.path.display(),
                    quarantine = %quarantine_path.display(),
                    reason = %parse_err,
                    "corrupt SureMimi state file quarantined; booting with clean default state"
                );
                (PersistedState::default(), Some(quarantine_path))
            }
            Err(rename_err) => {
                warn!(
                    path = %self.path.display(),
                    reason = %parse_err,
                    %rename_err,
                    "corrupt SureMimi state file detected but rename failed; booting with clean default state"
                );
                (PersistedState::default(), None)
            }
        }
    }

    /// Atomically persist `state` to disk via sibling `.tmp` file + `sync_data()` + `fs::rename()`.
    pub fn save(&self, state: &PersistedState) -> io::Result<()> {
        let _guard = self.io_lock.lock();
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let mut stamped = state.clone();
        stamped.schema_version = SCHEMA_VERSION;
        stamped.updated_at_ms = Utc::now().timestamp_millis();

        let bytes = serde_json::to_vec_pretty(&stamped).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("failed to serialize persisted state: {err}"),
            )
        })?;

        let mut tmp_os = self.path.as_os_str().to_os_string();
        tmp_os.push(".tmp");
        let tmp_path = PathBuf::from(tmp_os);

        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)?;
            file.write_all(&bytes)?;
            file.sync_data()?;
        }

        fs::rename(&tmp_path, &self.path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static STORE_TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_state_path(label: &str) -> PathBuf {
        let n = STORE_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir()
            .join(format!("suremimi-state-test-{label}-{}-{n}", std::process::id()))
            .join("mimi-state.json")
    }

    #[test]
    fn missing_file_loads_default_and_atomic_save_roundtrips() {
        let path = temp_state_path("roundtrip");
        let store = MimiStateStore::new(&path);

        let empty = store.load().unwrap();
        assert!(empty.memory_tags.is_empty());
        assert!(empty.derived_rules.is_empty());
        assert!(empty.applied_revisions.is_empty());

        let mut state = PersistedState::default();
        state.memory_tags.push(MemoryTagDefinition {
            path: "Virtual/KPI/Yield".into(),
            data_type: DataType::F64,
            alias: "良率".into(),
            unit: "%".into(),
            description: "Shift yield".into(),
            record_history: true,
            sdt_deviation: Some(0.05),
            latest_value: Some(TagValue::F64(99.25)),
            latest_quality: Some(Quality::GOOD),
            latest_timestamp_ns: Some(1_700_000_000_000_000_000),
        });
        state.applied_revisions.insert(
            "tags".into(),
            AppliedSyncRevision {
                scope: "tags".into(),
                manifest_revision: serde_json::json!("rev-42"),
                sync_id: "sync-001".into(),
                applied_at_ms: 1_700_000_000_000,
            },
        );

        store.save(&state).unwrap();
        assert!(path.exists());
        assert!(!PathBuf::from(format!("{}.tmp", path.display())).exists());

        let reloaded = store.load().unwrap();
        assert_eq!(reloaded.memory_tags, state.memory_tags);
        assert_eq!(reloaded.applied_revisions, state.applied_revisions);
        assert!(reloaded.updated_at_ms > 0);

        let _ = fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn corrupt_or_truncated_state_file_is_quarantined_and_recovers_cleanly() {
        let path = temp_state_path("corrupt-recovery");
        fs::create_dir_all(path.parent().unwrap()).unwrap();

        // 1. Truncated JSON payload -> auto-quarantined to mimi-state.json.corrupt.<ts_ms>
        fs::write(&path, r#"{"schema_version": 1, "memory_tags": [{"path": "broken"#).unwrap();
        let store = MimiStateStore::new(&path);

        assert!(store.load().is_err(), "strict load() should report parse error");
        let (recovered, quarantine_opt) = store.load_or_recover();
        assert_eq!(recovered, PersistedState::default());
        let quarantined = quarantine_opt.expect("expected corrupt file to be quarantined");
        assert!(quarantined.exists());
        assert!(quarantined
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("mimi-state.json.corrupt."));
        assert!(!path.exists(), "original corrupt path should have been moved away");

        // 2. Non-UTF8 binary garbage also quarantines cleanly without panicking
        fs::write(&path, [0xFFu8, 0xFE, 0x00, 0x80]).unwrap();
        let (recovered_bin, quarantine_bin) = store.load_or_recover();
        assert_eq!(recovered_bin, PersistedState::default());
        assert!(quarantine_bin.is_some());
        assert!(!path.exists());

        // 3. Backwards-compatible legacy JSON without `drivers` field loads cleanly
        fs::write(
            &path,
            r#"{"schema_version":1,"updated_at_ms":123,"memory_tags":[],"derived_rules":[],"applied_revisions":{}}"#,
        )
        .unwrap();
        let (legacy, q_none) = store.load_or_recover();
        assert!(q_none.is_none());
        assert!(legacy.drivers.is_empty());

        let _ = fs::remove_dir_all(path.parent().unwrap());
    }
}
