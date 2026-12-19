//! Cross-Platform Managed Python 3.11+ Sidecar Script Engine supervisor,
//! script persistence (`{scripts_dir}/{id}.py` + `PersistedScriptMeta`),
//! cross-engine Rust + Python derived-tag DAG cycle checker, origin/depth loop breaker,
//! and Loopback Worker WebSocket multiplexer (`/ws/v1/worker`).

use crate::binary_proto::{
    ENTRY_LEN, FRAME_TYPE_TAG_DELTA_BATCH, FRAME_TYPE_TAG_STRING_DELTA_BATCH, HEADER_LEN, MAGIC,
    PROTOCOL_VERSION, STRING_ENTRY_HEADER_LEN,
};
use crate::derived::DerivedTagEngine;
use crate::state::CollectorState;
use axum::extract::ws::{Message, WebSocket};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use parking_lot::{Mutex, RwLock};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use suremimi_core_types::{Quality, TagId, TagValue};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

/// Maximum permitted recursive script trigger depth (`> 4` rejected with `409 Conflict`).
pub const MAX_SCRIPT_TRIGGER_DEPTH: u8 = 4;

/// Bounded per-script ring buffer capacity for runtime logs & tracebacks.
pub const SCRIPT_LOG_CAPACITY: usize = 200;

const DEFAULT_SCRIPT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_DRY_RUN_TIMEOUT_MS: u64 = 3_000;
const DEFAULT_GOOD_QUALITY: u16 = 192;
const WORKER_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const WORKER_GRACEFUL_STOP_TIMEOUT: Duration = Duration::from_millis(500);
const WORKER_BACKOFF_MIN_SECS: u64 = 1;
const WORKER_BACKOFF_MAX_SECS: u64 = 15;

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    DEFAULT_SCRIPT_TIMEOUT_MS
}

fn default_dry_run_timeout_ms() -> u64 {
    DEFAULT_DRY_RUN_TIMEOUT_MS
}

fn default_good_quality() -> u16 {
    DEFAULT_GOOD_QUALITY
}

fn default_version() -> u64 {
    1
}

// ---------------------------------------------------------------------------
// Frozen Wire Contracts (STRICTLY snake_case JSON)
// ---------------------------------------------------------------------------

/// Event backpressure dispatch mode for hosted Python scripts.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScriptMode {
    #[default]
    Coalesce,
    Queue,
}

/// Runtime lifecycle state of an individual hosted Python script.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScriptRunState {
    Running,
    Disabled,
    Faulted,
    #[default]
    PendingWorker,
}

/// Lifecycle state of the managed Python sidecar worker process.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRunState {
    Connected,
    Starting,
    Restarting,
    Disabled,
    #[default]
    Unavailable,
    Crashed,
}

/// Declared `@derived_tag` dependency edge (`sources -> target`) extracted statically or reported live.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeclaredDerivedSpec {
    pub sources: Vec<String>,
    pub target: String,
}

/// One structured log or traceback entry emitted by a hosted Python script.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ScriptLogEntry {
    pub timestamp_ms: i64,
    pub level: String,
    pub message: String,
}

/// Request payload for `POST /api/v1/scripts`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpsertScriptRequest {
    #[serde(default)]
    pub id: Option<String>,
    pub name: String,
    pub code: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub mode: ScriptMode,
}

/// Live status & metadata snapshot of a hosted Python script.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScriptStatusView {
    pub id: String,
    pub name: String,
    pub description: String,
    pub code: String,
    pub enabled: bool,
    pub version: u64,
    pub timeout_ms: u64,
    pub mode: ScriptMode,
    pub state: ScriptRunState,
    pub trigger_summary: String,
    pub declared_memory_tags: Vec<String>,
    pub declared_derived_tags: Vec<DeclaredDerivedSpec>,
    pub runs: u64,
    pub errors: u64,
    pub queue_dropped: u64,
    pub p95_ms: f64,
    pub last_run_ms: Option<i64>,
    pub last_error: Option<String>,
    pub updated_at_ms: i64,
}

/// Live status snapshot of the managed Python sidecar worker process.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerStatusView {
    pub state: WorkerRunState,
    pub pid: Option<u32>,
    pub python_bin: Option<String>,
    pub python_version: Option<String>,
    pub connected: bool,
    pub restarts: u64,
    pub uptime_secs: u64,
    pub last_error: Option<String>,
    pub loaded_scripts: usize,
}

/// Response returned by `GET /api/v1/scripts`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListScriptsResponse {
    pub worker: WorkerStatusView,
    pub scripts: Vec<ScriptStatusView>,
}

/// Request payload for `POST /api/v1/scripts/dry-run` and `POST /api/v1/scripts/{id}/dry-run`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DryRunScriptRequest {
    #[serde(default)]
    pub code: Option<String>,
    pub tag_path: String,
    pub value: serde_json::Value,
    #[serde(default)]
    pub previous_value: Option<serde_json::Value>,
    #[serde(default = "default_good_quality")]
    pub quality: u16,
    #[serde(default)]
    pub mock_tags: BTreeMap<String, serde_json::Value>,
    #[serde(default = "default_dry_run_timeout_ms")]
    pub timeout_ms: u64,
}

/// One captured write intent recorded during a zero-side-effect sandboxed dry-run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DryRunWriteIntent {
    pub path: String,
    pub value: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<String>,
}

/// Response returned by `POST /api/v1/scripts/dry-run` and `POST /api/v1/scripts/{id}/dry-run`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DryRunScriptResponse {
    pub ok: bool,
    pub script_id: String,
    pub duration_ms: f64,
    pub handlers_invoked: usize,
    pub memory_writes: Vec<DryRunWriteIntent>,
    pub plc_writes: Vec<DryRunWriteIntent>,
    pub logs: Vec<String>,
    pub error: Option<String>,
    pub source: String,
}

/// Response returned by `GET /api/v1/scripts/{id}/logs`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScriptLogsResponse {
    pub script_id: String,
    pub logs: Vec<ScriptLogEntry>,
}

/// Response returned by `DELETE /api/v1/scripts/{id}`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeleteScriptResponse {
    pub deleted: bool,
    pub id: String,
}

/// Persisted metadata stored inside `mimi-state.json` (`PersistedState::scripts`);
/// the Python source file itself is stored atomically at `{scripts_dir}/{id}.py`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedScriptMeta {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_version")]
    pub version: u64,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub mode: ScriptMode,
    #[serde(default)]
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
}

/// Configuration for launching the managed Python sidecar worker.
#[derive(Clone, Debug, Default)]
pub struct PythonWorkerConfig {
    pub python_bin: Option<String>,
    pub disabled: bool,
    pub sdk_dir: Option<PathBuf>,
}

/// Errors produced by [`ScriptManager`] operations.
#[derive(Debug, Error)]
pub enum ScriptError {
    #[error("validation error: {0}")]
    Validation(String),
    #[error("{0}")]
    CycleDetected(String),
    #[error("script `{0}` not found")]
    NotFound(String),
    #[error("python worker unavailable: {0}")]
    WorkerUnavailable(String),
    #[error("python worker RPC timeout: {0}")]
    WorkerTimeout(String),
    #[error("script persistence error: {0}")]
    Io(String),
}

// ---------------------------------------------------------------------------
// Cross-Platform Python & SDK Discovery
// ---------------------------------------------------------------------------

fn probe_python_version(candidate: &Path) -> Option<String> {
    let output = std::process::Command::new(candidate)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let raw = if !stdout.is_empty() { stdout } else { stderr };
    let version = raw
        .strip_prefix("Python ")
        .or_else(|| raw.strip_prefix("python "))
        .unwrap_or(&raw)
        .trim()
        .to_string();
    if version.is_empty() {
        Some("3".to_string())
    } else {
        Some(version)
    }
}

/// Resolve the Python 3.11+ interpreter binary in strict cross-platform precedence order:
/// 1. Explicit config `python_bin` (`--python-bin`)
/// 2. `SUREMIMI_PYTHON` env var
/// 3. Sibling embedded runtime relative to `std::env::current_exe()`
/// 4. PATH probe (`python3` first, then `python`)
pub fn resolve_python_binary(explicit: Option<&str>) -> Result<(PathBuf, String), String> {
    if let Some(raw) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        let candidate = PathBuf::from(raw);
        return probe_python_version(&candidate)
            .map(|ver| (candidate, ver))
            .ok_or_else(|| format!("explicit python binary `{raw}` failed `--version` check"));
    }

    if let Ok(env_bin) = std::env::var("SUREMIMI_PYTHON") {
        let trimmed = env_bin.trim();
        if !trimmed.is_empty() {
            let candidate = PathBuf::from(trimmed);
            if let Some(ver) = probe_python_version(&candidate) {
                return Ok((candidate, ver));
            }
            return Err(format!(
                "SUREMIMI_PYTHON=`{trimmed}` failed `--version` check"
            ));
        }
    }

    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            #[cfg(windows)]
            let embedded = exe_dir.join("runtime").join("python").join("python.exe");
            #[cfg(not(windows))]
            let embedded = exe_dir
                .join("runtime")
                .join("python")
                .join("bin")
                .join("python3");

            if embedded.is_file() {
                if let Some(ver) = probe_python_version(&embedded) {
                    return Ok((embedded, ver));
                }
            }
        }
    }

    for name in ["python3", "python"] {
        let candidate = PathBuf::from(name);
        if let Some(ver) = probe_python_version(&candidate) {
            return Ok((candidate, ver));
        }
    }

    Err("no working `python3` or `python` interpreter found on PATH or sibling runtime".to_string())
}

fn is_valid_sdk_dir(dir: &Path) -> bool {
    dir.join("suremimi").join("__init__.py").is_file()
}

/// Resolve the `python/sdk` directory containing `suremimi/__init__.py` without hardcoded
/// developer-machine or build-time manifest paths.
pub fn resolve_python_sdk_dir(explicit: Option<&Path>) -> Option<PathBuf> {
    let mut candidates: Vec<PathBuf> = Vec::new();

    if let Some(dir) = explicit {
        candidates.push(dir.to_path_buf());
    }
    for env_key in ["SUREMIMI_PYTHON_SDK_DIR", "SUREMIMI_PYTHON_SDK"] {
        if let Ok(env_sdk) = std::env::var(env_key) {
            let trimmed = env_sdk.trim();
            if !trimmed.is_empty() {
                candidates.push(PathBuf::from(trimmed));
            }
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(exe_dir) = exe.parent() {
            candidates.push(exe_dir.join("python").join("sdk"));
            if let Some(p1) = exe_dir.parent() {
                candidates.push(p1.join("python").join("sdk"));
                if let Some(p2) = p1.parent() {
                    candidates.push(p2.join("python").join("sdk"));
                    if let Some(p3) = p2.parent() {
                        candidates.push(p3.join("python").join("sdk"));
                    }
                }
            }
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("python").join("sdk"));
    }

    for cand in candidates {
        if is_valid_sdk_dir(&cand) {
            return Some(fs::canonicalize(&cand).unwrap_or(cand));
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Static Python Decorator Scanner & Cross-Engine DAG Cycle Checker
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum PyTok {
    Ident(String),
    Str(String),
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Equals,
    Other(char),
}

fn tokenize_python(src: &str) -> Vec<PyTok> {
    let chars: Vec<char> = src.chars().collect();
    let n = chars.len();
    let mut i = 0usize;
    let mut out = Vec::new();

    while i < n {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if c == '#' {
            while i < n && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }

        // Optional string prefix (r/u/b/f combos up to 2 chars) immediately followed by quote
        let mut prefix_len = 0usize;
        if matches!(c, 'r' | 'R' | 'u' | 'U' | 'b' | 'B' | 'f' | 'F') {
            if i + 1 < n && (chars[i + 1] == '\'' || chars[i + 1] == '"') {
                prefix_len = 1;
            } else if i + 2 < n
                && matches!(chars[i + 1], 'r' | 'R' | 'u' | 'U' | 'b' | 'B' | 'f' | 'F')
                && (chars[i + 2] == '\'' || chars[i + 2] == '"')
            {
                prefix_len = 2;
            }
        }

        if prefix_len > 0 || c == '\'' || c == '"' {
            let is_raw = (0..prefix_len).any(|k| matches!(chars[i + k], 'r' | 'R'));
            i += prefix_len;
            let quote = chars[i];
            let triple = i + 2 < n && chars[i + 1] == quote && chars[i + 2] == quote;
            i += if triple { 3 } else { 1 };
            let mut s = String::new();
            while i < n {
                if triple {
                    if i + 2 < n
                        && chars[i] == quote
                        && chars[i + 1] == quote
                        && chars[i + 2] == quote
                    {
                        i += 3;
                        break;
                    }
                } else if chars[i] == quote {
                    i += 1;
                    break;
                }
                if !is_raw && chars[i] == '\\' && i + 1 < n {
                    let esc = chars[i + 1];
                    match esc {
                        'n' => s.push('\n'),
                        'r' => s.push('\r'),
                        't' => s.push('\t'),
                        '\\' => s.push('\\'),
                        '\'' => s.push('\''),
                        '"' => s.push('"'),
                        other => s.push(other),
                    }
                    i += 2;
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            out.push(PyTok::Str(s));
            continue;
        }

        if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            i += 1;
            while i < n && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let ident: String = chars[start..i].iter().collect();
            out.push(PyTok::Ident(ident));
            continue;
        }

        match c {
            '(' => out.push(PyTok::LParen),
            ')' => out.push(PyTok::RParen),
            '[' => out.push(PyTok::LBracket),
            ']' => out.push(PyTok::RBracket),
            '{' => out.push(PyTok::LBrace),
            '}' => out.push(PyTok::RBrace),
            ',' => out.push(PyTok::Comma),
            '=' => {
                if i + 1 < n && chars[i + 1] == '=' {
                    out.push(PyTok::Other('='));
                    i += 1;
                } else {
                    out.push(PyTok::Equals);
                }
            }
            other => out.push(PyTok::Other(other)),
        }
        i += 1;
    }

    out
}

fn split_top_level_args<'a>(tokens: &'a [PyTok]) -> Vec<&'a [PyTok]> {
    let mut args = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, tok) in tokens.iter().enumerate() {
        match tok {
            PyTok::LParen | PyTok::LBracket | PyTok::LBrace => depth += 1,
            PyTok::RParen | PyTok::RBracket | PyTok::RBrace => depth = depth.saturating_sub(1),
            PyTok::Comma if depth == 0 => {
                args.push(&tokens[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    if start < tokens.len() {
        args.push(&tokens[start..]);
    }
    args
}

fn extract_string_or_list(expr: &[PyTok]) -> Vec<String> {
    if expr.is_empty() {
        return Vec::new();
    }
    if let [PyTok::Str(s)] = expr {
        let trimmed = s.trim();
        return if trimmed.is_empty() {
            Vec::new()
        } else {
            vec![trimmed.to_string()]
        };
    }
    // Tuple or list literal: `[ "A", "B" ]` or `( "A", "B" )`
    if expr.len() >= 2
        && matches!(
            (&expr[0], &expr[expr.len() - 1]),
            (PyTok::LBracket, PyTok::RBracket) | (PyTok::LParen, PyTok::RParen)
        )
    {
        let inner = &expr[1..expr.len() - 1];
        let mut out = Vec::new();
        for item in split_top_level_args(inner) {
            if let [PyTok::Str(s)] = item {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_string());
                }
            }
        }
        return out;
    }
    Vec::new()
}

fn collect_balanced_call_args(tokens: &[PyTok], lparen_idx: usize) -> Option<(&[PyTok], usize)> {
    if !matches!(tokens.get(lparen_idx), Some(PyTok::LParen)) {
        return None;
    }
    let mut depth = 1usize;
    let mut j = lparen_idx + 1;
    while j < tokens.len() {
        match tokens[j] {
            PyTok::LParen => depth += 1,
            PyTok::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Some((&tokens[lparen_idx + 1..j], j));
                }
            }
            _ => {}
        }
        j += 1;
    }
    None
}

/// Statically extract `@derived_tag(...)` / `derived_tag(...)` declarations from Python source code
/// for immediate cross-engine Rust + Python DAG cycle checking before deployment.
pub fn extract_derived_tags_from_python_source(code: &str) -> Vec<DeclaredDerivedSpec> {
    let tokens = tokenize_python(code);
    let mut specs = Vec::new();
    let mut i = 0usize;

    while i + 1 < tokens.len() {
        let is_call = matches!(&tokens[i], PyTok::Ident(name) if name == "derived_tag")
            && matches!(tokens.get(i + 1), Some(PyTok::LParen))
            && !matches!(i.checked_sub(1).and_then(|p| tokens.get(p)), Some(PyTok::Ident(prev)) if prev == "def");

        if !is_call {
            i += 1;
            continue;
        }

        let Some((arg_slice, end_idx)) = collect_balanced_call_args(&tokens, i + 1) else {
            i += 1;
            continue;
        };

        let mut sources: Vec<String> = Vec::new();
        let mut target: Option<String> = None;
        let mut pos_idx = 0usize;

        for arg in split_top_level_args(arg_slice) {
            if arg.is_empty() {
                continue;
            }
            if arg.len() >= 3 && matches!(arg[1], PyTok::Equals) {
                if let PyTok::Ident(kw) = &arg[0] {
                    let val_toks = &arg[2..];
                    match kw.as_str() {
                        "source" | "sources" => {
                            for s in extract_string_or_list(val_toks) {
                                if !sources.contains(&s) {
                                    sources.push(s);
                                }
                            }
                        }
                        "target" | "target_path" => {
                            if let Some(t) = extract_string_or_list(val_toks).into_iter().next() {
                                target = Some(t);
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                match pos_idx {
                    0 => {
                        for s in extract_string_or_list(arg) {
                            if !sources.contains(&s) {
                                sources.push(s);
                            }
                        }
                    }
                    1 => {
                        if let Some(t) = extract_string_or_list(arg).into_iter().next() {
                            target = Some(t);
                        }
                    }
                    _ => {}
                }
                pos_idx += 1;
            }
        }

        if let Some(tgt) = target.filter(|t| !t.is_empty()) {
            if !sources.is_empty() {
                specs.push(DeclaredDerivedSpec {
                    sources,
                    target: tgt,
                });
            }
        }

        i = end_idx + 1;
    }

    specs
}

/// Statically extract `@memory_tag(...)` paths from Python source code.
pub fn extract_memory_tags_from_python_source(code: &str) -> Vec<String> {
    let tokens = tokenize_python(code);
    let mut tags = Vec::new();
    let mut i = 0usize;

    while i + 1 < tokens.len() {
        let is_call = matches!(&tokens[i], PyTok::Ident(name) if name == "memory_tag")
            && matches!(tokens.get(i + 1), Some(PyTok::LParen))
            && !matches!(i.checked_sub(1).and_then(|p| tokens.get(p)), Some(PyTok::Ident(prev)) if prev == "def");

        if !is_call {
            i += 1;
            continue;
        }

        let Some((arg_slice, end_idx)) = collect_balanced_call_args(&tokens, i + 1) else {
            i += 1;
            continue;
        };

        let mut path: Option<String> = None;
        let mut pos_idx = 0usize;
        for arg in split_top_level_args(arg_slice) {
            if arg.is_empty() {
                continue;
            }
            if arg.len() >= 3 && matches!(arg[1], PyTok::Equals) {
                if let PyTok::Ident(kw) = &arg[0] {
                    if kw == "path" {
                        path = extract_string_or_list(&arg[2..]).into_iter().next();
                    }
                }
            } else {
                if pos_idx == 0 {
                    path = extract_string_or_list(arg).into_iter().next();
                }
                pos_idx += 1;
            }
        }

        if let Some(p) = path.filter(|s| !s.is_empty()) {
            if !tags.contains(&p) {
                tags.push(p);
            }
        }
        i = end_idx + 1;
    }

    tags
}

/// Run deterministic 3-color DFS across a directed tag dependency graph (`source -> target`).
/// Returns `Err("derived tag cycle detected: ...")` on any self-loop or cycle.
pub fn check_derived_dag_acyclic(edges: &[(String, String)]) -> Result<(), String> {
    let mut adj: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut nodes: Vec<&str> = Vec::new();

    for (src, tgt) in edges {
        let s = src.trim();
        let t = tgt.trim();
        if s.is_empty() || t.is_empty() {
            continue;
        }
        if s == t {
            return Err(format!("derived tag cycle detected: {s} -> {t}"));
        }
        adj.entry(s).or_default().push(t);
        nodes.push(s);
        nodes.push(t);
    }

    nodes.sort_unstable();
    nodes.dedup();

    // 0 = unvisited, 1 = visiting (on stack), 2 = finished
    let mut color: FxHashMap<&str, u8> = FxHashMap::default();
    let mut stack_path: Vec<&str> = Vec::new();

    fn dfs<'a>(
        u: &'a str,
        adj: &BTreeMap<&'a str, Vec<&'a str>>,
        color: &mut FxHashMap<&'a str, u8>,
        stack_path: &mut Vec<&'a str>,
    ) -> Result<(), String> {
        color.insert(u, 1);
        stack_path.push(u);

        if let Some(neighbors) = adj.get(u) {
            for &v in neighbors {
                match color.get(v).copied().unwrap_or(0) {
                    1 => {
                        let start = stack_path.iter().position(|&n| n == v).unwrap_or(0);
                        let mut cycle: Vec<&str> = stack_path[start..].to_vec();
                        cycle.push(v);
                        return Err(format!(
                            "derived tag cycle detected: {}",
                            cycle.join(" -> ")
                        ));
                    }
                    0 => {
                        dfs(v, adj, color, stack_path)?;
                    }
                    _ => {}
                }
            }
        }

        stack_path.pop();
        color.insert(u, 2);
        Ok(())
    }

    for node in nodes {
        if color.get(node).copied().unwrap_or(0) == 0 {
            dfs(node, &adj, &mut color, &mut stack_path)?;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Internal Manager Records & Wire Protocol Envelopes
// ---------------------------------------------------------------------------

struct ScriptRecord {
    id: String,
    name: String,
    description: String,
    code: String,
    enabled: bool,
    version: u64,
    timeout_ms: u64,
    mode: ScriptMode,
    state: ScriptRunState,
    trigger_summary: String,
    declared_memory_tags: Vec<String>,
    declared_derived_tags: Vec<DeclaredDerivedSpec>,
    runs: u64,
    errors: u64,
    queue_dropped: u64,
    p95_ms: f64,
    last_run_ms: Option<i64>,
    last_error: Option<String>,
    updated_at_ms: i64,
    logs: VecDeque<ScriptLogEntry>,
}

impl ScriptRecord {
    fn to_view(&self) -> ScriptStatusView {
        ScriptStatusView {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            code: self.code.clone(),
            enabled: self.enabled,
            version: self.version,
            timeout_ms: self.timeout_ms,
            mode: self.mode,
            state: self.state,
            trigger_summary: self.trigger_summary.clone(),
            declared_memory_tags: self.declared_memory_tags.clone(),
            declared_derived_tags: self.declared_derived_tags.clone(),
            runs: self.runs,
            errors: self.errors,
            queue_dropped: self.queue_dropped,
            p95_ms: self.p95_ms,
            last_run_ms: self.last_run_ms,
            last_error: self.last_error.clone(),
            updated_at_ms: self.updated_at_ms,
        }
    }

    fn to_persisted_meta(&self) -> PersistedScriptMeta {
        PersistedScriptMeta {
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            enabled: self.enabled,
            version: self.version,
            timeout_ms: self.timeout_ms,
            mode: self.mode,
            updated_at_ms: self.updated_at_ms,
            file_name: Some(format!("{}.py", self.id)),
        }
    }

    fn push_log(&mut self, entry: ScriptLogEntry) {
        if self.logs.len() >= SCRIPT_LOG_CAPACITY {
            self.logs.pop_front();
        }
        self.logs.push_back(entry);
    }
}

struct WorkerRuntimeState {
    state: WorkerRunState,
    pid: Option<u32>,
    python_bin: Option<String>,
    python_version: Option<String>,
    connected: bool,
    connected_at_ms: Option<i64>,
    restarts: u64,
    last_error: Option<String>,
    active_session_id: u64,
    ctrl_tx: Option<mpsc::Sender<String>>,
}

impl Default for WorkerRuntimeState {
    fn default() -> Self {
        Self {
            state: WorkerRunState::Unavailable,
            pid: None,
            python_bin: None,
            python_version: None,
            connected: false,
            connected_at_ms: None,
            restarts: 0,
            last_error: None,
            active_session_id: 0,
            ctrl_tx: None,
        }
    }
}

enum SupervisorCmd {
    Restart,
    Shutdown,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WorkerInboundMsg {
    WorkerHello {
        #[serde(default)]
        pid: Option<u32>,
        #[serde(default)]
        python_version: Option<String>,
    },
    ScriptReloadAck {
        req_id: String,
        script_id: String,
        ok: bool,
        #[serde(default)]
        state: Option<ScriptRunState>,
        #[serde(default)]
        trigger_summary: Option<String>,
        #[serde(default)]
        declared_memory_tags: Option<Vec<String>>,
        #[serde(default)]
        declared_derived_tags: Option<Vec<DeclaredDerivedSpec>>,
        #[serde(default)]
        error: Option<String>,
    },
    ScriptUnloadAck {
        req_id: String,
        script_id: String,
        ok: bool,
        #[serde(default)]
        error: Option<String>,
    },
    ScriptDryRunResult {
        req_id: String,
        ok: bool,
        script_id: String,
        #[serde(default)]
        duration_ms: f64,
        #[serde(default)]
        handlers_invoked: usize,
        #[serde(default)]
        memory_writes: Vec<DryRunWriteIntent>,
        #[serde(default)]
        plc_writes: Vec<DryRunWriteIntent>,
        #[serde(default)]
        logs: Vec<String>,
        #[serde(default)]
        error: Option<String>,
        #[serde(default = "default_worker_source")]
        source: String,
    },
    ScriptTelemetry {
        script_id: String,
        #[serde(default)]
        state: Option<ScriptRunState>,
        #[serde(default)]
        runs: u64,
        #[serde(default)]
        errors: u64,
        #[serde(default)]
        queue_dropped: u64,
        #[serde(default)]
        p95_ms: f64,
        #[serde(default)]
        last_run_ms: Option<i64>,
        #[serde(default)]
        last_error: Option<String>,
    },
    ScriptLog {
        script_id: String,
        #[serde(default)]
        timestamp_ms: Option<i64>,
        #[serde(default = "default_log_level")]
        level: String,
        message: String,
    },
}

fn default_worker_source() -> String {
    "python-worker".to_string()
}

fn default_log_level() -> String {
    "INFO".to_string()
}

fn generate_worker_token() -> String {
    let u1 = uuid::Uuid::new_v4();
    let u2 = uuid::Uuid::new_v4();
    format!("{}{}", u1.simple(), u2.simple())
}

fn default_temp_scripts_dir() -> PathBuf {
    let short = uuid::Uuid::new_v4().simple().to_string();
    std::env::temp_dir().join(format!(
        "suremimi-scripts-{}-{}",
        std::process::id(),
        &short[..8]
    ))
}

fn sanitize_and_validate_script_id(raw_id: Option<&str>, name: &str) -> Result<String, ScriptError> {
    let candidate = match raw_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(explicit) => explicit.to_string(),
        None => {
            let mut slug = String::new();
            let mut last_dash = false;
            for ch in name.chars() {
                if ch.is_ascii_alphanumeric() {
                    slug.push(ch.to_ascii_lowercase());
                    last_dash = false;
                } else if !last_dash && !slug.is_empty() {
                    slug.push('_');
                    last_dash = true;
                }
            }
            let slug = slug.trim_matches('_').to_string();
            if slug.is_empty() {
                let short = uuid::Uuid::new_v4().simple().to_string();
                format!("script_{}", &short[..8])
            } else {
                slug
            }
        }
    };

    if candidate.is_empty() || candidate.len() > 96 {
        return Err(ScriptError::Validation(
            "script `id` must be between 1 and 96 characters".to_string(),
        ));
    }
    if matches!(candidate.as_str(), "worker" | "dry-run" | "_scratch") {
        return Err(ScriptError::Validation(format!(
            "script `id` `{candidate}` is reserved"
        )));
    }
    if !candidate
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
        || candidate.contains("..")
        || candidate.starts_with('.')
    {
        return Err(ScriptError::Validation(format!(
            "script `id` `{candidate}` contains invalid characters (allowed: A-Z, a-z, 0-9, `_`, `-`, `.`)"
        )));
    }
    Ok(candidate)
}

fn atomic_write_script_file(dir: &Path, id: &str, code: &str) -> Result<PathBuf, ScriptError> {
    fs::create_dir_all(dir).map_err(|e| ScriptError::Io(format!("create scripts dir: {e}")))?;
    let target = dir.join(format!("{id}.py"));
    let tmp = dir.join(format!("{id}.py.tmp"));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| ScriptError::Io(format!("open temp script file: {e}")))?;
        f.write_all(code.as_bytes())
            .map_err(|e| ScriptError::Io(format!("write script file: {e}")))?;
        f.sync_data()
            .map_err(|e| ScriptError::Io(format!("sync script file: {e}")))?;
    }
    fs::rename(&tmp, &target).map_err(|e| ScriptError::Io(format!("rename script file: {e}")))?;
    Ok(target)
}

fn build_worker_ws_url(http_base_url: &str) -> String {
    let trimmed = http_base_url.trim().trim_end_matches('/');
    let ws_base = if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if trimmed.starts_with("ws://") || trimmed.starts_with("wss://") {
        trimmed.to_string()
    } else {
        format!("ws://{trimmed}")
    };
    format!("{ws_base}/ws/v1/worker")
}

fn tag_value_to_json(val: &TagValue) -> serde_json::Value {
    match val {
        TagValue::Null => serde_json::Value::Null,
        TagValue::Bool(b) => serde_json::Value::Bool(*b),
        TagValue::I32(i) => serde_json::Value::from(*i),
        TagValue::I64(i) => serde_json::Value::from(*i),
        TagValue::F32(f) => {
            if f.is_finite() {
                serde_json::Number::from_f64(f64::from(*f))
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            } else {
                serde_json::Value::Null
            }
        }
        TagValue::F64(f) => {
            if f.is_finite() {
                serde_json::Number::from_f64(*f)
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            } else {
                serde_json::Value::Null
            }
        }
        TagValue::Str(s) => serde_json::Value::String(s.to_string()),
    }
}

/// Extract all `TagId`s carried by an `"SA"` binary delta frame (`FrameType=1` or `FrameType=2`)
/// without decoding strings or allocating payloads.
fn extract_frame_tag_ids(frame: &[u8]) -> Vec<TagId> {
    if frame.len() < HEADER_LEN || &frame[0..2] != MAGIC || frame[2] != PROTOCOL_VERSION {
        return Vec::new();
    }
    let frame_type = frame[3];
    let count = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
    let mut ids = Vec::with_capacity(count.min(256));

    match frame_type {
        FRAME_TYPE_TAG_DELTA_BATCH => {
            let mut offset = HEADER_LEN;
            for _ in 0..count {
                if offset + ENTRY_LEN > frame.len() {
                    break;
                }
                let raw = u32::from_be_bytes([
                    frame[offset],
                    frame[offset + 1],
                    frame[offset + 2],
                    frame[offset + 3],
                ]);
                ids.push(TagId::new(raw));
                offset += ENTRY_LEN;
            }
        }
        FRAME_TYPE_TAG_STRING_DELTA_BATCH => {
            let mut offset = HEADER_LEN;
            for _ in 0..count {
                if offset + STRING_ENTRY_HEADER_LEN > frame.len() {
                    break;
                }
                let raw = u32::from_be_bytes([
                    frame[offset],
                    frame[offset + 1],
                    frame[offset + 2],
                    frame[offset + 3],
                ]);
                let str_len = u32::from_be_bytes([
                    frame[offset + 14],
                    frame[offset + 15],
                    frame[offset + 16],
                    frame[offset + 17],
                ]) as usize;
                ids.push(TagId::new(raw));
                offset = offset
                    .saturating_add(STRING_ENTRY_HEADER_LEN)
                    .saturating_add(str_len);
                if offset > frame.len() {
                    break;
                }
            }
        }
        _ => {}
    }
    ids
}

fn summarize_static_triggers(
    derived: &[DeclaredDerivedSpec],
    memory: &[String],
    enabled: bool,
) -> String {
    if !enabled {
        return "disabled".to_string();
    }
    let mut parts = Vec::new();
    for d in derived {
        parts.push(format!("derived({} -> {})", d.sources.join(", "), d.target));
    }
    if parts.is_empty() && !memory.is_empty() {
        parts.push(format!("memory_tags({})", memory.len()));
    }
    if parts.is_empty() {
        "pending_worker".to_string()
    } else {
        parts.join("; ")
    }
}

// ---------------------------------------------------------------------------
// ScriptManager
// ---------------------------------------------------------------------------

/// Central supervisor, registry, DAG checker, and WS RPC hub for hosted Python scripts.
pub struct ScriptManager {
    worker_token: String,
    scripts_dir: RwLock<PathBuf>,
    scripts: RwLock<BTreeMap<String, ScriptRecord>>,
    worker: RwLock<WorkerRuntimeState>,
    pending_rpcs: Mutex<FxHashMap<String, oneshot::Sender<serde_json::Value>>>,
    req_seq: AtomicU64,
    session_seq: AtomicU64,
    supervisor_cmd_tx: RwLock<Option<mpsc::UnboundedSender<SupervisorCmd>>>,
    supervisor_abort: Mutex<Option<tokio::task::AbortHandle>>,
    supervisor_join: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Default for ScriptManager {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ScriptManager {
    fn drop(&mut self) {
        if let Some(tx) = self.supervisor_cmd_tx.write().take() {
            let _ = tx.send(SupervisorCmd::Shutdown);
        }
        if let Some(abort) = self.supervisor_abort.lock().take() {
            abort.abort();
        }
    }
}

impl ScriptManager {
    /// Construct a new [`ScriptManager`] with a fresh 256-bit random loopback worker token.
    pub fn new() -> Self {
        Self {
            worker_token: generate_worker_token(),
            scripts_dir: RwLock::new(default_temp_scripts_dir()),
            scripts: RwLock::new(BTreeMap::new()),
            worker: RwLock::new(WorkerRuntimeState::default()),
            pending_rpcs: Mutex::new(FxHashMap::default()),
            req_seq: AtomicU64::new(1),
            session_seq: AtomicU64::new(1),
            supervisor_cmd_tx: RwLock::new(None),
            supervisor_abort: Mutex::new(None),
            supervisor_join: tokio::sync::Mutex::new(None),
        }
    }

    /// Return the per-launch 256-bit random hex loopback worker authentication token.
    pub fn worker_token(&self) -> &str {
        &self.worker_token
    }

    /// Verify a presented token against the per-launch worker token.
    pub fn verify_worker_token(&self, candidate: &str) -> bool {
        let a = self.worker_token.as_bytes();
        let b = candidate.as_bytes();
        if a.len() != b.len() {
            return false;
        }
        let mut diff = 0u8;
        for (&x, &y) in a.iter().zip(b.iter()) {
            diff |= x ^ y;
        }
        diff == 0
    }

    /// Configure the directory where `{id}.py` files are persisted atomically (e.g. `{wal_dir}/scripts`).
    pub fn set_scripts_dir(&self, dir: PathBuf) {
        *self.scripts_dir.write() = dir;
    }

    /// Return the current script storage directory.
    pub fn scripts_dir(&self) -> PathBuf {
        self.scripts_dir.read().clone()
    }

    /// Snapshot current managed worker status.
    pub fn worker_status(&self) -> WorkerStatusView {
        let w = self.worker.read();
        let loaded_scripts = if w.connected {
            self.scripts
                .read()
                .values()
                .filter(|s| {
                    s.enabled
                        && matches!(
                            s.state,
                            ScriptRunState::Running | ScriptRunState::Faulted
                        )
                })
                .count()
        } else {
            0
        };
        let uptime_secs = if w.connected {
            w.connected_at_ms
                .map(|started| {
                    Utc::now()
                        .timestamp_millis()
                        .saturating_sub(started)
                        .max(0) as u64
                        / 1000
                })
                .unwrap_or(0)
        } else {
            0
        };
        WorkerStatusView {
            state: w.state,
            pid: w.pid,
            python_bin: w.python_bin.clone(),
            python_version: w.python_version.clone(),
            connected: w.connected,
            restarts: w.restarts,
            uptime_secs,
            last_error: w.last_error.clone(),
            loaded_scripts,
        }
    }

    /// List all scripts alongside live worker status (`GET /api/v1/scripts`).
    pub fn list_scripts(&self) -> ListScriptsResponse {
        let worker = self.worker_status();
        let scripts = self
            .scripts
            .read()
            .values()
            .map(ScriptRecord::to_view)
            .collect();
        ListScriptsResponse { worker, scripts }
    }

    /// Get one script by `id`.
    pub fn get_script(&self, id: &str) -> Option<ScriptStatusView> {
        self.scripts.read().get(id).map(ScriptRecord::to_view)
    }

    /// Return recent structured logs for a script (`GET /api/v1/scripts/{id}/logs`).
    pub fn get_script_logs(&self, id: &str, limit: usize) -> Option<ScriptLogsResponse> {
        let scripts = self.scripts.read();
        let rec = scripts.get(id)?;
        let capped = limit.clamp(1, SCRIPT_LOG_CAPACITY);
        let skip = rec.logs.len().saturating_sub(capped);
        let logs = rec.logs.iter().skip(skip).cloned().collect();
        Some(ScriptLogsResponse {
            script_id: rec.id.clone(),
            logs,
        })
    }

    /// Snapshot persisted script metadata for `mimi-state.json`.
    pub fn snapshot_persisted_scripts(&self) -> Vec<PersistedScriptMeta> {
        self.scripts
            .read()
            .values()
            .map(ScriptRecord::to_persisted_meta)
            .collect()
    }

    /// Restore persisted script metadata + `{scripts_dir}/{id}.py` files on startup.
    pub fn restore_persisted_scripts(&self, items: &[PersistedScriptMeta]) -> usize {
        let dir = self.scripts_dir();
        let mut restored = 0usize;
        let mut scripts = self.scripts.write();

        for meta in items {
            let file_name = meta
                .file_name
                .clone()
                .unwrap_or_else(|| format!("{}.py", meta.id));
            let file_path = dir.join(&file_name);
            let code = match fs::read_to_string(&file_path) {
                Ok(c) => c,
                Err(err) => {
                    warn!(
                        script_id = %meta.id,
                        path = %file_path.display(),
                        %err,
                        "failed to load persisted Python script source file"
                    );
                    continue;
                }
            };

            let static_derived = extract_derived_tags_from_python_source(&code);
            let static_memory = extract_memory_tags_from_python_source(&code);
            let trigger_summary =
                summarize_static_triggers(&static_derived, &static_memory, meta.enabled);
            let initial_state = if meta.enabled {
                ScriptRunState::PendingWorker
            } else {
                ScriptRunState::Disabled
            };

            scripts.insert(
                meta.id.clone(),
                ScriptRecord {
                    id: meta.id.clone(),
                    name: meta.name.clone(),
                    description: meta.description.clone(),
                    code,
                    enabled: meta.enabled,
                    version: meta.version.max(1),
                    timeout_ms: meta.timeout_ms.clamp(10, 300_000),
                    mode: meta.mode,
                    state: initial_state,
                    trigger_summary,
                    declared_memory_tags: static_memory,
                    declared_derived_tags: static_derived,
                    runs: 0,
                    errors: 0,
                    queue_dropped: 0,
                    p95_ms: 0.0,
                    last_run_ms: None,
                    last_error: None,
                    updated_at_ms: meta.updated_at_ms,
                    logs: VecDeque::new(),
                },
            );
            restored += 1;
        }
        restored
    }

    // -----------------------------------------------------------------------
    // Cross-Engine Rust + Python DAG Cycle Validation
    // -----------------------------------------------------------------------

    fn collect_python_derived_edges(&self, exclude_script_id: Option<&str>) -> Vec<(String, String)> {
        let scripts = self.scripts.read();
        let mut edges = Vec::new();
        for (id, rec) in scripts.iter() {
            if !rec.enabled || exclude_script_id == Some(id.as_str()) {
                continue;
            }
            for spec in &rec.declared_derived_tags {
                for src in &spec.sources {
                    edges.push((src.clone(), spec.target.clone()));
                }
            }
        }
        edges
    }

    fn collect_rust_derived_edges(
        derived_engine: &DerivedTagEngine,
        exclude_rule_id: Option<&str>,
    ) -> Vec<(String, String)> {
        let mut edges = Vec::new();
        for rule in derived_engine.list_rule_requests() {
            if !rule.enabled || exclude_rule_id == Some(rule.id.as_str()) {
                continue;
            }
            if let Some(target) = rule.target_path.as_deref().filter(|t| !t.trim().is_empty()) {
                edges.push((rule.source_path.clone(), target.to_string()));
            }
        }
        edges
    }

    /// Validate that inserting/updating a Python script with `candidate_specs` creates no cycle
    /// across the combined Rust `DerivedTagEngine` + Python script dependency graph.
    pub fn validate_script_dag(
        &self,
        script_id: &str,
        enabled: bool,
        candidate_specs: &[DeclaredDerivedSpec],
        derived_engine: &DerivedTagEngine,
    ) -> Result<(), ScriptError> {
        if !enabled {
            return Ok(());
        }
        let mut edges = Self::collect_rust_derived_edges(derived_engine, None);
        edges.extend(self.collect_python_derived_edges(Some(script_id)));
        for spec in candidate_specs {
            for src in &spec.sources {
                edges.push((src.clone(), spec.target.clone()));
            }
        }
        check_derived_dag_acyclic(&edges).map_err(ScriptError::CycleDetected)
    }

    /// Validate that inserting/updating a Rust `DerivedTagEngine` rule creates no cross-engine
    /// cycle with any enabled hosted Python `@derived_tag` script.
    pub fn validate_rust_derived_rule_dag(
        &self,
        rule_id: &str,
        source_path: &str,
        target_path: &str,
        enabled: bool,
        derived_engine: &DerivedTagEngine,
    ) -> Result<(), ScriptError> {
        if !enabled {
            return Ok(());
        }
        let mut edges = Self::collect_rust_derived_edges(derived_engine, Some(rule_id));
        edges.push((source_path.to_string(), target_path.to_string()));
        edges.extend(self.collect_python_derived_edges(None));
        check_derived_dag_acyclic(&edges).map_err(ScriptError::CycleDetected)
    }

    // -----------------------------------------------------------------------
    // Script CRUD & Live Worker RPCs
    // -----------------------------------------------------------------------

    /// Upsert a Python script: validate, check cross-engine DAG cycles, write `{scripts_dir}/{id}.py`
    /// atomically, and push `script_reload` (or `script_unload` if disabled) to the connected worker.
    pub async fn upsert_script(
        &self,
        req: UpsertScriptRequest,
        derived_engine: &DerivedTagEngine,
    ) -> Result<ScriptStatusView, ScriptError> {
        let name = req.name.trim().to_string();
        if name.is_empty() {
            return Err(ScriptError::Validation(
                "script `name` cannot be empty".to_string(),
            ));
        }
        let id = sanitize_and_validate_script_id(req.id.as_deref(), &name)?;
        if req.timeout_ms == 0 || req.timeout_ms > 300_000 {
            return Err(ScriptError::Validation(
                "script `timeout_ms` must be between 1 and 300000".to_string(),
            ));
        }

        let static_derived = extract_derived_tags_from_python_source(&req.code);
        let static_memory = extract_memory_tags_from_python_source(&req.code);

        // Cross-engine DAG cycle check BEFORE mutating disk or state!
        self.validate_script_dag(&id, req.enabled, &static_derived, derived_engine)?;

        // Persist `.py` file atomically
        let dir = self.scripts_dir();
        atomic_write_script_file(&dir, &id, &req.code)?;

        let now_ms = Utc::now().timestamp_millis();
        let (version, enabled, timeout_ms, mode, code_clone, name_clone) = {
            let mut scripts = self.scripts.write();
            let prev_version = scripts.get(&id).map(|r| r.version).unwrap_or(0);
            let prev_logs = scripts
                .get(&id)
                .map(|r| r.logs.clone())
                .unwrap_or_default();
            let next_version = prev_version.saturating_add(1);
            let trigger_summary =
                summarize_static_triggers(&static_derived, &static_memory, req.enabled);
            let initial_state = if req.enabled {
                ScriptRunState::PendingWorker
            } else {
                ScriptRunState::Disabled
            };

            scripts.insert(
                id.clone(),
                ScriptRecord {
                    id: id.clone(),
                    name: name.clone(),
                    description: req.description,
                    code: req.code.clone(),
                    enabled: req.enabled,
                    version: next_version,
                    timeout_ms: req.timeout_ms,
                    mode: req.mode,
                    state: initial_state,
                    trigger_summary,
                    declared_memory_tags: static_memory,
                    declared_derived_tags: static_derived,
                    runs: 0,
                    errors: 0,
                    queue_dropped: 0,
                    p95_ms: 0.0,
                    last_run_ms: None,
                    last_error: None,
                    updated_at_ms: now_ms,
                    logs: prev_logs,
                },
            );
            (
                next_version,
                req.enabled,
                req.timeout_ms,
                req.mode,
                req.code,
                name,
            )
        };

        if enabled {
            let _ = self
                .push_script_reload(&id, &name_clone, &code_clone, version, timeout_ms, mode)
                .await;
        } else {
            let _ = self.push_script_unload(&id).await;
        }

        self.get_script(&id)
            .ok_or_else(|| ScriptError::NotFound(id))
    }

    /// Delete a script by `id`, unload it from the worker, and remove `{scripts_dir}/{id}.py`.
    pub async fn delete_script(&self, id: &str) -> Result<DeleteScriptResponse, ScriptError> {
        let existed = self.scripts.write().remove(id).is_some();
        if !existed {
            return Err(ScriptError::NotFound(id.to_string()));
        }

        let file_path = self.scripts_dir().join(format!("{id}.py"));
        let _ = fs::remove_file(&file_path);

        let _ = self.push_script_unload(id).await;

        Ok(DeleteScriptResponse {
            deleted: true,
            id: id.to_string(),
        })
    }

    /// Enable or disable an existing script (`POST /api/v1/scripts/{id}/enable` or `/disable`).
    pub async fn set_script_enabled(
        &self,
        id: &str,
        enabled: bool,
        derived_engine: &DerivedTagEngine,
    ) -> Result<ScriptStatusView, ScriptError> {
        let reload_params = {
            let scripts = self.scripts.read();
            let rec = scripts
                .get(id)
                .ok_or_else(|| ScriptError::NotFound(id.to_string()))?;
            if enabled {
                let static_derived = extract_derived_tags_from_python_source(&rec.code);
                let mut check_specs = rec.declared_derived_tags.clone();
                if check_specs.is_empty() {
                    check_specs = static_derived;
                }
                drop(scripts);
                self.validate_script_dag(id, true, &check_specs, derived_engine)?;
            } else {
                drop(scripts);
            }

            let mut scripts_w = self.scripts.write();
            let rec = scripts_w
                .get_mut(id)
                .ok_or_else(|| ScriptError::NotFound(id.to_string()))?;
            rec.enabled = enabled;
            rec.updated_at_ms = Utc::now().timestamp_millis();
            if enabled {
                rec.state = ScriptRunState::PendingWorker;
                Some((
                    rec.name.clone(),
                    rec.code.clone(),
                    rec.version,
                    rec.timeout_ms,
                    rec.mode,
                ))
            } else {
                rec.state = ScriptRunState::Disabled;
                None
            }
        };

        if let Some((name, code, version, timeout_ms, mode)) = reload_params {
            let _ = self
                .push_script_reload(id, &name, &code, version, timeout_ms, mode)
                .await;
        } else {
            let _ = self.push_script_unload(id).await;
        }

        self.get_script(id)
            .ok_or_else(|| ScriptError::NotFound(id.to_string()))
    }

    /// Execute a sandboxed zero-side-effect dry-run on the Python worker.
    pub async fn dry_run_script(
        &self,
        script_id: Option<&str>,
        req: DryRunScriptRequest,
    ) -> Result<DryRunScriptResponse, ScriptError> {
        let tag_path = req.tag_path.trim().to_string();
        if tag_path.is_empty() {
            return Err(ScriptError::Validation(
                "dry-run `tag_path` cannot be empty".to_string(),
            ));
        }

        let (resolved_id, code) = match script_id {
            Some(id) => {
                let saved = self
                    .scripts
                    .read()
                    .get(id)
                    .map(|r| r.code.clone())
                    .ok_or_else(|| ScriptError::NotFound(id.to_string()))?;
                let code = req.code.unwrap_or(saved);
                (id.to_string(), code)
            }
            None => {
                let code = req.code.ok_or_else(|| {
                    ScriptError::Validation(
                        "scratch dry-run requires non-empty `code`".to_string(),
                    )
                })?;
                ("_scratch".to_string(), code)
            }
        };

        let timeout_ms = req.timeout_ms.clamp(50, 60_000);
        let req_id = self.next_req_id();
        let payload = serde_json::json!({
            "op": "script_dry_run",
            "req_id": req_id,
            "script_id": resolved_id,
            "code": code,
            "tag_path": tag_path,
            "value": req.value,
            "previous_value": req.previous_value,
            "quality": req.quality,
            "mock_tags": req.mock_tags,
            "timeout_ms": timeout_ms,
        });

        let rpc_timeout = Duration::from_millis(timeout_ms.saturating_add(3_000));
        let resp_val = self.send_rpc_wait(&req_id, payload, rpc_timeout).await?;

        serde_json::from_value::<DryRunScriptResponse>(resp_val)
            .map_err(|e| ScriptError::WorkerUnavailable(format!("malformed dry-run response: {e}")))
    }

    /// Forward a `tag_origin` notification to the connected Python worker BEFORE writing the tag
    /// so self-retriggering is suppressed and downstream writes increment `trigger_depth`.
    pub fn notify_tag_origin(
        &self,
        tag_id: TagId,
        path: &str,
        origin: Option<String>,
        trigger_depth: u8,
        timestamp_ns: i64,
    ) {
        if origin.is_none() && trigger_depth == 0 {
            return;
        }
        let tx = { self.worker.read().ctrl_tx.clone() };
        let Some(tx) = tx else {
            return;
        };
        let msg = serde_json::json!({
            "op": "tag_origin",
            "tag_id": tag_id.raw(),
            "path": path,
            "origin": origin,
            "trigger_depth": trigger_depth,
            "timestamp_ns": timestamp_ns,
        });
        if let Ok(text) = serde_json::to_string(&msg) {
            let _ = tx.try_send(text);
        }
    }

    fn next_req_id(&self) -> String {
        let seq = self.req_seq.fetch_add(1, Ordering::Relaxed);
        format!("req-{seq}")
    }

    async fn send_rpc_wait(
        &self,
        req_id: &str,
        payload: serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value, ScriptError> {
        // Brief wait if worker is currently starting/restarting
        let tx = {
            let mut found = self.worker.read().ctrl_tx.clone();
            if found.is_none() {
                let state = self.worker.read().state;
                if matches!(state, WorkerRunState::Starting | WorkerRunState::Restarting) {
                    let deadline = Instant::now() + Duration::from_millis(1_500);
                    while Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        found = self.worker.read().ctrl_tx.clone();
                        if found.is_some() {
                            break;
                        }
                    }
                }
            }
            found
        };

        let Some(tx) = tx else {
            return Err(ScriptError::WorkerUnavailable(
                "python worker is not connected".to_string(),
            ));
        };

        let text = serde_json::to_string(&payload)
            .map_err(|e| ScriptError::WorkerUnavailable(e.to_string()))?;

        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending_rpcs
            .lock()
            .insert(req_id.to_string(), resp_tx);

        if tx.send(text).await.is_err() {
            self.pending_rpcs.lock().remove(req_id);
            return Err(ScriptError::WorkerUnavailable(
                "failed to send command to python worker".to_string(),
            ));
        }

        match tokio::time::timeout(timeout, resp_rx).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err(_)) => {
                self.pending_rpcs.lock().remove(req_id);
                Err(ScriptError::WorkerUnavailable(
                    "python worker disconnected before replying".to_string(),
                ))
            }
            Err(_) => {
                self.pending_rpcs.lock().remove(req_id);
                Err(ScriptError::WorkerTimeout(format!(
                    "worker RPC `{req_id}` timed out after {}ms",
                    timeout.as_millis()
                )))
            }
        }
    }

    async fn push_script_reload(
        &self,
        script_id: &str,
        name: &str,
        code: &str,
        version: u64,
        timeout_ms: u64,
        mode: ScriptMode,
    ) -> Result<(), ScriptError> {
        let req_id = self.next_req_id();
        let payload = serde_json::json!({
            "op": "script_reload",
            "req_id": req_id,
            "script_id": script_id,
            "name": name,
            "code": code,
            "version": version,
            "timeout_ms": timeout_ms,
            "mode": mode,
        });
        let _ = self
            .send_rpc_wait(&req_id, payload, WORKER_RPC_TIMEOUT)
            .await?;
        Ok(())
    }

    async fn push_script_unload(&self, script_id: &str) -> Result<(), ScriptError> {
        let tx = { self.worker.read().ctrl_tx.clone() };
        if tx.is_none() {
            return Ok(());
        }
        let req_id = self.next_req_id();
        let payload = serde_json::json!({
            "op": "script_unload",
            "req_id": req_id,
            "script_id": script_id,
        });
        let _ = self
            .send_rpc_wait(&req_id, payload, WORKER_RPC_TIMEOUT)
            .await?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Managed Subprocess Supervisor
    // -----------------------------------------------------------------------

    /// Start the managed Python 3.11+ sidecar worker supervisor bound to `http_base_url`.
    pub fn start_worker(
        self: &Arc<Self>,
        http_base_url: String,
        config: PythonWorkerConfig,
    ) {
        // Stop any existing supervisor cleanly before spawning a new one
        if let Some(tx) = self.supervisor_cmd_tx.write().take() {
            let _ = tx.send(SupervisorCmd::Shutdown);
        }
        if let Some(abort) = self.supervisor_abort.lock().take() {
            abort.abort();
        }

        if config.disabled {
            let mut w = self.worker.write();
            w.state = WorkerRunState::Disabled;
            w.connected = false;
            w.pid = None;
            w.last_error = None;
            info!("Python sidecar script worker disabled by configuration");
            return;
        }

        let (python_bin, python_version) = match resolve_python_binary(config.python_bin.as_deref())
        {
            Ok(pair) => pair,
            Err(err) => {
                let mut w = self.worker.write();
                w.state = WorkerRunState::Unavailable;
                w.connected = false;
                w.pid = None;
                w.last_error = Some(err.clone());
                warn!(reason = %err, "Python sidecar worker unavailable");
                return;
            }
        };

        let Some(sdk_dir) = resolve_python_sdk_dir(config.sdk_dir.as_deref()) else {
            let msg = "suremimi Python SDK directory (`suremimi/__init__.py`) not found".to_string();
            let mut w = self.worker.write();
            w.state = WorkerRunState::Unavailable;
            w.python_bin = Some(python_bin.display().to_string());
            w.python_version = Some(python_version);
            w.connected = false;
            w.last_error = Some(msg.clone());
            warn!(reason = %msg, "Python sidecar worker unavailable");
            return;
        };

        {
            let mut w = self.worker.write();
            w.state = WorkerRunState::Starting;
            w.python_bin = Some(python_bin.display().to_string());
            w.python_version = Some(python_version.clone());
            w.connected = false;
            w.last_error = None;
        }

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        *self.supervisor_cmd_tx.write() = Some(cmd_tx);

        let weak = Arc::downgrade(self);
        let token = self.worker_token.clone();
        let ws_url = build_worker_ws_url(&http_base_url);

        let handle = tokio::spawn(run_worker_supervisor(
            weak,
            python_bin,
            sdk_dir,
            http_base_url,
            ws_url,
            token,
            cmd_rx,
        ));
        *self.supervisor_abort.lock() = Some(handle.abort_handle());
        if let Ok(mut guard) = self.supervisor_join.try_lock() {
            *guard = Some(handle);
        }
    }

    /// Request an immediate managed worker restart (`POST /api/v1/scripts/worker/restart`).
    pub fn restart_worker(&self) -> Result<WorkerStatusView, ScriptError> {
        let tx = { self.supervisor_cmd_tx.read().clone() };
        let Some(tx) = tx else {
            return Err(ScriptError::WorkerUnavailable(
                "python worker supervisor is not running".to_string(),
            ));
        };
        tx.send(SupervisorCmd::Restart).map_err(|_| {
            ScriptError::WorkerUnavailable("python worker supervisor has stopped".to_string())
        })?;
        {
            let mut w = self.worker.write();
            w.state = WorkerRunState::Restarting;
        }
        Ok(self.worker_status())
    }

    /// Gracefully shut down the managed Python sidecar worker and wait for child termination.
    pub async fn shutdown_worker(&self) {
        if let Some(tx) = self.supervisor_cmd_tx.write().take() {
            let _ = tx.send(SupervisorCmd::Shutdown);
        }
        let join = self.supervisor_join.lock().await.take();
        if let Some(handle) = join {
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        }
        if let Some(abort) = self.supervisor_abort.lock().take() {
            abort.abort();
        }
    }

    // -----------------------------------------------------------------------
    // Loopback Worker WebSocket Session Handler (`/ws/v1/worker`)
    // -----------------------------------------------------------------------

    /// Handle an authenticated loopback WebSocket connection from `python3 -m suremimi.worker`.
    pub async fn handle_worker_ws_connection(
        self: Arc<Self>,
        socket: WebSocket,
        state: CollectorState,
    ) {
        let session_id = self.session_seq.fetch_add(1, Ordering::Relaxed);
        let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<String>(512);
        let (ws_client_id, mut sub_rx) = state.subscription_hub.register_client(512);
        state.subscription_hub.subscribe_all(ws_client_id);
        let mut tag_reg_rx = state.subscription_hub.subscribe_tag_registrations();

        // Register active control sender for this session
        {
            let mut w = self.worker.write();
            w.active_session_id = session_id;
            w.ctrl_tx = Some(ctrl_tx.clone());
            w.connected = true;
            w.state = WorkerRunState::Connected;
            w.connected_at_ms = Some(Utc::now().timestamp_millis());
            w.last_error = None;
        }

        let (mut ws_tx, mut ws_rx) = socket.split();

        // 1. Push full `tag_catalog` immediately on connect so worker has 0ms local mirror
        let mut sent_tag_ids: FxHashSet<TagId> = FxHashSet::default();
        let catalog_items: Vec<serde_json::Value> = {
            let all_ids = state.tag_engine.all_tag_ids();
            let mut items = Vec::with_capacity(all_ids.len());
            for tid in all_ids {
                if let Some(mem) = state.memory_tags.get_by_id(tid) {
                    if mem.disabled {
                        continue;
                    }
                }
                let Some(path) = state.tag_engine.resolve(tid) else {
                    continue;
                };
                let (val_json, quality_code) = match state.tag_engine.read(tid) {
                    Some(vtq) => (tag_value_to_json(&vtq.value), vtq.quality.code()),
                    None => (serde_json::Value::Null, Quality::UNCERTAIN_INITIAL.code()),
                };
                sent_tag_ids.insert(tid);
                items.push(serde_json::json!({
                    "tag_id": tid.raw(),
                    "path": path,
                    "value": val_json,
                    "quality": quality_code,
                }));
            }
            items
        };

        let catalog_msg = serde_json::json!({
            "op": "tag_catalog",
            "tags": catalog_items,
        });
        if let Ok(json_text) = serde_json::to_string(&catalog_msg) {
            if ws_tx.send(Message::Text(json_text.into())).await.is_err() {
                state.subscription_hub.unregister_client(ws_client_id);
                self.cleanup_worker_session(session_id);
                return;
            }
        }

        // 2. Push `script_reload` for every currently enabled script (asynchronously via ctrl_tx
        //    so the WS reader loop immediately processes `script_reload_ack` frames!)
        let enabled_scripts: Vec<(String, String, String, u64, u64, ScriptMode)> = self
            .scripts
            .read()
            .values()
            .filter(|s| s.enabled)
            .map(|s| {
                (
                    s.id.clone(),
                    s.name.clone(),
                    s.code.clone(),
                    s.version,
                    s.timeout_ms,
                    s.mode,
                )
            })
            .collect();

        if !enabled_scripts.is_empty() {
            let mgr_clone = Arc::clone(&self);
            let tx_clone = ctrl_tx.clone();
            tokio::spawn(async move {
                for (id, name, code, version, timeout_ms, mode) in enabled_scripts {
                    let req_id = mgr_clone.next_req_id();
                    let msg = serde_json::json!({
                        "op": "script_reload",
                        "req_id": req_id,
                        "script_id": id,
                        "name": name,
                        "code": code,
                        "version": version,
                        "timeout_ms": timeout_ms,
                        "mode": mode,
                    });
                    if let Ok(text) = serde_json::to_string(&msg) {
                        if tx_clone.send(text).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }

        debug!(session_id, ws_client_id, "Python worker WS session attached");

        loop {
            tokio::select! {
                biased;

                // Priority 1: control frames (`tag_origin`, `script_reload`, `script_dry_run`, etc.)
                // Sent BEFORE binary deltas so origin tags always arrive ahead of their COV frames!
                maybe_ctrl = ctrl_rx.recv() => {
                    match maybe_ctrl {
                        Some(text) => {
                            if ws_tx.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }

                // Priority 2: live `tag_registered` notifications from SubscriptionHub
                reg_res = tag_reg_rx.recv() => {
                    match reg_res {
                        Ok((tid, path)) => {
                            sent_tag_ids.insert(tid);
                            let reg_msg = serde_json::json!({
                                "op": "tag_registered",
                                "tag_id": tid.raw(),
                                "path": path,
                            });
                            if let Ok(text) = serde_json::to_string(&reg_msg) {
                                if ws_tx.send(Message::Text(text.into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            // Any missed tag registrations are lazily discovered below on first COV.
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }

                // Priority 3: binary `"SA"` delta frames (`FrameType=1` & `FrameType=2`)
                maybe_bin = sub_rx.recv() => {
                    match maybe_bin {
                        Some(frame) => {
                            // Lazy safeguard: ensure every TagId inside the frame is known to the worker.
                            let mut send_err = false;
                            for tid in extract_frame_tag_ids(&frame) {
                                if sent_tag_ids.insert(tid) {
                                    if let Some(path) = state.tag_engine.resolve(tid) {
                                        let reg_msg = serde_json::json!({
                                            "op": "tag_registered",
                                            "tag_id": tid.raw(),
                                            "path": path,
                                        });
                                        if let Ok(text) = serde_json::to_string(&reg_msg) {
                                            if ws_tx.send(Message::Text(text.into())).await.is_err() {
                                                send_err = true;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            if send_err || ws_tx.send(Message::Binary(frame)).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }

                // Priority 4: inbound JSON frames from Python worker
                maybe_in = ws_rx.next() => {
                    match maybe_in {
                        Some(Ok(Message::Text(text))) => {
                            self.handle_worker_inbound_text(session_id, text.as_str());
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

        state.subscription_hub.unregister_client(ws_client_id);
        self.cleanup_worker_session(session_id);
        debug!(session_id, ws_client_id, "Python worker WS session detached");
    }

    fn cleanup_worker_session(&self, session_id: u64) {
        let mut w = self.worker.write();
        if w.active_session_id == session_id {
            w.ctrl_tx = None;
            w.connected = false;
            w.connected_at_ms = None;
            if w.state == WorkerRunState::Connected {
                w.state = WorkerRunState::Restarting;
            }
            // Drop any in-flight RPC waiters so HTTP callers fail fast instead of waiting 10s
            self.pending_rpcs.lock().clear();
        }
    }

    fn handle_worker_inbound_text(&self, session_id: u64, raw: &str) {
        let raw_val: serde_json::Value = match serde_json::from_str(raw) {
            Ok(v) => v,
            Err(err) => {
                warn!(%err, "ignoring malformed JSON from python worker");
                return;
            }
        };

        let parsed: WorkerInboundMsg = match serde_json::from_value(raw_val.clone()) {
            Ok(m) => m,
            Err(err) => {
                warn!(%err, "ignoring unrecognized message from python worker");
                return;
            }
        };

        match parsed {
            WorkerInboundMsg::WorkerHello {
                pid,
                python_version,
            } => {
                let mut w = self.worker.write();
                if w.active_session_id == session_id {
                    if let Some(p) = pid {
                        w.pid = Some(p);
                    }
                    if let Some(ver) = python_version {
                        w.python_version = Some(ver);
                    }
                    w.connected = true;
                    w.state = WorkerRunState::Connected;
                    if w.connected_at_ms.is_none() {
                        w.connected_at_ms = Some(Utc::now().timestamp_millis());
                    }
                    w.last_error = None;
                }
                info!(
                    pid = ?pid,
                    python_version = ?w.python_version,
                    "managed Python sidecar worker connected"
                );
            }
            WorkerInboundMsg::ScriptReloadAck {
                req_id,
                script_id,
                ok,
                state,
                trigger_summary,
                declared_memory_tags,
                declared_derived_tags,
                error,
            } => {
                {
                    let mut scripts = self.scripts.write();
                    if let Some(rec) = scripts.get_mut(&script_id) {
                        if !rec.enabled {
                            rec.state = ScriptRunState::Disabled;
                        } else if ok {
                            rec.state = state.unwrap_or(ScriptRunState::Running);
                            rec.last_error = None;
                        } else {
                            rec.state = ScriptRunState::Faulted;
                            rec.errors = rec.errors.saturating_add(1);
                            rec.last_error = error.clone();
                            if let Some(err_msg) = &error {
                                rec.push_log(ScriptLogEntry {
                                    timestamp_ms: Utc::now().timestamp_millis(),
                                    level: "ERROR".to_string(),
                                    message: err_msg.clone(),
                                });
                            }
                        }
                        if let Some(ts) = trigger_summary {
                            rec.trigger_summary = ts;
                        }
                        if let Some(mems) = declared_memory_tags {
                            rec.declared_memory_tags = mems;
                        }
                        if let Some(ders) = declared_derived_tags {
                            rec.declared_derived_tags = ders;
                        }
                        rec.updated_at_ms = Utc::now().timestamp_millis();
                    }
                }
                if let Some(tx) = self.pending_rpcs.lock().remove(&req_id) {
                    let _ = tx.send(raw_val);
                }
            }
            WorkerInboundMsg::ScriptUnloadAck {
                req_id,
                script_id,
                ok,
                error,
            } => {
                if !ok {
                    warn!(script_id = %script_id, error = ?error, "python worker reported error unloading script");
                }
                if let Some(tx) = self.pending_rpcs.lock().remove(&req_id) {
                    let _ = tx.send(raw_val);
                }
            }
            WorkerInboundMsg::ScriptDryRunResult {
                req_id,
                ok,
                script_id,
                duration_ms,
                handlers_invoked,
                memory_writes,
                plc_writes,
                logs,
                error,
                source,
            } => {
                let resp = DryRunScriptResponse {
                    ok,
                    script_id,
                    duration_ms,
                    handlers_invoked,
                    memory_writes,
                    plc_writes,
                    logs,
                    error,
                    source,
                };
                if let Some(tx) = self.pending_rpcs.lock().remove(&req_id) {
                    if let Ok(val) = serde_json::to_value(resp) {
                        let _ = tx.send(val);
                    }
                }
            }
            WorkerInboundMsg::ScriptTelemetry {
                script_id,
                state,
                runs,
                errors,
                queue_dropped,
                p95_ms,
                last_run_ms,
                last_error,
            } => {
                let mut scripts = self.scripts.write();
                if let Some(rec) = scripts.get_mut(&script_id) {
                    if rec.enabled {
                        if let Some(st) = state {
                            rec.state = st;
                        }
                    }
                    rec.runs = runs;
                    rec.errors = errors;
                    rec.queue_dropped = queue_dropped;
                    rec.p95_ms = p95_ms;
                    rec.last_run_ms = last_run_ms;
                    rec.last_error = last_error;
                }
            }
            WorkerInboundMsg::ScriptLog {
                script_id,
                timestamp_ms,
                level,
                message,
            } => {
                let mut scripts = self.scripts.write();
                if let Some(rec) = scripts.get_mut(&script_id) {
                    rec.push_log(ScriptLogEntry {
                        timestamp_ms: timestamp_ms.unwrap_or_else(|| Utc::now().timestamp_millis()),
                        level,
                        message,
                    });
                }
            }
        }
    }
}

async fn stop_child_process(
    mgr: &Arc<ScriptManager>,
    child: &mut tokio::process::Child,
    child_stdin: &mut Option<tokio::process::ChildStdin>,
) {
    // Ask worker to shut down gracefully over WS first if connected
    let tx = { mgr.worker.read().ctrl_tx.clone() };
    if let Some(tx) = tx {
        let _ = tx.try_send(r#"{"op":"worker_shutdown"}"#.to_string());
    }
    // Dropping stdin closes the pipe -> Python's stdin EOF death-sentinel exits cleanly!
    drop(child_stdin.take());

    match tokio::time::timeout(WORKER_GRACEFUL_STOP_TIMEOUT, child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_millis(500), child.wait()).await;
        }
    }
}

async fn run_worker_supervisor(
    weak_mgr: Weak<ScriptManager>,
    python_bin: PathBuf,
    sdk_dir: PathBuf,
    http_base_url: String,
    ws_url: String,
    token: String,
    mut cmd_rx: mpsc::UnboundedReceiver<SupervisorCmd>,
) {
    let mut backoff_secs = WORKER_BACKOFF_MIN_SECS;

    let pythonpath = match std::env::var_os("PYTHONPATH") {
        Some(existing) if !existing.is_empty() => {
            let mut paths = vec![sdk_dir.clone()];
            paths.extend(std::env::split_paths(&existing));
            std::env::join_paths(paths).unwrap_or_else(|_| sdk_dir.as_os_str().to_os_string())
        }
        _ => sdk_dir.as_os_str().to_os_string(),
    };

    loop {
        let Some(mgr) = weak_mgr.upgrade() else {
            break;
        };

        let mut cmd = tokio::process::Command::new(&python_bin);
        cmd.args(["-u", "-m", "suremimi.worker"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .env("PYTHONUTF8", "1")
            .env("PYTHONUNBUFFERED", "1")
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .env("SUREMIMI_WORKER_URL", &http_base_url)
            .env("SUREMIMI_WORKER_WS_URL", &ws_url)
            .env("SUREMIMI_WORKER_TOKEN", &token)
            .env("PYTHONPATH", &pythonpath);

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let spawn_started = Instant::now();
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                let err_msg = format!("failed to spawn python worker: {err}");
                warn!(python_bin = %python_bin.display(), %err, "failed to spawn Python sidecar worker");
                {
                    let mut w = mgr.worker.write();
                    w.state = WorkerRunState::Crashed;
                    w.connected = false;
                    w.pid = None;
                    w.restarts = w.restarts.saturating_add(1);
                    w.last_error = Some(err_msg);
                }
                drop(mgr);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {
                        backoff_secs = (backoff_secs * 2).min(WORKER_BACKOFF_MAX_SECS);
                        continue;
                    }
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(SupervisorCmd::Restart) => {
                                backoff_secs = WORKER_BACKOFF_MIN_SECS;
                                continue;
                            }
                            Some(SupervisorCmd::Shutdown) | None => break,
                        }
                    }
                }
            }
        };

        let pid = child.id();
        {
            let mut w = mgr.worker.write();
            w.pid = pid;
            if w.state != WorkerRunState::Connected {
                w.state = WorkerRunState::Starting;
            }
        }
        info!(
            pid = ?pid,
            python_bin = %python_bin.display(),
            ws_url = %ws_url,
            "spawned managed Python sidecar worker"
        );

        // KEEP `child_stdin` alive for the lifetime of the child!
        // When Rust exits or dies abruptly (even SIGKILL), OS kernel closes the pipe -> Python exits!
        let mut child_stdin = child.stdin.take();

        if let Some(stdout) = child.stdout.take() {
            tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    debug!(target: "suremimi::python_worker", "[stdout] {line}");
                }
            });
        }
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    debug!(target: "suremimi::python_worker", "[stderr] {line}");
                }
            });
        }

        // Release strong Arc while awaiting child exit so dropping `ScriptManager` can cleanly stop us
        drop(mgr);

        let should_restart_immediately = tokio::select! {
            wait_res = child.wait() => {
                    drop(child_stdin.take());
                    let Some(mgr) = weak_mgr.upgrade() else {
                        return;
                    };
                    let exit_desc = match wait_res {
                        Ok(status) => format!("python worker exited unexpectedly ({status})"),
                        Err(err) => format!("python worker wait error: {err}"),
                    };
                    warn!(pid = ?pid, reason = %exit_desc, "managed Python worker terminated");
                    {
                        let mut w = mgr.worker.write();
                        w.connected = false;
                        w.connected_at_ms = None;
                        w.ctrl_tx = None;
                        w.pid = None;
                        w.restarts = w.restarts.saturating_add(1);
                        w.state = WorkerRunState::Crashed;
                        w.last_error = Some(exit_desc);
                    }
                    {
                        let mut scripts = mgr.scripts.write();
                        for rec in scripts.values_mut() {
                            if rec.enabled {
                                rec.state = ScriptRunState::PendingWorker;
                            }
                        }
                    }
                    mgr.pending_rpcs.lock().clear();

                    if spawn_started.elapsed() >= Duration::from_secs(5) {
                        backoff_secs = WORKER_BACKOFF_MIN_SECS;
                    }
                    false
                }
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(SupervisorCmd::Shutdown) | None => {
                            if let Some(mgr) = weak_mgr.upgrade() {
                                stop_child_process(&mgr, &mut child, &mut child_stdin).await;
                                let mut w = mgr.worker.write();
                                w.connected = false;
                                w.connected_at_ms = None;
                                w.ctrl_tx = None;
                                w.pid = None;
                                w.state = WorkerRunState::Disabled;
                            } else {
                                drop(child_stdin.take());
                                let _ = child.kill().await;
                            }
                            return;
                        }
                        Some(SupervisorCmd::Restart) => {
                            if let Some(mgr) = weak_mgr.upgrade() {
                                stop_child_process(&mgr, &mut child, &mut child_stdin).await;
                                {
                                    let mut w = mgr.worker.write();
                                    w.connected = false;
                                    w.connected_at_ms = None;
                                    w.ctrl_tx = None;
                                    w.pid = None;
                                    w.restarts = w.restarts.saturating_add(1);
                                    w.state = WorkerRunState::Restarting;
                                }
                                {
                                    let mut scripts = mgr.scripts.write();
                                    for rec in scripts.values_mut() {
                                        if rec.enabled {
                                            rec.state = ScriptRunState::PendingWorker;
                                        }
                                    }
                                }
                                mgr.pending_rpcs.lock().clear();
                                backoff_secs = WORKER_BACKOFF_MIN_SECS;
                                true
                            } else {
                                drop(child_stdin.take());
                                let _ = child.kill().await;
                                return;
                            }
                        }
                    }
                }
        };

        if should_restart_immediately {
            continue;
        }

        if let Some(mgr) = weak_mgr.upgrade() {
            let mut w = mgr.worker.write();
            if w.state == WorkerRunState::Crashed {
                w.state = WorkerRunState::Restarting;
            }
        } else {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {
                backoff_secs = (backoff_secs * 2).min(WORKER_BACKOFF_MAX_SECS);
            }
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(SupervisorCmd::Restart) => {
                        backoff_secs = WORKER_BACKOFF_MIN_SECS;
                    }
                    Some(SupervisorCmd::Shutdown) | None => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_python_derived_extractor_handles_single_multi_and_multiline() {
        let code = r#"
from suremimi import derived_tag, memory_tag

# comment: derived_tag("Ignored/A", "Ignored/B")
@derived_tag(
    sources=["Plant/Oven/Temp", 'Plant/Oven/SetPoint'],
    target="Virtual/Oven/DeltaT",
    unit="°C",
)
async def calc_delta(ctx, ev):
    return 0.0

@derived_tag("Plant/Line1/Raw", "Virtual/Line1/Scaled")
def scale_val(ctx, ev):
    return ev.value * 2

@memory_tag("Virtual/KPI/Counter", data_type="Int64")
def dummy():
    pass
"#;
        let derived = extract_derived_tags_from_python_source(code);
        assert_eq!(derived.len(), 2);
        assert_eq!(
            derived[0],
            DeclaredDerivedSpec {
                sources: vec![
                    "Plant/Oven/Temp".to_string(),
                    "Plant/Oven/SetPoint".to_string()
                ],
                target: "Virtual/Oven/DeltaT".to_string(),
            }
        );
        assert_eq!(
            derived[1],
            DeclaredDerivedSpec {
                sources: vec!["Plant/Line1/Raw".to_string()],
                target: "Virtual/Line1/Scaled".to_string(),
            }
        );

        let mems = extract_memory_tags_from_python_source(code);
        assert_eq!(mems, vec!["Virtual/KPI/Counter".to_string()]);
    }

    #[test]
    fn dag_cycle_checker_rejects_self_loop_and_multi_hop_cycles() {
        assert!(check_derived_dag_acyclic(&[
            ("A".into(), "B".into()),
            ("B".into(), "C".into()),
        ])
        .is_ok());

        let self_err = check_derived_dag_acyclic(&[("A".into(), "A".into())]).unwrap_err();
        assert!(self_err.contains("derived tag cycle detected"));

        let cycle_err = check_derived_dag_acyclic(&[
            ("A".into(), "B".into()),
            ("B".into(), "C".into()),
            ("C".into(), "A".into()),
        ])
        .unwrap_err();
        assert!(cycle_err.contains("derived tag cycle detected"));
    }

    #[test]
    fn resolves_python_sdk_dir_and_worker_token_is_64_hex() {
        let mgr = ScriptManager::new();
        assert_eq!(mgr.worker_token().len(), 64);
        assert!(mgr.verify_worker_token(mgr.worker_token()));
        assert!(!mgr.verify_worker_token("wrong-token"));

        let sdk = resolve_python_sdk_dir(None);
        assert!(sdk.is_some(), "expected python/sdk directory to resolve");
    }
}
