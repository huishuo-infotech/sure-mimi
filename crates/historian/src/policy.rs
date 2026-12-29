//! Per-tag historical storage policy resolution, pre-ingest dirty-data sanitization,
//! decoupled historian deadband evaluation (`none | absolute | percent | sdt`),
//! periodic/hybrid/heartbeat archival, and retroactive TSDB cleanup descriptors.

use crate::point::HistoryPoint;
use crate::sdt::{SdtCompressor, SdtConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use suremimi_core_types::{
    DirtyDataAction, DirtyDataPolicyConfig, DirtyQualityPolicy, HistorianRuntimeConfig,
    HistoryDeadbandMode, HistoryGroupConfig, HistoryPolicyOverride, HistoryStorageMode, Quality,
    TagId, TagValue,
};

const DEFAULT_SENTINEL_EPSILON: f64 = 1e-6;
const DEFAULT_MAX_FUTURE_SKEW_MS: u64 = 5_000;
const DEFAULT_PERIODIC_INTERVAL_MS: u64 = 1_000;

/// Categorized pre-ingest dirty-data sanitizer & storage-mode telemetry counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SanitizerCounters {
    pub dropped_dirty_points: u64,
    pub clamped_dirty_points: u64,
    pub marked_bad_points: u64,
    pub dropped_non_finite: u64,
    pub dropped_quality: u64,
    pub dropped_out_of_range: u64,
    pub dropped_sentinel: u64,
    pub dropped_spike: u64,
    pub dropped_clock_skew: u64,
    pub periodic_points: u64,
    pub heartbeat_points: u64,
}

/// Fully resolved pre-ingest dirty-data rules for a single tag.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResolvedDirtyDataPolicy {
    pub reject_non_finite: bool,
    pub quality_policy: DirtyQualityPolicy,
    pub valid_range: Option<[f64; 2]>,
    pub sentinel_values: Vec<f64>,
    pub sentinel_epsilon: f64,
    pub max_roc_per_sec: Option<f64>,
    pub spike_confirm_samples: u8,
    pub max_future_skew_ns: i64,
    pub reject_backward_timestamps: bool,
    pub on_violation: DirtyDataAction,
}

impl Default for ResolvedDirtyDataPolicy {
    fn default() -> Self {
        Self {
            reject_non_finite: true,
            quality_policy: DirtyQualityPolicy::KeepAll,
            valid_range: None,
            sentinel_values: Vec::new(),
            sentinel_epsilon: DEFAULT_SENTINEL_EPSILON,
            max_roc_per_sec: None,
            spike_confirm_samples: 0,
            max_future_skew_ns: 0,
            reject_backward_timestamps: false,
            on_violation: DirtyDataAction::Drop,
        }
    }
}

impl ResolvedDirtyDataPolicy {
    /// Resolve layered `DirtyDataPolicyConfig` (global default -> group -> tag override).
    ///
    /// When no dirty-data config is explicitly set at any layer, preserves backward-compatible
    /// defaults (`reject_non_finite = true`, `quality_policy = keep_all`, `max_future_skew = 0`,
    /// `reject_backward_timestamps = false`) so existing tests with synthetic timestamps work
    /// seamlessly; as soon as any dirty-data section is configured, applies production defaults
    /// (`transition_only`, `5000ms` future skew, backward timestamp rejection) unless overridden.
    pub fn from_config(cfg: &DirtyDataPolicyConfig, explicit_dirty_rules: bool) -> Self {
        let mut valid_range = cfg.valid_range.and_then(|[a, b]| {
            if a.is_finite() && b.is_finite() {
                Some(if a <= b { [a, b] } else { [b, a] })
            } else {
                None
            }
        });
        if let Some([lo, hi]) = valid_range {
            if !lo.is_finite() || !hi.is_finite() {
                valid_range = None;
            }
        }
        let max_roc_per_sec = cfg
            .max_roc_per_sec
            .filter(|v| v.is_finite() && *v > 0.0);
        let default_future_ms = if explicit_dirty_rules {
            DEFAULT_MAX_FUTURE_SKEW_MS
        } else {
            0
        };
        let max_future_skew_ns = cfg
            .max_future_skew_ms
            .unwrap_or(default_future_ms)
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64;

        Self {
            reject_non_finite: cfg.reject_non_finite.unwrap_or(true),
            quality_policy: cfg.quality_policy.unwrap_or(if explicit_dirty_rules {
                DirtyQualityPolicy::TransitionOnly
            } else {
                DirtyQualityPolicy::KeepAll
            }),
            valid_range,
            sentinel_values: cfg
                .sentinel_values
                .clone()
                .unwrap_or_default()
                .into_iter()
                .filter(|v| v.is_finite())
                .collect(),
            sentinel_epsilon: cfg
                .sentinel_epsilon
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(DEFAULT_SENTINEL_EPSILON),
            max_roc_per_sec,
            spike_confirm_samples: cfg.spike_confirm_samples.unwrap_or(0),
            max_future_skew_ns,
            reject_backward_timestamps: cfg
                .reject_backward_timestamps
                .unwrap_or(explicit_dirty_rules),
            on_violation: cfg.on_violation.unwrap_or(DirtyDataAction::Drop),
        }
    }
}

/// Fully resolved historian storage policy for one tag.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResolvedTagHistoryPolicy {
    pub group_name: Option<String>,
    pub mode: HistoryStorageMode,
    pub sample_interval_ms: u64,
    pub min_interval_ns: i64,
    pub max_gap_ns: i64,
    pub deadband_mode: HistoryDeadbandMode,
    pub deadband_value: f64,
    pub min_change: f64,
    pub dirty_data: ResolvedDirtyDataPolicy,
}

impl ResolvedTagHistoryPolicy {
    /// Construct a default `on_change` policy from legacy `SdtConfig` + `enable_sdt`.
    pub fn from_sdt(enable_sdt: bool, sdt: SdtConfig) -> Self {
        Self {
            group_name: None,
            mode: HistoryStorageMode::OnChange,
            sample_interval_ms: 0,
            min_interval_ns: sdt.comp_min_interval_ns.max(0),
            max_gap_ns: sdt.comp_max_interval_ns.max(0),
            deadband_mode: if enable_sdt {
                HistoryDeadbandMode::Sdt
            } else {
                HistoryDeadbandMode::None
            },
            deadband_value: sdt.comp_dev.max(0.0),
            min_change: 0.0,
            dirty_data: ResolvedDirtyDataPolicy::default(),
        }
    }

    pub fn to_sdt_config(&self) -> SdtConfig {
        SdtConfig {
            comp_dev: self.deadband_value.max(0.0),
            comp_max_interval_ns: self.max_gap_ns.max(0),
            comp_min_interval_ns: self.min_interval_ns.max(0),
        }
    }
}

/// Resolve the effective [`ResolvedTagHistoryPolicy`] for a tag by layering:
/// `1. Historian global defaults -> 2. Named HistoryGroupConfig -> 3. Tag/Ontology override`.
pub fn resolve_tag_history_policy(
    historian: &HistorianRuntimeConfig,
    default_enable_sdt: bool,
    default_sdt: SdtConfig,
    tag_group: Option<&str>,
    tag_override: Option<&HistoryPolicyOverride>,
) -> ResolvedTagHistoryPolicy {
    let mut mode = HistoryStorageMode::OnChange;
    let mut sample_interval_ms = 0u64;
    let mut min_interval_ms = (default_sdt.comp_min_interval_ns.max(0) / 1_000_000) as u64;
    let mut max_gap_ms = (default_sdt.comp_max_interval_ns.max(0) / 1_000_000) as u64;
    let mut deadband_mode = if default_enable_sdt {
        HistoryDeadbandMode::Sdt
    } else {
        HistoryDeadbandMode::None
    };
    let mut deadband_value = default_sdt.comp_dev.max(0.0);
    let mut min_change = 0.0f64;

    if let Some(v) = historian.sdt_min_interval_ms {
        min_interval_ms = v;
    }
    if let Some(v) = historian.sdt_max_interval_ms {
        max_gap_ms = v;
    }
    if let Some(v) = historian.sdt_deviation {
        deadband_value = v.max(0.0);
    }

    let mut dirty_cfg = historian.dirty_data.clone();
    let mut has_explicit_dirty = !historian.dirty_data.is_empty();

    let resolved_group_name = tag_group
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            historian
                .default_group
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned);

    if let Some(ref gname) = resolved_group_name {
        if let Some(grp) = historian.groups.iter().find(|g| g.name == *gname) {
            apply_group_to_vars(
                grp,
                &mut mode,
                &mut sample_interval_ms,
                &mut min_interval_ms,
                &mut max_gap_ms,
                &mut deadband_mode,
                &mut deadband_value,
                &mut min_change,
                &mut dirty_cfg,
                &mut has_explicit_dirty,
            );
        }
    }

    if let Some(ov) = tag_override {
        if let Some(m) = ov.mode {
            mode = m;
        }
        if let Some(v) = ov.sample_interval_ms {
            sample_interval_ms = v;
        }
        if let Some(v) = ov.min_interval_ms {
            min_interval_ms = v;
        }
        if let Some(v) = ov.max_gap_ms {
            max_gap_ms = v;
        }
        if let Some(dm) = ov.deadband_mode {
            deadband_mode = dm;
        }
        if let Some(dv) = ov.deadband_value {
            deadband_value = dv.max(0.0);
        }
        if let Some(mc) = ov.min_change {
            min_change = mc.max(0.0);
        }
        if !ov.dirty_data.is_empty() {
            has_explicit_dirty = true;
            dirty_cfg.merge_from(&ov.dirty_data);
        }
    }

    if matches!(mode, HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid)
        && sample_interval_ms == 0
    {
        sample_interval_ms = DEFAULT_PERIODIC_INTERVAL_MS;
    }

    ResolvedTagHistoryPolicy {
        group_name: resolved_group_name,
        mode,
        sample_interval_ms,
        min_interval_ns: min_interval_ms
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
        max_gap_ns: max_gap_ms
            .saturating_mul(1_000_000)
            .min(i64::MAX as u64) as i64,
        deadband_mode,
        deadband_value: deadband_value.max(0.0),
        min_change: min_change.max(0.0),
        dirty_data: ResolvedDirtyDataPolicy::from_config(&dirty_cfg, has_explicit_dirty),
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_group_to_vars(
    grp: &HistoryGroupConfig,
    mode: &mut HistoryStorageMode,
    sample_interval_ms: &mut u64,
    min_interval_ms: &mut u64,
    max_gap_ms: &mut u64,
    deadband_mode: &mut HistoryDeadbandMode,
    deadband_value: &mut f64,
    min_change: &mut f64,
    dirty_cfg: &mut DirtyDataPolicyConfig,
    has_explicit_dirty: &mut bool,
) {
    *mode = grp.mode;
    if let Some(v) = grp.sample_interval_ms {
        *sample_interval_ms = v;
    }
    if let Some(v) = grp.min_interval_ms {
        *min_interval_ms = v;
    }
    if let Some(v) = grp.max_gap_ms {
        *max_gap_ms = v;
    }
    if let Some(dm) = grp.deadband_mode {
        *deadband_mode = dm;
    }
    if let Some(dv) = grp.deadband_value {
        *deadband_value = dv.max(0.0);
    }
    if let Some(mc) = grp.min_change {
        *min_change = mc.max(0.0);
    }
    if !grp.dirty_data.is_empty() {
        *has_explicit_dirty = true;
        dirty_cfg.merge_from(&grp.dirty_data);
    }
}

/// Request payload for retroactive TSDB dirty-data & retention cleanup (`POST /api/v1/historian/cleanup`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HistoryCleanupRequest {
    /// Optional single tag path filter (omit to clean across all tags in sink).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_path: Option<String>,
    /// Optional inclusive start timestamp in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_ms: Option<i64>,
    /// Optional inclusive end timestamp in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_ms: Option<i64>,
    /// Delete points strictly older than `before_ms` (retention TTL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before_ms: Option<i64>,
    /// Delete points whose quality is `Bad` (`(quality & 0xC000) == 0`).
    #[serde(default)]
    pub purge_bad_quality: bool,
    /// Delete points whose numeric value is `NaN` or `±Infinity`.
    #[serde(default)]
    pub purge_non_finite: bool,
    /// Delete numeric points strictly outside `[min, max]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_range: Option<[f64; 2]>,
    /// Delete numeric points matching any sentinel value (within `sentinel_epsilon`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sentinel_values: Vec<f64>,
    /// Tolerance for sentinel matching (default `1e-6`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sentinel_epsilon: Option<f64>,
    /// When `true`, evaluate matching count without deleting data.
    #[serde(default)]
    pub dry_run: bool,
}

impl HistoryCleanupRequest {
    /// Returns `true` if at least one cleanup predicate is configured.
    pub fn has_any_predicate(&self) -> bool {
        self.before_ms.is_some()
            || self.purge_bad_quality
            || self.purge_non_finite
            || self.valid_range.is_some()
            || !self.sentinel_values.is_empty()
            || (self.from_ms.is_some() && self.to_ms.is_some() && self.tag_path.is_some())
    }

    /// Evaluate whether an in-memory [`HistoryPoint`] should be purged by this cleanup request.
    pub fn matches_point(&self, pt: &HistoryPoint) -> bool {
        if let Some(ref target) = self.tag_path {
            if pt.tag_path != *target {
                return false;
            }
        }
        let ts_ms = pt.timestamp_ns / 1_000_000;
        if let Some(from) = self.from_ms {
            if ts_ms < from {
                return false;
            }
        }
        if let Some(to) = self.to_ms {
            if ts_ms > to {
                return false;
            }
        }

        let has_value_or_quality_predicate = self.purge_bad_quality
            || self.purge_non_finite
            || self.valid_range.is_some()
            || !self.sentinel_values.is_empty();

        if let Some(before) = self.before_ms {
            if ts_ms < before {
                return true;
            }
            if !has_value_or_quality_predicate {
                return false;
            }
        }

        if !has_value_or_quality_predicate {
            // Explicit time-range + tag_path deletion when no quality/value predicate was given
            return self.from_ms.is_some() && self.to_ms.is_some() && self.tag_path.is_some();
        }

        if self.purge_bad_quality && pt.quality.is_bad() {
            return true;
        }
        if let Some(v) = pt.value.as_f64() {
            if self.purge_non_finite && !v.is_finite() {
                return true;
            }
            if v.is_finite() {
                if let Some([a, b]) = self.valid_range {
                    let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                    if v < lo || v > hi {
                        return true;
                    }
                }
                if !self.sentinel_values.is_empty() {
                    let eps = self
                        .sentinel_epsilon
                        .filter(|e| e.is_finite() && *e >= 0.0)
                        .unwrap_or(DEFAULT_SENTINEL_EPSILON);
                    if self.sentinel_values.iter().any(|&s| (v - s).abs() <= eps) {
                        return true;
                    }
                }
            }
        }
        false
    }
}

/// Summary report returned by [`crate::sink::HistorySink::cleanup`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryCleanupReport {
    pub sink: String,
    pub dry_run: bool,
    pub matched_points: u64,
    pub deleted_points: u64,
    pub executed_statements: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

fn replace_numeric_value(orig: &TagValue, new_v: f64) -> TagValue {
    match orig {
        TagValue::F64(_) => TagValue::F64(new_v),
        TagValue::F32(_) => TagValue::F32(new_v as f32),
        TagValue::I64(_) => TagValue::I64(new_v.round() as i64),
        TagValue::I32(_) => TagValue::I32(new_v.round().clamp(i32::MIN as f64, i32::MAX as f64) as i32),
        other => other.clone(),
    }
}

#[derive(Clone, Debug, Default)]
struct TagSanitizerState {
    last_accepted_ts_ns: Option<i64>,
    last_good_numeric: Option<(f64, i64)>,
    last_quality: Option<Quality>,
    /// Candidate single-sample spike held pending confirmation: `(first_spike_point, confirmed_count)`.
    pending_spike: Option<(HistoryPoint, u8)>,
}

impl TagSanitizerState {
    /// Validate and clean one incoming sample against `policy`, updating `counters`.
    /// May return 0, 1, or 2 clean points (2 when a held spike is confirmed as a true step-change).
    fn sanitize(
        &mut self,
        mut pt: HistoryPoint,
        policy: &ResolvedDirtyDataPolicy,
        now_ns: i64,
        allow_same_ts: bool,
        counters: &mut SanitizerCounters,
    ) -> Vec<HistoryPoint> {
        // 1. Timestamp integrity (backward & future clock skew)
        if policy.reject_backward_timestamps {
            if let Some(prev_ts) = self.last_accepted_ts_ns {
                let backward = if allow_same_ts {
                    pt.timestamp_ns < prev_ts
                } else {
                    pt.timestamp_ns <= prev_ts
                };
                if backward {
                    counters.dropped_dirty_points += 1;
                    counters.dropped_clock_skew += 1;
                    return Vec::new();
                }
            }
        }
        if policy.max_future_skew_ns > 0
            && now_ns > 0
            && pt.timestamp_ns > now_ns.saturating_add(policy.max_future_skew_ns)
        {
            counters.dropped_dirty_points += 1;
            counters.dropped_clock_skew += 1;
            return Vec::new();
        }

        // 2. Non-finite IEEE-754 guard (NaN / ±Infinity)
        if policy.reject_non_finite {
            if let Some(v) = pt.value.as_f64() {
                if !v.is_finite() {
                    counters.dropped_dirty_points += 1;
                    counters.dropped_non_finite += 1;
                    return Vec::new();
                }
            }
        }

        // 3. Quality policy
        match policy.quality_policy {
            DirtyQualityPolicy::KeepAll => {}
            DirtyQualityPolicy::DropBad => {
                if pt.quality.is_bad() {
                    counters.dropped_dirty_points += 1;
                    counters.dropped_quality += 1;
                    return Vec::new();
                }
            }
            DirtyQualityPolicy::DropNonGood => {
                if !pt.quality.is_good() {
                    counters.dropped_dirty_points += 1;
                    counters.dropped_quality += 1;
                    return Vec::new();
                }
            }
            DirtyQualityPolicy::TransitionOnly => {
                if !pt.quality.is_good() && self.last_quality == Some(pt.quality) {
                    counters.dropped_dirty_points += 1;
                    counters.dropped_quality += 1;
                    return Vec::new();
                }
            }
        }

        // 4. Numeric domain checks (only applied to finite numeric values on non-Bad samples)
        let mut numeric_good = pt.quality.is_good();
        if let Some(mut v) = pt.value.as_f64() {
            if v.is_finite() && pt.quality.is_good() {
                // 4a. PLC disconnect / error sentinel values (e.g. 32767, -32768)
                if !policy.sentinel_values.is_empty()
                    && policy
                        .sentinel_values
                        .iter()
                        .any(|&s| (v - s).abs() <= policy.sentinel_epsilon)
                {
                    match policy.on_violation {
                        DirtyDataAction::Drop | DirtyDataAction::Clamp => {
                            counters.dropped_dirty_points += 1;
                            counters.dropped_sentinel += 1;
                            return Vec::new();
                        }
                        DirtyDataAction::MarkBad => {
                            pt.quality = Quality::BAD_CONFIG_ERROR;
                            numeric_good = false;
                            counters.marked_bad_points += 1;
                        }
                    }
                }

                // 4b. Physical engineering valid_range [lo, hi]
                if numeric_good {
                    if let Some([lo, hi]) = policy.valid_range {
                        if v < lo || v > hi {
                            match policy.on_violation {
                                DirtyDataAction::Drop => {
                                    counters.dropped_dirty_points += 1;
                                    counters.dropped_out_of_range += 1;
                                    return Vec::new();
                                }
                                DirtyDataAction::Clamp => {
                                    v = v.clamp(lo, hi);
                                    pt.value = replace_numeric_value(&pt.value, v);
                                    counters.clamped_dirty_points += 1;
                                }
                                DirtyDataAction::MarkBad => {
                                    pt.quality = Quality::BAD_CONFIG_ERROR;
                                    numeric_good = false;
                                    counters.marked_bad_points += 1;
                                }
                            }
                        }
                    }
                }

                // 4c. Rate-of-Change (ROC) & optional single-sample spike filter
                if numeric_good {
                    if let Some(max_roc) = policy.max_roc_per_sec {
                        if let Some((prev_v, prev_ts)) = self.last_good_numeric {
                            let dt_ns = pt.timestamp_ns - prev_ts;
                            if dt_ns > 0 {
                                let dt_s = (dt_ns as f64) / 1_000_000_000.0;
                                let roc = (v - prev_v).abs() / dt_s;
                                if roc > max_roc {
                                    if policy.spike_confirm_samples > 0 {
                                        if let Some((pending_pt, count)) = self.pending_spike.take() {
                                            let pend_v =
                                                pending_pt.value.as_f64().unwrap_or(prev_v);
                                            let same_side =
                                                (v - prev_v).signum() == (pend_v - prev_v).signum();
                                            let next_count = count.saturating_add(1);
                                            if same_side
                                                && next_count >= policy.spike_confirm_samples
                                            {
                                                // Confirmed real step-change: release pending + current
                                                self.last_accepted_ts_ns = Some(pt.timestamp_ns);
                                                self.last_quality = Some(pt.quality);
                                                self.last_good_numeric = Some((v, pt.timestamp_ns));
                                                return vec![pending_pt, pt];
                                            } else if same_side {
                                                self.pending_spike = Some((pending_pt, next_count));
                                                return Vec::new();
                                            } else {
                                                // Previous candidate contradicted -> drop it as spike
                                                counters.dropped_dirty_points += 1;
                                                counters.dropped_spike += 1;
                                                self.pending_spike = Some((pt, 0));
                                                return Vec::new();
                                            }
                                        } else {
                                            self.pending_spike = Some((pt, 0));
                                            return Vec::new();
                                        }
                                    }

                                    match policy.on_violation {
                                        DirtyDataAction::Drop => {
                                            counters.dropped_dirty_points += 1;
                                            counters.dropped_spike += 1;
                                            return Vec::new();
                                        }
                                        DirtyDataAction::Clamp => {
                                            let max_step = max_roc * dt_s;
                                            v = prev_v + (v - prev_v).clamp(-max_step, max_step);
                                            pt.value = replace_numeric_value(&pt.value, v);
                                            counters.clamped_dirty_points += 1;
                                        }
                                        DirtyDataAction::MarkBad => {
                                            pt.quality = Quality::BAD_CONFIG_ERROR;
                                            numeric_good = false;
                                            counters.marked_bad_points += 1;
                                        }
                                    }
                                } else if self.pending_spike.take().is_some() {
                                    // Signal returned inside valid ROC corridor -> previous candidate was a transient spike!
                                    counters.dropped_dirty_points += 1;
                                    counters.dropped_spike += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        self.last_accepted_ts_ns = Some(pt.timestamp_ns);
        self.last_quality = Some(pt.quality);
        if numeric_good {
            if let Some(v) = pt.value.as_f64() {
                if v.is_finite() {
                    self.last_good_numeric = Some((v, pt.timestamp_ns));
                }
            }
        }
        vec![pt]
    }
}

#[derive(Clone, Debug)]
struct TagHistoryState {
    policy: ResolvedTagHistoryPolicy,
    sanitizer: TagSanitizerState,
    sdt: Option<SdtCompressor>,
    last_archived: Option<HistoryPoint>,
    last_archived_wall_ns: i64,
}

impl TagHistoryState {
    fn new(policy: ResolvedTagHistoryPolicy) -> Self {
        let sdt = if policy.deadband_mode == HistoryDeadbandMode::Sdt {
            Some(SdtCompressor::new(policy.to_sdt_config()))
        } else {
            None
        };
        Self {
            policy,
            sanitizer: TagSanitizerState::default(),
            sdt,
            last_archived: None,
            last_archived_wall_ns: 0,
        }
    }

    fn update_policy(&mut self, policy: ResolvedTagHistoryPolicy) {
        let sdt_changed = policy.deadband_mode != self.policy.deadband_mode
            || (policy.deadband_mode == HistoryDeadbandMode::Sdt
                && policy.to_sdt_config() != self.policy.to_sdt_config());
        self.policy = policy;
        if sdt_changed {
            self.sdt = if self.policy.deadband_mode == HistoryDeadbandMode::Sdt {
                Some(SdtCompressor::new(self.policy.to_sdt_config()))
            } else {
                None
            };
        }
    }

    fn evaluate_on_change(
        &mut self,
        point: HistoryPoint,
        now_ns: i64,
        counters: &mut SanitizerCounters,
    ) -> Vec<HistoryPoint> {
        if self.policy.mode == HistoryStorageMode::Periodic {
            return Vec::new();
        }

        let clean_pts =
            self.sanitizer
                .sanitize(point, &self.policy.dirty_data, now_ns, false, counters);
        if clean_pts.is_empty() {
            return Vec::new();
        }

        let mut archived = Vec::with_capacity(clean_pts.len());
        for pt in clean_pts {
            let emitted = self.apply_deadband_and_change_gate(pt);
            if !emitted.is_empty() {
                if let Some(last) = emitted.last() {
                    self.last_archived = Some(last.clone());
                    self.last_archived_wall_ns = if now_ns > 0 { now_ns } else { last.timestamp_ns };
                }
                archived.extend(emitted);
            }
        }
        archived
    }

    fn apply_deadband_and_change_gate(&mut self, pt: HistoryPoint) -> Vec<HistoryPoint> {
        // First point for this tag always establishes the initial anchor.
        let Some(anchor) = self.last_archived.clone() else {
            if let Some(sdt) = &mut self.sdt {
                return sdt.push(pt);
            }
            return vec![pt];
        };

        let dt = pt.timestamp_ns - anchor.timestamp_ns;
        let quality_changed = pt.quality != anchor.quality;
        let max_gap_expired = self.policy.max_gap_ns > 0 && dt >= self.policy.max_gap_ns;

        // Quality transitions always pass immediately so fault/recovery edges are never hidden.
        if quality_changed {
            if let Some(sdt) = &mut self.sdt {
                return sdt.push(pt);
            }
            return vec![pt];
        }

        // Minimum interval throttle (only when max_gap has not expired)
        if !max_gap_expired && self.policy.min_interval_ns > 0 && dt < self.policy.min_interval_ns {
            return Vec::new();
        }

        // Optional minimum numeric change gate (`min_change`)
        if !max_gap_expired && self.policy.min_change > 0.0 {
            if let (Some(v_old), Some(v_new)) = (anchor.value.as_f64(), pt.value.as_f64()) {
                if (v_new - v_old).abs() < self.policy.min_change {
                    return Vec::new();
                }
            }
        }

        match self.policy.deadband_mode {
            HistoryDeadbandMode::Sdt => {
                if let Some(sdt) = &mut self.sdt {
                    sdt.push(pt)
                } else {
                    vec![pt]
                }
            }
            HistoryDeadbandMode::None => {
                if max_gap_expired || pt.value != anchor.value {
                    vec![pt]
                } else {
                    Vec::new()
                }
            }
            HistoryDeadbandMode::Absolute => {
                if max_gap_expired {
                    return vec![pt];
                }
                match (anchor.value.as_f64(), pt.value.as_f64()) {
                    (Some(v_old), Some(v_new)) => {
                        if (v_new - v_old).abs() >= self.policy.deadband_value {
                            vec![pt]
                        } else {
                            Vec::new()
                        }
                    }
                    _ => {
                        if pt.value != anchor.value {
                            vec![pt]
                        } else {
                            Vec::new()
                        }
                    }
                }
            }
            HistoryDeadbandMode::Percent => {
                if max_gap_expired {
                    return vec![pt];
                }
                match (anchor.value.as_f64(), pt.value.as_f64()) {
                    (Some(v_old), Some(v_new)) => {
                        let threshold = v_old.abs() * (self.policy.deadband_value / 100.0);
                        if (v_new - v_old).abs() >= threshold {
                            vec![pt]
                        } else {
                            Vec::new()
                        }
                    }
                    _ => {
                        if pt.value != anchor.value {
                            vec![pt]
                        } else {
                            Vec::new()
                        }
                    }
                }
            }
        }
    }

    fn evaluate_periodic(
        &mut self,
        point: HistoryPoint,
        now_ns: i64,
        counters: &mut SanitizerCounters,
    ) -> Vec<HistoryPoint> {
        let clean_pts =
            self.sanitizer
                .sanitize(point, &self.policy.dirty_data, now_ns, true, counters);
        if clean_pts.is_empty() {
            return Vec::new();
        }
        if let Some(last) = clean_pts.last() {
            self.last_archived = Some(last.clone());
            self.last_archived_wall_ns = if now_ns > 0 { now_ns } else { last.timestamp_ns };
            // Reset SDT hinge so hybrid mode continues seamlessly from this periodic sample
            if self.policy.deadband_mode == HistoryDeadbandMode::Sdt {
                let mut fresh_sdt = SdtCompressor::new(self.policy.to_sdt_config());
                let _ = fresh_sdt.push(last.clone());
                self.sdt = Some(fresh_sdt);
            }
        }
        counters.periodic_points += clean_pts.len() as u64;
        clean_pts
    }

    fn evaluate_heartbeat(
        &mut self,
        point: HistoryPoint,
        now_ns: i64,
        counters: &mut SanitizerCounters,
    ) -> Vec<HistoryPoint> {
        if self.policy.max_gap_ns <= 0 {
            return Vec::new();
        }
        if self.last_archived.is_some()
            && now_ns.saturating_sub(self.last_archived_wall_ns) < self.policy.max_gap_ns
        {
            return Vec::new();
        }
        // Flush any buffered SDT candidate first, then emit the keep-alive sample
        let clean_pts =
            self.sanitizer
                .sanitize(point, &self.policy.dirty_data, now_ns, true, counters);
        if clean_pts.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(clean_pts.len() + 1);
        if let Some(sdt) = &mut self.sdt {
            if let Some(tail) = sdt.flush() {
                if clean_pts
                    .first()
                    .is_none_or(|first| tail.timestamp_ns < first.timestamp_ns)
                {
                    out.push(tail);
                }
            }
        }
        if let Some(last) = clean_pts.last() {
            self.last_archived = Some(last.clone());
            self.last_archived_wall_ns = if now_ns > 0 { now_ns } else { last.timestamp_ns };
            if self.policy.deadband_mode == HistoryDeadbandMode::Sdt {
                let mut fresh_sdt = SdtCompressor::new(self.policy.to_sdt_config());
                let _ = fresh_sdt.push(last.clone());
                self.sdt = Some(fresh_sdt);
            }
        }
        counters.heartbeat_points += clean_pts.len() as u64;
        out.extend(clean_pts);
        out
    }

    fn is_due_for_heartbeat(&self, now_ns: i64) -> bool {
        if self.policy.mode == HistoryStorageMode::Periodic || self.policy.max_gap_ns <= 0 {
            return false;
        }
        if self.last_archived.is_none() {
            return true;
        }
        now_ns.saturating_sub(self.last_archived_wall_ns) >= self.policy.max_gap_ns
    }

    fn flush_tail(&mut self) -> Option<HistoryPoint> {
        let sdt = self.sdt.as_mut()?;
        let pt = sdt.flush()?;
        self.last_archived = Some(pt.clone());
        Some(pt)
    }
}

/// Multi-tag historian policy, dirty-data sanitizer, and deadband/SDT evaluation bank.
#[derive(Debug)]
pub struct HistoryEvaluatorBank {
    default_policy: ResolvedTagHistoryPolicy,
    overrides: HashMap<TagId, ResolvedTagHistoryPolicy>,
    states: HashMap<TagId, TagHistoryState>,
    counters: SanitizerCounters,
}

impl HistoryEvaluatorBank {
    pub fn new(default_policy: ResolvedTagHistoryPolicy) -> Self {
        Self {
            default_policy,
            overrides: HashMap::new(),
            states: HashMap::new(),
            counters: SanitizerCounters::default(),
        }
    }

    pub fn set_default_policy(&mut self, policy: ResolvedTagHistoryPolicy) {
        self.default_policy = policy.clone();
        for (tid, st) in &mut self.states {
            if !self.overrides.contains_key(tid) {
                st.update_policy(policy.clone());
            }
        }
    }

    pub fn default_policy(&self) -> ResolvedTagHistoryPolicy {
        self.default_policy.clone()
    }

    pub fn set_tag_policy(&mut self, tag_id: TagId, policy: ResolvedTagHistoryPolicy) {
        self.overrides.insert(tag_id, policy.clone());
        if let Some(st) = self.states.get_mut(&tag_id) {
            st.update_policy(policy);
        } else {
            self.states.insert(tag_id, TagHistoryState::new(policy));
        }
    }

    /// Atomically replace all per-tag policy overrides while preserving sanitizer/SDT runtime
    /// state for existing tags (tags removed from `new_overrides` revert cleanly to `default_policy`).
    pub fn replace_tag_policies(&mut self, new_overrides: HashMap<TagId, ResolvedTagHistoryPolicy>) {
        self.overrides = new_overrides;
        for (&tid, st) in &mut self.states {
            let pol = self
                .overrides
                .get(&tid)
                .cloned()
                .unwrap_or_else(|| self.default_policy.clone());
            st.update_policy(pol);
        }
        for (&tid, pol) in &self.overrides {
            self.states
                .entry(tid)
                .or_insert_with(|| TagHistoryState::new(pol.clone()));
        }
    }

    pub fn set_tag_sdt_config(&mut self, tag_id: TagId, config: SdtConfig) {
        let mut policy = self.effective_policy(tag_id);
        policy.deadband_mode = HistoryDeadbandMode::Sdt;
        policy.deadband_value = config.comp_dev.max(0.0);
        policy.min_interval_ns = config.comp_min_interval_ns.max(0);
        policy.max_gap_ns = config.comp_max_interval_ns.max(0);
        self.set_tag_policy(tag_id, policy);
    }

    pub fn effective_policy(&self, tag_id: TagId) -> ResolvedTagHistoryPolicy {
        self.overrides
            .get(&tag_id)
            .cloned()
            .unwrap_or_else(|| self.default_policy.clone())
    }

    pub fn push_cov(&mut self, point: HistoryPoint, now_ns: i64) -> Vec<HistoryPoint> {
        let tag_id = point.tag_id;
        let policy = self
            .overrides
            .get(&tag_id)
            .cloned()
            .unwrap_or_else(|| self.default_policy.clone());
        let st = self
            .states
            .entry(tag_id)
            .or_insert_with(|| TagHistoryState::new(policy));
        st.evaluate_on_change(point, now_ns, &mut self.counters)
    }

    pub fn push_periodic(&mut self, point: HistoryPoint, now_ns: i64) -> Vec<HistoryPoint> {
        let tag_id = point.tag_id;
        let policy = self
            .overrides
            .get(&tag_id)
            .cloned()
            .unwrap_or_else(|| self.default_policy.clone());
        let st = self
            .states
            .entry(tag_id)
            .or_insert_with(|| TagHistoryState::new(policy));
        st.evaluate_periodic(point, now_ns, &mut self.counters)
    }

    pub fn push_heartbeat(&mut self, point: HistoryPoint, now_ns: i64) -> Vec<HistoryPoint> {
        let tag_id = point.tag_id;
        let policy = self
            .overrides
            .get(&tag_id)
            .cloned()
            .unwrap_or_else(|| self.default_policy.clone());
        let st = self
            .states
            .entry(tag_id)
            .or_insert_with(|| TagHistoryState::new(policy));
        st.evaluate_heartbeat(point, now_ns, &mut self.counters)
    }

    /// Return all tags configured with `periodic` or `hybrid` mode grouped by `sample_interval_ms`.
    pub fn periodic_schedule_buckets(&self) -> HashMap<u64, Vec<TagId>> {
        let mut buckets: HashMap<u64, Vec<TagId>> = HashMap::new();
        for (&tid, pol) in &self.overrides {
            if matches!(pol.mode, HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid)
                && pol.sample_interval_ms > 0
            {
                buckets.entry(pol.sample_interval_ms).or_default().push(tid);
            }
        }
        buckets
    }

    /// Return all candidate history tags configured with `periodic` or `hybrid` mode (honoring
    /// both per-tag overrides and `default_policy`), grouped by `sample_interval_ms`.
    pub fn periodic_schedule_buckets_for(&self, candidate_tags: &[TagId]) -> HashMap<u64, Vec<TagId>> {
        let mut buckets: HashMap<u64, Vec<TagId>> = HashMap::new();
        for &tid in candidate_tags {
            let pol = self.overrides.get(&tid).unwrap_or(&self.default_policy);
            if matches!(pol.mode, HistoryStorageMode::Periodic | HistoryStorageMode::Hybrid)
                && pol.sample_interval_ms > 0
            {
                buckets.entry(pol.sample_interval_ms).or_default().push(tid);
            }
        }
        buckets
    }

    /// Return all tracked tags whose silent duration has reached or exceeded `max_gap_ns`.
    pub fn tags_due_for_heartbeat(&self, now_ns: i64, candidate_tags: &[TagId]) -> Vec<TagId> {
        let mut due = Vec::new();
        for &tid in candidate_tags {
            if let Some(st) = self.states.get(&tid) {
                if st.is_due_for_heartbeat(now_ns) {
                    due.push(tid);
                }
            } else {
                let pol = self
                    .overrides
                    .get(&tid)
                    .unwrap_or(&self.default_policy);
                if pol.mode != HistoryStorageMode::Periodic && pol.max_gap_ns > 0 {
                    due.push(tid);
                }
            }
        }
        due
    }

    pub fn flush_all(&mut self) -> Vec<HistoryPoint> {
        let mut out = Vec::new();
        for st in self.states.values_mut() {
            if let Some(pt) = st.flush_tail() {
                out.push(pt);
            }
        }
        out
    }

    pub fn counters(&self) -> SanitizerCounters {
        self.counters
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pt(tag_id: u32, ts_sec: i64, val: f64, q: Quality) -> HistoryPoint {
        HistoryPoint::new(
            TagId::new(tag_id),
            "Plant/Oven/Zone1/Temp",
            TagValue::F64(val),
            ts_sec * 1_000_000_000,
            q,
        )
    }

    #[test]
    fn dirty_data_sanitizer_blocks_nan_sentinels_out_of_range_bad_spam_and_spikes() {
        let policy = ResolvedTagHistoryPolicy {
            group_name: Some("process_onchange".into()),
            mode: HistoryStorageMode::OnChange,
            sample_interval_ms: 0,
            min_interval_ns: 0,
            max_gap_ns: 60_000_000_000,
            deadband_mode: HistoryDeadbandMode::None,
            deadband_value: 0.0,
            min_change: 0.0,
            dirty_data: ResolvedDirtyDataPolicy {
                reject_non_finite: true,
                quality_policy: DirtyQualityPolicy::TransitionOnly,
                valid_range: Some([0.0, 300.0]),
                sentinel_values: vec![32767.0, -32768.0],
                sentinel_epsilon: 1e-6,
                max_roc_per_sec: Some(50.0),
                spike_confirm_samples: 0,
                max_future_skew_ns: 5_000_000_000,
                reject_backward_timestamps: true,
                on_violation: DirtyDataAction::Drop,
            },
        };

        let mut bank = HistoryEvaluatorBank::new(policy);

        // 1. Valid initial point at t=10s -> accepted
        assert_eq!(bank.push_cov(pt(1, 10, 180.0, Quality::GOOD), 10_000_000_000).len(), 1);
        // 2. NaN -> dropped
        assert!(bank.push_cov(pt(1, 11, f64::NAN, Quality::GOOD), 11_000_000_000).is_empty());
        // 3. PLC sentinel 32767 -> dropped
        assert!(bank.push_cov(pt(1, 12, 32767.0, Quality::GOOD), 12_000_000_000).is_empty());
        // 4. Out of range 350.0 (> 300) -> dropped
        assert!(bank.push_cov(pt(1, 13, 350.0, Quality::GOOD), 13_000_000_000).is_empty());
        // 5. Spike: 180 -> 290 in 1s (110/s > 50/s) -> dropped
        assert!(bank.push_cov(pt(1, 11, 290.0, Quality::GOOD), 11_000_000_000).is_empty());
        // 6. Future clock skew (+20s > 5s) -> dropped
        assert!(bank.push_cov(pt(1, 35, 182.0, Quality::GOOD), 15_000_000_000).is_empty());
        // 7. Backward timestamp (t=9s < 10s) -> dropped
        assert!(bank.push_cov(pt(1, 9, 181.0, Quality::GOOD), 15_000_000_000).is_empty());
        // 8. Quality transition Good -> Bad: first Bad edge archived, second identical Bad suppressed
        assert_eq!(
            bank.push_cov(pt(1, 16, 180.0, Quality::BAD_COMM_FAILURE), 16_000_000_000).len(),
            1
        );
        assert!(
            bank.push_cov(pt(1, 17, 180.0, Quality::BAD_COMM_FAILURE), 17_000_000_000)
                .is_empty()
        );

        let c = bank.counters();
        assert_eq!(c.dropped_non_finite, 1);
        assert_eq!(c.dropped_sentinel, 1);
        assert_eq!(c.dropped_out_of_range, 1);
        assert_eq!(c.dropped_spike, 1);
        assert_eq!(c.dropped_clock_skew, 2);
        assert_eq!(c.dropped_quality, 1);
        assert_eq!(c.dropped_dirty_points, 7);
    }

    #[test]
    fn spike_confirmation_discriminates_single_glitch_from_real_step_change() {
        let policy = ResolvedTagHistoryPolicy {
            group_name: None,
            mode: HistoryStorageMode::OnChange,
            sample_interval_ms: 0,
            min_interval_ns: 0,
            max_gap_ns: 0,
            deadband_mode: HistoryDeadbandMode::None,
            deadband_value: 0.0,
            min_change: 0.0,
            dirty_data: ResolvedDirtyDataPolicy {
                max_roc_per_sec: Some(10.0),
                spike_confirm_samples: 1,
                on_violation: DirtyDataAction::Drop,
                ..ResolvedDirtyDataPolicy::default()
            },
        };
        let mut bank = HistoryEvaluatorBank::new(policy);

        // Baseline at 100.0
        assert_eq!(bank.push_cov(pt(1, 1, 100.0, Quality::GOOD), 1_000_000_000).len(), 1);
        // Single-sample glitch to 200.0 -> held
        assert!(bank.push_cov(pt(1, 2, 200.0, Quality::GOOD), 2_000_000_000).is_empty());
        // Next sample returns to 101.0 -> glitch discarded, 101.0 accepted
        let res = bank.push_cov(pt(1, 3, 101.0, Quality::GOOD), 3_000_000_000);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].value, TagValue::F64(101.0));
        assert_eq!(bank.counters().dropped_spike, 1);

        // Genuine step-change: 101 -> 220 (held) -> 221 (confirmed!) => both released
        assert!(bank.push_cov(pt(1, 4, 220.0, Quality::GOOD), 4_000_000_000).is_empty());
        let step = bank.push_cov(pt(1, 5, 221.0, Quality::GOOD), 5_000_000_000);
        assert_eq!(step.len(), 2);
        assert_eq!(step[0].value, TagValue::F64(220.0));
        assert_eq!(step[1].value, TagValue::F64(221.0));
    }

    #[test]
    fn min_change_min_interval_periodic_and_max_gap_heartbeat_work_independently() {
        let mut bank = HistoryEvaluatorBank::new(ResolvedTagHistoryPolicy::from_sdt(
            false,
            SdtConfig::default(),
        ));

        // Tag 1: on_change with min_change=0.5, min_interval=2s, max_gap=10s
        bank.set_tag_policy(
            TagId::new(1),
            ResolvedTagHistoryPolicy {
                group_name: Some("onchange".into()),
                mode: HistoryStorageMode::OnChange,
                sample_interval_ms: 0,
                min_interval_ns: 2_000_000_000,
                max_gap_ns: 10_000_000_000,
                deadband_mode: HistoryDeadbandMode::Absolute,
                deadband_value: 0.5,
                min_change: 0.5,
                dirty_data: ResolvedDirtyDataPolicy::default(),
            },
        );
        // Tag 2: periodic 1s group (ignores COV, writes on periodic ticks)
        bank.set_tag_policy(
            TagId::new(2),
            ResolvedTagHistoryPolicy {
                group_name: Some("periodic_1s".into()),
                mode: HistoryStorageMode::Periodic,
                sample_interval_ms: 1_000,
                min_interval_ns: 0,
                max_gap_ns: 0,
                deadband_mode: HistoryDeadbandMode::None,
                deadband_value: 0.0,
                min_change: 0.0,
                dirty_data: ResolvedDirtyDataPolicy::default(),
            },
        );

        // Tag 1: t=1s initial archived
        assert_eq!(bank.push_cov(pt(1, 1, 50.0, Quality::GOOD), 1_000_000_000).len(), 1);
        // t=2s (< min_interval 2s) -> suppressed
        assert!(bank.push_cov(pt(1, 2, 55.0, Quality::GOOD), 2_000_000_000).is_empty());
        // t=4s, delta=0.2 (< min_change 0.5) -> suppressed
        assert!(bank.push_cov(pt(1, 4, 50.2, Quality::GOOD), 4_000_000_000).is_empty());
        // t=12s (silent for 11s >= max_gap 10s): heartbeat fires even with identical value!
        assert_eq!(
            bank.tags_due_for_heartbeat(12_000_000_000, &[TagId::new(1), TagId::new(2)]),
            vec![TagId::new(1)]
        );
        assert_eq!(
            bank.push_heartbeat(pt(1, 12, 50.0, Quality::GOOD), 12_000_000_000).len(),
            1
        );
        assert_eq!(bank.counters().heartbeat_points, 1);

        // Tag 2 (periodic): COV ignored, periodic tick archived
        assert!(bank.push_cov(pt(2, 1, 99.0, Quality::GOOD), 1_000_000_000).is_empty());
        assert_eq!(
            bank.push_periodic(pt(2, 1, 99.0, Quality::GOOD), 1_000_000_000).len(),
            1
        );
        assert_eq!(bank.counters().periodic_points, 1);
    }
}
