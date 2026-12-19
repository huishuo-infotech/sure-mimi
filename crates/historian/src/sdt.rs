//! Swinging Door Trending (SDT) lossless-envelope industrial time-series compression.
//!
//! Implements the classic Bristol (1990) / OSIsoft PI Swinging Door algorithm:
//! linear ramps and steady signals collapse to endpoint anchors (10x–100x compression),
//! while step changes and spikes immediately archive the preceding inflection point so
//! linear interpolation reconstructs every original sample within `±comp_dev`.

use crate::point::HistoryPoint;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use suremimi_core_types::TagId;

/// Per-tag Swinging Door Trending compression parameters.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SdtConfig {
    /// Compression deviation (half-width of the swinging door corridor, in engineering units).
    pub comp_dev: f64,
    /// Maximum interval (nanoseconds) before forcing an archived point even inside the corridor.
    /// `0` disables max-interval forced archiving.
    pub comp_max_interval_ns: i64,
    /// Minimum interval (nanoseconds) between archived/evaluated numeric samples.
    /// `0` disables minimum-interval suppression.
    pub comp_min_interval_ns: i64,
}

impl Default for SdtConfig {
    fn default() -> Self {
        Self {
            comp_dev: 0.05,
            comp_max_interval_ns: 60_000_000_000, // 60 seconds
            comp_min_interval_ns: 0,
        }
    }
}

/// Stateful per-tag Swinging Door compressor.
#[derive(Clone, Debug)]
pub struct SdtCompressor {
    config: SdtConfig,
    last_archived: Option<HistoryPoint>,
    last_received: Option<HistoryPoint>,
    slope_max: f64,
    slope_min: f64,
}

impl SdtCompressor {
    /// Create a new compressor with the given SDT configuration.
    pub fn new(config: SdtConfig) -> Self {
        Self {
            config: SdtConfig {
                comp_dev: config.comp_dev.max(0.0),
                comp_max_interval_ns: config.comp_max_interval_ns.max(0),
                comp_min_interval_ns: config.comp_min_interval_ns.max(0),
            },
            last_archived: None,
            last_received: None,
            slope_max: f64::INFINITY,
            slope_min: f64::NEG_INFINITY,
        }
    }

    pub fn config(&self) -> SdtConfig {
        self.config
    }

    pub fn last_archived(&self) -> Option<&HistoryPoint> {
        self.last_archived.as_ref()
    }

    /// Feed the next sample for this tag and return 0, 1, or 2 points that must be archived.
    pub fn push(&mut self, point: HistoryPoint) -> Vec<HistoryPoint> {
        let Some(anchor) = self.last_archived.clone() else {
            self.last_archived = Some(point.clone());
            self.last_received = None;
            self.slope_max = f64::INFINITY;
            self.slope_min = f64::NEG_INFINITY;
            return vec![point];
        };

        let dt = point.timestamp_ns - anchor.timestamp_ns;

        // Quality transitions or non-numeric types bypass numeric corridor interpolation.
        let (Some(v_anchor), Some(v_curr)) = (anchor.value.as_f64(), point.value.as_f64()) else {
            let mut out = Vec::new();
            let changed = point.value != anchor.value || point.quality != anchor.quality;
            let max_expired = self.config.comp_max_interval_ns > 0
                && dt >= self.config.comp_max_interval_ns;
            if changed || max_expired {
                if let Some(prev) = self.last_received.take() {
                    out.push(prev);
                }
                self.last_archived = Some(point.clone());
                self.slope_max = f64::INFINITY;
                self.slope_min = f64::NEG_INFINITY;
                out.push(point);
            }
            return out;
        };

        // Quality change on a numeric tag: flush pending inflection point and archive new state.
        if point.quality != anchor.quality {
            let mut out = Vec::new();
            if let Some(prev) = self.last_received.take() {
                out.push(prev);
            }
            self.last_archived = Some(point.clone());
            self.slope_max = f64::INFINITY;
            self.slope_min = f64::NEG_INFINITY;
            out.push(point);
            return out;
        }

        // Ignore duplicate or backward timestamps to keep slopes finite and monotonic.
        if dt <= 0 {
            return Vec::new();
        }

        // Minimum interval suppression (measured from last archived anchor).
        if self.config.comp_min_interval_ns > 0 && dt < self.config.comp_min_interval_ns {
            return Vec::new();
        }

        // Maximum interval expiry forces archiving so quiet flat tags emit periodic heartbeats.
        if self.config.comp_max_interval_ns > 0 && dt >= self.config.comp_max_interval_ns {
            self.last_archived = Some(point.clone());
            self.last_received = None;
            self.slope_max = f64::INFINITY;
            self.slope_min = f64::NEG_INFINITY;
            return vec![point];
        }

        let dev = self.config.comp_dev;
        let dt_f = dt as f64;
        let upper = (v_curr + dev - v_anchor) / dt_f;
        let lower = (v_curr - dev - v_anchor) / dt_f;

        let new_slope_max = self.slope_max.min(upper);
        let new_slope_min = self.slope_min.max(lower);

        if new_slope_min <= new_slope_max {
            // Point lies inside the swinging door envelope: tighten doors and hold as candidate.
            self.slope_max = new_slope_max;
            self.slope_min = new_slope_min;
            self.last_received = Some(point);
            return Vec::new();
        }

        // Door broken: archive the previous candidate (inflection point) and re-hinge doors there.
        let prev = match self.last_received.take() {
            Some(p) => p,
            None => {
                // Defensive fallback (should not trigger for finite dev >= 0).
                self.last_archived = Some(point.clone());
                self.slope_max = f64::INFINITY;
                self.slope_min = f64::NEG_INFINITY;
                return vec![point];
            }
        };

        let prev_val = prev.value.as_f64().unwrap_or(v_anchor);
        let dt_from_prev = point.timestamp_ns - prev.timestamp_ns;

        self.last_archived = Some(prev.clone());
        if dt_from_prev > 0 {
            let dt2 = dt_from_prev as f64;
            self.slope_max = (v_curr + dev - prev_val) / dt2;
            self.slope_min = (v_curr - dev - prev_val) / dt2;
            self.last_received = Some(point);
        } else {
            self.slope_max = f64::INFINITY;
            self.slope_min = f64::NEG_INFINITY;
            self.last_received = None;
        }

        vec![prev]
    }

    /// Flush any buffered tail sample (e.g. during graceful shutdown) so no final value is lost.
    pub fn flush(&mut self) -> Option<HistoryPoint> {
        let pending = self.last_received.take()?;
        self.last_archived = Some(pending.clone());
        self.slope_max = f64::INFINITY;
        self.slope_min = f64::NEG_INFINITY;
        Some(pending)
    }
}

/// Multi-tag bank of [`SdtCompressor`] instances with aggregate compression telemetry.
#[derive(Debug)]
pub struct SdtBank {
    default_config: SdtConfig,
    overrides: HashMap<TagId, SdtConfig>,
    compressors: HashMap<TagId, SdtCompressor>,
    points_in: u64,
    points_out: u64,
}

impl SdtBank {
    pub fn new(default_config: SdtConfig) -> Self {
        Self {
            default_config,
            overrides: HashMap::new(),
            compressors: HashMap::new(),
            points_in: 0,
            points_out: 0,
        }
    }

    pub fn set_tag_config(&mut self, tag_id: TagId, config: SdtConfig) {
        self.overrides.insert(tag_id, config);
        self.compressors.insert(tag_id, SdtCompressor::new(config));
    }

    pub fn push(&mut self, point: HistoryPoint) -> Vec<HistoryPoint> {
        self.points_in += 1;
        let tag_id = point.tag_id;
        let cfg = self
            .overrides
            .get(&tag_id)
            .copied()
            .unwrap_or(self.default_config);
        let comp = self
            .compressors
            .entry(tag_id)
            .or_insert_with(|| SdtCompressor::new(cfg));
        let archived = comp.push(point);
        self.points_out += archived.len() as u64;
        archived
    }

    pub fn flush_all(&mut self) -> Vec<HistoryPoint> {
        let mut out = Vec::new();
        for comp in self.compressors.values_mut() {
            if let Some(pt) = comp.flush() {
                out.push(pt);
            }
        }
        self.points_out += out.len() as u64;
        out
    }

    pub fn points_in(&self) -> u64 {
        self.points_in
    }

    pub fn points_out(&self) -> u64 {
        self.points_out
    }

    /// Ratio of input points to archived output points (e.g. `10.0` means 10:1 compression).
    pub fn compression_ratio(&self) -> f64 {
        if self.points_out == 0 {
            1.0
        } else {
            self.points_in as f64 / self.points_out as f64
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::{Quality, TagValue};

    fn pt(ts_sec: i64, v: f64) -> HistoryPoint {
        HistoryPoint::new(
            TagId::new(1),
            "plant/oven/zone1/temp",
            TagValue::F64(v),
            ts_sec * 1_000_000_000,
            Quality::GOOD,
        )
    }

    #[test]
    fn sdt_achieves_high_compression_on_linear_ramp() {
        let mut sdt = SdtCompressor::new(SdtConfig {
            comp_dev: 0.1,
            comp_max_interval_ns: 0,
            comp_min_interval_ns: 0,
        });

        let mut archived = Vec::new();
        // 1,000 samples along y = 2.0 * t + 10.0 with tiny ±0.02 noise (< comp_dev 0.1)
        for t in 0..1_000i64 {
            let jitter = if t % 2 == 0 { 0.02 } else { -0.02 };
            let val = 10.0 + 2.0 * (t as f64) + jitter;
            archived.extend(sdt.push(pt(t, val)));
        }
        if let Some(tail) = sdt.flush() {
            archived.push(tail);
        }

        // A linear ramp within ±0.02 of comp_dev=0.1 collapses to just start + end (<= 5 points).
        assert!(
            archived.len() <= 5,
            "expected high compression on linear ramp, got {} archived out of 1000",
            archived.len()
        );
        assert_eq!(archived.first().unwrap().timestamp_ns, 0);
        assert_eq!(archived.last().unwrap().timestamp_ns, 999 * 1_000_000_000);
    }

    #[test]
    fn sdt_preserves_inflection_point_on_step_and_spike() {
        let mut sdt = SdtCompressor::new(SdtConfig {
            comp_dev: 0.5,
            comp_max_interval_ns: 0,
            comp_min_interval_ns: 0,
        });

        let samples = [
            (0, 100.0),
            (1, 100.0),
            (2, 100.1),
            (3, 100.0), // inflection before step
            (4, 150.0), // sudden step/spike!
            (5, 100.0), // returns to baseline
            (6, 100.0),
        ];

        let mut archived = Vec::new();
        for (t, v) in samples {
            archived.extend(sdt.push(pt(t, v)));
        }
        if let Some(tail) = sdt.flush() {
            archived.push(tail);
        }

        let archived_ts_val: Vec<(i64, f64)> = archived
            .iter()
            .map(|p| (p.timestamp_ns / 1_000_000_000, p.value.as_f64().unwrap()))
            .collect();

        // Must preserve t=0 (anchor), t=3 (pre-spike inflection), t=4 (spike peak), t=5/6 (recovery)
        assert!(
            archived_ts_val.contains(&(3, 100.0)),
            "pre-spike inflection point t=3 missing: {archived_ts_val:?}"
        );
        assert!(
            archived_ts_val.contains(&(4, 150.0)),
            "spike peak t=4 missing: {archived_ts_val:?}"
        );
    }

    #[test]
    fn sdt_respects_max_and_min_intervals() {
        let mut sdt = SdtCompressor::new(SdtConfig {
            comp_dev: 1.0,
            comp_max_interval_ns: 10_000_000_000, // 10s
            comp_min_interval_ns: 2_000_000_000,  // 2s
        });

        let mut archived = Vec::new();
        for t in 0..=25 {
            // Flat signal at 50.0 every 1s
            archived.extend(sdt.push(pt(t, 50.0)));
        }

        // Archived at t=0, t=10, t=20
        let ts: Vec<i64> = archived
            .iter()
            .map(|p| p.timestamp_ns / 1_000_000_000)
            .collect();
        assert_eq!(ts, vec![0, 10, 20]);
    }
}
