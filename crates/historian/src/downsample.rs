//! Server-side time-series downsampling (LTTB & time-bucket aggregations) and unified
//! historian query request types shared by all [`crate::sink::HistorySink`] backends.

use crate::point::HistoryPoint;
use serde::{Deserialize, Serialize};
use suremimi_core_types::{DataType, TagValue};

/// Server-side downsampling strategy applied to queried [`HistoryPoint`] series.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownsampleMode {
    /// Return raw points (bounded by `limit`).
    #[default]
    None,
    /// Largest-Triangle-Three-Buckets (preserves visual peaks & inflection points for charts).
    Lttb,
    /// Fixed time-bucket arithmetic mean (requires `bucket_ms` or derives bucket width from `limit`).
    BucketAvg,
    /// Fixed time-bucket min+max envelope (emits min and max points per bucket to preserve spikes).
    BucketMinMax,
}

impl DownsampleMode {
    pub fn parse(raw: Option<&str>) -> Option<Self> {
        let s = raw?.trim().to_ascii_lowercase();
        if s.is_empty() || s == "none" || s == "raw" {
            return Some(Self::None);
        }
        match s.as_str() {
            "lttb" => Some(Self::Lttb),
            "bucket_avg" | "avg" | "mean" => Some(Self::BucketAvg),
            "bucket_min_max" | "minmax" | "min_max" => Some(Self::BucketMinMax),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lttb => "lttb",
            Self::BucketAvg => "bucket_avg",
            Self::BucketMinMax => "bucket_min_max",
        }
    }
}

/// Unified historical query request passed to [`crate::sink::HistorySink::query_history`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryQueryRequest {
    pub tag_path: String,
    #[serde(default)]
    pub data_type: Option<DataType>,
    #[serde(default)]
    pub from_ms: Option<i64>,
    #[serde(default)]
    pub to_ms: Option<i64>,
    pub limit: usize,
    #[serde(default)]
    pub downsample: DownsampleMode,
    #[serde(default)]
    pub bucket_ms: Option<u64>,
}

impl HistoryQueryRequest {
    pub fn new(tag_path: impl Into<String>) -> Self {
        Self {
            tag_path: tag_path.into(),
            data_type: None,
            from_ms: None,
            to_ms: None,
            limit: 1_000,
            downsample: DownsampleMode::None,
            bucket_ms: None,
        }
    }
}

/// Apply the requested [`DownsampleMode`] to a chronologically sorted series of [`HistoryPoint`]s.
pub fn downsample_points(
    points: Vec<HistoryPoint>,
    mode: DownsampleMode,
    max_points: usize,
    bucket_ms: Option<u64>,
) -> Vec<HistoryPoint> {
    let cap = max_points.max(1);
    if points.is_empty() {
        return points;
    }

    match mode {
        DownsampleMode::None => {
            if points.len() > cap {
                let start = points.len() - cap;
                points.into_iter().skip(start).collect()
            } else {
                points
            }
        }
        DownsampleMode::Lttb => lttb_downsample(points, cap),
        DownsampleMode::BucketAvg => bucket_avg_downsample(points, cap, bucket_ms),
        DownsampleMode::BucketMinMax => bucket_min_max_downsample(points, cap, bucket_ms),
    }
}

fn value_as_f64(val: &TagValue) -> Option<f64> {
    match val {
        TagValue::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        TagValue::I32(v) => Some(f64::from(*v)),
        TagValue::I64(v) => Some(*v as f64),
        TagValue::F32(v) => Some(f64::from(*v)),
        TagValue::F64(v) => Some(*v),
        TagValue::Null | TagValue::Str(_) => None,
    }
}

/// Largest-Triangle-Three-Buckets (Steinarsson 2013) downsampling preserving first, last, and
/// visually dominant inflection points. Non-numeric points fall back gracefully to uniform stride.
fn lttb_downsample(points: Vec<HistoryPoint>, threshold: usize) -> Vec<HistoryPoint> {
    let n = points.len();
    if threshold >= n || threshold <= 2 {
        if threshold == 1 {
            return vec![points.into_iter().last().unwrap()];
        }
        if threshold == 2 && n >= 2 {
            let first = points[0].clone();
            let last = points[n - 1].clone();
            return vec![first, last];
        }
        return points;
    }

    // If the series has no numeric values (e.g. string tags), keep first/last with uniform stride.
    if points.iter().all(|p| value_as_f64(&p.value).is_none()) {
        let mut out = Vec::with_capacity(threshold);
        out.push(points[0].clone());
        let step = (n - 2) as f64 / (threshold - 2) as f64;
        for i in 0..(threshold - 2) {
            let idx = 1 + ((i as f64 * step).floor() as usize).min(n - 3);
            out.push(points[idx].clone());
        }
        out.push(points[n - 1].clone());
        return out;
    }

    let mut out = Vec::with_capacity(threshold);
    out.push(points[0].clone());

    let every = (n - 2) as f64 / (threshold - 2) as f64;
    let mut a_idx = 0usize;

    for i in 0..(threshold - 2) {
        // Calculate average point for next bucket (C)
        let avg_start = ((i + 1) as f64 * every).floor() as usize + 1;
        let avg_end = (((i + 2) as f64 * every).floor() as usize + 1).min(n);
        let (mut avg_x, mut avg_y, mut avg_count) = (0.0f64, 0.0f64, 0usize);
        for p in &points[avg_start..avg_end] {
            if let Some(y) = value_as_f64(&p.value) {
                avg_x += p.timestamp_ns as f64;
                avg_y += y;
                avg_count += 1;
            }
        }
        if avg_count > 0 {
            avg_x /= avg_count as f64;
            avg_y /= avg_count as f64;
        } else if avg_start < n {
            avg_x = points[avg_start].timestamp_ns as f64;
        }

        // Current bucket range (B)
        let range_offs = (i as f64 * every).floor() as usize + 1;
        let range_to = (((i + 1) as f64 * every).floor() as usize + 1).min(n - 1);

        let ax = points[a_idx].timestamp_ns as f64;
        let ay = value_as_f64(&points[a_idx].value).unwrap_or(0.0);

        let mut max_area = -1.0f64;
        let mut chosen_idx = range_offs;

        for (idx, p) in points.iter().enumerate().take(range_to).skip(range_offs) {
            let bx = p.timestamp_ns as f64;
            let by = value_as_f64(&p.value).unwrap_or(ay);
            let area = ((ax - avg_x) * (by - ay) - (ax - bx) * (avg_y - ay)).abs() * 0.5;
            if area > max_area {
                max_area = area;
                chosen_idx = idx;
            }
        }

        out.push(points[chosen_idx].clone());
        a_idx = chosen_idx;
    }

    out.push(points[n - 1].clone());
    out
}

fn resolve_bucket_ns(points: &[HistoryPoint], target_buckets: usize, bucket_ms: Option<u64>) -> i64 {
    if let Some(ms) = bucket_ms.filter(|&v| v > 0) {
        return (ms as i64).saturating_mul(1_000_000);
    }
    let first_ns = points.first().map(|p| p.timestamp_ns).unwrap_or(0);
    let last_ns = points.last().map(|p| p.timestamp_ns).unwrap_or(first_ns);
    let span = (last_ns - first_ns).max(1);
    (span / (target_buckets.max(1) as i64)).max(1)
}

fn bucket_avg_downsample(
    points: Vec<HistoryPoint>,
    max_points: usize,
    bucket_ms: Option<u64>,
) -> Vec<HistoryPoint> {
    if points.len() <= max_points && bucket_ms.is_none() {
        return points;
    }
    let bucket_ns = resolve_bucket_ns(&points, max_points, bucket_ms);
    let origin_ns = points[0].timestamp_ns;

    let mut out = Vec::new();
    let mut cur_bucket: Option<i64> = None;
    let mut sum = 0.0f64;
    let mut count = 0usize;
    let mut last_pt: Option<HistoryPoint> = None;

    let flush = |out: &mut Vec<HistoryPoint>,
                 bucket_idx: i64,
                 sum: f64,
                 count: usize,
                 last_pt: Option<HistoryPoint>| {
        if let Some(mut pt) = last_pt {
            if count > 0 {
                pt.value = TagValue::F64(sum / count as f64);
                pt.timestamp_ns = origin_ns.saturating_add(bucket_idx.saturating_mul(bucket_ns));
            }
            out.push(pt);
        }
    };

    for pt in points {
        let b = (pt.timestamp_ns - origin_ns).div_euclid(bucket_ns);
        if cur_bucket != Some(b) {
            if let Some(prev_b) = cur_bucket {
                flush(&mut out, prev_b, sum, count, last_pt.take());
            }
            cur_bucket = Some(b);
            sum = 0.0;
            count = 0;
        }
        if let Some(v) = value_as_f64(&pt.value) {
            sum += v;
            count += 1;
        }
        last_pt = Some(pt);
    }
    if let Some(prev_b) = cur_bucket {
        flush(&mut out, prev_b, sum, count, last_pt.take());
    }

    if out.len() > max_points {
        let start = out.len() - max_points;
        out = out.into_iter().skip(start).collect();
    }
    out
}

fn bucket_min_max_downsample(
    points: Vec<HistoryPoint>,
    max_points: usize,
    bucket_ms: Option<u64>,
) -> Vec<HistoryPoint> {
    if points.len() <= max_points && bucket_ms.is_none() {
        return points;
    }
    let target_buckets = (max_points / 2).max(1);
    let bucket_ns = resolve_bucket_ns(&points, target_buckets, bucket_ms);
    let origin_ns = points[0].timestamp_ns;

    let mut out = Vec::new();
    let mut cur_bucket: Option<i64> = None;
    let mut min_pt: Option<(f64, HistoryPoint)> = None;
    let mut max_pt: Option<(f64, HistoryPoint)> = None;
    let mut fallback_pt: Option<HistoryPoint> = None;

    let flush = |out: &mut Vec<HistoryPoint>,
                 min_pt: Option<(f64, HistoryPoint)>,
                 max_pt: Option<(f64, HistoryPoint)>,
                 fallback_pt: Option<HistoryPoint>| match (min_pt, max_pt) {
        (Some((_, a)), Some((_, b))) => {
            if a.timestamp_ns == b.timestamp_ns {
                out.push(a);
            } else if a.timestamp_ns < b.timestamp_ns {
                out.push(a);
                out.push(b);
            } else {
                out.push(b);
                out.push(a);
            }
        }
        (Some((_, a)), None) => out.push(a),
        (None, Some((_, b))) => out.push(b),
        (None, None) => {
            if let Some(pt) = fallback_pt {
                out.push(pt);
            }
        }
    };

    for pt in points {
        let b = (pt.timestamp_ns - origin_ns).div_euclid(bucket_ns);
        if cur_bucket != Some(b) {
            if cur_bucket.is_some() {
                flush(&mut out, min_pt.take(), max_pt.take(), fallback_pt.take());
            }
            cur_bucket = Some(b);
        }
        if let Some(v) = value_as_f64(&pt.value) {
            if min_pt.as_ref().is_none_or(|(mv, _)| v < *mv) {
                min_pt = Some((v, pt.clone()));
            }
            if max_pt.as_ref().is_none_or(|(mv, _)| v > *mv) {
                max_pt = Some((v, pt));
            }
        } else {
            fallback_pt = Some(pt);
        }
    }
    if cur_bucket.is_some() {
        flush(&mut out, min_pt.take(), max_pt.take(), fallback_pt.take());
    }

    if out.len() > max_points {
        let start = out.len() - max_points;
        out = out.into_iter().skip(start).collect();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::{Quality, TagId};

    fn make_series(vals: &[f64]) -> Vec<HistoryPoint> {
        vals.iter()
            .enumerate()
            .map(|(i, &v)| {
                HistoryPoint::new(
                    TagId::new(1),
                    "Plant/Line1/Temp",
                    TagValue::F64(v),
                    1_700_000_000_000_000_000 + (i as i64) * 1_000_000_000,
                    Quality::GOOD,
                )
            })
            .collect()
    }

    #[test]
    fn lttb_preserves_endpoints_and_spike() {
        let mut vals = vec![20.0; 100];
        vals[47] = 185.0; // prominent spike
        let pts = make_series(&vals);
        let reduced = downsample_points(pts, DownsampleMode::Lttb, 12, None);
        assert_eq!(reduced.len(), 12);
        assert_eq!(reduced[0].value, TagValue::F64(20.0));
        assert_eq!(reduced[11].value, TagValue::F64(20.0));
        assert!(
            reduced.iter().any(|p| p.value == TagValue::F64(185.0)),
            "LTTB must retain the dominant 185.0 spike"
        );
    }

    #[test]
    fn bucket_avg_and_min_max_aggregate_correctly() {
        let pts = make_series(&[10.0, 20.0, 30.0, 40.0, 50.0, 60.0]);
        let avg = downsample_points(pts.clone(), DownsampleMode::BucketAvg, 10, Some(3_000));
        assert_eq!(avg.len(), 2);
        assert_eq!(avg[0].value, TagValue::F64(20.0));
        assert_eq!(avg[1].value, TagValue::F64(50.0));

        let mm = downsample_points(pts, DownsampleMode::BucketMinMax, 10, Some(3_000));
        assert_eq!(mm.len(), 4);
        assert_eq!(mm[0].value, TagValue::F64(10.0));
        assert_eq!(mm[1].value, TagValue::F64(30.0));
        assert_eq!(mm[2].value, TagValue::F64(40.0));
        assert_eq!(mm[3].value, TagValue::F64(60.0));
    }
}
