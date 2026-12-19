//! Sustained 1M-tag + 200k~500k+ COV/s benchmark runner with HDR latency & Linux RSS telemetry.

use crate::topology::{populate_automotive_plant, signal_data_type_for_id};
use hdrhistogram::Histogram;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use suremimi_core_types::{DataType, Quality, TagId, TagWrite};
use suremimi_tag_engine::{TagEngine, TagEngineError};

#[derive(Clone, Debug)]
pub struct BenchConfig {
    pub tag_count: usize,
    /// Target ingestion rate in updates/sec (`0` = unthrottled maximum throughput).
    pub target_rate: u64,
    pub duration_secs: u64,
    pub workers: usize,
    pub batch_size: usize,
    pub attach_cov_consumer: bool,
    /// M0 gate RSS ceiling in MiB (default 1536 MiB = 1.5 GiB).
    pub gate_max_rss_mib: f64,
    /// M0 gate P99 batch update latency ceiling in milliseconds (default 5.0 ms).
    pub gate_max_p99_ms: f64,
}

impl Default for BenchConfig {
    fn default() -> Self {
        let cpus = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            tag_count: 1_000_000,
            target_rate: 200_000,
            duration_secs: 15,
            workers: cpus.clamp(2, 8),
            batch_size: 1024,
            attach_cov_consumer: true,
            gate_max_rss_mib: 1536.0,
            gate_max_p99_ms: 5.0,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct GateVerdict {
    pub passed: bool,
    pub rss_ok: bool,
    pub p99_ok: bool,
    pub throughput_ok: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct BenchReport {
    pub tag_count: usize,
    pub target_rate: u64,
    pub duration_secs: f64,
    pub workers: usize,
    pub batch_size: usize,
    pub load_time_ms: f64,
    pub core_memory_mib: f64,
    pub arena_memory_mib: f64,
    pub hot_slots_memory_mib: f64,
    pub meta_rbe_memory_mib: f64,
    pub rss_after_load_mib: f64,
    pub rss_peak_mib: f64,
    pub total_writes: u64,
    pub total_cov_emitted: u64,
    pub cov_consumed: u64,
    pub achieved_writes_per_sec: f64,
    pub achieved_cov_per_sec: f64,
    pub batch_p50_us: f64,
    pub batch_p95_us: f64,
    pub batch_p99_us: f64,
    pub batch_p999_us: f64,
    pub batch_max_us: f64,
    pub gate: GateVerdict,
}

/// Read current VmRSS and VmHWM (peak RSS) in MiB from Linux `/proc/self/status`.
pub fn read_process_rss_mib() -> (f64, f64) {
    let Ok(content) = std::fs::read_to_string("/proc/self/status") else {
        return (0.0, 0.0);
    };
    let mut rss_kb = 0u64;
    let mut hwm_kb = 0u64;
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            rss_kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            hwm_kb = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
        }
    }
    (rss_kb as f64 / 1024.0, hwm_kb as f64 / 1024.0)
}

#[inline(always)]
fn now_unix_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn run_benchmark(cfg: &BenchConfig) -> Result<BenchReport, TagEngineError> {
    let engine = Arc::new(TagEngine::with_capacity(cfg.tag_count, 50));
    let topo = populate_automotive_plant(&engine, cfg.tag_count)?;

    let mem = engine.memory_stats();
    let (rss_after_load_mib, _) = read_process_rss_mib();

    // Optional downstream COV consumer simulating Historian + WS Fanout intake.
    let cov_consumed = Arc::new(AtomicU64::new(0));
    let consumer_stop = Arc::new(AtomicBool::new(false));
    let consumer_handle = if cfg.attach_cov_consumer {
        let (tx, rx) = crossbeam_channel::bounded(4096);
        engine.add_cov_sink(tx);
        let consumed = Arc::clone(&cov_consumed);
        let stop = Arc::clone(&consumer_stop);
        Some(thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) || !rx.is_empty() {
                match rx.recv_timeout(Duration::from_millis(5)) {
                    Ok(batch) => {
                        consumed.fetch_add(batch.len() as u64, Ordering::Relaxed);
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                }
            }
        }))
    } else {
        None
    };

    let workers = cfg.workers.max(1);
    let batch_size = cfg.batch_size.max(1);
    let per_worker_rate = if cfg.target_rate == 0 {
        0
    } else {
        (cfg.target_rate / workers as u64).max(1)
    };
    let duration = Duration::from_secs(cfg.duration_secs.max(1));
    let bench_start = Instant::now();
    let deadline = bench_start + duration;
    let tag_count_u32 = cfg.tag_count as u32;

    let mut handles = Vec::with_capacity(workers);
    for worker_idx in 0..workers {
        let eng = Arc::clone(&engine);
        handles.push(thread::spawn(move || {
            let mut rng = fastrand::Rng::with_seed(0x5EED_CAFE_0000_0001 ^ (worker_idx as u64));
            let mut batch = Vec::with_capacity(batch_size);
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
                .expect("valid hdrhistogram bounds");

            let worker_start = Instant::now();
            let mut sent_by_worker: u64 = 0;

            while Instant::now() < deadline {
                batch.clear();
                let ts = now_unix_ns();
                for _ in 0..batch_size {
                    let raw_id = rng.u32(0..tag_count_u32);
                    let tag_id = TagId::new(raw_id);
                    let dt = signal_data_type_for_id(raw_id);
                    let w = match dt {
                        DataType::F64 => {
                            let v = 10.0 + rng.f64() * 500.0;
                            TagWrite::f64(tag_id, v, ts, Quality::GOOD)
                        }
                        DataType::F32 => {
                            let v = rng.f32() * 100.0;
                            TagWrite::f32(tag_id, v, ts, Quality::GOOD)
                        }
                        DataType::I32 => {
                            let v = rng.i32(0..10_000);
                            TagWrite::i32(tag_id, v, ts, Quality::GOOD)
                        }
                        DataType::Bool => {
                            let v = rng.bool();
                            TagWrite::bool(tag_id, v, ts, Quality::GOOD)
                        }
                        _ => TagWrite::f64(tag_id, rng.f64() * 100.0, ts, Quality::GOOD),
                    };
                    batch.push(w);
                }

                let t0 = Instant::now();
                let stats = eng.write_batch(&batch);
                let elapsed_ns = t0.elapsed().as_nanos().max(1) as u64;
                let _ = hist.record(elapsed_ns);
                sent_by_worker += stats.processed;

                // Precision rate pacing when `target_rate > 0`.
                if per_worker_rate > 0 {
                    let expected_secs = sent_by_worker as f64 / per_worker_rate as f64;
                    let target_instant = worker_start + Duration::from_secs_f64(expected_secs);
                    let now = Instant::now();
                    if target_instant > now {
                        let sleep_dur = (target_instant - now).min(deadline.saturating_duration_since(now));
                        if sleep_dur > Duration::from_micros(200) {
                            thread::sleep(sleep_dur);
                        }
                    }
                }
            }

            hist
        }));
    }

    let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)
        .expect("valid hdrhistogram bounds");
    for handle in handles {
        let h = handle.join().expect("bench worker panicked");
        merged.add(&h).expect("histogram merge");
    }

    let elapsed_secs = bench_start.elapsed().as_secs_f64();
    consumer_stop.store(true, Ordering::Relaxed);
    if let Some(h) = consumer_handle {
        let _ = h.join();
    }

    let (rss_now_mib, rss_hwm_mib) = read_process_rss_mib();
    let rss_peak_mib = rss_hwm_mib.max(rss_now_mib);

    let total_writes = engine.total_writes();
    let total_cov_emitted = engine.total_cov();
    let achieved_writes_per_sec = total_writes as f64 / elapsed_secs;
    let achieved_cov_per_sec = total_cov_emitted as f64 / elapsed_secs;

    let batch_p50_us = merged.value_at_quantile(0.50) as f64 / 1_000.0;
    let batch_p95_us = merged.value_at_quantile(0.95) as f64 / 1_000.0;
    let batch_p99_us = merged.value_at_quantile(0.99) as f64 / 1_000.0;
    let batch_p999_us = merged.value_at_quantile(0.999) as f64 / 1_000.0;
    let batch_max_us = merged.max() as f64 / 1_000.0;

    let rss_ok = rss_peak_mib <= cfg.gate_max_rss_mib;
    let p99_ok = (batch_p99_us / 1_000.0) <= cfg.gate_max_p99_ms;
    let throughput_ok = if cfg.target_rate == 0 {
        achieved_writes_per_sec >= 200_000.0
    } else {
        achieved_writes_per_sec >= (cfg.target_rate as f64) * 0.95
    };

    Ok(BenchReport {
        tag_count: topo.tags_registered,
        target_rate: cfg.target_rate,
        duration_secs: elapsed_secs,
        workers,
        batch_size,
        load_time_ms: topo.elapsed.as_secs_f64() * 1_000.0,
        core_memory_mib: mem.total_bytes() as f64 / (1024.0 * 1024.0),
        arena_memory_mib: mem.arena_bytes as f64 / (1024.0 * 1024.0),
        hot_slots_memory_mib: mem.hot_slots_bytes as f64 / (1024.0 * 1024.0),
        meta_rbe_memory_mib: mem.meta_and_rbe_bytes as f64 / (1024.0 * 1024.0),
        rss_after_load_mib,
        rss_peak_mib,
        total_writes,
        total_cov_emitted,
        cov_consumed: cov_consumed.load(Ordering::Relaxed),
        achieved_writes_per_sec,
        achieved_cov_per_sec,
        batch_p50_us,
        batch_p95_us,
        batch_p99_us,
        batch_p999_us,
        batch_max_us,
        gate: GateVerdict {
            passed: rss_ok && p99_ok && throughput_ok,
            rss_ok,
            p99_ok,
            throughput_ok,
        },
    })
}
