//! End-to-end Historian Pipeline wiring `SDT -> Disk WAL -> Background Flush Loop -> HistorySink`
//! with exponential backoff on sink failures and automatic zero-loss catch-up on recovery.

use crate::error::{HistorianError, Result};
use crate::point::HistoryPoint;
use crate::sdt::{SdtBank, SdtConfig};
use crate::sink::{HistorySink, MemorySink};
use crate::wal::{DiskWal, WalConfig, WalStats};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_core_types::TagId;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

/// Configuration for [`HistorianPipeline`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistorianPipelineConfig {
    pub wal: WalConfig,
    pub default_sdt: SdtConfig,
    /// Enable Swinging Door Trending before WAL persistence (`false` = raw lossless passthrough).
    pub enable_sdt: bool,
    /// Maximum points per sink `write_batch` call.
    pub flush_batch_size: usize,
    /// Periodic poll interval when idle (ms).
    pub flush_interval_ms: u64,
    /// Initial retry backoff after a sink failure (ms).
    pub initial_backoff_ms: u64,
    /// Maximum retry backoff cap (ms).
    pub max_backoff_ms: u64,
}

impl HistorianPipelineConfig {
    pub fn new(wal: WalConfig) -> Self {
        Self {
            wal,
            default_sdt: SdtConfig::default(),
            enable_sdt: true,
            flush_batch_size: 500,
            flush_interval_ms: 100,
            initial_backoff_ms: 50,
            max_backoff_ms: 5_000,
        }
    }
}

/// Live telemetry snapshot of [`HistorianPipeline`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HistorianMetrics {
    pub ingested_points: u64,
    pub archived_points: u64,
    pub delivered_points: u64,
    pub failed_batches: u64,
    pub wal: WalStats,
}

struct SharedMetrics {
    ingested_points: AtomicU64,
    archived_points: AtomicU64,
    delivered_points: AtomicU64,
    failed_batches: AtomicU64,
}

impl SharedMetrics {
    fn new() -> Self {
        Self {
            ingested_points: AtomicU64::new(0),
            archived_points: AtomicU64::new(0),
            delivered_points: AtomicU64::new(0),
            failed_batches: AtomicU64::new(0),
        }
    }
}

/// Asynchronous edge historian pipeline:
/// `ingest -> SDT compression -> Segmented CRC32 Disk WAL -> Backoff Flush Worker -> HistorySink`.
pub struct HistorianPipeline {
    enable_sdt: bool,
    sdt: Mutex<SdtBank>,
    wal: Arc<DiskWal>,
    notify: Arc<Notify>,
    metrics: Arc<SharedMetrics>,
    shutdown_tx: watch::Sender<bool>,
    worker: Option<JoinHandle<()>>,
}

impl HistorianPipeline {
    /// Start the historian pipeline with an open Disk WAL and background flush loop.
    pub fn start(config: HistorianPipelineConfig, sink: Arc<dyn HistorySink>) -> Result<Self> {
        let wal = Arc::new(DiskWal::open(config.wal.clone())?);
        Ok(Self::start_with_wal(config, wal, sink))
    }

    /// Start the historian pipeline backed by a [`MemorySink`], replaying previously acknowledged
    /// WAL frames from disk into `sink` before starting the background flush worker (which then
    /// delivers any remaining unacknowledged frames with zero duplicates).
    ///
    /// Returns `(pipeline, replayed_point_count)`.
    pub fn start_with_memory_sink_replay(
        config: HistorianPipelineConfig,
        sink: Arc<MemorySink>,
    ) -> Result<(Self, usize)> {
        let wal = Arc::new(DiskWal::open(config.wal.clone())?);
        let replayed_pts = wal.read_acked_points()?;
        let replayed_count = replayed_pts.len();
        if replayed_count > 0 {
            sink.preload(replayed_pts);
        }
        let dyn_sink: Arc<dyn HistorySink> = sink;
        let pipeline = Self::start_with_wal(config, wal, dyn_sink);
        Ok((pipeline, replayed_count))
    }

    fn start_with_wal(
        config: HistorianPipelineConfig,
        wal: Arc<DiskWal>,
        sink: Arc<dyn HistorySink>,
    ) -> Self {
        let notify = Arc::new(Notify::new());
        let metrics = Arc::new(SharedMetrics::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let worker_wal = Arc::clone(&wal);
        let worker_notify = Arc::clone(&notify);
        let worker_metrics = Arc::clone(&metrics);
        let batch_size = config.flush_batch_size.max(1);
        let flush_interval = Duration::from_millis(config.flush_interval_ms.max(5));
        let initial_backoff = Duration::from_millis(config.initial_backoff_ms.max(5));
        let max_backoff =
            Duration::from_millis(config.max_backoff_ms.max(initial_backoff.as_millis() as u64));

        let worker = tokio::spawn(async move {
            run_flush_loop(
                worker_wal,
                sink,
                worker_notify,
                worker_metrics,
                shutdown_rx,
                batch_size,
                flush_interval,
                initial_backoff,
                max_backoff,
            )
            .await;
        });

        Self {
            enable_sdt: config.enable_sdt,
            sdt: Mutex::new(SdtBank::new(config.default_sdt)),
            wal,
            notify,
            metrics,
            shutdown_tx,
            worker: Some(worker),
        }
    }

    /// Override SDT compression settings for a specific tag.
    pub fn configure_tag_sdt(&self, tag_id: TagId, config: SdtConfig) {
        self.sdt.lock().set_tag_config(tag_id, config);
    }

    /// Ingest a single telemetry point through SDT and into the Disk WAL.
    /// Returns the number of archived points written to the WAL.
    pub fn ingest(&self, point: HistoryPoint) -> Result<usize> {
        self.ingest_batch(&[point])
    }

    /// Ingest a batch of telemetry points through SDT and persist all archived points to the WAL.
    pub fn ingest_batch(&self, points: &[HistoryPoint]) -> Result<usize> {
        if points.is_empty() {
            return Ok(0);
        }

        self.metrics
            .ingested_points
            .fetch_add(points.len() as u64, Ordering::Relaxed);

        let archived: Vec<HistoryPoint> = if self.enable_sdt {
            let mut sdt = self.sdt.lock();
            let mut out = Vec::with_capacity(points.len());
            for pt in points {
                out.extend(sdt.push(pt.clone()));
            }
            out
        } else {
            points.to_vec()
        };

        if archived.is_empty() {
            return Ok(0);
        }

        let archived_len = archived.len();
        self.wal.append(&archived)?;
        self.metrics
            .archived_points
            .fetch_add(archived_len as u64, Ordering::Relaxed);
        self.notify.notify_one();
        Ok(archived_len)
    }

    /// Flush all buffered SDT tail points into the Disk WAL and trigger an immediate flush cycle.
    pub fn flush_sdt(&self) -> Result<usize> {
        if !self.enable_sdt {
            return Ok(0);
        }
        let pending = self.sdt.lock().flush_all();
        if pending.is_empty() {
            return Ok(0);
        }
        let count = pending.len();
        self.wal.append(&pending)?;
        self.metrics
            .archived_points
            .fetch_add(count as u64, Ordering::Relaxed);
        self.notify.notify_one();
        Ok(count)
    }

    /// Nudge the background worker immediately (useful after external sink recovery).
    pub fn trigger_flush(&self) {
        self.notify.notify_one();
    }

    /// Wait until every WAL frame written so far has been delivered and acknowledged.
    pub async fn wait_until_drained(&self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let stats = self.wal.stats();
            if stats.pending_frames == 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(HistorianError::DrainTimeout {
                    timeout_ms: timeout.as_millis() as u64,
                    pending_frames: stats.pending_frames,
                });
            }
            self.notify.notify_one();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    /// Current pipeline and Disk WAL metrics.
    pub fn metrics(&self) -> HistorianMetrics {
        HistorianMetrics {
            ingested_points: self.metrics.ingested_points.load(Ordering::Relaxed),
            archived_points: self.metrics.archived_points.load(Ordering::Relaxed),
            delivered_points: self.metrics.delivered_points.load(Ordering::Relaxed),
            failed_batches: self.metrics.failed_batches.load(Ordering::Relaxed),
            wal: self.wal.stats(),
        }
    }

    /// Gracefully flush SDT tails, stop the background flush loop, and sync the Disk WAL.
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = self.flush_sdt();
        let _ = self.shutdown_tx.send(true);
        self.notify.notify_one();
        if let Some(handle) = self.worker.take() {
            let _ = handle.await;
        }
        self.wal.sync()?;
        Ok(())
    }
}

impl Drop for HistorianPipeline {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        self.notify.notify_one();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_flush_loop(
    wal: Arc<DiskWal>,
    sink: Arc<dyn HistorySink>,
    notify: Arc<Notify>,
    metrics: Arc<SharedMetrics>,
    mut shutdown_rx: watch::Receiver<bool>,
    batch_size: usize,
    flush_interval: Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
) {
    let mut current_backoff = initial_backoff;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let records = match wal.read_unacked(batch_size) {
            Ok(r) => r,
            Err(err) => {
                warn!(%err, "historian WAL read failed");
                tokio::time::sleep(current_backoff).await;
                continue;
            }
        };

        if records.is_empty() {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = notify.notified() => {}
                _ = tokio::time::sleep(flush_interval) => {}
            }
            continue;
        }

        let last_seq = records.last().unwrap().seq;
        let total_pts: usize = records.iter().map(|r| r.points.len()).sum();
        let mut batch = Vec::with_capacity(total_pts);
        for rec in records {
            batch.extend(rec.points);
        }

        match sink.write_batch(&batch).await {
            Ok(()) => {
                if let Err(err) = wal.ack(last_seq) {
                    warn!(last_seq, %err, "historian WAL ack failed");
                } else {
                    metrics
                        .delivered_points
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                    current_backoff = initial_backoff;
                    debug!(
                        sink = sink.name(),
                        delivered = batch.len(),
                        acked_seq = last_seq,
                        "flushed historian batch"
                    );
                }
            }
            Err(err) => {
                metrics.failed_batches.fetch_add(1, Ordering::Relaxed);
                warn!(
                    sink = sink.name(),
                    backoff_ms = current_backoff.as_millis() as u64,
                    %err,
                    "sink write failed; retaining frames on Disk WAL and backing off"
                );
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(current_backoff) => {}
                }
                current_backoff = (current_backoff * 2).min(max_backoff);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::MemorySink;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;
    use suremimi_core_types::{Quality, TagValue};

    static PIPE_TEST_ID: AtomicU64 = AtomicU64::new(0);

    fn temp_pipeline_dir(label: &str) -> PathBuf {
        let id = PIPE_TEST_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "suremimi-pipe-test-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[tokio::test]
    async fn outage_5000_points_buffered_on_disk_wal_then_recovered_zero_loss() {
        let dir = temp_pipeline_dir("outage-5000");
        let sink = Arc::new(MemorySink::new());

        // Inject full sink outage BEFORE pushing any points
        sink.set_failing(true);

        let mut cfg = HistorianPipelineConfig::new(WalConfig {
            dir: dir.clone(),
            max_segment_bytes: 32 * 1024, // force multiple WAL segments during outage
            max_total_bytes: 0,
            sync_on_write: false,
        });
        // Disable SDT so all 5,000 points must arrive 1:1 with zero loss
        cfg.enable_sdt = false;
        cfg.flush_batch_size = 250;
        cfg.flush_interval_ms = 20;
        cfg.initial_backoff_ms = 15;
        cfg.max_backoff_ms = 80;

        let pipeline = HistorianPipeline::start(cfg, sink.clone()).unwrap();

        // Push 5,000 points in batches of 50 during active outage
        let total_points = 5_000usize;
        for chunk_start in (0..total_points).step_by(50) {
            let batch: Vec<HistoryPoint> = (chunk_start..chunk_start + 50)
                .map(|i| {
                    HistoryPoint::new(
                        TagId::new((i % 32) as u32),
                        format!("plant/trim/drive_{}/pos", i % 32),
                        TagValue::F64(i as f64 * 1.5),
                        1_700_000_000_000_000_000 + (i as i64) * 1_000_000,
                        Quality::GOOD,
                    )
                })
                .collect();
            pipeline.ingest_batch(&batch).unwrap();
        }

        // Let the flush loop attempt and fail at least once
        tokio::time::sleep(Duration::from_millis(80)).await;

        let during_outage = pipeline.metrics();
        assert_eq!(sink.len(), 0, "sink should have 0 points during outage");
        assert!(
            during_outage.failed_batches >= 1,
            "expected recorded failed batch attempts"
        );
        assert_eq!(during_outage.wal.pending_frames, 100);
        assert!(
            during_outage.wal.segment_count >= 2,
            "expected multi-segment Disk WAL buffering, got {} segments",
            during_outage.wal.segment_count
        );

        // Restore sink and verify automatic zero-loss catch-up!
        sink.set_failing(false);
        pipeline.trigger_flush();
        pipeline
            .wait_until_drained(Duration::from_secs(5))
            .await
            .expect("pipeline should drain all 5000 points after sink recovery");

        let delivered = sink.snapshot();
        assert_eq!(delivered.len(), total_points);
        // Verify exact ordering and first/last/mid integrity
        assert_eq!(delivered[0].value, TagValue::F64(0.0));
        assert_eq!(delivered[2_500].value, TagValue::F64(2500.0 * 1.5));
        assert_eq!(delivered[4_999].value, TagValue::F64(4999.0 * 1.5));

        let after = pipeline.metrics();
        assert_eq!(after.delivered_points, total_points as u64);
        assert_eq!(after.wal.pending_frames, 0);
        assert_eq!(after.wal.segment_count, 1, "sealed segments should be GC'd");

        pipeline.shutdown().await.unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pipeline_with_sdt_compresses_and_delivers_to_sink() {
        let dir = temp_pipeline_dir("sdt-e2e");
        let sink = Arc::new(MemorySink::new());

        let mut cfg = HistorianPipelineConfig::new(WalConfig::new(dir.clone()));
        cfg.enable_sdt = true;
        cfg.default_sdt = SdtConfig {
            comp_dev: 0.2,
            comp_max_interval_ns: 0,
            comp_min_interval_ns: 0,
        };
        cfg.flush_interval_ms = 20;

        let pipeline = HistorianPipeline::start(cfg, sink.clone()).unwrap();

        // Linear ramp of 200 points should compress dramatically
        for t in 0..200i64 {
            let pt = HistoryPoint::new(
                TagId::new(1),
                "paint/oven/temp",
                TagValue::F64(180.0 + (t as f64) * 0.5),
                t * 1_000_000_000,
                Quality::GOOD,
            );
            pipeline.ingest(pt).unwrap();
        }
        pipeline.flush_sdt().unwrap();
        pipeline
            .wait_until_drained(Duration::from_secs(3))
            .await
            .unwrap();

        let delivered = sink.snapshot();
        assert!(
            delivered.len() <= 4,
            "expected SDT to compress 200 linear samples to <= 4 points, got {}",
            delivered.len()
        );
        assert_eq!(delivered.first().unwrap().value, TagValue::F64(180.0));
        assert_eq!(delivered.last().unwrap().value, TagValue::F64(279.5));

        pipeline.shutdown().await.unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn startup_wal_replay_hydrates_memory_sink_without_duplicates() {
        let dir = temp_pipeline_dir("wal-replay");
        let mut cfg = HistorianPipelineConfig::new(WalConfig::new(dir.clone()));
        cfg.enable_sdt = false;
        cfg.flush_interval_ms = 20;

        // First run: ingest 3 points, drain/ack them, then ingest 2 unacked points during outage.
        {
            let sink1 = Arc::new(MemorySink::new());
            let p1 = HistorianPipeline::start(cfg.clone(), sink1.clone()).unwrap();
            for i in 0..3i64 {
                p1.ingest(HistoryPoint::new(
                    TagId::new(1),
                    "Plant/Oven/Temp",
                    TagValue::F64(180.0 + i as f64),
                    (1_700_000_000_000 + i * 1000) * 1_000_000,
                    Quality::GOOD,
                ))
                .unwrap();
            }
            p1.wait_until_drained(Duration::from_secs(2)).await.unwrap();
            assert_eq!(sink1.len(), 3);

            // Simulate outage so the last 2 points stay unacked in WAL
            sink1.set_failing(true);
            for i in 3..5i64 {
                p1.ingest(HistoryPoint::new(
                    TagId::new(1),
                    "Plant/Oven/Temp",
                    TagValue::F64(180.0 + i as f64),
                    (1_700_000_000_000 + i * 1000) * 1_000_000,
                    Quality::GOOD,
                ))
                .unwrap();
            }
            p1.shutdown().await.unwrap();
        }

        // Second run: fresh MemorySink + replay
        let sink2 = Arc::new(MemorySink::new());
        let (p2, replayed) =
            HistorianPipeline::start_with_memory_sink_replay(cfg, sink2.clone()).unwrap();
        assert_eq!(replayed, 3, "expected 3 previously acked points replayed immediately");

        p2.wait_until_drained(Duration::from_secs(2)).await.unwrap();
        let all = sink2.query("Plant/Oven/Temp", None, None, 100);
        assert_eq!(all.len(), 5, "expected 3 replayed + 2 unacked points with zero duplicates");
        assert_eq!(all[0].value, TagValue::F64(180.0));
        assert_eq!(all[4].value, TagValue::F64(184.0));

        // Time-range filtering
        let ranged = sink2.query(
            "Plant/Oven/Temp",
            Some(1_700_000_001_000),
            Some(1_700_000_003_000),
            100,
        );
        assert_eq!(ranged.len(), 3);
        assert_eq!(ranged[0].value, TagValue::F64(181.0));
        assert_eq!(ranged[2].value, TagValue::F64(183.0));

        p2.shutdown().await.unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
}
