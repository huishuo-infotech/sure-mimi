//! Zero-dependency Prometheus Text Exposition Format (`0.0.4`) renderer for `GET /metrics`.

use crate::scripts::{ScriptRunState, WorkerRunState};
use crate::state::CollectorState;
use chrono::Utc;
use std::fmt::Write;

/// Prometheus exposition content type (`text/plain; version=0.0.4; charset=utf-8`).
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

fn escape_label_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Render all live SureMimi runtime metrics in Prometheus Text Exposition Format 0.0.4.
pub fn render_prometheus_metrics(state: &CollectorState) -> String {
    let mut out = String::with_capacity(4096);

    let now_ms = Utc::now().timestamp_millis();
    let uptime_secs = now_ms.saturating_sub(state.started_at_ms).max(0) as f64 / 1000.0;
    let mem = state.tag_engine.memory_stats();
    let (device_tags, memory_tags, derived_tags) = state.tag_kind_counts();
    let hub = state.subscription_hub.metrics();

    // Build & node identity info
    let _ = writeln!(
        out,
        "# HELP suremimi_build_info Build and node metadata for this SureMimi instance."
    );
    let _ = writeln!(out, "# TYPE suremimi_build_info gauge");
    let ident = state.identity_snapshot();
    let _ = writeln!(
        out,
        "suremimi_build_info{{version=\"{}\",instance_id=\"{}\",site=\"{}\",workshop=\"{}\"}} 1",
        escape_label_value(env!("CARGO_PKG_VERSION")),
        escape_label_value(&ident.instance_id),
        escape_label_value(&ident.site),
        escape_label_value(&ident.workshop),
    );

    // Uptime
    let _ = writeln!(out, "# HELP suremimi_uptime_seconds Process uptime in seconds.");
    let _ = writeln!(out, "# TYPE suremimi_uptime_seconds gauge");
    let _ = writeln!(out, "suremimi_uptime_seconds {uptime_secs:.3}");

    // Tag counts by kind
    let _ = writeln!(out, "# HELP suremimi_tags_total Registered tags by kind.");
    let _ = writeln!(out, "# TYPE suremimi_tags_total gauge");
    let _ = writeln!(out, "suremimi_tags_total{{kind=\"device\"}} {device_tags}");
    let _ = writeln!(out, "suremimi_tags_total{{kind=\"memory\"}} {memory_tags}");
    let _ = writeln!(out, "suremimi_tags_total{{kind=\"derived\"}} {derived_tags}");

    // TagEngine throughput & memory
    let _ = writeln!(
        out,
        "# HELP suremimi_tag_writes_total Total writes ingested by TagEngine."
    );
    let _ = writeln!(out, "# TYPE suremimi_tag_writes_total counter");
    let _ = writeln!(out, "suremimi_tag_writes_total {}", state.tag_engine.total_writes());

    let _ = writeln!(
        out,
        "# HELP suremimi_tag_cov_total Total change-of-value events emitted by TagEngine."
    );
    let _ = writeln!(out, "# TYPE suremimi_tag_cov_total counter");
    let _ = writeln!(out, "suremimi_tag_cov_total {}", state.tag_engine.total_cov());

    let _ = writeln!(
        out,
        "# HELP suremimi_tag_engine_memory_bytes Estimated TagEngine core memory footprint in bytes."
    );
    let _ = writeln!(out, "# TYPE suremimi_tag_engine_memory_bytes gauge");
    let _ = writeln!(out, "suremimi_tag_engine_memory_bytes {}", mem.total_bytes());

    // WebSocket fanout hub
    let _ = writeln!(
        out,
        "# HELP suremimi_ws_clients_active Active binary WebSocket / internal hub subscribers."
    );
    let _ = writeln!(out, "# TYPE suremimi_ws_clients_active gauge");
    let _ = writeln!(out, "suremimi_ws_clients_active {}", hub.active_clients);

    let _ = writeln!(
        out,
        "# HELP suremimi_ws_frames_sent_total Total binary delta frames sent by SubscriptionHub."
    );
    let _ = writeln!(out, "# TYPE suremimi_ws_frames_sent_total counter");
    let _ = writeln!(out, "suremimi_ws_frames_sent_total {}", hub.total_frames_sent);

    let _ = writeln!(
        out,
        "# HELP suremimi_ws_frames_dropped_total Total frames dropped due to slow subscribers."
    );
    let _ = writeln!(out, "# TYPE suremimi_ws_frames_dropped_total counter");
    let _ = writeln!(
        out,
        "suremimi_ws_frames_dropped_total {}",
        hub.total_frames_dropped
    );

    // Derived tag rules
    let rules = state.derived_engine.list_rules();
    let derived_evals: u64 = rules.iter().map(|r| r.eval_count).sum();
    let derived_errors: u64 = rules.iter().map(|r| r.error_count).sum();
    let _ = writeln!(
        out,
        "# HELP suremimi_derived_rules_total Active derived tag and secondary config rules."
    );
    let _ = writeln!(out, "# TYPE suremimi_derived_rules_total gauge");
    let _ = writeln!(out, "suremimi_derived_rules_total {}", rules.len());
    let _ = writeln!(
        out,
        "# HELP suremimi_derived_evaluations_total Total derived rule evaluations."
    );
    let _ = writeln!(out, "# TYPE suremimi_derived_evaluations_total counter");
    let _ = writeln!(out, "suremimi_derived_evaluations_total {derived_evals}");
    let _ = writeln!(
        out,
        "# HELP suremimi_derived_errors_total Total derived rule evaluation errors."
    );
    let _ = writeln!(out, "# TYPE suremimi_derived_errors_total counter");
    let _ = writeln!(out, "suremimi_derived_errors_total {derived_errors}");

    // Southbound drivers
    let drivers = state.list_driver_statuses();
    let _ = writeln!(
        out,
        "# HELP suremimi_drivers_total Effective southbound protocol driver count."
    );
    let _ = writeln!(out, "# TYPE suremimi_drivers_total gauge");
    let _ = writeln!(out, "suremimi_drivers_total {}", state.effective_driver_count());

    if !drivers.is_empty() {
        let _ = writeln!(
            out,
            "# HELP suremimi_driver_connected Southbound driver connectivity (1=connected, 0=disconnected)."
        );
        let _ = writeln!(out, "# TYPE suremimi_driver_connected gauge");
        for d in &drivers {
            let _ = writeln!(
                out,
                "suremimi_driver_connected{{driver_id=\"{}\",protocol=\"{}\"}} {}",
                escape_label_value(&d.id),
                escape_label_value(&d.protocol),
                u8::from(d.connected)
            );
        }

        let _ = writeln!(
            out,
            "# HELP suremimi_driver_polls_total Total completed polls per southbound driver."
        );
        let _ = writeln!(out, "# TYPE suremimi_driver_polls_total counter");
        for d in &drivers {
            let _ = writeln!(
                out,
                "suremimi_driver_polls_total{{driver_id=\"{}\",protocol=\"{}\"}} {}",
                escape_label_value(&d.id),
                escape_label_value(&d.protocol),
                d.polls
            );
        }
    }

    // Edge Historian (SDT + Disk WAL)
    if let Some(hist) = state.active_historian() {
        let hm = hist.metrics();
        let _ = writeln!(
            out,
            "# HELP suremimi_historian_points_ingested_total Total points ingested into edge historian."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_points_ingested_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_points_ingested_total {}",
            hm.ingested_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_points_archived_total Total points persisted to WAL after SDT."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_points_archived_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_points_archived_total {}",
            hm.archived_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_points_delivered_total Total points flushed to historian sink."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_points_delivered_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_points_delivered_total {}",
            hm.delivered_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_pending_frames Unacknowledged WAL frames awaiting sink flush."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_wal_pending_frames gauge");
        let _ = writeln!(
            out,
            "suremimi_historian_wal_pending_frames {}",
            hm.wal.pending_frames
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_segments Current number of WAL segment files on disk."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_wal_segments gauge");
        let _ = writeln!(out, "suremimi_historian_wal_segments {}", hm.wal.segment_count);

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_bytes Current total size of WAL segment files on disk in bytes."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_wal_bytes gauge");
        let _ = writeln!(out, "suremimi_historian_wal_bytes {}", hm.wal.total_bytes);

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_max_total_bytes Configured maximum total Disk WAL quota in bytes (0=unlimited)."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_wal_max_total_bytes gauge");
        let _ = writeln!(
            out,
            "suremimi_historian_wal_max_total_bytes {}",
            hm.wal.max_total_bytes
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_evicted_segments_total Total oldest WAL segments evicted due to disk quota."
        );
        let _ = writeln!(
            out,
            "# TYPE suremimi_historian_wal_evicted_segments_total counter"
        );
        let _ = writeln!(
            out,
            "suremimi_historian_wal_evicted_segments_total {}",
            hm.wal.evicted_segments
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_wal_evicted_bytes_total Total WAL bytes evicted due to disk quota."
        );
        let _ = writeln!(
            out,
            "# TYPE suremimi_historian_wal_evicted_bytes_total counter"
        );
        let _ = writeln!(
            out,
            "suremimi_historian_wal_evicted_bytes_total {}",
            hm.wal.evicted_bytes
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_dirty_dropped_total Total dirty telemetry points dropped before WAL ingestion by reason."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_dirty_dropped_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"non_finite\"}} {}",
            hm.sanitizer.dropped_non_finite
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"quality\"}} {}",
            hm.sanitizer.dropped_quality
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"out_of_range\"}} {}",
            hm.sanitizer.dropped_out_of_range
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"sentinel\"}} {}",
            hm.sanitizer.dropped_sentinel
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"spike\"}} {}",
            hm.sanitizer.dropped_spike
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_dropped_total{{reason=\"clock_skew\"}} {}",
            hm.sanitizer.dropped_clock_skew
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_dirty_clamped_total Total out-of-range telemetry points clamped before archival."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_dirty_clamped_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_clamped_total {}",
            hm.sanitizer.clamped_dirty_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_dirty_marked_bad_total Total violated telemetry points downgraded to BAD quality."
        );
        let _ = writeln!(
            out,
            "# TYPE suremimi_historian_dirty_marked_bad_total counter"
        );
        let _ = writeln!(
            out,
            "suremimi_historian_dirty_marked_bad_total {}",
            hm.sanitizer.marked_bad_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_periodic_points_total Total group-aligned periodic points archived."
        );
        let _ = writeln!(out, "# TYPE suremimi_historian_periodic_points_total counter");
        let _ = writeln!(
            out,
            "suremimi_historian_periodic_points_total {}",
            hm.sanitizer.periodic_points
        );

        let _ = writeln!(
            out,
            "# HELP suremimi_historian_heartbeat_points_total Total max-gap keep-alive heartbeat points archived."
        );
        let _ = writeln!(
            out,
            "# TYPE suremimi_historian_heartbeat_points_total counter"
        );
        let _ = writeln!(
            out,
            "suremimi_historian_heartbeat_points_total {}",
            hm.sanitizer.heartbeat_points
        );
    }

    // Managed Python script engine
    let worker_status = state.script_manager.worker_status();
    let scripts_resp = state.script_manager.list_scripts();
    let (mut running, mut disabled, mut faulted, mut pending) = (0usize, 0usize, 0usize, 0usize);
    for s in &scripts_resp.scripts {
        match s.state {
            ScriptRunState::Running => running += 1,
            ScriptRunState::Disabled => disabled += 1,
            ScriptRunState::Faulted => faulted += 1,
            ScriptRunState::PendingWorker => pending += 1,
        }
    }
    let _ = writeln!(
        out,
        "# HELP suremimi_python_worker_connected Managed Python sidecar worker connectivity (1=connected)."
    );
    let _ = writeln!(out, "# TYPE suremimi_python_worker_connected gauge");
    let _ = writeln!(
        out,
        "suremimi_python_worker_connected {}",
        u8::from(worker_status.state == WorkerRunState::Connected)
    );
    let _ = writeln!(
        out,
        "# HELP suremimi_scripts_total Hosted Python scripts by runtime state."
    );
    let _ = writeln!(out, "# TYPE suremimi_scripts_total gauge");
    let _ = writeln!(out, "suremimi_scripts_total{{state=\"running\"}} {running}");
    let _ = writeln!(out, "suremimi_scripts_total{{state=\"disabled\"}} {disabled}");
    let _ = writeln!(out, "suremimi_scripts_total{{state=\"faulted\"}} {faulted}");
    let _ = writeln!(
        out,
        "suremimi_scripts_total{{state=\"pending_worker\"}} {pending}"
    );

    // Northbound MQTT / Sparkplug B bridge
    if let Some(mqtt) = state.mqtt_bridge_status() {
        let fmt = escape_label_value(&mqtt.format);
        let _ = writeln!(
            out,
            "# HELP suremimi_mqtt_connected Northbound MQTT / Sparkplug B bridge connectivity (1=connected)."
        );
        let _ = writeln!(out, "# TYPE suremimi_mqtt_connected gauge");
        let _ = writeln!(
            out,
            "suremimi_mqtt_connected{{format=\"{fmt}\"}} {}",
            u8::from(mqtt.connected)
        );
        let _ = writeln!(
            out,
            "# HELP suremimi_mqtt_messages_published_total Total MQTT messages published."
        );
        let _ = writeln!(out, "# TYPE suremimi_mqtt_messages_published_total counter");
        let _ = writeln!(
            out,
            "suremimi_mqtt_messages_published_total{{format=\"{fmt}\"}} {}",
            mqtt.messages_published
        );
        let _ = writeln!(
            out,
            "# HELP suremimi_mqtt_metrics_published_total Total tag metrics published over MQTT."
        );
        let _ = writeln!(out, "# TYPE suremimi_mqtt_metrics_published_total counter");
        let _ = writeln!(
            out,
            "suremimi_mqtt_metrics_published_total{{format=\"{fmt}\"}} {}",
            mqtt.metrics_published
        );
        let _ = writeln!(
            out,
            "# HELP suremimi_mqtt_publish_errors_total Total MQTT connection or publish errors."
        );
        let _ = writeln!(out, "# TYPE suremimi_mqtt_publish_errors_total counter");
        let _ = writeln!(
            out,
            "suremimi_mqtt_publish_errors_total{{format=\"{fmt}\"}} {}",
            mqtt.publish_errors
        );
        let _ = writeln!(
            out,
            "# HELP suremimi_mqtt_births_total Total MQTT online status / Sparkplug B NBIRTH messages sent."
        );
        let _ = writeln!(out, "# TYPE suremimi_mqtt_births_total counter");
        let _ = writeln!(
            out,
            "suremimi_mqtt_births_total{{format=\"{fmt}\"}} {}",
            mqtt.births_sent
        );
    }

    out
}
