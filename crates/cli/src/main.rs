mod driver_runner;
mod serve;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serve::{run_serve, ServeConfig};
use std::path::PathBuf;
use suremimi_driver_sim::{run_benchmark, BenchConfig};
use suremimi_storage_config::{
    export_to_dir, load_from_dir, write_starter_project, SqliteConfigStore,
};
use suremimi_tag_engine::udt::load_project_into_engine;
use suremimi_tag_engine::{expand_project_tags, TagEngine};

#[derive(Parser)]
#[command(
    name = "suremimi",
    version,
    about = "SureMimi (烁耳) — High-performance Rust Industrial Data Acquisition, Historian WAL, Memory Tags & Derived Tag Compute Engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Launch the headless SureMimi Collector Server (TagEngine + Simulator/YAML + Historian WAL + Memory/Derived Tags + Binary WS)
    Serve {
        /// TCP listen address (host:port)
        #[arg(long, default_value = "127.0.0.1:8091")]
        bind: String,
        /// Unique instance identifier for this SureMimi node in a multi-Mimi fleet
        #[arg(long, default_value = "mimi-edge-01")]
        instance_id: String,
        /// Human-readable display name for this SureMimi node
        #[arg(long, default_value = "SureMimi 边缘数采节点")]
        display_name: String,
        /// Plant or site identifier
        #[arg(long, default_value = "Plant-A")]
        site: String,
        /// Workshop or production area identifier
        #[arg(long, default_value = "General")]
        workshop: String,
        /// Optional SureCore Control Plane base URL for 15s resilient node heartbeats
        #[arg(long)]
        core_url: Option<String>,
        /// Optional SureAugen GAN WebSocket/HTTP URL for edge-initiated full-duplex reverse tunnel
        #[arg(long)]
        augen_url: Option<String>,
        /// Optional pre-shared GAN authentication token (`X-GAN-Token` / `Authorization: Bearer`)
        #[arg(long)]
        gan_token: Option<String>,
        /// Optional UNS tag prefix advertised to SureAugen over the GAN tunnel
        #[arg(long)]
        gan_tag_prefix: Option<String>,
        /// Optional northbound MQTT broker URL (e.g. `mqtt://127.0.0.1:1883`; env `SUREMIMI_MQTT_URL`)
        #[arg(long)]
        mqtt_url: Option<String>,
        /// Northbound MQTT payload format (`json` | `sparkplug_b`; env `SUREMIMI_MQTT_FORMAT`)
        #[arg(long)]
        mqtt_format: Option<String>,
        /// Root topic prefix for JSON MQTT mode (default `suremimi/{site}`; env `SUREMIMI_MQTT_TOPIC_PREFIX`)
        #[arg(long)]
        mqtt_topic_prefix: Option<String>,
        /// Eclipse Sparkplug B `group_id` (default `{site}`; env `SUREMIMI_MQTT_GROUP_ID`)
        #[arg(long)]
        mqtt_group_id: Option<String>,
        /// Eclipse Sparkplug B `edge_node_id` (default `{instance_id}`; env `SUREMIMI_MQTT_NODE_ID`)
        #[arg(long)]
        mqtt_node_id: Option<String>,
        /// Optional MQTT broker username (env `SUREMIMI_MQTT_USERNAME`)
        #[arg(long)]
        mqtt_username: Option<String>,
        /// Optional MQTT broker password (env `SUREMIMI_MQTT_PASSWORD`)
        #[arg(long)]
        mqtt_password: Option<String>,
        /// MQTT publish QoS (`0` or `1`; env `SUREMIMI_MQTT_QOS`)
        #[arg(long)]
        mqtt_qos: Option<u8>,
        /// Live workshop telemetry simulation tick interval in milliseconds
        #[arg(long, default_value_t = 250)]
        sim_interval_ms: u64,
        /// Directory for Historian Disk WAL segments and checkpoints
        #[arg(long, default_value = "./.suremimi-wal")]
        wal_dir: PathBuf,
        /// Historian sink backend (`memory` | `tdengine` | `questdb` | `influxdb`; env `SUREMIMI_HISTORIAN_SINK`)
        #[arg(long)]
        historian_sink: Option<String>,
        /// TDengine v3 REST SQL base URL (e.g. `http://127.0.0.1:6041`; env `SUREMIMI_TDENGINE_URL`)
        #[arg(long)]
        tdengine_url: Option<String>,
        /// TDengine target database name (default `suremimi`; env `SUREMIMI_TDENGINE_DB`)
        #[arg(long)]
        tdengine_db: Option<String>,
        /// TDengine super-table name (default `tag_history`; env `SUREMIMI_TDENGINE_SUPERTABLE`)
        #[arg(long)]
        tdengine_supertable: Option<String>,
        /// TDengine REST username (default `root`; env `SUREMIMI_TDENGINE_USER`)
        #[arg(long)]
        tdengine_user: Option<String>,
        /// TDengine REST password (default `taosdata`; env `SUREMIMI_TDENGINE_PASS`)
        #[arg(long)]
        tdengine_pass: Option<String>,
        /// QuestDB ILP endpoint (`http://127.0.0.1:9000/write` or `tcp://127.0.0.1:9009`; env `SUREMIMI_QUESTDB_URL`)
        #[arg(long)]
        questdb_url: Option<String>,
        /// Optional QuestDB HTTP Bearer token (env `SUREMIMI_QUESTDB_TOKEN`)
        #[arg(long)]
        questdb_token: Option<String>,
        /// QuestDB measurement/table name (default `suremimi_telemetry`; env `SUREMIMI_QUESTDB_MEASUREMENT`)
        #[arg(long)]
        questdb_measurement: Option<String>,
        /// InfluxDB v2/v3 HTTP URL (e.g. `http://127.0.0.1:8086` or `http://127.0.0.1:8181/api/v3/write_lp`; env `SUREMIMI_INFLUXDB_URL`)
        #[arg(long)]
        influxdb_url: Option<String>,
        /// InfluxDB v2 organization name (default `suremimi`; env `SUREMIMI_INFLUXDB_ORG`)
        #[arg(long)]
        influxdb_org: Option<String>,
        /// InfluxDB v2 bucket or v3 database name (default `telemetry`; env `SUREMIMI_INFLUXDB_BUCKET`)
        #[arg(long)]
        influxdb_bucket: Option<String>,
        /// InfluxDB API write token (env `SUREMIMI_INFLUXDB_TOKEN`)
        #[arg(long)]
        influxdb_token: Option<String>,
        /// InfluxDB measurement name (default `suremimi_telemetry`; env `SUREMIMI_INFLUXDB_MEASUREMENT`)
        #[arg(long)]
        influxdb_measurement: Option<String>,
        /// Optional declarative YAML project directory to load instead of the built-in workshop simulator
        #[arg(long)]
        config_dir: Option<PathBuf>,
        /// Optional explicit Python 3.11+ interpreter path for the managed sidecar script engine
        #[arg(long)]
        python_bin: Option<String>,
        /// Disable the managed Python sidecar script worker
        #[arg(long, default_value_t = false)]
        disable_python_worker: bool,
        /// Start with an empty TagEngine when `--config-dir` is not set (disable built-in workshop simulator)
        #[arg(long, default_value_t = false)]
        no_sim: bool,
        /// Optional API bearer/key token protecting REST & WS endpoints (`Authorization: Bearer` / `X-API-Key` / `?token=`; env `SUREMIMI_API_TOKEN`)
        #[arg(long)]
        api_token: Option<String>,
        /// Allow binding to non-loopback addresses without `--api-token` (for isolated lab/container networks only; env `SUREMIMI_ALLOW_ANONYMOUS_LAN`)
        #[arg(long, default_value_t = false)]
        allow_anonymous_lan: bool,
        /// Disable physical southbound tag writes (`POST /api/v1/tags/write` returns 403 Forbidden; env `SUREMIMI_READ_ONLY`)
        #[arg(long, default_value_t = false)]
        read_only: bool,
        /// Monitor parent stdin pipe for EOF and shut down cleanly (zero-orphan managed sidecar mode)
        #[arg(long, default_value_t = false)]
        parent_stdin_watchdog: bool,
    },
    /// Run the 1,000,000-tag sustained COV benchmark and verify latency/memory SLAs
    #[command(name = "bench-1m")]
    Bench1m {
        /// Total virtual UNS tags to register across Stamping/Welding/Painting/Assembly
        #[arg(long, default_value_t = 1_000_000)]
        tags: usize,
        /// Target updates/sec (`0` = unthrottled maximum saturation)
        #[arg(long, default_value_t = 200_000)]
        rate: u64,
        /// Sustained benchmark duration in seconds
        #[arg(long, default_value_t = 15)]
        duration: u64,
        /// Concurrent writer worker threads
        #[arg(long)]
        workers: Option<usize>,
        /// Tag writes per batch
        #[arg(long, default_value_t = 1024)]
        batch_size: usize,
        /// Disable downstream COV consumer thread
        #[arg(long, default_value_t = false)]
        no_cov_consumer: bool,
        /// Output machine-readable JSON report
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Scaffold a starter SureMimi declarative YAML project directory
    Init {
        /// Target directory to create
        dir: PathBuf,
    },
    /// Manage declarative YAML <-> SQLite configuration stores
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },
}

#[derive(Subcommand)]
enum ConfigAction {
    /// Validate YAML project config, expand all UDTs, and test-load into TagEngine
    Validate { dir: PathBuf },
    /// Import a YAML project directory into a SQLite (WAL) config database
    Import {
        dir: PathBuf,
        #[arg(long)]
        db: PathBuf,
    },
    /// Export a SQLite (WAL) config database into Git-friendly YAML files
    Export {
        #[arg(long)]
        db: PathBuf,
        dir: PathBuf,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Serve {
            bind,
            instance_id,
            display_name,
            site,
            workshop,
            core_url,
            augen_url,
            gan_token,
            gan_tag_prefix,
            mqtt_url,
            mqtt_format,
            mqtt_topic_prefix,
            mqtt_group_id,
            mqtt_node_id,
            mqtt_username,
            mqtt_password,
            mqtt_qos,
            sim_interval_ms,
            wal_dir,
            historian_sink,
            tdengine_url,
            tdengine_db,
            tdengine_supertable,
            tdengine_user,
            tdengine_pass,
            questdb_url,
            questdb_token,
            questdb_measurement,
            influxdb_url,
            influxdb_org,
            influxdb_bucket,
            influxdb_token,
            influxdb_measurement,
            config_dir,
            python_bin,
            disable_python_worker,
            no_sim,
            api_token,
            allow_anonymous_lan,
            read_only,
            parent_stdin_watchdog,
        } => {
            run_serve(ServeConfig {
                bind,
                instance_id,
                display_name,
                site,
                workshop,
                core_url,
                augen_url,
                gan_token,
                gan_tag_prefix,
                mqtt_url,
                mqtt_format,
                mqtt_topic_prefix,
                mqtt_group_id,
                mqtt_node_id,
                mqtt_username,
                mqtt_password,
                mqtt_qos,
                sim_interval_ms,
                wal_dir,
                historian_sink,
                tdengine_url,
                tdengine_db,
                tdengine_supertable,
                tdengine_user,
                tdengine_pass,
                questdb_url,
                questdb_token,
                questdb_measurement,
                influxdb_url,
                influxdb_org,
                influxdb_bucket,
                influxdb_token,
                influxdb_measurement,
                config_dir,
                python_bin,
                disable_python_worker,
                no_sim,
                api_token,
                allow_anonymous_lan,
                read_only,
                parent_stdin_watchdog,
            })?;
        }
        Commands::Bench1m {
            tags,
            rate,
            duration,
            workers,
            batch_size,
            no_cov_consumer,
            json,
        } => {
            let mut cfg = BenchConfig {
                tag_count: tags,
                target_rate: rate,
                duration_secs: duration,
                batch_size,
                attach_cov_consumer: !no_cov_consumer,
                ..BenchConfig::default()
            };
            if let Some(w) = workers {
                cfg.workers = w;
            }

            let report = run_benchmark(&cfg).context("benchmark execution failed")?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("============================================================");
                println!("  SureMimi 1M-Tag Benchmark Report (bench-1m)");
                println!("============================================================");
                println!(
                    "  Tags Registered  : {:>12}  (load: {:.1} ms)",
                    report.tag_count, report.load_time_ms
                );
                println!(
                    "  Target Rate      : {:>12}  (workers: {}, batch: {})",
                    if report.target_rate == 0 {
                        "UNTHROTTLED".to_string()
                    } else {
                        format!("{} /s", report.target_rate)
                    },
                    report.workers,
                    report.batch_size
                );
                println!("  Duration         : {:>11.2} s", report.duration_secs);
                println!("------------------------------------------------------------");
                println!("  Memory Footprint:");
                println!(
                    "    Core Total     : {:>8.2} MiB  (Arena: {:.2} | Slots: {:.2} | Meta/RBE: {:.2})",
                    report.core_memory_mib,
                    report.arena_memory_mib,
                    report.hot_slots_memory_mib,
                    report.meta_rbe_memory_mib
                );
                println!(
                    "    Process RSS    : {:>8.2} MiB  (after load) | Peak HWM: {:.2} MiB",
                    report.rss_after_load_mib, report.rss_peak_mib
                );
                println!("------------------------------------------------------------");
                println!("  Throughput & Latency:");
                println!(
                    "    Writes/sec     : {:>10.0} /s  (total: {})",
                    report.achieved_writes_per_sec, report.total_writes
                );
                println!(
                    "    COV Emitted/s  : {:>10.0} /s  (total: {}, consumed: {})",
                    report.achieved_cov_per_sec, report.total_cov_emitted, report.cov_consumed
                );
                println!(
                    "    Batch Latency  : P50={:.1}µs | P95={:.1}µs | P99={:.1}µs | P99.9={:.1}µs | Max={:.1}µs",
                    report.batch_p50_us,
                    report.batch_p95_us,
                    report.batch_p99_us,
                    report.batch_p999_us,
                    report.batch_max_us
                );
                println!("------------------------------------------------------------");
                println!(
                    "  Exit Gate        : {}  (RSS<1536MiB: {} | P99<5ms: {} | Rate: {})",
                    if report.gate.passed { "PASS" } else { "FAIL" },
                    if report.gate.rss_ok { "OK" } else { "FAIL" },
                    if report.gate.p99_ok { "OK" } else { "FAIL" },
                    if report.gate.throughput_ok { "OK" } else { "FAIL" },
                );
                println!("============================================================");
            }

            if !report.gate.passed {
                std::process::exit(2);
            }
        }
        Commands::Init { dir } => {
            let cfg = write_starter_project(&dir)?;
            let expanded = expand_project_tags(&cfg)?;
            println!(
                "Initialized SureMimi project `{}` at {} ({} devices, {} UDTs, {} expanded tags).",
                cfg.name,
                dir.display(),
                cfg.devices.len(),
                cfg.udts.len(),
                expanded.len()
            );
        }
        Commands::Config { action } => match action {
            ConfigAction::Validate { dir } => {
                let cfg = load_from_dir(&dir)?;
                let engine = TagEngine::new();
                let ids = load_project_into_engine(&cfg, &engine)?;
                println!(
                    "VALID: project `{}` v{} — {} scan classes, {} devices, {} UDTs, {} UDT instances, {} compiled tags.",
                    cfg.name,
                    cfg.version,
                    cfg.scan_classes.len(),
                    cfg.devices.len(),
                    cfg.udts.len(),
                    cfg.udt_instances.len(),
                    ids.len()
                );
            }
            ConfigAction::Import { dir, db } => {
                let cfg = load_from_dir(&dir)?;
                let expanded = expand_project_tags(&cfg)?;
                let mut store = SqliteConfigStore::open(&db)?;
                store.save_project(&cfg)?;
                println!(
                    "Imported `{}` ({} expanded tags) into SQLite WAL store {}",
                    cfg.name,
                    expanded.len(),
                    db.display()
                );
            }
            ConfigAction::Export { db, dir } => {
                let store = SqliteConfigStore::open(&db)?;
                let cfg = store.load_project()?;
                export_to_dir(&cfg, &dir)?;
                println!(
                    "Exported `{}` from {} to YAML directory {}",
                    cfg.name,
                    db.display(),
                    dir.display()
                );
            }
        },
    }

    Ok(())
}
