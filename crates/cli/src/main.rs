mod driver_runner;
mod serve;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use serve::{build_history_router_for_project, resolve_profiles_list, run_serve, ServeConfig};
use std::path::PathBuf;
use suremimi_core_types::{HistoryDeadbandMode, HistoryStorageMode, SuperTableMode};
use suremimi_driver_sim::{run_benchmark, BenchConfig};
use suremimi_historian::{resolve_super_table_specs, resolve_tag_history_policy, SdtConfig};
use suremimi_storage_config::{
    export_to_dir, load_from_dir_with_profiles, write_starter_project, SqliteConfigStore,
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
    /// Launch the headless SureMimi Collector Server (TagEngine + Simulator/YAML + Multi-Profile + Historian WAL + Memory/Derived Tags + Binary WS)
    Serve {
        /// TCP listen address (host:port; overrides `runtime.yaml` `server.bind`, default `127.0.0.1:8091`)
        #[arg(long)]
        bind: Option<String>,
        /// Unique instance identifier for this SureMimi node in a multi-Mimi fleet
        #[arg(long)]
        instance_id: Option<String>,
        /// Human-readable display name for this SureMimi node
        #[arg(long)]
        display_name: Option<String>,
        /// Plant or site identifier
        #[arg(long)]
        site: Option<String>,
        /// Workshop or production area identifier
        #[arg(long)]
        workshop: Option<String>,
        /// Optional SureCore Control Plane base URL for 15s resilient node heartbeats
        #[arg(long)]
        core_url: Option<String>,
        /// Optional SureAugen GAN WebSocket/HTTP URL(s) for edge-initiated full-duplex reverse tunnel (comma-separated or repeated for Dual-Homed HA)
        #[arg(long, value_delimiter = ',')]
        augen_url: Vec<String>,
        /// Optional pre-shared GAN authentication token (`X-GAN-Token` / `Authorization: Bearer`)
        #[arg(long)]
        gan_token: Option<String>,
        /// Optional UNS tag prefix advertised to SureAugen over the GAN tunnel
        #[arg(long)]
        gan_tag_prefix: Option<String>,
        /// Optional northbound MQTT broker URL (e.g. `mqtt://127.0.0.1:1883` or `mqtts://broker:8883`; env `SUREMIMI_MQTT_URL`)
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
        /// Optional custom CA PEM certificate path for `mqtts://` TLS verification (env `SUREMIMI_MQTT_CA_CERT`)
        #[arg(long)]
        mqtt_ca_cert: Option<String>,
        /// Allow self-signed TLS certificates on isolated LAN MQTT brokers (env `SUREMIMI_MQTT_INSECURE_TLS`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        mqtt_insecure_tls: Option<bool>,
        /// Opt-in Sparkplug B `NCMD`/`DCMD` write-back into SureMimi tags/PLCs (env `SUREMIMI_MQTT_ALLOW_WRITE_BACK`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        mqtt_allow_write_back: Option<bool>,
        /// Live workshop telemetry simulation tick interval in milliseconds (default `250`)
        #[arg(long)]
        sim_interval_ms: Option<u64>,
        /// Directory for Historian Disk WAL segments and checkpoints (default `./.suremimi-wal`)
        #[arg(long)]
        wal_dir: Option<PathBuf>,
        /// Maximum total bytes retained across all Disk WAL segments (`0` = unlimited; default 1 GiB; env `SUREMIMI_WAL_MAX_TOTAL_BYTES`)
        #[arg(long)]
        wal_max_total_bytes: Option<u64>,
        /// Historian sink backend (`memory` | `tdengine` | `questdb` | `influxdb` | `clickhouse`; env `SUREMIMI_HISTORIAN_SINK`)
        #[arg(long)]
        historian_sink: Option<String>,
        /// TDengine v3 REST SQL base URL (e.g. `http://127.0.0.1:6041`; env `SUREMIMI_TDENGINE_URL`)
        #[arg(long)]
        tdengine_url: Option<String>,
        /// TDengine target database name (default `suremimi`; env `SUREMIMI_TDENGINE_DB`)
        #[arg(long)]
        tdengine_db: Option<String>,
        /// TDengine default super-table name (default `tag_history`; env `SUREMIMI_TDENGINE_SUPERTABLE`)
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
        /// ClickHouse HTTP base URL (e.g. `http://127.0.0.1:8123`; env `SUREMIMI_CLICKHOUSE_URL`)
        #[arg(long)]
        clickhouse_url: Option<String>,
        /// ClickHouse database name (default `default`; env `SUREMIMI_CLICKHOUSE_DB`)
        #[arg(long)]
        clickhouse_db: Option<String>,
        /// ClickHouse table name (default `suremimi_telemetry`; env `SUREMIMI_CLICKHOUSE_TABLE`)
        #[arg(long)]
        clickhouse_table: Option<String>,
        /// ClickHouse HTTP username (default `default`; env `SUREMIMI_CLICKHOUSE_USER`)
        #[arg(long)]
        clickhouse_user: Option<String>,
        /// ClickHouse HTTP password (env `SUREMIMI_CLICKHOUSE_PASS`)
        #[arg(long)]
        clickhouse_pass: Option<String>,
        /// Optional PEM certificate chain path to enable native HTTPS / WSS TLS termination (env `SUREMIMI_TLS_CERT`)
        #[arg(long)]
        tls_cert: Option<String>,
        /// Optional PEM private key path paired with `--tls-cert` (env `SUREMIMI_TLS_KEY`)
        #[arg(long)]
        tls_key: Option<String>,
        /// Optional declarative YAML project directory to load (`project.yaml`, `runtime.yaml`, `profiles/*.yaml`, `devices.yaml`, ...)
        #[arg(long)]
        config_dir: Option<PathBuf>,
        /// Active configuration profile(s) layered from `profiles/<name>.yaml` (comma-separated or repeated; env `SUREMIMI_PROFILES`)
        #[arg(long, value_delimiter = ',')]
        profile: Vec<String>,
        /// Optional explicit Python 3.11+ interpreter path for the managed sidecar script engine
        #[arg(long)]
        python_bin: Option<String>,
        /// Disable the managed Python sidecar script worker (accepts `--disable-python-worker` or `--disable-python-worker=false`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        disable_python_worker: Option<bool>,
        /// Start with an empty TagEngine when `--config-dir` is not set (disable built-in workshop simulator)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        no_sim: Option<bool>,
        /// Optional API bearer/key token protecting REST & WS endpoints (`Authorization: Bearer` / `X-API-Key` / `?token=`; env `SUREMIMI_API_TOKEN`)
        #[arg(long)]
        api_token: Option<String>,
        /// Allow binding to non-loopback addresses without `--api-token` (isolated lab networks only; env `SUREMIMI_ALLOW_ANONYMOUS_LAN`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        allow_anonymous_lan: Option<bool>,
        /// Disable physical southbound tag writes (`POST /api/v1/tags/write` returns 403 Forbidden; env `SUREMIMI_READ_ONLY`)
        #[arg(long, num_args = 0..=1, default_missing_value = "true")]
        read_only: Option<bool>,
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
    /// Scaffold a starter SureMimi declarative YAML project directory (with `runtime.yaml` and `profiles/`)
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
    /// Validate YAML project config, apply optional `--profile` overlays, expand all UDTs, and test-load into TagEngine
    Validate {
        dir: PathBuf,
        /// Active profile(s) to overlay in order (comma-separated or repeated; env `SUREMIMI_PROFILES`)
        #[arg(long, value_delimiter = ',')]
        profile: Vec<String>,
        /// Print redacted effective runtime config, resolved devices, and per-tag historian super-table routing
        #[arg(long, default_value_t = false)]
        print_effective: bool,
    },
    /// Import a YAML project directory (with optional `--profile` overlays) into a SQLite (WAL) config database
    Import {
        dir: PathBuf,
        #[arg(long)]
        db: PathBuf,
        /// Active profile(s) to overlay before importing
        #[arg(long, value_delimiter = ',')]
        profile: Vec<String>,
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
            mqtt_ca_cert,
            mqtt_insecure_tls,
            mqtt_allow_write_back,
            sim_interval_ms,
            wal_dir,
            wal_max_total_bytes,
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
            clickhouse_url,
            clickhouse_db,
            clickhouse_table,
            clickhouse_user,
            clickhouse_pass,
            tls_cert,
            tls_key,
            config_dir,
            profile,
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
                augen_url: augen_url.first().cloned(),
                augen_urls: augen_url,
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
                mqtt_ca_cert,
                mqtt_insecure_tls,
                mqtt_allow_write_back,
                sim_interval_ms,
                wal_dir,
                wal_max_total_bytes,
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
                clickhouse_url,
                clickhouse_db,
                clickhouse_table,
                clickhouse_user,
                clickhouse_pass,
                tls_cert,
                tls_key,
                config_dir,
                profiles: profile,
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
                "Initialized SureMimi project `{}` at {} ({} devices, {} ontology types in ontology/*.ontology.yaml, {} expanded tags, {} historian groups; runtime.yaml + profiles/{{dev,prod}}.yaml ready).",
                cfg.name,
                dir.display(),
                cfg.devices.len(),
                cfg.ontology_types.len(),
                expanded.len(),
                cfg.runtime.historian.groups.len()
            );
        }
        Commands::Config { action } => match action {
            ConfigAction::Validate {
                dir,
                profile,
                print_effective,
            } => {
                let profiles = resolve_profiles_list(&profile);
                let cfg = load_from_dir_with_profiles(&dir, &profiles)?;
                let expanded = expand_project_tags(&cfg)?;
                let engine = TagEngine::new();
                let ids = load_project_into_engine(&cfg, &engine)?;
                let (resolved_stables, _) =
                    resolve_super_table_specs(&cfg.runtime.historian.tdengine.super_tables, &cfg.udts);
                let profile_str = if cfg.active_profiles.is_empty() {
                    "base".to_string()
                } else {
                    cfg.active_profiles.join(",")
                };
                println!(
                    "VALID: project `{}` v{} [profiles: {}] — {} scan classes, {} devices, {} ontology types, {} instances, {} compiled tags, {} historian groups, {} TDengine super-tables.",
                    cfg.name,
                    cfg.version,
                    profile_str,
                    cfg.scan_classes.len(),
                    cfg.devices.len(),
                    cfg.ontology_types.len(),
                    cfg.udt_instances.len(),
                    ids.len(),
                    cfg.runtime.historian.groups.len(),
                    resolved_stables.len()
                );

                if print_effective {
                    println!("\n--- Effective Runtime Config (secrets redacted) ---");
                    println!("{}", serde_yaml::to_string(&cfg.runtime.redacted())?);

                    println!("--- Effective Devices ({}) ---", cfg.devices.len());
                    for d in &cfg.devices {
                        println!(
                            "  [{}] {} ({}) -> {}",
                            if d.enabled { "ON " } else { "OFF" },
                            d.name,
                            d.driver,
                            d.endpoint
                        );
                    }

                    let sink_kind = cfg
                        .runtime
                        .historian
                        .sink
                        .as_deref()
                        .unwrap_or("memory")
                        .to_ascii_lowercase();
                    let default_target = match sink_kind.as_str() {
                        "questdb" => cfg
                            .runtime
                            .historian
                            .questdb
                            .measurement
                            .as_deref()
                            .unwrap_or("suremimi_telemetry"),
                        "influxdb" | "influx" | "influxdb2" | "influxdb3" => cfg
                            .runtime
                            .historian
                            .influxdb
                            .measurement
                            .as_deref()
                            .unwrap_or("suremimi_telemetry"),
                        "clickhouse" | "ch" => cfg
                            .runtime
                            .historian
                            .clickhouse
                            .table
                            .as_deref()
                            .unwrap_or("suremimi_telemetry"),
                        _ => cfg
                            .runtime
                            .historian
                            .tdengine
                            .super_table
                            .as_deref()
                            .unwrap_or("tag_history"),
                    };
                    let site = cfg.runtime.node.site.as_deref().unwrap_or("Plant-A");
                    let workshop = cfg.runtime.node.workshop.as_deref().unwrap_or("General");
                    let (router, td_specs) = build_history_router_for_project(
                        Some(&cfg),
                        &sink_kind,
                        default_target,
                        site,
                        workshop,
                    );
                    let default_db = cfg
                        .runtime
                        .historian
                        .tdengine
                        .database
                        .as_deref()
                        .unwrap_or("suremimi");

                    println!(
                        "\n--- Effective Historian Routing & Storage Policies (sink: {sink_kind}, default: {default_target}) ---"
                    );
                    let enable_sdt = cfg.runtime.historian.enable_sdt.unwrap_or(true);
                    let default_sdt = SdtConfig {
                        comp_dev: cfg.runtime.historian.sdt_deviation.unwrap_or(0.15),
                        comp_max_interval_ns: cfg
                            .runtime
                            .historian
                            .sdt_max_interval_ms
                            .unwrap_or(10_000)
                            .saturating_mul(1_000_000)
                            .min(i64::MAX as u64) as i64,
                        comp_min_interval_ns: cfg
                            .runtime
                            .historian
                            .sdt_min_interval_ms
                            .unwrap_or(0)
                            .saturating_mul(1_000_000)
                            .min(i64::MAX as u64) as i64,
                    };
                    for tag in expanded.iter().filter(|t| t.history_enabled) {
                        let r = router.resolve_tag_def(tag);
                        let pol = resolve_tag_history_policy(
                            &cfg.runtime.historian,
                            enable_sdt,
                            default_sdt,
                            tag.history_group.as_deref(),
                            tag.history_policy.as_ref(),
                        );
                        let mode_s = match pol.mode {
                            HistoryStorageMode::OnChange => "on_change".to_string(),
                            HistoryStorageMode::Periodic => {
                                format!("periodic({}ms)", pol.sample_interval_ms)
                            }
                            HistoryStorageMode::Hybrid => {
                                format!("hybrid({}ms)", pol.sample_interval_ms)
                            }
                        };
                        let db_s = match pol.deadband_mode {
                            HistoryDeadbandMode::None => "none".to_string(),
                            HistoryDeadbandMode::Absolute => {
                                format!("abs({})", pol.deadband_value)
                            }
                            HistoryDeadbandMode::Percent => {
                                format!("pct({}%)", pol.deadband_value)
                            }
                            HistoryDeadbandMode::Sdt => format!("sdt({})", pol.deadband_value),
                        };
                        let grp_s = pol
                            .group_name
                            .as_deref()
                            .map(|g| format!("group={g}, "))
                            .unwrap_or_default();
                        let pol_summary = format!(
                            "{grp_s}mode={mode_s}, deadband={db_s}, min_chg={}, max_gap={}ms",
                            pol.min_change,
                            pol.max_gap_ns / 1_000_000
                        );
                        if let Some(spec) = td_specs.iter().find(|s| s.name == r.target) {
                            let db = spec.database.as_deref().unwrap_or(default_db);
                            let mode_label = match spec.mode {
                                SuperTableMode::Narrow => format!("narrow/{:?}", spec.value_schema),
                                SuperTableMode::Wide => {
                                    format!("wide/{} cols", spec.columns.len())
                                }
                            };
                            println!(
                                "  {} -> {}.{} [{}] | {}",
                                tag.path, db, r.target, mode_label, pol_summary
                            );
                        } else {
                            println!("  {} -> {} | {}", tag.path, r.target, pol_summary);
                        }
                    }
                }
            }
            ConfigAction::Import { dir, db, profile } => {
                let profiles = resolve_profiles_list(&profile);
                let cfg = load_from_dir_with_profiles(&dir, &profiles)?;
                let expanded = expand_project_tags(&cfg)?;
                let mut store = SqliteConfigStore::open(&db)?;
                store.save_project(&cfg)?;
                println!(
                    "Imported `{}` [profiles: {}] ({} expanded tags) into SQLite WAL store {}",
                    cfg.name,
                    if cfg.active_profiles.is_empty() {
                        "base".to_string()
                    } else {
                        cfg.active_profiles.join(",")
                    },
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
