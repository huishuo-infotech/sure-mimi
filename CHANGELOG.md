# Changelog

All notable changes to **SureMimi (烁耳)** are documented in this file.

## [0.2.5] - 2026-12-31

### Fixed
- **GAN Outbound Tunnel Ping/Pong Keepalive & Half-Open Recovery (`suremimi-collector-server`)**: Added periodic 15s WebSocket `Ping` keepalive frames and a 35s peer-activity/Pong watchdog in `gan_tunnel.rs` (active across both `HANDSHAKING` and `APPROVED` states) so low-traffic collectors detect upstream gateway restarts or half-open NAT/APISIX sockets within seconds and auto-reconnect cleanly.

## [0.2.4] - 2026-12-31

### Fixed
- **GAN Tunnel `tx_frames` Telemetry Flush (`suremimi-collector-server`)**: Flush initial and batched `tx_frames` counters eagerly (first 16 frames, every 64 frames / 200ms, and alongside RPC status updates) so `/api/v1/instance` reflects outbound delta frame counts immediately without sacrificing high-throughput batching.

## [0.2.3] - 2026-12-31

### Added
- **UDT / Unified Ontology `initial_value` Seeding**: Added optional `initial_value` on `UdtMember` and `OntologyPropertyConfig` so expanded UDT/ontology tag definitions seed deterministic startup values across YAML and SQLite config loaders.
- **GAN Catalog `record_history` Propagation**: Propagated per-tag `record_history` metadata over the GAN reverse WebSocket catalog protocol (and bit-flag encoding) so upstream gateways respect edge historian opt-in/opt-out settings.
- **High-Scale Wildcard S7 Stress Simulator (`suremimi-driver-sdk`)**: Added deterministic FNV-1a classified analog sine, counter, and pulse-boolean simulation behaviors for large-scale multi-PLC stress testing.

### Fixed
- **High-Scale GAN Handshake Timeout & Catalog Scan Overhead**:
  - Pre-built and serialized the initial `gan_hello` catalog snapshot in `tokio::task::spawn_blocking` before opening the WebSocket connection so 500k–1M tag plants send `gan_hello` immediately upon connect without hitting SureAugen's 15s handshake timeout.
  - Throttled driver status flushes (500ms) and skipped redundant 5s full-catalog scans on `>10k` tag plants when tag/derived counts are unchanged (falling back to a 120s metadata sweep alongside immediate RPC-triggered refreshes).

## [0.2.2] - 2026-12-30

### Added
- **Historian Storage Groups (`on_change` / `periodic` / `hybrid`) & 3-Layer YAML Policy Inheritance**:
  - Declarative `historian.groups[]` and `historian.default_group` in `runtime.yaml`, inherited across `global -> groups[] -> ontology/instance/tag`, with decoupled historian deadband (`none | absolute | percent | sdt`), `min_change`, `min_interval_ms`, and a true background silent-tag `max_gap_ms` heartbeat watchdog.
  - Added live zero-restart `GET/PUT /api/v1/historian/groups` hot-reconfiguration API and paginated `GET /api/v1/tags` (`offset`, `total`, `has_more`).
- **Pre-Ingest Dirty-Data Sanitizer & Retroactive TSDB Cleanup**:
  - Added pre-ingest `dirty_data` pipeline (`NaN/±Inf` rejection, `quality_policy`, `valid_range`, sentinel values, ROC + spike confirmation, clock skew / backward timestamp guards, and `drop | clamp | mark_bad` actions) with Prometheus sanitizer metrics.
  - Added retroactive TSDB cleanup (`POST /api/v1/historian/cleanup` with `dry_run` + scheduled `historian.cleanup`) across Memory, TDengine, ClickHouse, and InfluxDB sinks.
- **Pure-Rust `s7classic` & `openprotocol` Southbound Drivers + Visual Hot-Reconfiguration API**:
  - Added native Siemens S7-300/400/ET200S (`s7classic`) and Atlas Copco Open Protocol (`openprotocol`) drivers alongside zero-restart runtime config, scan-class, and TCP protocol APIs.

### Changed
- **Unified Equipment Ontology Convergence (Single Source of Truth)**:
  - Retired parallel `udts.yaml` generation: `suremimi init`, `export_to_dir`, and `examples/starter-line/` now emit exclusively canonical `ontology/*.ontology.yaml` (`sureaugen.ontology/v1`) and `instances.yaml` using `ontology_type:`. Legacy `udts.yaml` remains read-only backward-compatible and is automatically elevated into `ontology_types` on load.
  - Canonicalized TDengine wide super-table (`ontology_type`) and history routing (`match_ontology`) YAML keys (retaining `udt_name` / `match_udt` read aliases).

## [0.2.1] - 2026-12-21

### Fixed
- **Hosted Python Worker `@on_tcp_frame` Discovery (`python/sdk/suremimi/worker.py`)**: Included `__suremimi_tcp_bindings__` in `compile_script_artifacts` decorator discovery so standalone `@on_tcp_frame` handlers without `status_tag` or `@memory_tag` are reliably registered in hosted sidecar scripts (parity with `MimiScriptRuntime.register_module`).

### Changed
- **Git Hygiene (`.gitignore`)**: Added `samples/` to `.gitignore` so local project-specific or vendor-specific sample packs remain outside the open-source repository.
- **Python SDK Packaging**: Aligned `python/sdk/pyproject.toml` version to `0.2.1`.

## [0.2.0] - 2026-12-21

### Added
- **Native S7CommPlus Hardware Push Subscriptions (`suremimi-driver-s7plus`, `s7commplus-rs v0.3.0`)**:
  - Upgraded `S7PlusDriver` to a lock-free single-owner Connection Actor over `tokio::select!` sharing one TCP/TLS/V3-CSI session across `browse`, `inspect`, `read_nodes`, `write_node`, native hardware push subscriptions (`CreateObject(CLASS_SUBSCRIPTION = 1001)` + `opcode::NOTIFICATION = 0x33`), and sub-100ms / legacy RBE polling fallback.
  - Added `subscription_mode` (`auto` default / `native` / `poll`) and `native_max_items_per_sub` (default `500`, auto-sharding large buckets across multiple native subscriptions); lowered minimum scan-class interval floor from `50ms` to `10ms` for hybrid ultra-fast polling + native push coexistence.
  - Hardware-verified on physical Siemens S7-1516 (`CPU 1516-3 PN/DP`, FW V02.09.04): 500-tag subscription delivery latency reduced **4.5×** (`p50 = 56.0 ms` native push vs `254.8 ms` 500-tag polling) with zero polling requests on unchanged tags.
- **YAML-Driven Multi-Framing Industrial TCP Protocol Engine & Edge MES Bridge (`python/sdk/suremimi/tcp_protocol.py`, `@on_tcp_frame`)**:
  - Added zero-pip-dependency YAML TCP framing & parsing engine supporting `server` and `client` roles (with auto-reconnect, connect handshake, periodic heartbeat, and active `ctx.tcp_send(...)`), 6 wire framers (`fixed_length`, `delimiter`, `stx_etx`, `length_prefixed` binary/ASCII, `header_body`, `raw_chunk`), 5 declarative parsers (`fixed_fields` with nested `group` + binary structs + `dispatch_field`/`variants`, `delimited_fields`, `regex`, `json`, `raw`), and symmetric `response` reply encoding.
  - Wired `@on_tcp_frame` into both standalone `MimiScriptRuntime` and SureMimi's managed Python sidecar (`worker.py`) with clean port release on script hot-reload and auto-provisioned `status_tag` observability.
  - Added complete zero-external-DB sample project [`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/) (`tcp_protocols.yaml`, `mes_bridge.py` with local `sqlite3` WAL offline outbox replay, and runnable `mock_mes_and_plc_demo.py`).
- **Headless Unified Equipment Ontology (`*.ontology.yaml`) UDT Derivation**:
  - Added `ontology/*.ontology.yaml` (`sureaugen.ontology/v1`) parsing, `instances.yaml` `ontology_type:` alias, and `/api/v1/ontology` + `/instantiate` OT contract endpoints (automatically stripping UI projections `symbol`/`drawer`/`detail`/`links` and forward-compatible with 5-language `i18n` fields).
- **Historian External TSDB Read Queries, Downsampling & ClickHouse Sink**:
  - Implemented async `HistorySink::query_history` across **TDengine v3** (narrow & wide super-tables), **QuestDB** (`/exec`), **InfluxDB v2** (Flux) / **v3** (`query_sql`), and **ClickHouse** (`JSONEachRow`), wired through `CachedHistorySink::query_with_source` with transparent offline fallback to the bounded local memory cache.
  - Added server-side **LTTB**, **`bucket_avg`**, and **`bucket_min_max`** downsampling (`?downsample=lttb|bucket_avg|bucket_min_max&bucketMs=...`) on `GET /api/v1/historian/query`.
  - Added **`ClickHouseSink`** (`--historian-sink clickhouse`, auto `MergeTree` DDL, `JSONEachRow` batch writes, SQL reader, `runtime.yaml` `historian.clickhouse`, and `docker-compose.yml` `--profile clickhouse`).
- **Disk WAL Total Capacity Quota (`max_total_bytes`) & Eviction Observability**:
  - Added `WalConfig.max_total_bytes` (default `1 GiB`, `0` = unlimited, CLI `--wal-max-total-bytes` / `SUREMIMI_WAL_MAX_TOTAL_BYTES` / `historian.wal_max_total_bytes`) with FIFO oldest-segment eviction and checkpoint advancement so prolonged TSDB outages never exhaust edge IPC disks.
  - Exported `suremimi_historian_wal_bytes`, `suremimi_historian_wal_max_total_bytes`, `suremimi_historian_wal_evicted_segments_total`, and `suremimi_historian_wal_evicted_bytes_total` on Prometheus `/metrics`.
- **Scalable GAN Incremental/Chunked Catalog Sync & Dual-Homed HA**:
  - Replaced unconditional 5-second full-JSON catalog pushes with `GanCatalogTracker` structural diffing (zero catalog frames emitted during steady-state value updates) and bounded `5,000`-item chunking (`GAN_CATALOG_CHUNK_SIZE`) for 100k–1M tag edge nodes.
  - Added **Dual-Homed Active-Active HA** (`--augen-url url1,url2`, `SUREMIMI_AUGEN_URLS`, `upstream.augen_urls`) spawning independent supervised tunnels per gateway and exposing `ganTunnels[]` on `GET /api/v1/instance`.
- **Production TLS (`mqtts://` + Native HTTPS/WSS) & Sparkplug B Write-Back**:
  - Enabled pure-Rust `mqtts://` / `ssl://` TLS via `tokio-rustls` (`--mqtt-ca-cert`, `--mqtt-insecure-tls`, `mqtt.ca_cert_path`, `mqtt.insecure_skip_verify`).
  - Added opt-in Sparkplug B `NCMD`/`DCMD` write-back (`--mqtt-allow-write-back`, default `false`, strictly blocked under `--read-only`).
  - Added optional native HTTPS/WSS TLS termination on `suremimi serve` (`--tls-cert`, `--tls-key`, `server.tls_cert`, `server.tls_key`).
- **Pure-Rust Modbus RTU-over-TCP & Unix Serial Transport**:
  - Added IEEE CRC-16/Modbus RTU framing supporting `modbus+rtu-tcp://host:port` (industrial RS-485 Ethernet gateways) and zero-`libudev` Unix serial `modbus+rtu:///dev/ttyUSB0?baud=9600&parity=N&stop_bits=1`.
- **Declarative YAML Live Hot-Reload (`POST /api/v1/config/reload` & Unix `SIGHUP`)**:
  - Atomic validate-first hot reload of `config-dir` + active profiles, registering new tags/UDTs and restarting YAML southbound drivers without stopping the `suremimi` process.
- **Unified Declarative `runtime.yaml` & `${ENV}` Interpolation**: All `suremimi serve` runtime parameters (`node`, `server`, `historian`, `mqtt`, `upstream`) can now be configured declaratively in `runtime.yaml` (or `project.yaml: runtime:`) with `${VAR}`, `${VAR:-default}`, `${VAR:?error}`, and `$$` interpolation, following deterministic 4-layer precedence (`CLI > Env > Active Profiles > Base runtime.yaml > Default`).
- **Multi-Profile Overlay Engine (`--profile prod,line-b` / `SUREMIMI_PROFILES`)**: Stack multiple profiles from `profiles/<name>.yaml` in order with deep-merging of `runtime`, `devices_override`, `instances_override`, `tags_override`, and additive topology items; added `suremimi config validate <dir> --profile ... --print-effective` with automatic secret redaction and per-tag historian routing inspection.
- **Multi-Supertable & Multi-Database TDengine Historian (Narrow + UDT Wide) + Cross-Sink Routing**:
  - `TdengineSink` now supports multiple named super-tables across separate TDengine databases (`KEEP`/`DURATION` isolation), both **narrow type-specialized schemas** (`numeric` / `bool` / `string` / `universal`) with custom `extra_tags` AND **UDT multi-column wide super-tables** (`mode: wide`, automatic column derivation from `udt_name`, `align_window_ms` time-bucket coalescing, and `carry_forward` partial COV state merging).
  - Shared `HistoryRouter` routes `history_target` / `history_tags` and glob/UDT/data-type rules consistently across **TDengine**, **QuestDB**, and **InfluxDB** without altering Disk WAL binary compatibility.
- **Starter Project Upgrades**: Added `runtime.yaml` and `profiles/{dev,prod,line-b}.yaml` to `examples/starter-line/` and `suremimi init`.

### Fixed
- **Graceful SIGTERM Shutdown (`CollectorState` ↔ `YamlConfigReloader` `Arc` Cycle)**: Cleared config reloader back-reference and `TagEngine` COV sinks during shutdown plus `Drop` abort on `S7PlusDriver`, reducing SIGTERM exit time from hang to ~180 ms.
- **Siemens S7-1500 OPC UA Write Compatibility (`suremimi-driver-opcua`)**: Send value-only `DataValue` (no status/timestamps, fixing `BadWriteNotSupported` on Siemens OPC UA servers) and added batched `(DataType, Value)` probe with `write_type_cache` to resolve vendor-custom `ns=3` `WORD/BYTE/DWORD` subtypes cleanly (fixing `BadTypeMismatch`).
- **`resolve_python_sdk_dir` Ancestor Traversal**: Walk up both executable and working-directory ancestors so `cargo test --workspace` resolves `python/sdk` reliably on GitHub Actions Linux runners and nested crate directories.

## [0.1.0] - 2026-12-20

### Added
- **64-Shard SoA `TagEngine` (`suremimi-tag-engine`)**: Million-tag in-memory UNS tag store (24B/slot) with UDT template expansion, Rhai inline expressions, deadband RBE filtering, runtime dynamic memory tags, and reproducible `suremimi bench-1m` benchmark CLI.
- **Declarative GitOps Configuration (`suremimi-storage-config`)**: Bidirectional YAML directory (`project.yaml`, `devices.yaml`, `udts.yaml`, `instances.yaml`, `tags.yaml`) ↔ SQLite (WAL) store with `suremimi init` and `suremimi config validate|import|export`.
- **Pure-Rust Multi-Protocol Southbound Drivers**:
  - **OPC UA** (`suremimi-driver-opcua`, via `async-opcua`) with RBE subscriptions, address-space browsing, and write-through.
  - **Siemens S7CommPlus** (`suremimi-driver-s7plus`, via standalone open-source [`s7commplus-rs`](https://github.com/huishuo-infotech/s7commplus-rs) v0.2.0): TLS 1.3/1.2 (`rustls`), Non-TLS V3 CSI SessionKey (S7-1500/1200/PLCSIM), Plain V1, Auto fallback, password/UMAC auth, online global symbolic browsing, and classic DB byte access.
  - **Modbus TCP** (`suremimi-driver-modbus`) with contiguous register coalescing, endianness decoding, and write-through.
  - **Hot-Reloadable Dynamic Drivers API** (`POST/DELETE /api/v1/drivers`) and physical write-through (`POST /api/v1/tags/write`).
- **6-Stage Derived Tag Pipeline & Script Memory Tags**:
  - Live COV pipeline: `json_path` / `bit_index` → `value_map` → Rhai expression or linear `scale * x + offset` → `clamp` → `round_decimals` → `deadband`, plus dry-run `/preview`, in-place metadata overrides, and DAG cycle rejection.
- **Edge Historian (`suremimi-historian`)**: Swinging Door Trending (SDT) compression + segmented CRC32 Disk WAL + pluggable sinks (`memory`, `tdengine`, `questdb` / InfluxDB Line Protocol).
- **Zero-Dependency Python 3.12 Scripting SDK & Managed Sidecar Worker (`python/sdk`)**:
  - Stdlib-only `MimiClient`, `MimiScriptRuntime` (`@memory_tag`, `@derived_tag`, `@on_tag_change`, `@schedule`), sandboxed `/dry-run`, loop-breaking origin/depth guards, and cross-platform stdin EOF watchdog.
- **Northbound Interfaces & Production Guardrails**:
  - Wire-efficient Binary Delta WebSocket (`/ws/v1/tags`, `8B "SA" + 23B/Δ` + `FrameType=2` string deltas + `last_seq` replay ring).
  - Pure-Rust **MQTT 3.1.1 & Eclipse Sparkplug B v1.0** northbound publisher (`NBIRTH`, `NDATA`, `NDEATH` LWT, `NCMD` Rebirth, and UNS JSON mode).
  - Native **Prometheus `/metrics`** (Exposition Format `0.0.4`, with `/metric` alias).
  - API authentication (`--api-token` / `SUREMIMI_API_TOKEN`), read-only PLC write lock (`--read-only`), and non-loopback LAN bind safety guardrails (`--allow-anonymous-lan`).
  - AI-Agent-ready YAML configuration manual (`docs/ai-yaml-config-guide.md`, `llms.txt`), Docker / Docker Compose starter stack, and `examples/starter-line/`.
