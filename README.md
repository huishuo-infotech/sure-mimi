# SureMimi

**English** | [简体中文](README.zh-CN.md)

[![CI](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml/badge.svg)](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust 1.82+](https://img.shields.io/badge/rust-1.82%2B-orange.svg)](#quick-start)
[![Python 3.11+ Stdlib Only](https://img.shields.io/badge/python%20sdk-3.11%2B%20zero--dep-green.svg)](#zero-dependency-python-312-scripting)
[![AI YAML Guide](https://img.shields.io/badge/AI--Ready-YAML%20Manual-7c3aed.svg)](docs/ai-yaml-config-guide.md)

**High-performance, pure-Rust, single-binary open-source Industrial Edge Data Acquisition & Computing Gateway.**

Built for industrial shop floors, SureMimi combines **GitOps declarative YAML/UDT tag trees (with live hot reload)**, a **million-tag in-memory TagEngine**, **pure-Rust southbound protocol drivers (OPC UA / Siemens S7CommPlus / Modbus TCP & RTU)**, **edge historian compression with quota-guarded WAL and 4 time-series databases (TDengine / QuestDB / InfluxDB / ClickHouse)**, **MQTT/MQTTS & Sparkplug B / native HTTPS·WSS / Prometheus northbound interfaces**, and a **zero-dependency Python 3.12 scripting runtime**.

> **AI-First Onboarding**: Feed [`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md) (or [`llms.txt`](llms.txt)) directly to your AI coding assistant (Claude / Gemini / GPT / Cursor / Codex) along with your PLC tag list to generate declarative YAML projects and Python edge scripts that pass `suremimi config validate` out of the box.

---

## Architecture

```text
  Southbound OT Protocols (Pure Rust, R/W + Hot Reload)
  ┌────────────────┬───────────────────────┬─────────────────┬────────────────┐
  │    OPC UA      │  Siemens S7CommPlus   │ Modbus TCP/RTU  │  1M Simulator  │
  │  (async-opcua) │  (s7commplus-rs v0.3) │ (Coalesced R/W) │  (bench-1m)    │
  └───────┬────────┴───────────┬───────────┴────────┬────────┴────────┬───────┘
          └────────────────────┴──────────┬─────────┴─────────────────┘
                                          ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │  SureMimi Core (Single Rust Binary · 64-Shard SoA TagEngine · 24B/Slot)   │
  │  • Declarative YAML <-> SQLite Config (Multi-Profile + Live Hot-Reload)   │
  │  • Script Memory Tags + 6-Stage Derived Pipeline (JSON/Bit/Map/Round/DAG) │
  │  • Managed Python 3.11+ Sidecar Worker (zero pip deps, sandbox dry-run)   │
  │  • Edge Historian: SDT + Quota-Guarded CRC32 WAL + LTTB/Bucket Reader     │
  └───────┬────────────────────┬───────────────────┬──────────────────┬───────┘
          ▼                    ▼                   ▼                  ▼
   Binary WS / REST     MQTT(S) 3.1.1 &      Time-Series DBs     Prometheus
   (Native HTTPS/WSS)   Sparkplug B v1.0     • TDengine (DDL+R)  /metrics
   (8B SA + 23B/Δ)      • TLS (rustls)       • QuestDB (ILP+R)   (0.0.4 text)
   + Dual-Homed GAN     • NCMD/DCMD Write    • InfluxDB & ClickHouse
```

---

## Key Capabilities

- **Million-Tag 64-Shard SoA `TagEngine`**: Compact 24-byte hot slots supporting UNS tree paths, bulk UDT instantiation, absolute/percentage deadband RBE filtering, embedded microsecond Rhai expressions, and runtime registration of memory and derived tags.
- **GitOps Declarative YAML ↔ SQLite Config + Unified Equipment Ontology + Multi-Profile Overlays + Live Hot-Reload**: Declare runtime settings, unified equipment templates (`ontology/*.ontology.yaml`), device tag tables, and environment overlays across `project.yaml`, `runtime.yaml`, `profiles/<name>.yaml`, `devices.yaml`, `ontology/*.ontology.yaml`, `instances.yaml`, and `tags.yaml` (or directory splits `*.yaml`); supports `${ENV:-default}` secret placeholders, ordered `--profile prod,line-b` overlays, and **atomic validated zero-downtime hot reload via `POST /api/v1/config/reload` or Unix `SIGHUP`**.
- **Pure-Rust Multi-Protocol Southbound Drivers (Physical Writeback & API Hot Reload)**:
  - **OPC UA (`opcua`)**: General-purpose primary driver (built on `async-opcua`) with RBE subscriptions, security policies, and bidirectional read/write.
  - **Siemens S7CommPlus (`s7plus`)**: Powered by our standalone pure-Rust stack [`s7commplus-rs`](https://crates.io/crates/s7commplus-rs) `v0.3.0` (zero OpenSSL/C dependencies), supporting S7-1200 / S7-1500 / PLCSIM **TLS 1.3/1.2 (`rustls`)**, **Non-TLS V3 CSI SessionKey**, **Plain V1**, **Auto fallback**, password/UMAC authentication, **native hardware push subscriptions (`CLASS_SUBSCRIPTION = 1001` / `0x33 Notification` with `auto`/`native`/`poll` modes, reducing 500-tag latency by 4.5× vs polling)**, online global symbolic browsing, and classic DB raw byte access.
  - **Modbus TCP / RTU-over-TCP / RTU Serial (`modbus`)**: Automatic contiguous register coalescing, big-endian/word-swapped float codecs, coil/register writes, and zero-C-dependency pure-Rust CRC-16 RTU framing (`modbus+rtu-tcp://` serial servers & Unix `modbus+rtu:///dev/tty...`).
  - **Atlas Copco Open Protocol (`openprotocol`)**: Powered by our standalone pure-Rust stack [`openprotocol-rs`](https://crates.io/crates/openprotocol-rs) (TCP/IP `4545`, zero C/FFI deps), providing native push RBE telemetry for **Atlas Copco Power Focus 6000/4000**, **Ingersoll Rand IC12D/M & INSIGHTqcx**, and **Desoutter** tightening controllers (`Status/*`, `Result/*` Rev 1–6, `Curve/*` `MID 0900` binary trace curves, `Alarm/*` `MID 0071`, and writable `Control/*` commands for Pset/Job/Tool lock-unlock/VIN/clock sync).
- **6-Stage Secondary Tag / Derived Pipeline**:
  - Hot-attach derived pipelines without restarting drivers: `json_path` (JSON field/array extraction) → `bit_index` (PLC status word bit unpacking) → `value_map` (code-to-engineering text) → Rhai expression / linear `scale * x + offset` → `clamp` → `round_decimals` → `deadband`.
  - Includes side-effect-free `/api/v1/derived-tags/preview`, in-place metadata overrides (by omitting `target_path`), and strict **DAG cycle detection**.
- **Zero-Dependency Python 3.12 Scripting & YAML TCP Bridge Engine**:
  - Runs either managed via `POST /api/v1/scripts` (cross-platform Sidecar Worker, sandbox `dry-run`, trigger-depth and origin loop guards, fault isolation, and log tracing) or standalone as external scripts using only Python 3.11+ stdlib (offline IPC ready).
  - Built-in **`@on_tcp_frame` YAML-driven multi-mode TCP protocol engine** (`server` / `client`, 6 framers: `fixed_length` / `delimiter` / `stx_etx` / `length_prefixed` / `header_body` / `raw_chunk`, plus `fixed_fields` / `delimited_fields` / `regex` / `json` / `raw` structured codecs and symmetric replies) for lightweight PLC/scanner/tightening-tool TCP ↔ MES HTTP API edge bridging with local SQLite offline replay (see [`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)).
- **Edge Historian (Storage Groups + Dirty-Data Sanitization + Max-Gap Watchdog + CRC32 WAL + 4 Time-Series DBs & Retroactive Cleanup)**:
  - Supports YAML-configured storage groups (`on_change`, group-aligned `periodic`, and `hybrid`) with decoupled historian deadband (`none | absolute | percent | sdt`), `min_change`, `min_interval_ms`, a true background `max_gap_ms` keep-alive watchdog for silent tags, pre-ingest dirty-data sanitization (`NaN/±Inf`, quality policies, `valid_range`, PLC sentinels, rate-of-change spike confirmation, clock-skew rejection, `drop | clamp | mark_bad`), and on-demand / scheduled retroactive TSDB cleanup (`POST /api/v1/historian/cleanup`).
  - Segmented CRC32 disk WAL guarantees zero data loss during outages, with `wal_max_total_bytes` (default 1 GiB) FIFO oldest-segment eviction so industrial IPC disks never fill up. Out-of-the-box adapters for **TDengine v3 (multi-supertable narrow + UDT wide + per-DB routing)**, **QuestDB (HTTP/TCP ILP)**, **InfluxDB v2 & v3**, and **ClickHouse (auto MergeTree DDL + `JSONEachRow`)**. `/api/v1/historian/query` queries external TSDBs directly (falling back gracefully to in-memory ring cache when offline) with server-side **LTTB / `bucket_avg` / `bucket_min_max`** downsampling.
- **Standard Northbound Interfaces & OT Security Guardrails**:
  - **MQTT(S) 3.1.1 & Eclipse Sparkplug B v1.0**: Pure-Rust client supporting **`mqtts://` TLS (`rustls` + custom CA)**, UNS JSON, and Sparkplug B Protobuf (`NBIRTH` / `NDATA` / LWT `NDEATH` / `NCMD Rebirth` + optional `NCMD`/`DCMD` writeback).
  - **Prometheus `/metrics`** (with `/metric` alias, Text Exposition Format `0.0.4`) exposing tag throughput, memory footprint, driver connectivity, Historian WAL bytes/quota/evictions, Python Worker, and MQTT health.
  - **OT Security Guardrails & Native TLS**: Native **HTTPS / WSS TLS termination** (`--tls-cert` / `--tls-key`); binds `127.0.0.1` by default, requires `--api-token` for LAN binding, and supports `--read-only` to lock out physical PLC writes.

---

## Reproducible Benchmark (`suremimi bench-1m`)

Measured on a standard 16-vCPU Linux `x86_64` host running the built-in reproducible command:

```bash
cargo run --release -p suremimi-cli -- bench-1m --tags 1000000 --rate 0 --duration 5
```

| Metric | Verified Result |
| :--- | :--- |
| **Registered UNS Tags** | **1,000,000 tags** (loaded in **880.2 ms**) |
| **Memory Footprint (1M Live Tags)** | **99.61 MiB** RSS after load / **105.53 MiB** peak HWM (Core SoA: 101.59 MiB ≈ **106 B/tag**) |
| **Unthrottled Write Throughput (8 workers, batch 1024)** | **41.67M writes/sec** (208.39M total writes in 5s) |
| **COV Events Emitted & Consumed** | **37.47M COV/sec** (187.40M emitted & consumed, zero drops) |
| **1024-Tag Batch Latency** | **P50 = 161.0 µs** · **P95 = 272.1 µs** · **P99 = 375.0 µs** · **P99.9 = 987.1 µs** |

---

## Quick Start

### Option A: Run Locally from Source (Rust 1.82+)

```bash
# 1. Clone from GitHub
git clone https://github.com/huishuo-infotech/sure-mimi.git
cd sure-mimi

# 2. Validate the starter declarative YAML project (OPC UA + S7Plus + Modbus + UDTs + Rhai)
cargo run --release -p suremimi-cli -- config validate examples/starter-line

# 3. Start SureMimi on loopback with the built-in workshop simulator
cargo run --release -p suremimi-cli -- serve --bind 127.0.0.1:8091

# Or start with the starter YAML project
cargo run --release -p suremimi-cli -- serve \
  --bind 127.0.0.1:8091 \
  --config-dir examples/starter-line
```

> **Windows Build Note**: On Windows, use the default **`x86_64-pc-windows-msvc`** toolchain (verified in CI). If you build with **`x86_64-pc-windows-gnu`** (MinGW), pass `-j 1` (e.g., `cargo build --release -j 1`) to avoid the Windows GNU Cargo jobserver named-pipe deadlock during parallel codegen/linking of `windows-sys`, `percent-encoding`, and bundled C crates (`rusqlite`/`ring`).

Verify immediately in another terminal:

```bash
curl -s http://127.0.0.1:8091/health
curl -s http://127.0.0.1:8091/api/v1/tags | head -c 400
curl -s http://127.0.0.1:8091/metrics | head -n 30
```

### Option B: 30-Second Docker / Docker Compose Stack

```bash
# Core edge gateway (protected by SUREMIMI_API_TOKEN=dev-suremimi-token)
docker compose up --build

# Or combine with QuestDB, TDengine, InfluxDB v2, Mosquitto (MQTT/Sparkplug B), or Prometheus:
SUREMIMI_HISTORIAN_SINK=questdb docker compose --profile questdb --profile prometheus up --build
SUREMIMI_HISTORIAN_SINK=influxdb docker compose --profile influxdb up --build
SUREMIMI_HISTORIAN_SINK=tdengine docker compose --profile tdengine up --build
SUREMIMI_HISTORIAN_SINK=clickhouse docker compose --profile clickhouse up --build
SUREMIMI_MQTT_URL=mqtt://mosquitto:1883 SUREMIMI_MQTT_FORMAT=sparkplug_b docker compose --profile mqtt up --build
```

### Production LAN Startup Example (YAML Runtime + Multi-Profile + Multi-Supertable TDengine)

All runtime parameters (bind address, historian sink & multi-supertable routing, MQTT/Sparkplug B, SureAugen GAN tunnel, and per-line PLC endpoints) can live cleanly in `runtime.yaml` + `profiles/*.yaml` with `${ENV}` secret placeholders:

```bash
export SUREMIMI_API_TOKEN="replace-with-strong-random-secret"
export SUREMIMI_TDENGINE_PASS="replace-with-tdengine-pass"

# 1. Inspect effective merged config & per-tag super-table routing (secrets redacted)
suremimi config validate examples/starter-line --profile prod,line-b --print-effective

# 2. Launch with one concise command (CLI flags still override Env > Profile > runtime.yaml)
suremimi serve --config-dir examples/starter-line --profile prod,line-b
```

> Direct CLI-only startup (without `runtime.yaml`) remains 100% supported for quick scripts and containers. See [`SECURITY.md`](SECURITY.md) for industrial OT deployment hardening (`--api-token`, `--read-only`, `--disable-python-worker`).

---

## Zero-Dependency Python 3.12 Scripting

`python/sdk` (`suremimi`) uses **zero external `pip` packages** (pure Python 3.11+ standard library HTTP + RFC 6455 Binary WebSocket). Run the included starter script directly:

```bash
# If `--api-token` is enabled, export SUREMIMI_API_TOKEN=...
PYTHONPATH=python/sdk python3 python/sdk/examples/oven_secondary_analytics.py
```

```python
from suremimi import MimiClient, MimiScriptRuntime, TagContext, TagEvent, derived_tag, memory_tag, on_tag_change

# Push a 6-stage Rust-native derived rule (extract JSON field & keep 2 decimal places)
json_temp = derived_tag(
    "Plant/Paint/Oven/Zone1/SensorJson",
    "Virtual/Paint/Oven/Zone1/JsonTempC",
    rule_id="oven_z1_json_temp",
    json_path="$.readings.temp",
    round_decimals=2,
    unit="°C",
    record_history=True,
)

# Multi-tag Python edge computation writing back to a first-class UNS Memory Tag
@memory_tag("Virtual/Paint/Oven/ZoneDeltaC", data_type="Float64", initial=0.0, unit="°C", record_history=True)
@on_tag_change("Plant/Paint/Oven/*/ActTemp")
async def calc_zone_delta(ctx: TagContext, event: TagEvent) -> None:
    vals = await ctx.read_many(["Plant/Paint/Oven/Zone1/ActTemp", "Plant/Paint/Oven/Zone2/ActTemp"])
    z1, z2 = vals.get("Plant/Paint/Oven/Zone1/ActTemp"), vals.get("Plant/Paint/Oven/Zone2/ActTemp")
    if isinstance(z1, (int, float)) and isinstance(z2, (int, float)):
        await ctx.set_memory("Virtual/Paint/Oven/ZoneDeltaC", round(float(z1) - float(z2), 2))
```

---

## AI-Ready Configuration & Documentation

- **[`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md)** — Complete serde-verified YAML schema manual for AI agents & engineers (`project.yaml`, `devices.yaml`, `udts.yaml`, `instances.yaml`, `tags.yaml`, OPC UA / S7Plus / Modbus address formats, 6-stage derived rules, Python SDK contract, and anti-hallucination checklist)
- **[`llms.txt`](llms.txt)** — Standard AI agent repository index
- **[`examples/starter-line/`](examples/starter-line/)** — Validated starter YAML project + Python analytics script
- **[`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)** — YAML-driven multi-framing TCP (`server`/`client`) <-> Customer MES HTTP API edge bridge sample (with local SQLite offline replay, zero external DB)
- **[`SECURITY.md`](SECURITY.md)** — Industrial OT deployment safety guidelines
- **[`CONTRIBUTING.md`](CONTRIBUTING.md)** — Development workflow & PR checklist
- **[`CHANGELOG.md`](CHANGELOG.md)** — Release history

---

## Repository Structure

```text
sure-mimi/
├── Cargo.toml                 # Workspace manifest (consumes s7commplus-rs v0.3.0)
├── Dockerfile                 # Multi-stage Rust + Python 3 runtime container
├── docker-compose.yml         # Quick-start stack (QuestDB / TDengine / InfluxDB / Mosquitto / Prometheus)
├── llms.txt                   # AI coding agent index
├── docs/
│   └── ai-yaml-config-guide.md # AI-ready YAML configuration & Python scripting manual
├── examples/
│   ├── starter-line/          # Validated declarative YAML project + analytics.py
│   └── tcp-mes-bridge/        # YAML-driven multi-protocol TCP <-> MES API bridge sample
├── crates/
│   ├── core-types/            # 24B hot slots, Quality codes, YAML/SQLite serde schemas
│   ├── tag-engine/            # 64-shard SoA million-tag TagEngine, UDT expander & Rhai expressions
│   ├── storage-config/        # Bidirectional YAML <-> SQLite (WAL) project store
│   ├── driver-sdk/            # Unified IndustrialDriver trait & RBE subscription abstraction
│   ├── driver-opcua/          # OPC UA southbound driver (async-opcua)
│   ├── driver-s7plus/         # Siemens S7CommPlus driver (via standalone s7commplus-rs)
│   ├── driver-modbus/         # Modbus TCP/RTU driver with contiguous register coalescing
│   ├── driver-sim/            # 1M-tag workshop simulator & bench-1m engine
│   ├── historian/             # SDT compression + CRC32 Disk WAL + TDengine / QuestDB / InfluxDB / ClickHouse sinks
│   ├── collector-server/      # Axum REST/WS, API auth, Derived pipeline, Python worker, MQTT/Sparkplug B, Prometheus
│   └── cli/                   # Single `suremimi` binary (serve / bench-1m / init / config)
└── python/
    └── sdk/                   # Zero-dependency Python 3.12 SDK (`suremimi`), examples & tests
```

---

## Optional Ecosystem Integrations

SureMimi runs **100% standalone** with zero dependency on any proprietary software. For teams adopting the broader **Huishuo Tech** industrial software suite, SureMimi also includes optional, opt-in flags for:
- **Edge-Initiated Reverse Tunnel (`--augen-url`, `--gan-token`)**: Connects NAT/firewall-isolated edge nodes outbound to one or multiple **SureAugen** WebSCADA / HMI gateways (Active-Active Dual-Homed HA) over a full-duplex WebSocket tunnel with scalable incremental/chunked catalog sync.
- **Control-Plane Heartbeat (`--core-url`)**: Reports node telemetry heartbeats to **SureCore** MOM control planes.

Both features remain completely inactive unless explicitly configured.

---

## License & Attribution

Licensed under the **Apache License, Version 2.0** ([`LICENSE`](LICENSE)).
See [`NOTICE`](NOTICE) and [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) for third-party dependency attributions (including unmodified `async-opcua` under MPL-2.0 and `s7commplus-rs` under Apache-2.0 OR MIT). Zero GPL/AGPL dependencies are used.
