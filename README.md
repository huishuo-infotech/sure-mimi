# SureMimi (烁耳)

[![CI](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml/badge.svg)](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust 1.82+](https://img.shields.io/badge/rust-1.82%2B-orange.svg)](#quick-start--快速上手)
[![Python 3.11+ Stdlib Only](https://img.shields.io/badge/python%20sdk-3.11%2B%20zero--dep-green.svg)](#zero-dependency-python-312-scripting--零外部依赖-python-二开)
[![AI YAML Guide](https://img.shields.io/badge/AI--Ready-YAML%20Manual-7c3aed.svg)](docs/ai-yaml-config-guide.md)

**High-performance, pure-Rust, YAML-configured Industrial Edge Data Acquisition Gateway, Million-Tag UNS Engine, Edge Historian (SDT + WAL), MQTT / Sparkplug B Publisher, Prometheus Exporter, and Zero-Dependency Python 3.12 Scripting Runtime.**

**SureMimi（烁耳）** 是一款完全独立可运行、单二进制交付的**开源工业边缘数采与计算网关**：面向工业现场打造，集 **GitOps 声明式 YAML/UDT 点位树（含运行时热重载）**、**百万点内存 Tag 引擎**、**纯 Rust 多协议驱动（OPC UA / 西门子 S7CommPlus / Modbus TCP & RTU）**、**边缘历史压缩、磁盘配额 WAL 与四大时序库读写降采样（TDengine / QuestDB / InfluxDB / ClickHouse）**、**MQTT/MQTTS & Sparkplug B / 原生 HTTPS·WSS / Prometheus 北向出口**，以及**零外部依赖 Python 3.12 二开脚本引擎**于一体。

> **AI-First Onboarding / AI 协同接入**：将 [`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md)（或 [`llms.txt`](llms.txt)）直接喂给你的 AI 助手（Claude / Gemini / GPT / Cursor / Codex），附上 PLC 点位表即可一键生成通过 `suremimi config validate` 校验的声明式 YAML 工程与 Python 边缘计算脚本。

---

## Architecture / 系统架构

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

## Key Capabilities / 核心能力

- **Million-Tag 64-Shard SoA `TagEngine`**：每点位 24 字节紧凑热槽，支持 UNS 树状路径、UDT 模板批量实例化、绝对/百分比死区 RBE 过滤、内嵌 Rhai 微秒级表达式，以及运行时动态注册内存点与派生点。
- **GitOps Declarative YAML ↔ SQLite Config + Multi-Profile Overlays + Live Hot-Reload**：通过 `project.yaml`、`runtime.yaml`、`profiles/<name>.yaml`、`devices.yaml`、`udts.yaml`、`instances.yaml`、`tags.yaml`（或分目录 `*.yaml`）一站声明运行参数、设备点位表与环境差异；支持 `${ENV:-default}` 安全占位符与 `--profile prod,line-b` 顺序叠加覆写，支持 **`POST /api/v1/config/reload` 与 Unix `SIGHUP` 原子校验并免重启热重载**。
- **Pure-Rust Multi-Protocol Southbound Drivers（支持物理写回与 API 热重载）**：
  - **OPC UA (`opcua`)**：泛用第一主力驱动（基于 `async-opcua`），支持 RBE 订阅、安全策略与双向读写。
  - **Siemens S7CommPlus (`s7plus`)**：基于辉烁独立开源的纯 Rust 协议栈 [`s7commplus-rs`](https://github.com/huishuo-infotech/s7commplus-rs) v0.3.0（零 OpenSSL/C 依赖），支持 S7-1200 / S7-1500 / PLCSIM 的 **TLS 1.3/1.2 (`rustls`)**、**Non-TLS V3 CSI SessionKey**、**Plain V1**、**Auto 自动回退**、密码/UMAC 认证、**原生硬件推送订阅（`CLASS_SUBSCRIPTION = 1001` / `0x33 Notification` + `auto/native/poll` 混合模式，500 点订阅延迟较轮询降低 4.5×）**、在线全局符号寻址与经典 DB 字节访问。
  - **Modbus TCP / RTU-over-TCP / RTU Serial (`modbus`)**：连续寄存器自动合并读计划、大端/字序反转浮点编解码、线圈/寄存器写通，以及零 C 依赖纯 Rust CRC-16 RTU 帧（`modbus+rtu-tcp://` 串口服务器 & Unix `modbus+rtu:///dev/tty...`）。
- **6-Stage Secondary Tag / Derived Pipeline（监控点二次配置）**：
  - 无需重启驱动即可热挂载派生规则：`json_path`（JSON 字段/数组提取）→ `bit_index`（PLC 状态字按位拆包）→ `value_map`（状态码转工程文本）→ Rhai 表达式 / 线性 `scale * x + offset` → `clamp` 限幅 → `round_decimals` 小数保留 → `deadband` 死区过滤。
  - 支持 `/api/v1/derived-tags/preview` 零副作用试算、省略 `target_path` 的原位元数据覆盖，以及强制 **DAG 环路检测**。
- **Zero-Dependency Python 3.12 Scripting & YAML TCP Bridge Engine（零外部依赖 Python 二开与多形态 TCP 桥接）**：
  - 既可通过 `POST /api/v1/scripts` 托管运行（内置跨平台 Sidecar Worker、沙箱 `dry-run`、触发深度与源头防环、独立故障隔离与日志追踪），也可作为独立外部脚本运行（仅依赖 Python 3.11+ 标准库，离线工控机开箱即用）。
  - 内置 **`@on_tcp_frame` YAML 驱动多形态 TCP 协议引擎**（`server` / `client` 双角色，`fixed_length` / `delimiter` / `stx_etx` / `length_prefixed` / `header_body` / `raw_chunk` 6 种拆帧 + `fixed_fields` / `delimited_fields` / `regex` / `json` / `raw` 结构化报文对象与对称回包），可直接以单体轻量化脚本完成 PLC/扫码枪/拧紧枪 TCP 报文与外部 MES HTTP API 的边缘交接及本地 SQLite 断网补传（见 [`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)）。
- **Edge Historian（SDT 压缩 + 磁盘配额 CRC32 WAL + 四大时序库读写与 LTTB/时间桶降采样）**：
  - 断网本地分段 CRC32 WAL 持久化零丢数，支持 `wal_max_total_bytes`（默认 1 GiB）总磁盘配额 FIFO 最老段环形淘汰（永不撑爆工控机磁盘）；开箱适配 **TDengine v3（多超级表窄表+UDT 宽表+分库路由）**、**QuestDB（HTTP/TCP ILP）**、**InfluxDB v2 & v3** 与 **ClickHouse（自动 MergeTree DDL + `JSONEachRow`）**，且 `/api/v1/historian/query` 全面打通外部时序库直查（离线自动降级内存缓存）与服务端 **LTTB / `bucket_avg` / `bucket_min_max`** 降采样。
- **Standard Northbound Interfaces & OT Security Guardrails**：
  - **MQTT(S) 3.1.1 & Eclipse Sparkplug B v1.0**：纯 Rust 实现，支持 **`mqtts://` TLS（`rustls` + 自定义 CA）**、UNS JSON 模式与标准 Sparkplug B Protobuf（`NBIRTH` / `NDATA` / LWT `NDEATH` / `NCMD Rebirth` + 可选 `NCMD`/`DCMD` 写回控制）。
  - **Prometheus `/metrics`**（含 `/metric` 别名，Text Exposition Format `0.0.4`）实时暴露标签吞吐、内存占用、驱动连通性、Historian WAL 字节/配额/淘汰计数、Python Worker 与 MQTT 状态。
  - **OT 安全护栏与原生 TLS**：支持原生 **HTTPS / WSS TLS 终结**（`--tls-cert` / `--tls-key`）；默认仅绑定 `127.0.0.1`，绑定局域网时强制 `--api-token`；支持 `--read-only` 锁定物理写 PLC。

---

## Reproducible Benchmark (`suremimi bench-1m`) / 实测性能基准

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

## Quick Start / 快速上手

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

# 2. Launch with one concise command (CLI flags still override Env > Profile > runtime.yaml!)
suremimi serve --config-dir examples/starter-line --profile prod,line-b
```

> Direct CLI-only startup (without `runtime.yaml`) remains 100% supported for quick scripts and containers. See [`SECURITY.md`](SECURITY.md) for industrial OT deployment hardening (`--api-token`, `--read-only`, `--disable-python-worker`).

---

## Zero-Dependency Python 3.12 Scripting / 零外部依赖 Python 二开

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

## AI-Ready Configuration & Documentation / AI 协同配置与文档索引

- **[`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md)** — Complete serde-verified YAML schema manual for AI agents & engineers (`project.yaml`, `devices.yaml`, `udts.yaml`, `instances.yaml`, `tags.yaml`, OPC UA / S7Plus / Modbus address formats, 6-stage derived rules, Python SDK contract, and anti-hallucination checklist)
- **[`llms.txt`](llms.txt)** — Standard AI agent repository index
- **[`examples/starter-line/`](examples/starter-line/)** — Validated starter YAML project + Python analytics script
- **[`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)** — YAML-driven multi-framing TCP (`server`/`client`) <-> Customer MES HTTP API edge bridge sample (with local SQLite offline replay, zero external DB)
- **[`SECURITY.md`](SECURITY.md)** — Industrial OT deployment safety guidelines
- **[`CONTRIBUTING.md`](CONTRIBUTING.md)** — Development workflow & PR checklist
- **[`CHANGELOG.md`](CHANGELOG.md)** — Release history

---

## Repository Structure / 仓库结构

```text
sure-mimi/
├── Cargo.toml                 # Workspace manifest (consumes s7commplus-rs v0.2.0 from GitHub)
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
│   ├── driver-modbus/         # Modbus TCP driver with contiguous register coalescing
│   ├── driver-sim/            # 1M-tag workshop simulator & bench-1m engine
│   ├── historian/             # SDT compression + CRC32 Disk WAL + TDengine / QuestDB / InfluxDB sinks
│   ├── collector-server/      # Axum REST/WS, API auth, Derived pipeline, Python worker, MQTT/Sparkplug B, Prometheus
│   └── cli/                   # Single `suremimi` binary (serve / bench-1m / init / config)
└── python/
    └── sdk/                   # Zero-dependency Python 3.12 SDK (`suremimi`), examples & tests
```

---

## Optional Ecosystem Integrations / 可选生态集成

SureMimi runs **100% standalone** with zero dependency on any proprietary software. For teams adopting the broader **Huishuo Tech (辉烁科技)** industrial software suite, SureMimi also includes optional, opt-in flags for:
- **Edge-Initiated Reverse Tunnel (`--augen-url`, `--gan-token`)**: Connects NAT/firewall-isolated edge nodes outbound to one or multiple **SureAugen (烁眼)** WebSCADA / HMI gateways (Active-Active Dual-Homed HA) over a full-duplex WebSocket tunnel with scalable incremental/chunked catalog sync.
- **Control-Plane Heartbeat (`--core-url`)**: Reports node telemetry heartbeats to **SureCore (烁核)** MOM control planes.

Both features remain completely inactive unless explicitly configured.

---

## License & Attribution / 开源许可

Licensed under the **Apache License, Version 2.0** ([`LICENSE`](LICENSE)).
See [`NOTICE`](NOTICE) and [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md) for third-party dependency attributions (including unmodified `async-opcua` under MPL-2.0 and `s7commplus-rs` under Apache-2.0 OR MIT). Zero GPL/AGPL dependencies are used.
