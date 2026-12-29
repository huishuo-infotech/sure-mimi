# SureMimi（烁耳）

[English](README.md) | **简体中文**

[![CI](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml/badge.svg)](https://github.com/huishuo-infotech/sure-mimi/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust 1.82+](https://img.shields.io/badge/rust-1.82%2B-orange.svg)](#快速上手)
[![Python 3.11+ Stdlib Only](https://img.shields.io/badge/python%20sdk-3.11%2B%20zero--dep-green.svg)](#零外部依赖-python-312-二开)
[![AI YAML Guide](https://img.shields.io/badge/AI--Ready-YAML%20Manual-7c3aed.svg)](docs/ai-yaml-config-guide.md)

**SureMimi（烁耳）** 是一款完全独立可运行、单二进制交付的**开源工业边缘数采与计算网关**：面向工业现场打造，集 **GitOps 声明式 YAML/UDT 点位树（含运行时热重载）**、**百万点内存 Tag 引擎**、**纯 Rust 多协议驱动（OPC UA / 西门子 S7CommPlus / Modbus TCP & RTU）**、**边缘历史压缩、磁盘配额 WAL 与四大时序库读写降采样（TDengine / QuestDB / InfluxDB / ClickHouse）**、**MQTT/MQTTS & Sparkplug B / 原生 HTTPS·WSS / Prometheus 北向出口**，以及**零外部依赖 Python 3.12 二开脚本引擎**于一体。

> **AI 协同接入**：将 [`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md)（或 [`llms.txt`](llms.txt)）直接喂给你的 AI 助手（Claude / Gemini / GPT / Cursor / Codex），附上 PLC 点位表即可一键生成通过 `suremimi config validate` 校验的声明式 YAML 工程与 Python 边缘计算脚本。

---

## 系统架构

```text
  南向 OT 协议驱动（纯 Rust，双向读写 + 热重载）
  ┌────────────────┬───────────────────────┬─────────────────┬────────────────┐
  │    OPC UA      │  Siemens S7CommPlus   │ Modbus TCP/RTU  │  1M 压测模拟器  │
  │  (async-opcua) │  (s7commplus-rs v0.3) │  (连续合并读写)  │   (bench-1m)   │
  └───────┬────────┴───────────┬───────────┴────────┬────────┴────────┬───────┘
          └────────────────────┴──────────┬─────────┴─────────────────┘
                                          ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │  SureMimi 内核（单 Rust 二进制 · 64 分片 SoA TagEngine · 24B/热槽）        │
  │  • GitOps 声明式 YAML <-> SQLite 配置（多 Profile 覆写 + 运行时热重载）    │
  │  • 脚本内存点 + 6 级派生管线（JSON/按位/码表/小数/Rhai/DAG 环检测）        │
  │  • 托管 Python 3.11+ Sidecar Worker（零 pip 依赖、沙箱 dry-run）           │
  │  • 边缘历史底座：SDT 压缩 + 配额保护 CRC32 WAL + LTTB/时间桶降采样查询     │
  └───────┬────────────────────┬───────────────────┬──────────────────┬───────┘
          ▼                    ▼                   ▼                  ▼
   二进制 WS / REST     MQTT(S) 3.1.1 与      四大时序数据库      Prometheus
   (原生 HTTPS/WSS)     Sparkplug B v1.0     • TDengine (DDL+R)  /metrics
   (8B SA + 23B/Δ)      • TLS (rustls)       • QuestDB (ILP+R)   (0.0.4 文本)
   + 双活反向 GAN        • NCMD/DCMD 写回     • InfluxDB & ClickHouse
```

---

## 核心能力

- **百万点 64 分片 SoA `TagEngine`**：每点位 24 字节紧凑热槽，支持 UNS 树状路径、UDT 模板批量实例化、绝对/百分比死区 RBE 过滤、内嵌 Rhai 微秒级表达式，以及运行时动态注册内存点与派生点。
- **GitOps 声明式 YAML ↔ SQLite 配置 + 统一设备本体 + 多环境 Profile + 运行时热重载**：通过 `project.yaml`、`runtime.yaml`、`profiles/<name>.yaml`、`devices.yaml`、`ontology/*.ontology.yaml`（统一设备本体单一真源，旧 `udts.yaml` 仅只读兼容）、`instances.yaml`、`tags.yaml`（或分目录 `*.yaml`）一站声明运行参数、设备点位表与环境差异；支持 `${ENV:-default}` 安全占位符与 `--profile prod,line-b` 顺序叠加覆写，支持 **`POST /api/v1/config/reload` 与 Unix `SIGHUP` 原子校验并免重启热重载**。
- **纯 Rust 多协议南向驱动（支持物理写回与 API 热重载）**：
  - **OPC UA（`opcua`）**：泛用第一主力驱动（基于 `async-opcua`），支持 RBE 订阅、安全策略与双向读写。
  - **西门子 S7CommPlus（`s7plus`）**：基于辉烁独立开源的纯 Rust 协议栈 [`s7commplus-rs`](https://crates.io/crates/s7commplus-rs) `v0.3.0`（零 OpenSSL/C 依赖），支持 S7-1200 / S7-1500 / PLCSIM 的 **TLS 1.3/1.2（`rustls`）**、**非 TLS V3 CSI SessionKey**、**Plain V1**、**Auto 自动回退**、密码/UMAC 认证、**原生硬件推送订阅（`CLASS_SUBSCRIPTION = 1001` / `0x33 Notification` + `auto/native/poll` 混合模式，500 点订阅延迟较轮询降低 4.5×）**、在线全局符号寻址与经典 DB 字节访问。
  - **Modbus TCP / RTU-over-TCP / RTU 串口（`modbus`）**：连续寄存器自动合并读计划、大端/字序反转浮点编解码、线圈/寄存器写通，以及零 C 依赖纯 Rust CRC-16 RTU 帧（`modbus+rtu-tcp://` 串口服务器与 Unix `modbus+rtu:///dev/tty...`）。
  - **Atlas Copco Open Protocol 拧紧枪（`openprotocol`）**：基于辉烁独立开源的纯 Rust 协议栈 [`openprotocol-rs`](https://crates.io/crates/openprotocol-rs)（TCP/IP `4545`，零 C/FFI 依赖），原生推送采集 **Atlas Copco Power Focus 6000/4000**、**Ingersoll Rand IC12D/M & INSIGHTqcx**、**Desoutter** 等拧紧控制器（暴露 `Status/*`、`Result/*` Rev 1–6、`Curve/*` `MID 0900` 二进制曲线、`Alarm/*` `MID 0071` 及可写 `Control/*` 选程序/选 Job/锁枪解锁/VIN 下发/对时控制）。
- **6 级监控点二次配置 / 派生管线**：
  - 无需重启驱动即可热挂载派生规则：`json_path`（JSON 字段/数组提取）→ `bit_index`（PLC 状态字按位拆包）→ `value_map`（状态码转工程文本）→ Rhai 表达式 / 线性 `scale * x + offset` → `clamp` 限幅 → `round_decimals` 小数保留 → `deadband` 死区过滤。
  - 支持 `/api/v1/derived-tags/preview` 零副作用试算、省略 `target_path` 的原位元数据覆盖，以及强制 **DAG 环路检测**。
- **零外部依赖 Python 3.12 二开与 YAML 驱动多形态 TCP 桥接引擎**：
  - 既可通过 `POST /api/v1/scripts` 托管运行（内置跨平台 Sidecar Worker、沙箱 `dry-run`、触发深度与源头防环、独立故障隔离与日志追踪），也可作为独立外部脚本运行（仅依赖 Python 3.11+ 标准库，离线工控机开箱即用）。
  - 内置 **`@on_tcp_frame` YAML 驱动多形态 TCP 协议引擎**（`server` / `client` 双角色，`fixed_length` / `delimiter` / `stx_etx` / `length_prefixed` / `header_body` / `raw_chunk` 6 种拆帧 + `fixed_fields` / `delimited_fields` / `regex` / `json` / `raw` 结构化报文对象与对称回包），可直接以单体轻量化脚本完成 PLC/扫码枪/拧紧枪 TCP 报文与外部 MES HTTP API 的边缘交接及本地 SQLite 断网补传（见 [`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)）。
- **边缘历史底座（存储分组 + 入库前脏数据清洗 + 最大空窗保活 + 磁盘配额 CRC32 WAL + 四大时序库读写与事后清理）**：
  - 支持 YAML 声明命名存储分组（`on_change` 变化触发 / `periodic` 分组定时 / `hybrid` 混合）、与实时采集解耦的历史死区（`none | absolute | percent | sdt`）、最小数值变化（`min_change`）、最小间隔节流（`min_interval_ms`）与后台静默点位**最大空窗时间（`max_gap_ms`）保活看门狗**；内置入库前异常脏数据清洗（`NaN/±Inf`、质量码策略、物理量程 `valid_range`、PLC 异常哨兵值、变化率毛刺确认、时钟回拨/未来偏移拦截与 `drop | clamp | mark_bad` 动作）以及事后时序库清理接口（`POST /api/v1/historian/cleanup` 与定时策略）。
  - 断网本地分段 CRC32 WAL 持久化零丢数，支持 `wal_max_total_bytes`（默认 1 GiB）总磁盘配额 FIFO 最老段环形淘汰（永不撑爆工控机磁盘）；开箱适配 **TDengine v3（多超级表窄表+UDT 宽表+分库路由）**、**QuestDB（HTTP/TCP ILP）**、**InfluxDB v2 & v3** 与 **ClickHouse（自动 MergeTree DDL + `JSONEachRow`）**，且 `/api/v1/historian/query` 全面打通外部时序库直查（离线自动降级内存缓存）与服务端 **LTTB / `bucket_avg` / `bucket_min_max`** 降采样。
- **标准北向出口与 OT 安全护栏**：
  - **MQTT(S) 3.1.1 与 Eclipse Sparkplug B v1.0**：纯 Rust 实现，支持 **`mqtts://` TLS（`rustls` + 自定义 CA）**、UNS JSON 模式与标准 Sparkplug B Protobuf（`NBIRTH` / `NDATA` / LWT `NDEATH` / `NCMD Rebirth` + 可选 `NCMD`/`DCMD` 写回控制）。
  - **Prometheus `/metrics`**（含 `/metric` 别名，Text Exposition Format `0.0.4`）实时暴露标签吞吐、内存占用、驱动连通性、Historian WAL 字节/配额/淘汰计数、Python Worker 与 MQTT 状态。
  - **OT 安全护栏与原生 TLS**：支持原生 **HTTPS / WSS TLS 终结**（`--tls-cert` / `--tls-key`）；默认仅绑定 `127.0.0.1`，绑定局域网时强制 `--api-token`；支持 `--read-only` 锁定物理写 PLC。

---

## 实测性能基准（`suremimi bench-1m`）

在标准 16 vCPU Linux `x86_64` 宿主机运行内置可复现压测命令测得：

```bash
cargo run --release -p suremimi-cli -- bench-1m --tags 1000000 --rate 0 --duration 5
```

| 指标 | 实测结果 |
| :--- | :--- |
| **注册 UNS 点位数** | **1,000,000 点**（加载耗时 **880.2 ms**） |
| **百万活点内存占用** | 加载后 RSS **99.61 MiB** / 峰值 HWM **105.53 MiB**（核心 SoA：101.59 MiB ≈ **106 B/点**） |
| **无节流写入吞吐（8 线程，批次 1024）** | **4,167 万次写入/秒**（5 秒累计 2.0839 亿次写入） |
| **COV 事件派发与消费** | **3,747 万次 COV/秒**（累计 1.8740 亿次，零丢弃） |
| **1024 点批次延迟** | **P50 = 161.0 µs** · **P95 = 272.1 µs** · **P99 = 375.0 µs** · **P99.9 = 987.1 µs** |

---

## 快速上手

### 方式 A：源码本地运行（Rust 1.82+）

```bash
# 1. 克隆仓库
git clone https://github.com/huishuo-infotech/sure-mimi.git
cd sure-mimi

# 2. 校验示例声明式 YAML 工程（OPC UA + S7Plus + Modbus + UDT + Rhai）
cargo run --release -p suremimi-cli -- config validate examples/starter-line

# 3. 使用内置车间模拟器在回环地址启动 SureMimi
cargo run --release -p suremimi-cli -- serve --bind 127.0.0.1:8091

# 或加载示例 YAML 工程启动
cargo run --release -p suremimi-cli -- serve \
  --bind 127.0.0.1:8091 \
  --config-dir examples/starter-line
```

> **Windows 构建提示**：在 Windows 下推荐使用默认的 **`x86_64-pc-windows-msvc`** 工具链（CI 已覆盖验证）。若受限必须使用 **`x86_64-pc-windows-gnu`**（MinGW）工具链，请添加 `-j 1`（例如 `cargo build --release -j 1`），以规避并行编译/链接 `windows-sys`、`percent-encoding` 及内置 C 依赖（`rusqlite`/`ring`）时的 Windows GNU jobserver 命名管道死锁问题。

在另一个终端立即验证：

```bash
curl -s http://127.0.0.1:8091/health
curl -s http://127.0.0.1:8091/api/v1/tags | head -c 400
curl -s http://127.0.0.1:8091/metrics | head -n 30
```

### 方式 B：30 秒 Docker / Docker Compose 一键栈

```bash
# 核心边缘网关（默认受 SUREMIMI_API_TOKEN=dev-suremimi-token 保护）
docker compose up --build

# 按需组合 QuestDB、TDengine、InfluxDB v2、ClickHouse、Mosquitto（MQTT/Sparkplug B）或 Prometheus：
SUREMIMI_HISTORIAN_SINK=questdb docker compose --profile questdb --profile prometheus up --build
SUREMIMI_HISTORIAN_SINK=influxdb docker compose --profile influxdb up --build
SUREMIMI_HISTORIAN_SINK=tdengine docker compose --profile tdengine up --build
SUREMIMI_HISTORIAN_SINK=clickhouse docker compose --profile clickhouse up --build
SUREMIMI_MQTT_URL=mqtt://mosquitto:1883 SUREMIMI_MQTT_FORMAT=sparkplug_b docker compose --profile mqtt up --build
```

### 生产局域网启动示例（YAML 运行配置 + 多 Profile + 多超级表 TDengine）

全部运行参数（监听地址、历史存储与多超级表路由、MQTT/Sparkplug B、SureAugen GAN 隧道及各产线 PLC 端点）均可统一写入 `runtime.yaml` + `profiles/*.yaml` 并使用 `${ENV}` 占位符注入凭据：

```bash
export SUREMIMI_API_TOKEN="replace-with-strong-random-secret"
export SUREMIMI_TDENGINE_PASS="replace-with-tdengine-pass"

# 1. 预览合并后的脱敏有效配置与逐点超级表路由
suremimi config validate examples/starter-line --profile prod,line-b --print-effective

# 2. 一行命令启动（优先级仍保持 CLI 参数 > 环境变量 > Profile > runtime.yaml）
suremimi serve --config-dir examples/starter-line --profile prod,line-b
```

> 纯命令行启动（不使用 `runtime.yaml`）仍 100% 兼容，便于脚本与容器场景。工业 OT 安全加固建议请参阅 [`SECURITY.md`](SECURITY.md)（`--api-token`、`--read-only`、`--disable-python-worker`）。

---

## 零外部依赖 Python 3.12 二开

`python/sdk`（`suremimi`）**零外部 `pip` 依赖**（纯 Python 3.11+ 标准库 HTTP + RFC 6455 二进制 WebSocket），可直接运行自带示例脚本：

```bash
# 如启用了 `--api-token`，请先 export SUREMIMI_API_TOKEN=...
PYTHONPATH=python/sdk python3 python/sdk/examples/oven_secondary_analytics.py
```

```python
from suremimi import MimiClient, MimiScriptRuntime, TagContext, TagEvent, derived_tag, memory_tag, on_tag_change

# 下发 6 级 Rust 原生派生规则（提取 JSON 字段并保留 2 位小数）
json_temp = derived_tag(
    "Plant/Paint/Oven/Zone1/SensorJson",
    "Virtual/Paint/Oven/Zone1/JsonTempC",
    rule_id="oven_z1_json_temp",
    json_path="$.readings.temp",
    round_decimals=2,
    unit="°C",
    record_history=True,
)

# 跨多点位 Python 边缘计算并写回一等公民 UNS 内存点
@memory_tag("Virtual/Paint/Oven/ZoneDeltaC", data_type="Float64", initial=0.0, unit="°C", record_history=True)
@on_tag_change("Plant/Paint/Oven/*/ActTemp")
async def calc_zone_delta(ctx: TagContext, event: TagEvent) -> None:
    vals = await ctx.read_many(["Plant/Paint/Oven/Zone1/ActTemp", "Plant/Paint/Oven/Zone2/ActTemp"])
    z1, z2 = vals.get("Plant/Paint/Oven/Zone1/ActTemp"), vals.get("Plant/Paint/Oven/Zone2/ActTemp")
    if isinstance(z1, (int, float)) and isinstance(z2, (int, float)):
        await ctx.set_memory("Virtual/Paint/Oven/ZoneDeltaC", round(float(z1) - float(z2), 2))
```

---

## AI 协同配置与文档索引

- **[`docs/ai-yaml-config-guide.md`](docs/ai-yaml-config-guide.md)** — 面向 AI 智能体与工程师的 serde 实证 YAML 规范手册（涵盖 `project.yaml`、`devices.yaml`、`udts.yaml`、`instances.yaml`、`tags.yaml`、OPC UA / S7Plus / Modbus 地址格式、6 级派生规则、Python SDK 契约与防幻觉清单）
- **[`llms.txt`](llms.txt)** — 标准 AI 编程智能体仓库索引
- **[`examples/starter-line/`](examples/starter-line/)** — 已校验示例声明式 YAML 工程与 Python 分析脚本
- **[`examples/tcp-mes-bridge/`](examples/tcp-mes-bridge/)** — YAML 驱动多形态 TCP（`server`/`client`）↔ 客户 MES HTTP API 边缘桥接示例（含本地 SQLite 断网补传，零外部数据库）
- **[`SECURITY.md`](SECURITY.md)** — 工业 OT 部署安全指南
- **[`CONTRIBUTING.md`](CONTRIBUTING.md)** — 开发工作流与 PR 检查清单
- **[`CHANGELOG.md`](CHANGELOG.md)** — 版本变更历史

---

## 仓库结构

```text
sure-mimi/
├── Cargo.toml                 # Workspace 清单（依赖 s7commplus-rs v0.3.0）
├── Dockerfile                 # 多阶段 Rust + Python 3 运行时容器
├── docker-compose.yml         # 一键联调栈（QuestDB / TDengine / InfluxDB / ClickHouse / Mosquitto / Prometheus）
├── llms.txt                   # AI 智能体索引
├── docs/
│   └── ai-yaml-config-guide.md # AI 协同 YAML 配置与 Python 脚本手册
├── examples/
│   ├── starter-line/          # 已校验声明式 YAML 工程 + analytics.py
│   └── tcp-mes-bridge/        # YAML 驱动多形态 TCP <-> MES API 边缘桥接示例
├── crates/
│   ├── core-types/            # 24B 热槽、质量码、YAML/SQLite serde 数据模型
│   ├── tag-engine/            # 64 分片 SoA 百万点 TagEngine、UDT 展开器与 Rhai 表达式
│   ├── storage-config/        # 双向 YAML <-> SQLite（WAL）工程配置存储
│   ├── driver-sdk/            # 统一 IndustrialDriver Trait 与 RBE 订阅抽象
│   ├── driver-opcua/          # OPC UA 南向驱动（async-opcua）
│   ├── driver-s7plus/         # 西门子 S7CommPlus 驱动（基于独立 s7commplus-rs）
│   ├── driver-modbus/         # Modbus TCP/RTU 驱动与连续寄存器合并读计划
│   ├── driver-sim/            # 百万点车间模拟器与 bench-1m 压测引擎
│   ├── historian/             # SDT 压缩 + CRC32 磁盘 WAL + TDengine / QuestDB / InfluxDB / ClickHouse 落库
│   ├── collector-server/      # Axum REST/WS、API 鉴权、派生管线、Python Worker、MQTT/Sparkplug B、Prometheus
│   └── cli/                   # 单二进制 `suremimi` 入口（serve / bench-1m / init / config）
└── python/
    └── sdk/                   # 零依赖 Python 3.12 SDK（`suremimi`）、示例与测试
```

---

## 可选生态集成

SureMimi **100% 独立运行**，零绑定任何闭源软件。对于采用 **辉烁科技（Huishuo Tech）** 工业软件家族的团队，亦提供可选、默认关闭的扩展参数：
- **边端主动反向隧道（`--augen-url`、`--gan-token`）**：支持位于 NAT / 防火墙后的边缘节点主动外连一台或多台 **SureAugen（烁眼）** WebSCADA / HMI 网关（双活高可用），通过全双工 WebSocket 隧道实现增量分片点表同步。
- **控制面心跳上报（`--core-url`）**：向 **SureCore（烁核）** MOM 控制面上报节点健康心跳。

上述特性在未显式配置前保持完全静默。

---

## 开源许可与致谢

本项目采用 **Apache License, Version 2.0**（[`LICENSE`](LICENSE)）开源许可。
第三方依赖归属说明请参阅 [`NOTICE`](NOTICE) 与 [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md)（含未修改引入的 MPL-2.0 `async-opcua` 及 Apache-2.0 OR MIT 双许可 `s7commplus-rs`）。本项目零 GPL/AGPL 依赖。
