# Changelog

All notable changes to **SureMimi (烁耳)** are documented in this file.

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
