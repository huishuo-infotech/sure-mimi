# SureMimi AI-Ready YAML Configuration & Scripting Manual
# SureMimi AI 协同配置手册（YAML 点位工程 + 派生规则 + Python 二开）

> **Audience / 适用对象**：External AI coding agents (Claude, Gemini, GPT, Cursor, Codex, Antigravity) and automation engineers converting PLC tag lists, OPC UA address spaces, or Modbus register maps into production-ready **SureMimi** declarative YAML projects and Python 3.12 edge analytics scripts.
>
> **Source of Truth**：Every field name, enum variant, and address syntax below is extracted directly from SureMimi's Rust `serde` structs (`crates/core-types/src/config.rs`, `crates/core-types/src/runtime.rs`, `crates/storage-config/src/yaml.rs`, `crates/historian/src/router.rs`, `crates/historian/src/sink.rs`, `crates/cli/src/driver_runner.rs`). **Do not invent unlisted YAML keys.**

---

## 0. Recommended AI Workflow / AI 辅助接入标准流程

When a user gives you a PLC tag table (Excel/CSV/TIA Portal export/Modbus PDF/OPC UA node list), follow this 4-step loop:

1. **Generate the YAML directory** (`project.yaml`, `runtime.yaml`, `devices.yaml`, `ontology/*.ontology.yaml`, `instances.yaml`, `tags.yaml` — or split subdirectories `devices/*.yaml`, `instances/*.yaml`, `tags/*.yaml`).
2. **Validate statically before running**:
   ```bash
   suremimi config validate ./my-plant --print-effective
   ```
   This parses all YAML files, compiles every unified Equipment Ontology (`ontology/*.ontology.yaml`), expands every instance, checks for duplicate tag paths, compiles every Rhai expression, resolves per-tag Historian storage policies & routing, and test-loads into `TagEngine`.
3. **Test derived rules & Python scripts safely with zero PLC side effects**:
   - Dry-run derived rules: `POST /api/v1/derived-tags/preview`
   - Dry-run Python scripts: `POST /api/v1/scripts/dry-run`
4. **Launch in `--read-only` mode first** on real shop-floor networks, verify live values via `GET /api/v1/tags` and `GET /metrics`, then enable writes only on explicitly marked `writable: true` tags.

---

## 1. Project Directory Layout / YAML 工程目录规范

`suremimi serve --config-dir <DIR>` and `suremimi config validate <DIR>` load:

```text
<project-dir>/
├── project.yaml          # REQUIRED: project metadata, scan_classes (& optional inline `runtime:`)
├── runtime.yaml          # OPTIONAL: unified node/server/historian/mqtt/upstream config (supports ${ENV:-default})
├── profiles/             # OPTIONAL: multi-profile overlays (`--profile prod,line-b` or SUREMIMI_PROFILES)
│   ├── dev.yaml          #   loopback + memory historian + sim device
│   ├── prod.yaml         #   LAN auth + TDengine multi-supertable + Sparkplug B + physical PLCs
│   └── line-b.yaml       #   line-specific device endpoint & node identity overlay
├── devices.yaml          # OPTIONAL: YAML sequence of DeviceConfig (and/or devices/*.yaml)
├── ontology/             # OPTIONAL: Canonical Unified Equipment Ontology (`*.ontology.yaml`, `sureaugen.ontology/v1`)
│   ├── WeldRobot.ontology.yaml
│   └── OvenZone.ontology.yaml
├── instances.yaml        # OPTIONAL: YAML sequence of equipment instances referencing `ontology_type` (and/or instances/*.yaml)
└── tags.yaml             # OPTIONAL: YAML sequence of TagDefinition (and/or tags/*.yaml)
```

> **Unified Equipment Ontology (Single Source of Truth)**: `ontology/*.ontology.yaml` is the **sole canonical equipment template format** shared across SureMimi (OT acquisition & historian policies) and SureAugen (2D/3D visual twins — SureMimi automatically ignores UI-only keys such as `symbol`/`model3d`/`drawer`). Legacy `udts.yaml` is read-only backward-compatible fallback and is NEVER emitted by `suremimi init` or `suremimi config export`.
> **Tip for large plants**: You may split any list across multiple `.yaml` / `.yml` files inside `devices/`, `instances/`, and `tags/`. SureMimi sorts filenames lexicographically and merges both `<stem>.yaml` and `<stem>/*.yaml`.
> **Environment variable interpolation**: Every YAML file supports `${VAR}`, `${VAR:-default}`, `${VAR:?error message}`, and `$$` (literal `$`). Keep secrets (`api_token`, `password`, `gan_token`) in env vars while committing all topology, URLs, super-tables, and profiles cleanly to Git!

---

## 2. Exact YAML Schema Specification / 精确 Schema 定义

### 2.1 `project.yaml` (Root Object)

```yaml
name: "plant-alpha-edge"              # REQUIRED string
version: "0.1.0"                      # optional string (default: "0.1.0")
description: "Paint & Weld Edge DAQ"  # optional string
scan_classes:                         # optional list of ScanClassConfig
  - name: "fast_100ms"                # REQUIRED string (referenced by TagDefinition.scan_class)
    interval_ms: 100                  # REQUIRED u32 (effective floor at runtime: 50ms)
    mode: "subscription_or_poll"      # optional string (default: "subscription_or_poll")
  - name: "default_1000ms"
    interval_ms: 1000
  - name: "slow_5000ms"
    interval_ms: 5000
```

---

### 2.2 `devices.yaml` (YAML Sequence of `DeviceConfig`)

Top-level value MUST be a YAML list (`- name: ...`).

| Field | Type | Required | Default | Notes |
| :--- | :--- | :---: | :--- | :--- |
| `name` | `string` | Yes | — | Unique device ID referenced by `instances.yaml` & `tags.yaml` (`device` field) |
| `driver` | `string` | Yes | — | One of: `opcua`, `s7plus`, `modbus`, `sim` (aliases below) |
| `endpoint` | `string` | Yes | — | Protocol endpoint URL or `host:port` |
| `enabled` | `bool` | No | `true` | Set `false` to keep config in Git without spawning driver |
| `params` | `map<string, string>` | No | `{}` | **All values in `params` MUST be YAML strings** (e.g. `"1"`, `"true"`, `"auto"`). SureMimi auto-coerces booleans, integers, and JSON arrays/objects at load time. |

#### Accepted `driver` Keys
- **OPC UA**: `opcua` (aliases: `opc_ua`, `opc-ua`)
- **Siemens S7CommPlus**: `s7plus` (aliases: `s7commplus`, `s7_comm_plus`, `s7-plus`, `s7`)
- **Modbus TCP**: `modbus` (aliases: `modbus_tcp`, `modbus-tcp`, `modbus+tcp`)
- **In-process Simulator**: `sim` (aliases: `simulator`, `simulated`)

#### Common Auth & Transport `params` Keys (all drivers)
- `username`, `password`: Username/password authentication (`opcua` UsernameToken, `s7plus` TLS Legacy/UMAC or V1 SessionKey password)
- `cert_path`, `key_path`: X.509 client cert/key paths (`opcua` only; NOT used by `s7plus`)
- `timeout_ms`: Connection / I/O timeout in milliseconds (e.g. `"5000"`)

---

### 2.3 Protocol-Specific `endpoint`, `params`, and `source_address` Cheat Sheet

#### A. OPC UA (`driver: "opcua"`) — Primary General-Purpose Driver
- **`endpoint`**: MUST start with `opc.tcp://` (e.g. `opc.tcp://10.10.10.20:4840`)
- **`params`**:
  - `security_policy`: `"None"` (default), `"Basic128Rsa15"`, `"Basic256"`, `"Basic256Sha256"`, `"Aes128Sha256RsaOaep"`, `"Aes256Sha256RsaPss"`
  - `security_mode`: `"None"` (required when policy is `None`), `"Sign"`, `"SignAndEncrypt"` (required when policy != `None`)
  - `trust_server_certs`: `"true"` (default) / `"false"`
  - `verify_server_certs`: `"false"` (default) / `"true"`
  - `application_name`, `application_uri`, `pki_dir`, `keep_alive_ms`, `session_retry_limit`
- **`source_address`** (standard OPC UA NodeId syntax):
  - String NodeId: `ns=2;s=Line1.Oven.Zone1.ActTemp` or `ns=3;s="DB_Main"."Speed"`
  - Numeric NodeId: `ns=2;i=1001`
  - GUID / Opaque NodeId: `ns=2;g=...`, `ns=2;b=...`

#### B. Siemens S7CommPlus (`driver: "s7plus"`) — Pure-Rust S7-1200 / S7-1500 / PLCSIM
- **`endpoint`**: `10.10.10.101:102`, `s7plus://10.10.10.101:102`, or `s7://10.10.10.101` (default port `102`)
- **`params`**:
  - `tls`:
    - `"auto"` (**default & recommended**): Try TLS 1.3/1.2 first; auto-fallback to Non-TLS V3 CSI (SessionKey) / Plain V1 if PLC has secure PG/PC disabled
    - `"true"` / `"tls"` / `"tls13"`: Require TLS 1.3/1.2 (accepts self-signed TIA Portal PLC cert unless CA/pin given)
    - `"false"` / `"nontls"` / `"csi"`: Force Non-TLS V3 CSI SessionKey / Plain V1 (S7-1500 / S7-1200 / PLCSIM)
    - `"ca"`: Strict TLS verification against `tls_ca_pem` (supports self-signed TIA Portal PLC CA)
    - `"pin"`: Strict TLS pinning against `tls_cert_sha256` (64 hex chars, colons allowed)
    - `"system"`: Verify against WebPKI root certificates
  - `tls_ca_pem`: Path to exported TIA Portal PLC CA `.pem` file
  - `tls_cert_sha256`: 64-hex SHA-256 leaf cert fingerprint
  - `username` / `password`: PLC access protection password (S7-1500 FW >= V3.1 / S7-1200 G2 UMAC uses both; legacy protection uses `password` with empty or dummy `username`)
  - `local_tsap`: default `"0x0600"`
  - `remote_tsap`: default `"SIMATIC-ROOT-HMI"`
  - `session_key_fingerprint`: Optional explicit `FF:HHHHHHHHHHHHHHHH` override for V3 CSI (auto-probed when omitted)
  - `max_request_bytes`: Optional soft batch byte cap (`"0"` = unlimited up to negotiated `tags_per_read_max`)
  - `subscription_mode`:
    - `"auto"` (**default & recommended**): Automatically uses native S7CommPlus hardware push (`CreateObject(CLASS_SUBSCRIPTION)` + `RouteMode=0x20` RBE push + `CreditLimit=-1` unlimited, zero polling) for `>= 100ms` buckets and any sub-100ms cycle supported by the CPU; automatically falls back to fast RBE polling if the PLC reports `subscriptions_max == 0` or rejects sub-100ms cycles (e.g. S7-1500 FW V2.9 100ms hardware floor)
    - `"native"` / `"push"`: Require native hardware push (auto-clamps `< 100ms` to `100ms` if rejected by the CPU)
    - `"poll"` / `"poll_rbe"`: Force client-side RBE polling
  - `native_max_items_per_sub`: Max tags per native PLC subscription object (default `"500"`, range `1..=2000`; larger buckets auto-shard across multiple native subscriptions)
- **`source_address`** (all forms support optional `@<type>` write hint and `?scan=<class>`):
  - **Recommended — Global Symbolic Path**: `sym:MotorCtrl.Speed`, `sym:DB_Line1.Oven[0].Temp`, `sym:MArea.RunFlag`
  - **TIA Portal Quoted Symbolic Path**: `"DB_101"."WeldCurrent"` or `"DRIVE_HMI_IF_DB"."SEW3P"[0]."FaultCode"`
  - **Direct DB + LID**: `db:101:lid:1,2` or `rid:0x8A0E0001:lid:10`
  - **Classic Non-Optimized DB Raw Byte Slice**: `db:10:bytes:0:16`

#### C. Modbus TCP / RTU-over-TCP / RTU Serial (`driver: "modbus"`)
- **`endpoint`**:
  - Standard Modbus TCP: `10.10.10.150:502`, `modbus://10.10.10.150:502`, or `modbus+tcp://10.10.10.150:502` (default port `502`)
  - Modbus RTU-over-TCP (RS-485 Ethernet gateways): `modbus+rtu-tcp://10.10.10.150:4001` or `rtu-tcp://10.10.10.150:4001`
  - Direct Modbus RTU Serial (Linux/Unix): `modbus+rtu:///dev/ttyUSB0?baud=9600&parity=N&stop_bits=1`
- **`params`**:
  - `unit_id`: `"1"` (default `1`, range `0..=255`)
  - `framing`: optional `"tcp"` (default) or `"rtu_over_tcp"`
  - `baud_rate` / `parity` (`"N"` | `"E"` | `"O"`) / `stop_bits` (`"1"` | `"2"`): for `modbus+rtu://` serial devices
  - `max_gap`: Register coalescing gap limit (default `"8"`)
  - `max_registers_per_pdu`: `1..=125`
  - `max_coils_per_pdu`: `1..=2000`
  - `connect_timeout_ms`, `io_timeout_ms`
- **`source_address`** (case-insensitive, 0-based protocol register offset, optional `u<unit_id>:` prefix):
  - Holding Register (R/W): `hr:<addr>:<type>` (default type `u16`), e.g. `hr:0:u16`, `hr:100:f32`, `hr:102:f32_cdab`, `u2:hr:200:i32`
  - Input Register (RO): `ir:<addr>:<type>`, e.g. `ir:10:i16`, `ir:20:f32`
  - Coil (R/W): `co:<addr>:bool` (or `co:<addr>`), e.g. `co:0:bool`
  - Discrete Input (RO): `di:<addr>:bool` (or `di:<addr>`), e.g. `di:5:bool`
  - Supported `<type>` values: `u16`, `i16`, `u32`, `i32`, `f32` (big-endian ABCD), `f32_cdab` (word-swapped CDAB), `bool`

---

### 2.4 `ontology/*.ontology.yaml` & `instances.yaml` (Unified Equipment Ontology Templates)

Define each reusable equipment class once in **`ontology/<TypeId>.ontology.yaml`** (`sureaugen.ontology/v1`, `kind: ObjectType`). SureMimi compiles every `property` and `action` directly into UNS tags and propagates `history_group`, `history_policy`, and `history_target` (`property > instance > ontology`).

- Placeholder syntax inside `sourceAddressTemplate` and `expression`: **`{{param_name}}`**
- Expanded tag path is always **`<base_path>/<property.path_or_key>`** (forward-slash UNS hierarchy, e.g. `Plant/Weld/Line01/Rob01/Current`).
- **All `parameters` values in `instances.yaml` MUST be YAML strings** (e.g. `db: "101"`, NOT `db: 101`).

```yaml
# ontology/OvenZone.ontology.yaml
apiVersion: sureaugen.ontology/v1
kind: ObjectType
id: OvenZone
name: Paint Curing Oven Zone
description: Paint curing oven heating zone
parameters: ["zone_idx", "reg_base"]
history_group: "process_onchange"
properties:
  - key: ActTemp
    dataType: f64                       # bool | i32 | i64 | f32 | f64 | str
    unit: "°C"
    deadbandMode: absolute              # none | absolute | percent (real-time RBE)
    deadbandValue: 0.1
    scanClass: fast_100ms
    sourceAddressTemplate: "hr:{{reg_base}}:f32"
    expression: "x * 0.1"               # optional inline Rhai scaling (scope: `x` and `value`)
    writable: false
    historyEnabled: true
    historyPolicy:                      # optional per-property historian override
      deadband_mode: sdt                # none | absolute | percent | sdt
      deadband_value: 0.2
      min_change: 0.05
      max_gap_ms: 60000
      dirty_data:
        valid_range: [-20.0, 350.0]
        max_roc_per_sec: 15.0
        spike_confirm_samples: 1
  - key: Setpoint
    dataType: f64
    unit: "°C"
    deadbandMode: none
    deadbandValue: 0.0
    scanClass: default_1000ms
    sourceAddressTemplate: "hr:{{reg_base}}:f32"
    writable: true
    historyEnabled: true
```

```yaml
# instances.yaml
- base_path: "Plant/Paint/Oven/Zone1"
  ontology_type: "OvenZone"
  device: "PLC_OVEN_01"
  parameters:
    zone_idx: "1"
    reg_base: "100"

- base_path: "Plant/Paint/Oven/Zone2"
  ontology_type: "OvenZone"
  device: "PLC_OVEN_01"
  parameters:
    zone_idx: "2"
    reg_base: "110"
```

---

### 2.5 `tags.yaml` (Standalone Device, Virtual, and Expression Tags)

| Field | Type | Required | Default | Notes |
| :--- | :--- | :---: | :--- | :--- |
| `path` | `string` | Yes | — | Unique UNS path using `/` (e.g. `Plant/Energy/Main/PowerKW`) |
| `data_type` | `enum` | Yes | — | `bool`, `i32`, `i64`, `f32`, `f64`, `str` (aliases like `Float64`, `Boolean`, `String` also accepted) |
| `unit` | `string` | No | `null` | Engineering unit (`°C`, `kW`, `A`, `rpm`, `bar`, `%`) |
| `deadband_mode` | `enum` | No | `"none"` | `none` \| `absolute` \| `percent` (lowercase!) |
| `deadband_value` | `float` | No | `0.0` | Threshold in engineering units (`absolute`) or percentage (`percent`) |
| `scan_class` | `string` | No | `"default_1000ms"` | Must match a `name` in `project.yaml` `scan_classes` |
| `device` | `string` | No | `null` | Device `name` from `devices.yaml`. Omit for virtual/derived tags! |
| `source_address` | `string` | No | `null` | Protocol address when `device` is set; OR **source UNS tag path** when `device` is omitted and `expression` is set! |
| `expression` | `string` | No | `null` | Embedded **Rhai** expression (`x` / `value` in scope; max 4096 ops) |
| `writable` | `bool` | No | `false` | Set `true` to allow `POST /api/v1/tags/write` physical write-through |
| `history_enabled` | `bool` | No | `false` | Set `true` to archive telemetry into Edge Historian (Sanitizer + Storage Group + Disk WAL + Sink) |
| `history_group` | `string` | No | `null` | Named storage group from `runtime.yaml` `historian.groups[]` (e.g. `process_onchange`, `energy_1s_group`) |
| `history_policy` | `object` | No | `null` | Per-tag override for `mode`, `sample_interval_ms`, `min_interval_ms`, `max_gap_ms`, `deadband_mode`, `deadband_value`, `min_change`, `dirty_data` |
| `history_target` | `string` | No | `null` | Explicit TDengine super-table name or QuestDB/InfluxDB measurement name (precedence `property > instance > ontology`) |
| `history_tags` | `map<string, string>` | No | `{}` | Custom metadata tags attached to TDengine `TAGS` columns or ILP tags (supports `{{param}}` substitution on ontologies/instances) |
| `initial_value` | `any` | No | `null` | Optional initial seed value (untagged scalar: `180.0`, `true`, `"IDLE"`, `0`) |

#### Three Tag Patterns in `tags.yaml`
1. **Physical Device Tag** (`device` + `source_address`, optional inline `expression` scaling):
   ```yaml
   - path: "Plant/Energy/MainIncomer/PowerKW"
     data_type: "f64"
     unit: "kW"
     deadband_mode: "percent"
     deadband_value: 0.5
     scan_class: "default_1000ms"
     device: "MODBUS_POWER_01"
     source_address: "hr:0:f32"
     expression: "x * 0.001"
     writable: false
     history_enabled: true
   ```
2. **YAML-Declared Derived Expression Tag** (`device` omitted, `source_address` = source UNS tag path, `expression` = Rhai):
   ```yaml
   - path: "Virtual/Paint/Oven/Zone1/TempF"
     data_type: "f64"
     unit: "°F"
     deadband_mode: "absolute"
     deadband_value: 0.1
     source_address: "Plant/Paint/Oven/Zone1/ActTemp"
     expression: "x * 1.8 + 32.0"
     history_enabled: true
   ```
   SureMimi automatically registers this into `DerivedTagEngine` on startup and recomputes on every COV of `source_address`.
3. **Virtual / Seeded Memory Tag** (`device` omitted, `source_address` omitted, `initial_value` set):
   ```yaml
   - path: "Virtual/Line1/TargetTaktSec"
     data_type: "f64"
     unit: "s"
     writable: true
     history_enabled: true
     initial_value: 52.0
   ```

---

## 3. Secondary Tag Config / 6-Stage Derived Pipeline (REST API)

For **JSON payload field extraction**, **PLC status word bit unpacking**, **discrete enum mapping**, **clamping**, **decimal rounding**, or **hot runtime changes without restart**, use `POST /api/v1/derived-tags` (or dry-run with `POST /api/v1/derived-tags/preview`).

Execution order on every COV of `source_path`:
1. `json_path` (e.g. `"$.readings.temp"`, `"channels[0].value"`) and/or `bit_index` (`0..=63`)
2. `value_map` (e.g. `{"0": "IDLE", "1": "RUNNING", "2": "FAULT"}`)
3. `expression` (Rhai with `x` / `value`) **OR** linear `scale * x + offset`
4. `clamp_min` / `clamp_max`
5. `round_decimals` (`0..=12`, alias `decimal_places`)
6. `deadband` (absolute filter)

> **In-place override mode**: Omit `target_path` to attach `alias`, `unit`, `deadband`, `record_history`, and `sdt_deviation` directly onto `source_path`.
> **Safety**: All rules undergo DAG cycle detection; self-loops and multi-hop cycles are rejected with `400/409`.

```json
{
  "id": "oven_z1_json_temp",
  "source_path": "Plant/Paint/Oven/Zone1/SensorJson",
  "target_path": "Virtual/Paint/Oven/Zone1/JsonTempC",
  "alias": "Oven Zone 1 Parsed Temp",
  "unit": "°C",
  "json_path": "$.readings.temp",
  "round_decimals": 2,
  "deadband": 0.05,
  "record_history": true,
  "sdt_deviation": 0.1
}
```

---

## 4. Zero-Dependency Python 3.12 Scripting Contract

SureMimi supports BOTH:
- **Managed hosted scripts** (uploaded via `POST /api/v1/scripts`, executed in SureMimi's auto-supervised sidecar worker with zero-side-effect `POST /api/v1/scripts/dry-run`)
- **External standalone scripts** using `PYTHONPATH=python/sdk python3 my_script.py` (uses Python stdlib only — zero `pip` packages!)

### Available Decorators & Context Methods (`from suremimi import ...`)
- `derived_tag(source, target, *, rule_id=..., json_path=..., bit_index=..., value_map=..., scale=1.0, offset=0.0, clamp_min=..., clamp_max=..., round_decimals=..., deadband=..., expression=..., unit=..., record_history=True, sdt_deviation=...)`
- `@memory_tag(path, data_type="Float64", initial=0.0, unit="", description="", record_history=True, sdt_deviation=None)`
- `@on_tag_change("Plant/Oven/*/ActTemp")` (supports exact paths or `*` / `?` globs; handler signature `async def fn(ctx: TagContext, event: TagEvent)`)
- `@schedule(interval_seconds=5.0)` (handler signature `async def fn(ctx: TagContext)`)
- `@on_tcp_frame(config, channel=...)` (YAML-driven `server`/`client` multi-framing TCP telegram handler; signature `async def fn(ctx: TagContext, msg: TelegramMessage) -> bytes | str | dict | None`)
- `ctx` methods:
  - `await ctx.read(path)` -> value or `None`
  - `await ctx.read_many([path1, path2])` -> `dict[str, Any]`
  - `await ctx.set_memory(path, value)` -> writes virtual memory tag (auto fans out to WS, MQTT, Historian)
  - `await ctx.write_plc(path, value)` -> writes southbound PLC tag (requires tag `writable: true` and server NOT in `--read-only`)
  - `await ctx.tcp_send(channel, payload, *, peer=None, template=None)` -> actively pushes an outbound frame on a running `@on_tcp_frame` channel
  - `ctx.log("message")` -> captured in `/api/v1/scripts/{id}/logs` and dry-run output

### 4.2 YAML-Driven Multi-Framing TCP Protocol Bridge (`@on_tcp_frame`)

For lightweight edge TCP <-> HTTP/MES telegram bridging (without running a separate Java/MySQL middleware), declare channels in YAML (supports `${ENV:-default}` and zero-pip-dependency stdlib YAML fallback):

- **Roles (`role`)**: `server` (listen for PLC/scanner connections, clean port release on script hot-reload) | `client` (auto-reconnect, optional `connect_payload` handshake & `heartbeat_interval_s`/`heartbeat_payload`).
- **Framing (`framing.mode`)**: `fixed_length` | `delimiter` (`\r\n`, `\0`, `delimiter_hex`) | `stx_etx` (`start_hex`, `end_hex`, `checksum_bytes`) | `length_prefixed` (`binary` or `ascii_decimal`, `big`/`little`, `length_includes_header`, `trailer_bytes`) | `header_body` (fixed header containing dynamic body-length field) | `raw_chunk`.
- **Parser (`parser.mode`)**: `fixed_fields` (fixed-width text + binary `u8/u16be/u32le/f32be...` + nested `group` + `header`/`dispatch_field`/`variants`) | `delimited_fields` (positional or `key_value_sep`) | `regex` (named groups) | `json` | `raw`.
- **Symmetric Reply (`response`)**: Return a `dict` from the handler to auto-copy request header fields (`copy_from`), pad fixed-width fields (`pad_char: "-"`), and wrap wire framing automatically. See full working sample in `examples/tcp-mes-bridge/`.

```python
from suremimi import TagContext, TagEvent, memory_tag, on_tag_change

@memory_tag("Virtual/Oven/ZoneDeltaC", data_type="Float64", initial=0.0, unit="°C", record_history=True)
@on_tag_change("Plant/Paint/Oven/*/ActTemp")
async def calc_oven_delta(ctx: TagContext, event: TagEvent) -> None:
    vals = await ctx.read_many([
        "Plant/Paint/Oven/Zone1/ActTemp",
        "Plant/Paint/Oven/Zone2/ActTemp",
    ])
    z1, z2 = vals.get("Plant/Paint/Oven/Zone1/ActTemp"), vals.get("Plant/Paint/Oven/Zone2/ActTemp")
    if isinstance(z1, (int, float)) and isinstance(z2, (int, float)):
        await ctx.set_memory("Virtual/Oven/ZoneDeltaC", round(float(z1) - float(z2), 2))
```

---

## 5. `runtime.yaml`, Multi-Profile Overlays & Multi-Supertable TDengine Routing

All external CLI / environment parameters can live declaratively in **`runtime.yaml`** (or `project.yaml: runtime:`) and be layered via **`profiles/<name>.yaml`**.

**4-Layer Precedence (highest wins)**:
`CLI explicit flag > Environment variable (SUREMIMI_*) > Active Profile(s) in order > Base runtime.yaml > Built-in default`

### 5.1 Unified `runtime.yaml` + Multi-Supertable TDengine (Narrow + UDT Wide + Multi-DB)

```yaml
node:
  instance_id: "mimi-paint-01"
  display_name: "SureMimi Paint Edge Collector"
  site: "Plant-A"
  workshop: "PaintShop"

server:
  bind: "127.0.0.1:8091"
  wal_dir: "./.suremimi-wal"
  read_only: false
  disable_python_worker: false
  # Optional native HTTPS / WSS TLS termination (PEM cert chain + private key):
  # tls_cert: "/etc/suremimi/tls/server.crt"
  # tls_key: "/etc/suremimi/tls/server.key"

historian:
  sink: "tdengine"                    # memory | tdengine | questdb | influxdb | clickhouse
  wal_max_total_bytes: 1073741824     # 1 GiB FIFO ring disk quota (0 = unlimited)
  enable_sdt: true
  sdt_deviation: 0.15
  sdt_min_interval_ms: 100            # min interval throttle (ms) for on_change mode
  sdt_max_interval_ms: 60000          # silent-tag max_gap keep-alive watchdog interval (ms)
  default_group: "process_onchange"   # optional default group for tags without explicit `history_group`
  # Named Historian Storage Groups (`on_change` | `periodic` | `hybrid`) + Pre-ingest Dirty-Data Sanitizer
  groups:
    - name: "process_onchange"
      mode: "on_change"               # on_change | periodic | hybrid
      min_interval_ms: 200            # on_change write-rate throttle
      max_gap_ms: 60000               # silent-tag keep-alive heartbeat watchdog
      deadband_mode: "sdt"            # none | absolute | percent | sdt (independent from real-time TagEngine RBE!)
      deadband_value: 0.15
      min_change: 0.05                # minimum absolute numeric change floor
      dirty_data:
        reject_non_finite: true       # drop NaN / ±Infinity
        quality_policy: "transition_only" # keep_all | drop_bad | drop_non_good | transition_only
        valid_range: [-50.0, 500.0]   # physical min/max guard
        sentinel_values: [32767.0, -32768.0, 99999.0] # PLC disconnect / error codes
        max_roc_per_sec: 100.0        # rate-of-change spike detector (optional)
        spike_confirm_samples: 1      # consecutive samples required to confirm a step change (0 = immediate drop)
        max_future_skew_ms: 5000      # reject future timestamps > now + 5s
        reject_backward_timestamps: true
        on_violation: "drop"          # drop | clamp | mark_bad
    - name: "energy_1s_group"
      mode: "periodic"                # fixed aligned interval group sampling (skips COV bursts)
      sample_interval_ms: 1000
      deadband_mode: "none"
      dirty_data:
        quality_policy: "drop_bad"
        valid_range: [0.0, 50000.0]
        on_violation: "drop"
  # Optional scheduled retroactive TSDB dirty-data & retention cleanup (also on-demand via POST /api/v1/historian/cleanup)
  cleanup:
    enabled: false
    schedule_interval_secs: 3600
    retention_days: 180
    purge_bad_quality: false
    purge_non_finite: true
  # Cross-sink routing rules (TDengine super-table / QuestDB & InfluxDB measurement)
  routing:
    - match_path: "Plant/Energy/**"   # supports `*` (segment) and `**` (recursive)
      target: "st_energy"
      extra_tags:
        domain: "energy"
    - match_data_type: ["bool"]       # bool | i32 | i64 | f32 | f64 | str
      target: "st_discrete"
    - match_data_type: ["str"]
      target: "st_string"
  tdengine:
    endpoint_url: "${SUREMIMI_TDENGINE_URL:-http://127.0.0.1:6041}"
    database: "suremimi"
    default_super_table: "st_analog"
    username: "${SUREMIMI_TDENGINE_USER:-root}"
    password: "${SUREMIMI_TDENGINE_PASS:-taosdata}"
    super_tables:
      - name: "st_analog"
        mode: "narrow"                # narrow (default) | wide
        schema: "numeric"             # universal | numeric | bool | string
        extra_tags: ["workshop", "device", "unit"]
      - name: "st_discrete"
        mode: "narrow"
        schema: "bool"
        extra_tags: ["workshop", "device"]
      - name: "st_string"
        mode: "narrow"
        schema: "string"
      - name: "st_energy"
        database: "suremimi_energy"   # optional per-STable database for separate KEEP/DURATION
        mode: "narrow"
        schema: "numeric"
        extra_tags: ["workshop", "device", "unit", "domain"]
      - name: "st_oven_zone"          # Wide multi-column Ontology super-table!
        database: "suremimi_process"
        mode: "wide"
        ontology_type: "OvenZone"     # auto-derives typed columns from ontology/*.ontology.yaml & auto-routes OvenZone!
        align_window_ms: 1000         # coalesces member COV updates inside same 1s bucket
        carry_forward: true           # carries forward last-known member values on partial COV updates
        extra_tags: ["workshop", "device", "zone"]
```

**5-Tier Routing Specificity (most specific wins)**:
1. Explicit `TagDefinition.history_target` (or inherited `property > instance > ontology`)
2. First matching specific rule (`match_ontology` or `match_path`)
3. Auto-bound `wide` super-table with matching `ontology_type` (keeps all members of an ontology together, even `bool`/`str` fields!)
4. First matching generic data-type-only rule (`match_data_type` only)
5. Fallback `default_super_table` / `measurement`

### 5.2 Multi-Profile Overlays (`profiles/<name>.yaml`)

Stack multiple profiles with `--profile prod,line-b` (or `SUREMIMI_PROFILES=prod,line-b`):

```yaml
# profiles/line-b.yaml
node:
  instance_id: "mimi-line-b-01"
  workshop: "LineB"
devices_override:
  PLC_WELD_L1:
    endpoint: "10.20.2.101:102"
    enabled: true
instances_override:
  "Plant/Weld/Line01/St01/Rob01":
    history_tags:
      line: "LineB"
tags_override:
  "Plant/Energy/MainIncomer/PowerKW":
    history_target: "st_energy"
```

Validate & inspect the final merged config + per-tag super-table routing (with secrets automatically redacted):

```bash
suremimi config validate ./examples/starter-line --profile prod,line-b --print-effective
suremimi serve --config-dir ./examples/starter-line --profile prod,line-b
```

---

## 5b. Runtime CLI Flags, Historian Sinks, MQTT/Sparkplug B & Security

```bash
suremimi serve \
  --bind 0.0.0.0:8091 \
  --api-token "$SUREMIMI_API_TOKEN" \
  --config-dir ./examples/starter-line \
  --wal-dir ./data/wal \
  --historian-sink questdb --questdb-url http://127.0.0.1:9000/write \
  --mqtt-url mqtt://127.0.0.1:1883 --mqtt-format sparkplug_b --mqtt-group-id PlantA --mqtt-node-id Edge01
```

| Subsystem | Key CLI Flags / Env Vars | Endpoints / Topics |
| :--- | :--- | :--- |
| **Security & TLS** | `--api-token` (`SUREMIMI_API_TOKEN`), `--read-only` (`SUREMIMI_READ_ONLY`), `--allow-anonymous-lan`, `--tls-cert` / `--tls-key` (`SUREMIMI_TLS_CERT` / `SUREMIMI_TLS_KEY`) | `Authorization: Bearer`, `X-API-Key`, or `?token=` (`/health` open); native HTTPS/WSS |
| **Config Hot-Reload** | `--config-dir <DIR>` + `--profile ...` | `POST /api/v1/config/reload` or Unix `SIGHUP` (atomic validate-first) |
| **Historian & Query** | `--historian-sink memory\|tdengine\|questdb\|influxdb\|clickhouse`, `--wal-max-total-bytes` (`SUREMIMI_WAL_MAX_TOTAL_BYTES`) | `GET /api/v1/historian/stats` (incl. `sanitizer` counters), `GET/PUT /api/v1/historian/groups`, `POST /api/v1/historian/cleanup`, `GET /api/v1/historian/query?tagPath=...&downsample=lttb\|bucket_avg\|bucket_min_max&bucketMs=...` |
| **TDengine** | `--tdengine-url`, `--tdengine-db`, `--tdengine-user`, `--tdengine-pass`, `--tdengine-supertable` | Auto-creates DB & super-table via `/rest/sql`; supports direct TSDB read queries |
| **QuestDB** | `--questdb-url` (`http://host:9000/write` or `tcp://host:9009`), `--questdb-token`, `--questdb-measurement` | Nanosecond ILP HTTP/TCP write + `/exec` SQL read |
| **InfluxDB v2/v3** | `--influxdb-url`, `--influxdb-org`, `--influxdb-bucket`, `--influxdb-token`, `--influxdb-measurement` | `POST /api/v2/write` or `/api/v3/write_lp` + Flux / SQL read |
| **ClickHouse** | `--clickhouse-url`, `--clickhouse-db`, `--clickhouse-table`, `--clickhouse-user`, `--clickhouse-pass` | Auto `MergeTree` DDL + `JSONEachRow` batch write & SQL read |
| **MQTT (JSON / TLS)** | `--mqtt-url mqtt(s)://host:1883\|8883 --mqtt-format json`, `--mqtt-ca-cert`, `--mqtt-insecure-tls` | `{prefix}/{tag_path}` + retained `{prefix}/_status/{instance_id}` |
| **Sparkplug B** | `--mqtt-url mqtt(s)://... --mqtt-format sparkplug_b --mqtt-group-id G --mqtt-node-id N`, `--mqtt-allow-write-back` | `spBv1.0/{G}/NBIRTH\|NDATA\|NDEATH\|NCMD\|DCMD/{N}` (Protobuf + Rebirth + opt-in write-back) |
| **GAN Dual-Homed HA** | `--augen-url url1,url2` (`SUREMIMI_AUGEN_URLS` / `upstream.augen_urls`), `--gan-token` | Incremental/chunked catalog sync + Active-Active multi-gateway reverse WS tunnels |
| **Prometheus** | Built-in | `GET /metrics` (and `/metric` alias, Exposition Format `0.0.4`, incl. WAL quota/eviction) |
| **Binary WS** | Built-in | `ws(s)://host:8091/ws/v1/tags` (`8B "SA" + 23B/Δ`, `subscribe` / `subscribe_all`) |

---

## 6. Strict AI Anti-Hallucination Checklist (MUST CHECK BEFORE OUTPUTTING YAML)

1. **NEVER wrap `devices.yaml`, `instances.yaml`, or `tags.yaml` in a top-level map key** (WRONG: `devices:\n  - name: ...`; RIGHT: `- name: ...`). Only `project.yaml`, `runtime.yaml`, and `ontology/*.ontology.yaml` are root objects! Never author new `udts.yaml` files — always use `ontology/*.ontology.yaml`.
2. **ALWAYS quote ALL values inside `devices[].params` and `instances[].parameters` as strings** (`"1"`, `"true"`, `"101"`). Unquoted integers or booleans fail `BTreeMap<String, String>` deserialization!
3. **Use lowercase `deadband_mode`**: `none`, `absolute`, `percent`.
4. **Use valid `data_type` values**: `bool`, `i32`, `i64`, `f32`, `f64`, `str`.
5. **OPC UA endpoints MUST start with `opc.tcp://`**; if `security_policy` is NOT `"None"`, `security_mode` MUST be `"Sign"` or `"SignAndEncrypt"`.
6. **Do NOT put `source_address` for PLC protocols on virtual tags**; for YAML-derived tags, set `device: null` (or omit `device`), set `source_address` to the **source UNS tag path**, and provide a valid Rhai `expression` referencing `x`.
7. **Always run `suremimi config validate <dir> [--profile prod,line-b] --print-effective`** after generating YAML files to catch syntax, duplicate path, missing UDT, bad Rhai expression, or unexpected super-table routing errors immediately.
8. **NEVER commit plaintext secrets in `runtime.yaml` or `profiles/*.yaml`** — always reference them via `${SUREMIMI_API_TOKEN}`, `${SUREMIMI_TDENGINE_PASS:-taosdata}`, or `${SUREMIMI_GAN_TOKEN}`.
