# SureMimi YAML-Driven TCP <-> Customer MES API Edge Bridge Sample

本示例演示如何在**单台现场工控机 / PC** 上，仅运行 **`SureMimi` + `SureAugen`（纯 OT 模式，零 MySQL、零 JVM、零 `SureCore`）**，通过**声明式 YAML 报文描述 + 托管 Python 3.12 脚本**完成：

1. **多形态 TCP 协议适配**（[tcp_protocols.yaml](tcp_protocols.yaml)）：
   - `plc_linksynk`：`server` 模式、`fixed_length`（142B 定长帧、`-` 右填充）、`REQ / SYNC` 变体分发 + 自动回填请求头拼装 145B 定长响应；
   - `barcode_scanner`：`server` 模式、`delimiter`（`\r\n` 分隔）、逗号切分字段；
   - `tightening_open_protocol`：`client` 模式（断线指数退避重连 + 上线握手 `MID 0001` + 8s 心跳 `MID 9999`）、`\0` 分隔 + 定长/缩放系数解析；
   - `custom_json_mes`：`client` 模式、4 字节大端二进制 `length_prefixed` + `json` 报文对象；
   - `binary_sensor_socket`：`server` 模式、`header_body` 动态体长 + 二进制大端结构体（`u16be` / `f32be` / `u8`）。
2. **脚本化对接客户既有 MES HTTP API**（[mes_bridge.py](mes_bridge.py)）：
   - 收到 TCP 报文自动解析为结构化 `TelegramMessage` 对象（支持 `msg.get("body.vin")` 嵌套路径取值与 `msg.variant` 类型分支）；
   - 非阻塞调客户 MES HTTP API（带短超时），同时写入 `@memory_tag` 供 **`SureAugen`** 实时监控通道在线状态、报文内容、MES 耗时与离线积压数；
   - 客户 MES 重启或掉线时，`SYNC` / 扫码事件自动暂存本地单文件 `sqlite3` WAL（零外部数据库），待 MES 恢复后由 `@schedule` 自动补传，**绝不影响现场监控与 PLC 控制**。

---

## 快速体验（无需实体 PLC，3 秒跑通全流程）

在仓库根目录执行：

```bash
PYTHONPATH=python/sdk python3 examples/tcp-mes-bridge/mock_mes_and_plc_demo.py
```

演示会自动拉起本地模拟客户 MES API + LinkSynk TCP 服务端 + 扫码枪 TCP 服务端，完整验证：
1. 正常 `REQ` 请求查 MES 计划并回写 145 字节定长 `RSP-` 报文；
2. 扫码枪 `\r\n` 报文解析与回包；
3. **模拟客户 MES 宕机/重启**：`SYNC` 自动落盘本地 `sqlite3` 队列、`REQ` 立即返回 `503` 不阻塞现场；
4. **模拟客户 MES 恢复**：自动补传积压队列至零积压。

---

## 接入现场真实 SureMimi 运行

### 方式 A：直接作为 SureMimi 外部边缘脚本运行

```bash
export SUREMIMI_URL="http://127.0.0.1:8091"
export MES_API_BASE_URL="http://<customer-mes-host>:<port>"
export MES_API_TOKEN="<optional-token>"
export TCP_LINKSYNK_PORT="9000"
export TCP_SCANNER_PORT="9100"

PYTHONPATH=python/sdk python3 examples/tcp-mes-bridge/mes_bridge.py
```

### 方式 B：热托管到 SureMimi 内置 Python Sidecar（免重启热更新）

将 `tcp_protocols.yaml` 放在配置目录（设置 `TCP_PROTOCOLS_YAML` 或 `SUREMIMI_CONFIG_DIR`），通过 `POST /api/v1/scripts` 提交 `mes_bridge.py` 即可由 SureMimi 自动托管启停、异常隔离、日志采集与热重载（热重载时自动先优雅释放旧 TCP 端口再重绑）。

---

## 扩展自定义 TCP 报文只需改 YAML

| 场景 | `role` | `framing.mode` | `parser.mode` |
| :--- | :--- | :--- | :--- |
| 西门子 LinkSynk / 涂装 AVI 读写站 | `server` | `fixed_length` | `fixed_fields`（含 `header` + `dispatch_field` + `variants`） |
| 扫码枪 / RFID 串口服务器 | `server` / `client` | `delimiter`（`\r\n`） | `delimited_fields` 或 `regex` |
| 拧紧枪 Open Protocol | `client` | `delimiter`（`\0`）或 `length_prefixed`（`ascii_decimal`） | `fixed_fields`（含 `scale`） |
| STX/ETX 称重仪 / 视觉相机 | `server` / `client` | `stx_etx`（支持 `checksum_bytes`） | `delimited_fields` / `regex` / `fixed_fields` |
| 通用 JSON / 二进制 Socket | `server` / `client` | `length_prefixed` 或 `header_body` | `json` 或 `fixed_fields`（支持 `u8/u16be/u32le/f32be...`） |
