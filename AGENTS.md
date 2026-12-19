# SureMimi Agent Guidelines

本仓库为 **SureMimi（烁耳 · みみ）** 工业数采监听、边缘历史存储、脚本内存点、派生点二次配置与 Python 3.12 计算底座（`https://github.com/huishuo-infotech/sure-mimi`），隶属辉烁自主工业软件「**核 · 耳 · 眼 · 手 · 语**」五位一体产品矩阵：

| 代号 | 中文名 | 职责定位 |
| --- | --- | --- |
| `sure-core` | **烁核** | MOM 核心业务底座（IAM / MES / PQM / EAM / WMS / Notify） |
| `sure-mimi` | **烁耳** | **本仓库**：无头工业数采监听、百万点 Tag 引擎、SDT+WAL 历史存储、脚本内存点、派生点二次配置、Python 3.12 零依赖计算引擎 |
| `sure-augen` | **烁眼** | 全厂实时汇聚网关、WebSCADA 监控大屏、ISA-18.2 报警与四重写控护栏 |
| `sure-manus` | **烁手** | 工业现场巡检、设备维保与质量闭环平板/桌面终端 |
| `sure-lingua` | **烁语** | 统一工业工程组态 IDE 与 AI 智能体工作台（直连 Core / Augen / Mimi） |

## 核心架构铁律

1. **严格收敛职责边界（无头数采与计算底座）**：
   - **仅包含**：多协议工业驱动栈（OPC UA / S7CommPlus / Modbus TCP / 百万点模拟器）、64 分片 SoA `TagEngine`（含运行时动态内存点/派生点注册）、YAML ↔ SQLite 双向配置存储、Edge Historian（SDT 压缩 + 分段 CRC32 Disk WAL + TDengine/QuestDB Sink）、无头采集服务 `collector-server`（脚本内存点 + 派生点二次配置管线 + `8B "SA" + 23B/Δ` 二进制 WS 推流）以及零依赖 Python 3.12 SDK (`suremimi`)。
   - **严禁引入**：任何 Web HMI 视图 / Vue 前端（归 `sure-augen`）、工程组态与 AI 工作台（归 `sure-lingua`）、报警风暴/升级 UI 或四重写控审批面（归 `sure-augen` / `surecore-notify`）、IAM 登录页或用户管理面（归 `surecore-iam`）、MES/EAM/PQM/WMS 业务表单与领域逻辑（归 `sure-core`）。
2. **协议与下游 100% 线缆兼容**：
   - `crates/collector-server/src/binary_proto.rs` 与 `python/sdk/suremimi/binary_proto.py` 必须严格保持 `8B "SA" 头 + 23B/Δ 大端差分帧` 二进制协议，保障下游 `SureAugen`、`SureCore` 与外部 Python 脚本无缝消费。
   - S7CommPlus 协议栈已剥离为独立开源仓库 `s7commplus-rs`（`https://github.com/huishuo-infotech/s7commplus-rs.git`），本仓库通过 `[workspace.dependencies]` 以 Git Tag 方式引用。
3. **OPC UA 为泛用第一主力驱动**：`driver-sdk` 统一 `IndustrialDriver` Trait 以 OPC UA 地址空间/属性/RBE 订阅为基准，`driver-s7plus` 与 `driver-modbus` 并行支持，严禁退化为单一 PLC 专用工具。
4. **监控点二次配置（派生点管线）与防环安全**：
   - 派生点管线按 `json_path / bit_index -> value_map -> Rhai expression / linear scale*x+offset -> clamp -> round_decimals -> deadband` 顺序执行，所有规则注册时必须强制通过 DAG 环路检测（严禁出现派生死循环）。
   - 字符串类型标签（如 JSON 报文点）更新时必须在 `TagEngine::write_string` 发出 COV 事件，确保 `json_path` 派生点零延迟实时响应。
5. **Python 3.12 SDK 零外部依赖优先**：`python/sdk`（包名 `suremimi`）核心运行时（HTTP / RFC 6455 WS / 二进制帧解码 / `@memory_tag` / `@derived_tag` / `@on_tag_change` / `@schedule`）必须仅使用 Python 标准库实现，保证离线工控机开箱即用。
6. **品牌与合规规范**：公司中文名统一写作「辉烁」，对外文档、示例代码与配置模板严禁包含真实客户名称、内网 `192.168.*` IP、密钥或 Token。
