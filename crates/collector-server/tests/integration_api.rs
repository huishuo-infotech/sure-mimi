//! End-to-end integration tests for `suremimi-collector-server`:
//! - Script Memory Tags + Binary WS `8B "SA" + 23B/Δ` live delivery (`subscribe` & `subscribe_all`)
//! - Derived Tag Pipeline: `json_path` + `round_decimals`, `bit_index`, `value_map`,
//!   linear calibration (`100°C -> 212°F`), clamping, deadband filtering, Rhai expressions,
//!   in-place overrides, cycle rejection, and Historian WAL persistence.

use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use suremimi_collector_server::{
    build_router, decode_delta_batch, decode_string_delta_batch, CollectorState, DriverStatus,
    GanTunnelConfig, MimiStateStore, NodeIdentity, FRAME_TYPE_TAG_DELTA_BATCH,
    FRAME_TYPE_TAG_STRING_DELTA_BATCH,
};
use suremimi_core_types::{DataType, Quality, TagValue};
use suremimi_historian::{HistorianPipeline, HistorianPipelineConfig, MemorySink, WalConfig};
use suremimi_tag_engine::{TagEngine, TagRegistration};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;

struct TestHarness {
    addr: SocketAddr,
    state: CollectorState,
    tag_engine: Arc<TagEngine>,
    sink: Arc<MemorySink>,
    wal_dir: std::path::PathBuf,
    cleanup_on_drop: bool,
    _server_handle: tokio::task::JoinHandle<()>,
    _bridge_handle: tokio::task::JoinHandle<()>,
}

impl TestHarness {
    async fn start(label: &str) -> Self {
        Self::start_with_identity(label, NodeIdentity::default()).await
    }

    async fn start_with_identity(label: &str, identity: NodeIdentity) -> Self {
        let wal_dir = std::env::temp_dir().join(format!(
            "suremimi-collector-it-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&wal_dir);
        Self::start_in_dir(wal_dir, identity, true).await
    }

    async fn start_in_dir(
        wal_dir: std::path::PathBuf,
        mut identity: NodeIdentity,
        cleanup_on_drop: bool,
    ) -> Self {
        let tag_engine = Arc::new(TagEngine::with_capacity(128, 48));
        let mut reg = TagRegistration::simple("Plant/Paint/Oven/Zone1/ActTemp", DataType::F64);
        reg.history_enabled = true;
        tag_engine.register_tag(&reg).unwrap();

        let mut reg_json =
            TagRegistration::simple("Plant/Paint/Oven/Zone1/RawJson", DataType::Str);
        reg_json.history_enabled = false;
        tag_engine.register_tag(&reg_json).unwrap();

        let mut reg_word =
            TagRegistration::simple("Plant/Trim/Line1/Conveyor/StatusWord", DataType::I64);
        reg_word.history_enabled = true;
        tag_engine.register_tag(&reg_word).unwrap();

        let mut reg_state =
            TagRegistration::simple("Plant/Trim/Line1/Conveyor/ModeCode", DataType::I64);
        reg_state.history_enabled = true;
        tag_engine.register_tag(&reg_state).unwrap();

        let mut hist_cfg = HistorianPipelineConfig::new(WalConfig::new(wal_dir.clone()));
        hist_cfg.enable_sdt = false;
        hist_cfg.flush_interval_ms = 20;
        let sink = Arc::new(MemorySink::new());
        let (historian_raw, _replayed) =
            HistorianPipeline::start_with_memory_sink_replay(hist_cfg, sink.clone()).unwrap();
        let historian = Arc::new(historian_raw);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        identity.bind_addr = addr.to_string();

        let state_store = Arc::new(MimiStateStore::new(wal_dir.join("mimi-state.json")));
        let state = CollectorState::new(tag_engine.clone())
            .with_identity(identity)
            .with_historian(historian)
            .with_history_sink(sink.clone())
            .with_state_store(state_store)
            .with_driver_count(1);
        state.restore_persisted_state().unwrap();

        let bridge_handle = state.spawn_cov_bridge(128);
        let app = build_router(state.clone());

        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            addr,
            state,
            tag_engine,
            sink,
            wal_dir,
            cleanup_on_drop,
            _server_handle: server_handle,
            _bridge_handle: bridge_handle,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn ws_url(&self) -> String {
        format!("ws://{}/ws/v1/tags", self.addr)
    }
}

impl Drop for TestHarness {
    fn drop(&mut self) {
        self._server_handle.abort();
        if self.cleanup_on_drop {
            let _ = std::fs::remove_dir_all(&self.wal_dir);
        }
    }
}

async fn wait_for_tag_value(
    te: &TagEngine,
    path: &str,
    expected: &TagValue,
    timeout_ms: u64,
) -> Option<TagValue> {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if let Some(vtq) = te.read_by_path(path) {
            if &vtq.value == expected {
                return Some(vtq.value);
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return te.read_by_path(path).map(|v| v.value);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn memory_tags_crud_write_and_binary_ws_delivery() {
    let h = TestHarness::start("memory-tags").await;
    let http = Client::new();

    // 1. Connect Binary WS client using `subscribe_all` BEFORE declaring memory tag
    let (mut ws_stream, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_stream
        .send(WsMsg::Text(r#"{"op":"subscribe_all"}"#.into()))
        .await
        .unwrap();
    let ack = ws_stream.next().await.unwrap().unwrap();
    let ack_json: Value = serde_json::from_str(ack.to_text().unwrap()).unwrap();
    assert_eq!(ack_json["op"], "subscribed_all");

    // 2. Declare a Float64 memory tag dynamically at runtime
    let resp = http
        .post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": "Virtual/KPI/Oven/TempDelta",
            "data_type": "Float64",
            "initial_value": 0.0,
            "unit": "°C",
            "description": "Zone1 vs Zone2 temperature delta",
            "record_history": true,
            "sdt_deviation": 0.1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let created: Value = resp.json().await.unwrap();
    let mem_tag_id = created["tag_id"].as_u64().unwrap() as u32;
    assert_eq!(created["path"], "Virtual/KPI/Oven/TempDelta");
    assert_eq!(created["kind"], "memory");
    assert_eq!(created["value"], 0.0);

    // Drain initial binary WS delta emitted on creation
    let init_frame = tokio::time::timeout(Duration::from_secs(2), ws_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let init_deltas = decode_delta_batch(init_frame.into_data().as_ref()).unwrap();
    assert_eq!(init_deltas[0].tag_id.raw(), mem_tag_id);

    // 3. Single write -> check REST read & Binary WS live delta
    let wr = http
        .post(format!("{}/api/v1/memory-tags/write", h.base_url()))
        .json(&json!({
            "path": "Virtual/KPI/Oven/TempDelta",
            "value": 6.45,
            "quality": "Good"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(wr.status(), 200);
    let wr_body: Value = wr.json().await.unwrap();
    assert_eq!(wr_body["written"], 1);
    assert_eq!(wr_body["cov_emitted"], 1);

    let bin_msg = tokio::time::timeout(Duration::from_secs(2), ws_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let deltas = decode_delta_batch(bin_msg.into_data().as_ref()).unwrap();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].tag_id.raw(), mem_tag_id);
    assert_eq!(
        TagValue::from_scalar_bits(deltas[0].data_type, deltas[0].value_bits),
        TagValue::F64(6.45)
    );

    // 4. Verify listing & GET /api/v1/tags/{id} & ?kind=memory
    let mem_list: Value = http
        .get(format!("{}/api/v1/memory-tags", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mem_list["tags"].as_array().unwrap().len(), 1);
    assert_eq!(mem_list["tags"][0]["value"], 6.45);

    let by_id: Value = http
        .get(format!("{}/api/v1/tags/{mem_tag_id}", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(by_id["kind"], "memory");
    assert_eq!(by_id["value"], 6.45);
    assert_eq!(by_id["unit"], "°C");

    let filtered: Value = http
        .get(format!("{}/api/v1/tags?kind=memory", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(filtered["tags"].as_array().unwrap().len(), 1);

    // 5. Batch write (declare a second memory tag + batch update both)
    http.post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": "Virtual/KPI/Trim/AvgCurrent",
            "data_type": "Float64",
            "initial_value": 10.0,
            "unit": "A"
        }))
        .send()
        .await
        .unwrap();

    let batch_wr = http
        .post(format!("{}/api/v1/memory-tags/write", h.base_url()))
        .json(&json!({
            "writes": [
                { "path": "Virtual/KPI/Oven/TempDelta", "value": 7.25 },
                { "path": "Virtual/KPI/Trim/AvgCurrent", "value": 13.8 }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(batch_wr.status(), 200);
    let batch_body: Value = batch_wr.json().await.unwrap();
    assert_eq!(batch_body["written"], 2);

    // 6. Health & Metrics reflect memory tags
    let health: Value = http
        .get(format!("{}/health", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["memory_tag_count"], 2);
    assert_eq!(health["driver_count"], 1);
    assert!(health["historian"]["enabled"].as_bool().unwrap());

    // 7. Delete memory tag cleanly
    let del = http
        .delete(format!("{}/api/v1/memory-tags/{mem_tag_id}", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 200);
    let mem_after: Value = http
        .get(format!("{}/api/v1/memory-tags", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(mem_after["tags"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn derived_tag_pipeline_json_path_rounding_bit_valuemap_linear_rhai_and_cycles() {
    let h = TestHarness::start("derived-pipeline").await;
    let http = Client::new();

    // 1. JSON field extraction + round_decimals=2 (`188.4567` -> `188.46`) via `/api/v1/derived-tags`
    let r_json_temp = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "oven_json_temp_2dp",
            "source_path": "Plant/Paint/Oven/Zone1/RawJson",
            "target_path": "Virtual/Paint/Oven/Zone1/ParsedTemp",
            "alias": "JSON提取炉温(2位小数)",
            "unit": "°C",
            "json_path": "$.readings.temp",
            "round_decimals": 2,
            "record_history": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_json_temp.status(), 200);

    // 2. JSON array element extraction + `decimal_places` alias (`62.5432` -> `62.5`)
    let r_json_ch = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "oven_json_ch0_1dp",
            "source_path": "Plant/Paint/Oven/Zone1/RawJson",
            "target_path": "Virtual/Paint/Oven/Zone1/ValvePct",
            "json_path": "channels[0].value",
            "decimal_places": 1,
            "unit": "%"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_json_ch.status(), 200);

    // 3. Linear scaling (`100°C -> 212°F`), clamping (`clamp_max: 250.0`), deadband (`0.5`), via `/api/v1/tag-configs`
    let r_linear = http
        .post(format!("{}/api/v1/tag-configs", h.base_url()))
        .json(&json!({
            "id": "oven_z1_temp_f",
            "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
            "target_path": "Virtual/Paint/Oven/Zone1/ActTempF",
            "alias": "涂装1区华氏温度",
            "unit": "°F",
            "scale": 1.8,
            "offset": 32.0,
            "clamp_max": 250.0,
            "deadband": 0.5,
            "round_decimals": 2,
            "record_history": true,
            "sdt_deviation": 0.2
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_linear.status(), 200);

    // 4. Rounding raw PLC Float64 tag to 1 decimal place (`24.149` -> `24.1`)
    let r_round = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "oven_z1_temp_1dp",
            "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
            "target_path": "Virtual/Paint/Oven/Zone1/ActTemp1dp",
            "round_decimals": 1,
            "unit": "°C"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_round.status(), 200);

    // 5. Rhai expression threshold (`if x > 185.0 { 1 } else { 0 }`)
    let r_rhai = http
        .post(format!("{}/api/v1/tag-configs", h.base_url()))
        .json(&json!({
            "id": "oven_z1_overtemp_flag",
            "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
            "target_path": "Virtual/Paint/Oven/Zone1/OverTempFlag",
            "expression": "if x > 185.0 { 1 } else { 0 }"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_rhai.status(), 200);

    // 6. Bit extraction (`bit_index: 2` on PLC StatusWord)
    let r_bit = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "conveyor_bit2_fault",
            "source_path": "Plant/Trim/Line1/Conveyor/StatusWord",
            "target_path": "Virtual/Trim/Line1/Conveyor/DriveFaultBit",
            "bit_index": 2
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_bit.status(), 200);

    // 7. Discrete `value_map` lookup (`0->IDLE, 1->RUNNING, 2->FAULT`)
    let r_map = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "conveyor_mode_label",
            "source_path": "Plant/Trim/Line1/Conveyor/ModeCode",
            "target_path": "Virtual/Trim/Line1/Conveyor/ModeLabel",
            "value_map": { "0": "IDLE", "1": "RUNNING", "2": "FAULT" }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_map.status(), 200);

    // 8. In-place override (no target_path -> attaches alias & unit directly onto ActTemp)
    let r_inplace = http
        .post(format!("{}/api/v1/tag-configs", h.base_url()))
        .json(&json!({
            "id": "oven_z1_meta",
            "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
            "alias": "涂装烘房1区实测温度",
            "unit": "°C",
            "record_history": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_inplace.status(), 200);

    // --- Trigger source updates and verify live derived outputs! ---

    // A. Write JSON payload string tag
    let json_id = h.tag_engine.lookup("Plant/Paint/Oven/Zone1/RawJson").unwrap();
    h.tag_engine
        .write_value(
            json_id,
            &TagValue::Str(Arc::from(
                r#"{"device":"OVEN1","readings":{"temp":188.4567,"ok":true},"channels":[{"value":62.5432}]}"#,
            )),
            1_000_000,
            Quality::GOOD,
        )
        .unwrap();

    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/ParsedTemp",
            &TagValue::F64(188.46),
            1000
        )
        .await,
        Some(TagValue::F64(188.46))
    );
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/ValvePct",
            &TagValue::F64(62.5),
            1000
        )
        .await,
        Some(TagValue::F64(62.5))
    );

    // B. Write 100.0°C -> linear 212.0°F, Rhai 0, 1dp 100.0
    let temp_id = h.tag_engine.lookup("Plant/Paint/Oven/Zone1/ActTemp").unwrap();
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(100.0), 2_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/ActTempF",
            &TagValue::F64(212.0),
            1000
        )
        .await,
        Some(TagValue::F64(212.0))
    );
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/OverTempFlag",
            &TagValue::I64(0),
            1000
        )
        .await,
        Some(TagValue::I64(0))
    );

    // C. Write 100.1°C -> 212.18°F (delta 0.18 < deadband 0.5) -> ActTempF stays 212.0!
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(100.1), 3_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(
        h.tag_engine
            .read_by_path("Virtual/Paint/Oven/Zone1/ActTempF")
            .unwrap()
            .value,
        TagValue::F64(212.0)
    );

    // D. Write 24.149°C -> 1dp rounds to 24.1!
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(24.149), 4_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/ActTemp1dp",
            &TagValue::F64(24.1),
            1000
        )
        .await,
        Some(TagValue::F64(24.1))
    );

    // E. Write 200.0°C -> linear 392.0°F clamped to 250.0°F, Rhai -> 1!
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(200.0), 5_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/ActTempF",
            &TagValue::F64(250.0),
            1000
        )
        .await,
        Some(TagValue::F64(250.0))
    );
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Paint/Oven/Zone1/OverTempFlag",
            &TagValue::I64(1),
            1000
        )
        .await,
        Some(TagValue::I64(1))
    );

    // F. StatusWord bit 2 extraction
    let word_id = h
        .tag_engine
        .lookup("Plant/Trim/Line1/Conveyor/StatusWord")
        .unwrap();
    h.tag_engine
        .write_value(word_id, &TagValue::I64(0b0101), 6_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Trim/Line1/Conveyor/DriveFaultBit",
            &TagValue::Bool(true),
            1000
        )
        .await,
        Some(TagValue::Bool(true))
    );
    h.tag_engine
        .write_value(word_id, &TagValue::I64(0b0001), 7_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Trim/Line1/Conveyor/DriveFaultBit",
            &TagValue::Bool(false),
            1000
        )
        .await,
        Some(TagValue::Bool(false))
    );

    // G. Discrete value_map lookup
    let mode_id = h
        .tag_engine
        .lookup("Plant/Trim/Line1/Conveyor/ModeCode")
        .unwrap();
    h.tag_engine
        .write_value(mode_id, &TagValue::I64(2), 8_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(
            &h.tag_engine,
            "Virtual/Trim/Line1/Conveyor/ModeLabel",
            &TagValue::Str(Arc::from("FAULT")),
            1000
        )
        .await,
        Some(TagValue::Str(Arc::from("FAULT")))
    );

    // H. Cycle guard rejects cyclic rule (`ActTempF -> ActTemp`)
    let r_cycle = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "bad_cycle",
            "source_path": "Virtual/Paint/Oven/Zone1/ActTempF",
            "target_path": "Plant/Paint/Oven/Zone1/ActTemp"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_cycle.status(), 400);

    // I. Verify in-place override alias/unit shows up on GET /api/v1/tags/{id}
    let temp_meta: Value = http
        .get(format!("{}/api/v1/tags/{}", h.base_url(), temp_id.raw()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(temp_meta["alias"], "涂装烘房1区实测温度");
    assert_eq!(temp_meta["unit"], "°C");

    // J. Verify GET /api/v1/tag-configs and GET /api/v1/derived-tags return execution stats
    let cfgs: Value = http
        .get(format!("{}/api/v1/tag-configs", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let linear_stat = cfgs["configs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == "oven_z1_temp_f")
        .unwrap();
    assert!(linear_stat["eval_count"].as_u64().unwrap() >= 2);
    assert!(linear_stat["filtered_count"].as_u64().unwrap() >= 1);

    // K. Verify Historian WAL archived derived points
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        h.sink
            .snapshot()
            .iter()
            .any(|p| p.tag_path == "Virtual/Paint/Oven/Zone1/ParsedTemp"),
        "expected derived JSON-extracted tag to be archived by Historian"
    );

    // L. Delete rule cleanly
    let del = http
        .delete(format!("{}/api/v1/tag-configs/oven_z1_temp_f", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 200);
}

#[tokio::test]
async fn unified_single_endpoint_subscribes_device_memory_and_derived_tags() {
    let identity = NodeIdentity {
        instance_id: "mimi-paint-02".to_string(),
        display_name: "涂装车间2号边缘数采".to_string(),
        role: "SURE_MIMI".to_string(),
        site: "Plant-East".to_string(),
        workshop: "PaintShop-B".to_string(),
        bind_addr: String::new(),
        core_url: None,
    };
    let h = TestHarness::start_with_identity("unified-single-ws", identity).await;
    let http = Client::new();

    // Start a tiny mock SureCore Control Plane endpoint to verify resilient heartbeat delivery.
    let (hb_tx, mut hb_rx) = tokio::sync::mpsc::channel::<Value>(8);
    let mock_core_app = axum::Router::new().route(
        "/api/v1/platform/instances/heartbeat",
        axum::routing::post({
            let hb_tx = hb_tx.clone();
            move |axum::Json(payload): axum::Json<Value>| {
                let hb_tx = hb_tx.clone();
                async move {
                    let _ = hb_tx.send(payload).await;
                    axum::http::StatusCode::OK
                }
            }
        }),
    );
    let core_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let core_addr = core_listener.local_addr().unwrap();
    let mock_core_handle = tokio::spawn(async move {
        let _ = axum::serve(core_listener, mock_core_app).await;
    });
    let hb_handle = h.state.spawn_core_heartbeat(
        format!("http://{core_addr}"),
        Duration::from_millis(80),
    );

    let device_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let device_json_path = "Plant/Paint/Oven/Zone1/RawJson";
    let memory_path = "Virtual/Mem/Kpi";
    let derived_path = "Virtual/Derived/TempRounded";
    let device_tag_id = h.tag_engine.lookup(device_path).unwrap().raw();

    // 1. Open ONE `/ws/v1/tags` socket subscribing to ALL 3 kinds BEFORE memory & derived tags exist!
    let (mut ws_single, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_single
        .send(WsMsg::Text(
            json!({
                "op": "subscribe",
                "paths": [device_path, memory_path, derived_path]
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let ack_msg = ws_single.next().await.unwrap().unwrap();
    let ack_json: Value = serde_json::from_str(ack_msg.to_text().unwrap()).unwrap();
    assert_eq!(ack_json["op"], "subscribed");
    assert_eq!(ack_json["tag_ids"], json!([device_tag_id]));
    assert_eq!(
        ack_json["pending_paths"],
        json!([memory_path, derived_path])
    );

    // 1b. Open a second socket using wildcard prefix patterns (`Plant/Paint/*`, `Virtual/*`).
    let (mut ws_wild, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_wild
        .send(WsMsg::Text(
            json!({
                "op": "subscribe",
                "paths": ["Plant/Paint/*", "Virtual/*"]
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let wc_ack_msg = ws_wild.next().await.unwrap().unwrap();
    let wc_ack_json: Value = serde_json::from_str(wc_ack_msg.to_text().unwrap()).unwrap();
    assert_eq!(wc_ack_json["op"], "subscribed");
    assert_eq!(wc_ack_json["patterns"], json!(["Plant/Paint/*", "Virtual/*"]));

    // 2. Test `POST /api/v1/derived-tags/preview` dry-run BEFORE saving the rule
    let preview_resp: Value = http
        .post(format!("{}/api/v1/derived-tags/preview", h.base_url()))
        .json(&json!({
            "sample_value": r#"{"readings":{"temp":188.4567}}"#,
            "json_path": "$.readings.temp",
            "round_decimals": 2,
            "unit": "°C",
            "alias": "烘房1区JSON温度"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preview_resp["ok"], true);
    assert_eq!(preview_resp["output_value"], 188.46);
    assert_eq!(preview_resp["unit"], "°C");
    assert_eq!(preview_resp["alias"], "烘房1区JSON温度");
    assert_eq!(preview_resp["stages"].as_array().unwrap().len(), 2);

    // 3. Dynamically register memory tag & derived tag WHILE the single WS connection is already open!
    let mem_created: Value = http
        .post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": memory_path,
            "data_type": "Float64",
            "initial_value": 12.5,
            "alias": "涂装能效KPI",
            "unit": "kWh",
            "description": "Dynamic script KPI",
            "record_history": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let memory_tag_id = mem_created["tag_id"].as_u64().unwrap() as u32;
    assert_eq!(mem_created["kind"], "memory");

    let der_created: Value = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "unified_json_temp_2dp",
            "source_path": device_json_path,
            "target_path": derived_path,
            "alias": "烘房1区JSON温度",
            "unit": "°C",
            "json_path": "$.readings.temp",
            "round_decimals": 2,
            "record_history": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let derived_tag_id = der_created["target_tag_id"].as_u64().unwrap() as u32;

    // 4. Trigger live updates across ALL 3 kinds:
    //    (a) device tag update -> 185.75
    //    (b) device JSON tag update -> triggers derived tag (JSON extract + round_decimals=2 -> 188.46)
    //    (c) memory tag write -> 93.25
    let device_tid = h.tag_engine.lookup(device_path).unwrap();
    let json_tid = h.tag_engine.lookup(device_json_path).unwrap();
    h.tag_engine
        .write_value(device_tid, &TagValue::F64(185.75), 10_000_000, Quality::GOOD)
        .unwrap();
    h.tag_engine
        .write_value(
            json_tid,
            &TagValue::Str(Arc::from(r#"{"device":"OVEN1","readings":{"temp":188.4567}}"#)),
            20_000_000,
            Quality::GOOD,
        )
        .unwrap();

    let mem_wr = http
        .post(format!("{}/api/v1/memory-tags/write", h.base_url()))
        .json(&json!({
            "path": memory_path,
            "value": 93.25,
            "quality": "Good"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(mem_wr.status(), 200);

    // 5. Collect binary delta frames on the SINGLE `/ws/v1/tags` socket and verify ALL 3 kinds arrived!
    let mut single_seen: HashMap<u32, Vec<TagValue>> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        let got_device = single_seen
            .get(&device_tag_id)
            .map(|v| v.contains(&TagValue::F64(185.75)))
            .unwrap_or(false);
        let got_memory = single_seen
            .get(&memory_tag_id)
            .map(|v| v.contains(&TagValue::F64(93.25)))
            .unwrap_or(false);
        let got_derived = single_seen
            .get(&derived_tag_id)
            .map(|v| v.contains(&TagValue::F64(188.46)))
            .unwrap_or(false);
        if got_device && got_memory && got_derived {
            break;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(Ok(msg))) = tokio::time::timeout(remaining, ws_single.next()).await {
            if msg.is_binary() {
                let deltas = decode_delta_batch(msg.into_data().as_ref()).unwrap();
                for d in deltas {
                    single_seen
                        .entry(d.tag_id.raw())
                        .or_default()
                        .push(TagValue::from_scalar_bits(d.data_type, d.value_bits));
                }
            }
        }
    }

    assert!(
        single_seen
            .get(&device_tag_id)
            .map(|v| v.contains(&TagValue::F64(185.75)))
            .unwrap_or(false),
        "single WS missed device tag delta: {single_seen:?}"
    );
    assert!(
        single_seen
            .get(&memory_tag_id)
            .map(|v| v.contains(&TagValue::F64(12.5)) && v.contains(&TagValue::F64(93.25)))
            .unwrap_or(false),
        "single WS missed late-bound memory tag deltas: {single_seen:?}"
    );
    assert!(
        single_seen
            .get(&derived_tag_id)
            .map(|v| v.contains(&TagValue::F64(188.46)))
            .unwrap_or(false),
        "single WS missed late-bound derived tag delta: {single_seen:?}"
    );

    // 5b. Verify the wildcard socket (`Plant/Paint/*` + `Virtual/*`) also received ALL 3 kinds!
    let mut wc_seen: HashMap<u32, Vec<TagValue>> = HashMap::new();
    let wc_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < wc_deadline {
        let ok_dev = wc_seen
            .get(&device_tag_id)
            .map(|v| v.contains(&TagValue::F64(185.75)))
            .unwrap_or(false);
        let ok_mem = wc_seen
            .get(&memory_tag_id)
            .map(|v| v.contains(&TagValue::F64(93.25)))
            .unwrap_or(false);
        let ok_der = wc_seen
            .get(&derived_tag_id)
            .map(|v| v.contains(&TagValue::F64(188.46)))
            .unwrap_or(false);
        if ok_dev && ok_mem && ok_der {
            break;
        }
        let remaining = wc_deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(Ok(msg))) = tokio::time::timeout(remaining, ws_wild.next()).await {
            if msg.is_binary() {
                let raw = msg.into_data();
                if raw.len() >= 4 && raw[3] == FRAME_TYPE_TAG_STRING_DELTA_BATCH {
                    for s in decode_string_delta_batch(raw.as_ref()).unwrap() {
                        wc_seen
                            .entry(s.tag_id.raw())
                            .or_default()
                            .push(TagValue::Str(s.value));
                    }
                } else {
                    for d in decode_delta_batch(raw.as_ref()).unwrap() {
                        wc_seen
                            .entry(d.tag_id.raw())
                            .or_default()
                            .push(TagValue::from_scalar_bits(d.data_type, d.value_bits));
                    }
                }
            }
        }
    }
    assert!(wc_seen.get(&device_tag_id).unwrap().contains(&TagValue::F64(185.75)));
    assert!(wc_seen.get(&memory_tag_id).unwrap().contains(&TagValue::F64(93.25)));
    assert!(wc_seen.get(&derived_tag_id).unwrap().contains(&TagValue::F64(188.46)));

    // 6. Verify `GET /api/v1/tags` returns kind, instance_id, unit, alias, value, quality uniformly for ALL 3 kinds
    let all_tags: Value = http
        .get(format!("{}/api/v1/tags?limit=50", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tag_arr = all_tags["tags"].as_array().unwrap();
    let find_tag = |p: &str| tag_arr.iter().find(|t| t["path"] == p).unwrap();

    let dev_entry = find_tag(device_path);
    assert_eq!(dev_entry["kind"], "device");
    assert_eq!(dev_entry["instance_id"], "mimi-paint-02");
    assert_eq!(dev_entry["value"], 185.75);

    let mem_entry = find_tag(memory_path);
    assert_eq!(mem_entry["kind"], "memory");
    assert_eq!(mem_entry["instance_id"], "mimi-paint-02");
    assert_eq!(mem_entry["alias"], "涂装能效KPI");
    assert_eq!(mem_entry["unit"], "kWh");
    assert_eq!(mem_entry["value"], 93.25);

    let der_entry = find_tag(derived_path);
    assert_eq!(der_entry["kind"], "derived");
    assert_eq!(der_entry["instance_id"], "mimi-paint-02");
    assert_eq!(der_entry["alias"], "烘房1区JSON温度");
    assert_eq!(der_entry["unit"], "°C");
    assert_eq!(der_entry["value"], 188.46);

    // 7. Verify `POST /api/v1/tags/read` reads ALL 3 kinds identically
    let read_res: Value = http
        .post(format!("{}/api/v1/tags/read", h.base_url()))
        .json(&json!({ "paths": [device_path, memory_path, derived_path] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let snaps = read_res.as_array().unwrap();
    assert_eq!(snaps.len(), 3);
    assert_eq!(snaps[0]["kind"], "device");
    assert_eq!(snaps[0]["instance_id"], "mimi-paint-02");
    assert_eq!(snaps[0]["vtq"]["value"], 185.75);
    assert_eq!(snaps[1]["kind"], "memory");
    assert_eq!(snaps[1]["alias"], "涂装能效KPI");
    assert_eq!(snaps[1]["vtq"]["value"], 93.25);
    assert_eq!(snaps[2]["kind"], "derived");
    assert_eq!(snaps[2]["alias"], "烘房1区JSON温度");
    assert_eq!(snaps[2]["vtq"]["value"], 188.46);

    // 8. Verify `GET /api/v1/instance` & enriched `GET /health`
    tokio::time::sleep(Duration::from_millis(60)).await;
    let inst: Value = http
        .get(format!("{}/api/v1/instance", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inst["instance_id"], "mimi-paint-02");
    assert_eq!(inst["display_name"], "涂装车间2号边缘数采");
    assert_eq!(inst["role"], "SURE_MIMI");
    assert_eq!(inst["site"], "Plant-East");
    assert_eq!(inst["workshop"], "PaintShop-B");
    assert_eq!(inst["bind_addr"], h.addr.to_string());
    assert_eq!(inst["ws_endpoint"], "/ws/v1/tags");
    assert_eq!(inst["tags_endpoint"], "/api/v1/tags");
    assert_eq!(inst["device_tag_count"], 4);
    assert_eq!(inst["memory_tag_count"], 1);
    assert_eq!(inst["derived_tag_count"], 1);
    assert!(inst["historian_records_saved"].as_u64().unwrap() >= 1);
    assert!(inst["uptime_secs"].is_u64());

    let health: Value = http
        .get(format!("{}/health", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["instance_id"], "mimi-paint-02");
    assert_eq!(health["role"], "SURE_MIMI");
    assert_eq!(health["site"], "Plant-East");
    assert_eq!(health["workshop"], "PaintShop-B");
    assert_eq!(health["ws_endpoint"], "/ws/v1/tags");
    assert_eq!(health["tags_endpoint"], "/api/v1/tags");

    // 9. Verify Control-Plane Heartbeat reached mock SureCore endpoint with exact camelCase contract
    let hb_payload = tokio::time::timeout(Duration::from_secs(2), hb_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hb_payload["instanceId"], "mimi-paint-02");
    assert_eq!(hb_payload["nodeType"], "SURE_MIMI");
    assert_eq!(hb_payload["displayName"], "涂装车间2号边缘数采");
    assert_eq!(hb_payload["endpointUrl"], format!("http://{}", h.addr));
    assert_eq!(hb_payload["site"], "Plant-East");
    assert_eq!(hb_payload["workshop"], "PaintShop-B");
    assert_eq!(hb_payload["status"], "ONLINE");
    assert_eq!(hb_payload["metadata"]["wsEndpoint"], "/ws/v1/tags");

    hb_handle.abort();
    mock_core_handle.abort();
}

#[tokio::test]
async fn state_persistence_survives_fresh_collector_reload() {
    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-collector-it-persist-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    let http = Client::new();

    // Run 1: declare memory tags, write values, create derived rules, delete one memory tag.
    {
        let h1 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), false).await;

        let r_m1 = http
            .post(format!("{}/api/v1/memory-tags", h1.base_url()))
            .json(&json!({
                "path": "Virtual/Persist/ShiftTarget",
                "data_type": "Int64",
                "initial_value": 100,
                "alias": "班次目标",
                "unit": "pcs",
                "description": "Persisted shift target",
                "record_history": true
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r_m1.status(), 200);

        let r_m2 = http
            .post(format!("{}/api/v1/memory-tags", h1.base_url()))
            .json(&json!({
                "path": "Virtual/Persist/TempDeleted",
                "data_type": "Float64",
                "initial_value": 1.23
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r_m2.status(), 200);

        // Update ShiftTarget value -> must persist latest value 425
        let r_wr = http
            .post(format!("{}/api/v1/memory-tags/write", h1.base_url()))
            .json(&json!({
                "path": "Virtual/Persist/ShiftTarget",
                "value": 425,
                "quality": "Good"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r_wr.status(), 200);

        // Delete TempDeleted -> must NOT reappear on reload
        let r_del = http
            .delete(format!(
                "{}/api/v1/memory-tags/Virtual%2FPersist%2FTempDeleted",
                h1.base_url()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(r_del.status(), 200);

        // Upsert derived rule on device tag ActTemp -> ActTempF
        let r_der = http
            .post(format!("{}/api/v1/derived-tags", h1.base_url()))
            .json(&json!({
                "id": "persist_temp_f",
                "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
                "target_path": "Virtual/Persist/ActTempF",
                "alias": "华氏温度",
                "unit": "°F",
                "scale": 1.8,
                "offset": 32.0,
                "round_decimals": 1,
                "record_history": true
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r_der.status(), 200);

        // Verify state file exists on disk with zero leftover .tmp file
        assert!(wal_dir.join("mimi-state.json").exists());
        assert!(!wal_dir.join("mimi-state.json.tmp").exists());
    }

    // Run 2: completely fresh TagEngine + CollectorState loading the same wal_dir
    {
        let h2 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), true).await;

        let mem_list: Value = http
            .get(format!("{}/api/v1/memory-tags", h2.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let mem_tags = mem_list["tags"].as_array().unwrap();
        assert_eq!(mem_tags.len(), 1);
        assert_eq!(mem_tags[0]["path"], "Virtual/Persist/ShiftTarget");
        assert_eq!(mem_tags[0]["value"], 425);
        assert_eq!(mem_tags[0]["alias"], "班次目标");
        assert_eq!(mem_tags[0]["unit"], "pcs");

        let der_list: Value = http
            .get(format!("{}/api/v1/derived-tags", h2.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rules = der_list["derived_tags"].as_array().unwrap();
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0]["id"], "persist_temp_f");

        // Trigger source tag write after restart -> persisted derived rule MUST evaluate live!
        let temp_id = h2
            .tag_engine
            .lookup("Plant/Paint/Oven/Zone1/ActTemp")
            .unwrap();
        h2.tag_engine
            .write_value(temp_id, &TagValue::F64(100.0), 9_000_000, Quality::GOOD)
            .unwrap();
        assert_eq!(
            wait_for_tag_value(
                &h2.tag_engine,
                "Virtual/Persist/ActTempF",
                &TagValue::F64(212.0),
                1000
            )
            .await,
            Some(TagValue::F64(212.0))
        );
    }
}

#[tokio::test]
async fn historian_query_api_and_wal_replay_across_restart() {
    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-collector-it-hist-query-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    let http = Client::new();
    let tag_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let base_ms: i64 = 1_730_000_000_000;

    // Run 1: write 4 timestamped points and verify live GET /api/v1/historian/query
    {
        let h1 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), false).await;
        let tid = h1.tag_engine.lookup(tag_path).unwrap();
        for i in 0..4i64 {
            let ts_ns = (base_ms + i * 1_000) * 1_000_000;
            h1.tag_engine
                .write_value(tid, &TagValue::F64(180.0 + i as f64), ts_ns, Quality::GOOD)
                .unwrap();
        }
        // Wait for COV bridge + Historian WAL flush to drain into MemorySink
        tokio::time::sleep(Duration::from_millis(120)).await;
        h1.state
            .active_historian()
            .unwrap()
            .wait_until_drained(Duration::from_secs(2))
            .await
            .unwrap();

        let q_all: Value = http
            .get(format!(
                "{}/api/v1/historian/query?tagPath={tag_path}&limit=100",
                h1.base_url()
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(q_all["tagPath"], tag_path);
        assert_eq!(q_all["tagId"], tid.raw());
        assert_eq!(q_all["count"], 4);
        assert_eq!(q_all["points"][0]["timestampMs"], base_ms);
        assert_eq!(q_all["points"][0]["value"], 180.0);
        assert_eq!(q_all["points"][0]["quality"], "Good");
        assert_eq!(q_all["points"][3]["value"], 183.0);

        // Verify `?tag=` alias and time-range window `[base_ms + 1000, base_ms + 2000]`
        let q_range: Value = http
            .get(format!(
                "{}/api/v1/historian/query?tag={tag_path}&fromMs={}&toMs={}&limit=10",
                h1.base_url(),
                base_ms + 1_000,
                base_ms + 2_000
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(q_range["count"], 2);
        assert_eq!(q_range["points"][0]["value"], 181.0);
        assert_eq!(q_range["points"][1]["value"], 182.0);
    }

    // Run 2: fresh CollectorState + MemorySink replays WAL segments on startup -> history remains queryable!
    {
        let h2 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), true).await;
        let q_replayed: Value = http
            .get(format!(
                "{}/api/v1/historian/query?tagPath={tag_path}&limit=100",
                h2.base_url()
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(q_replayed["count"], 4);
        assert_eq!(q_replayed["points"][0]["value"], 180.0);
        assert_eq!(q_replayed["points"][3]["value"], 183.0);
    }
}

#[tokio::test]
async fn sync_apply_and_status_persists_applied_revisions() {
    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-collector-it-sync-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    let http = Client::new();

    // Run 1: dryRun does not persist; real apply persists across restart!
    {
        let h1 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), false).await;

        let dry: Value = http
            .post(format!("{}/api/v1/sync/apply", h1.base_url()))
            .json(&json!({
                "syncId": "sync-dry-001",
                "scope": "tags",
                "manifestRevision": "rev-001",
                "dryRun": true,
                "snapshot": {
                    "memoryTags": [
                        { "path": "Virtual/Sync/ShouldNotPersistOnDryRun", "data_type": "Float64", "initial_value": 1.0 }
                    ]
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dry["ok"], true);
        assert_eq!(dry["instanceId"], "mimi-edge-01");
        assert_eq!(dry["scope"], "tags");
        assert_eq!(dry["appliedRevision"], "rev-001");
        assert_eq!(dry["dryRun"], true);

        // Status must remain empty after dryRun
        let st_dry: Value = http
            .get(format!("{}/api/v1/sync/status", h1.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(st_dry["appliedRevisions"].as_object().unwrap().is_empty());

        // Real apply
        let applied: Value = http
            .post(format!("{}/api/v1/sync/apply", h1.base_url()))
            .json(&json!({
                "syncId": "sync-real-002",
                "scope": "tags",
                "manifestRevision": "rev-002",
                "dryRun": false,
                "snapshot": {
                    "memoryTags": [
                        { "path": "Virtual/Sync/AppliedKpi", "data_type": "Float64", "initial_value": 88.5, "unit": "%" }
                    ]
                }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(applied["ok"], true);
        assert_eq!(applied["applied"], true);
        assert_eq!(applied["status"], "applied");
        assert_eq!(applied["instanceId"], "mimi-edge-01");
        assert_eq!(applied["scope"], "tags");
        assert_eq!(applied["appliedRevision"], "rev-002");
        assert_eq!(applied["dryRun"], false);
        assert!(applied["message"].as_str().unwrap().contains("tags"));

        // Unsupported control-plane scopes (e.g. IAM_POLICY / NOTIFY_RULES) must explicitly
        // return `unsupported_scope` with `applied: false` and NOT be recorded as applied.
        for bad_scope in ["IAM_POLICY", "NOTIFY_RULES"] {
            let resp: Value = http
                .post(format!("{}/api/v1/sync/apply", h1.base_url()))
                .json(&json!({
                    "syncId": format!("sync-unsup-{bad_scope}"),
                    "scope": bad_scope,
                    "manifestRevision": "rev-999",
                    "dryRun": false,
                    "snapshot": { "rules": [] }
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(resp["ok"], true);
            assert_eq!(resp["applied"], false);
            assert_eq!(resp["status"], "unsupported_scope");
            assert!(resp["reason"]
                .as_str()
                .unwrap_or("")
                .contains(bad_scope));
        }

        let st_after: Value = http
            .get(format!("{}/api/v1/sync/status", h1.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let revs = st_after["appliedRevisions"].as_object().unwrap();
        assert!(revs.contains_key("tags"));
        assert!(!revs.contains_key("IAM_POLICY"));
        assert!(!revs.contains_key("NOTIFY_RULES"));
    }

    // Run 2: reload from mimi-state.json and verify appliedRevisions & synced memory tag survived!
    {
        let h2 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), true).await;
        let status: Value = http
            .get(format!("{}/api/v1/sync/status", h2.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(status["instanceId"], "mimi-edge-01");
        assert_eq!(
            status["appliedRevisions"]["tags"]["manifestRevision"],
            "rev-002"
        );
        assert_eq!(
            status["appliedRevisions"]["tags"]["syncId"],
            "sync-real-002"
        );
        assert_eq!(
            h2.tag_engine
                .read_by_path("Virtual/Sync/AppliedKpi")
                .unwrap()
                .value,
            TagValue::F64(88.5)
        );
    }
}

#[tokio::test]
async fn tags_write_updates_device_and_memory_tags_triggers_derived_and_ws() {
    let h = TestHarness::start("tags-write").await;
    let http = Client::new();

    let device_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let derived_path = "Virtual/WriteTest/ActTempF";
    let memory_path = "Virtual/WriteTest/OperatorSetpoint";

    // Declare memory tag and derived rule on device tag
    let mem_res: Value = http
        .post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": memory_path,
            "data_type": "Float64",
            "initial_value": 180.0,
            "unit": "°C"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mem_tag_id = mem_res["tag_id"].as_u64().unwrap() as u32;

    let der_res: Value = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "write_test_temp_f",
            "source_path": device_path,
            "target_path": derived_path,
            "scale": 1.8,
            "offset": 32.0,
            "round_decimals": 1,
            "unit": "°F"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let der_tag_id = der_res["target_tag_id"].as_u64().unwrap() as u32;
    let dev_tag_id = h.tag_engine.lookup(device_path).unwrap().raw();

    // Open Binary WS subscribing to device, derived, and memory tags
    let (mut ws_stream, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_stream
        .send(WsMsg::Text(
            json!({
                "op": "subscribe",
                "paths": [device_path, derived_path, memory_path]
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _ack = ws_stream.next().await.unwrap().unwrap();

    // 1. POST /api/v1/tags/write on device tag (100.0°C -> triggers derived 212.0°F + WS!)
    let wr_dev = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({
            "path": device_path,
            "value": 100.0,
            "quality": "Good"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(wr_dev.status(), 200);
    let wr_dev_json: Value = wr_dev.json().await.unwrap();
    assert_eq!(wr_dev_json["ok"], true);
    assert_eq!(wr_dev_json["kind"], "device");
    assert_eq!(wr_dev_json["cov_emitted"], true);

    // 2. POST /api/v1/tags/write on memory tag (195.5°C -> triggers WS!)
    let wr_mem = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({
            "path": memory_path,
            "value": 195.5
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(wr_mem.status(), 200);
    let wr_mem_json: Value = wr_mem.json().await.unwrap();
    assert_eq!(wr_mem_json["ok"], true);
    assert_eq!(wr_mem_json["kind"], "memory");

    // 3. Collect binary deltas on WS and verify device, derived, AND memory updates all arrived
    let mut seen: HashMap<u32, Vec<TagValue>> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        let has_dev = seen
            .get(&dev_tag_id)
            .map(|v| v.contains(&TagValue::F64(100.0)))
            .unwrap_or(false);
        let has_der = seen
            .get(&der_tag_id)
            .map(|v| v.contains(&TagValue::F64(212.0)))
            .unwrap_or(false);
        let has_mem = seen
            .get(&mem_tag_id)
            .map(|v| v.contains(&TagValue::F64(195.5)))
            .unwrap_or(false);
        if has_dev && has_der && has_mem {
            break;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, ws_stream.next()).await {
            if msg.is_binary() {
                for d in decode_delta_batch(msg.into_data().as_ref()).unwrap() {
                    seen.entry(d.tag_id.raw())
                        .or_default()
                        .push(TagValue::from_scalar_bits(d.data_type, d.value_bits));
                }
            }
        }
    }

    assert!(seen.get(&dev_tag_id).unwrap().contains(&TagValue::F64(100.0)));
    assert!(seen.get(&der_tag_id).unwrap().contains(&TagValue::F64(212.0)));
    assert!(seen.get(&mem_tag_id).unwrap().contains(&TagValue::F64(195.5)));
}

#[tokio::test]
async fn core_heartbeat_matches_surecore_camel_case_contract_and_drivers_api() {
    let identity = NodeIdentity {
        instance_id: "mimi-weld-03".to_string(),
        display_name: "焊装3号线边缘数采".to_string(),
        role: "SURE_MIMI".to_string(),
        site: "Plant-North".to_string(),
        workshop: "WeldShop-L3".to_string(),
        bind_addr: String::new(),
        core_url: None,
    };
    let h = TestHarness::start_with_identity("core-hb-contract", identity).await;
    let http = Client::new();

    // Register two southbound drivers to verify GET /api/v1/drivers + driverCount in heartbeat
    h.state.upsert_driver_status(DriverStatus {
        id: "OPCUA_WELD_01".to_string(),
        name: "OPCUA_WELD_01".to_string(),
        protocol: "opc_ua".to_string(),
        endpoint: "opc.tcp://127.0.0.1:4840".to_string(),
        tag_count: 12,
        connected: true,
        polls: 42,
        last_error: None,
        last_poll_ms: Some(1_730_000_000_000),
    });
    h.state.upsert_driver_status(DriverStatus {
        id: "MODBUS_PWR_01".to_string(),
        name: "MODBUS_PWR_01".to_string(),
        protocol: "modbus_tcp".to_string(),
        endpoint: "modbus://127.0.0.1:502".to_string(),
        tag_count: 4,
        connected: false,
        polls: 0,
        last_error: Some("connection refused".to_string()),
        last_poll_ms: None,
    });

    let drivers_resp: Value = http
        .get(format!("{}/api/v1/drivers", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let drivers = drivers_resp["drivers"].as_array().unwrap();
    assert_eq!(drivers.len(), 2);
    assert_eq!(drivers[0]["id"], "MODBUS_PWR_01");
    assert_eq!(drivers[0]["connected"], false);
    assert_eq!(drivers[0]["lastError"], "connection refused");
    assert_eq!(drivers[1]["id"], "OPCUA_WELD_01");
    assert_eq!(drivers[1]["connected"], true);
    assert_eq!(drivers[1]["polls"], 42);
    assert_eq!(drivers[1]["lastPollMs"], 1_730_000_000_000i64);

    // Start mock SureCore heartbeat receiver
    let (hb_tx, mut hb_rx) = tokio::sync::mpsc::channel::<Value>(4);
    let mock_core = axum::Router::new().route(
        "/api/v1/platform/instances/heartbeat",
        axum::routing::post({
            let hb_tx = hb_tx.clone();
            move |axum::Json(payload): axum::Json<Value>| {
                let hb_tx = hb_tx.clone();
                async move {
                    let _ = hb_tx.send(payload).await;
                    axum::http::StatusCode::OK
                }
            }
        }),
    );
    let core_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let core_addr = core_listener.local_addr().unwrap();
    let core_handle = tokio::spawn(async move {
        let _ = axum::serve(core_listener, mock_core).await;
    });

    let hb_handle = h
        .state
        .spawn_core_heartbeat(format!("http://{core_addr}"), Duration::from_millis(60));

    let payload = tokio::time::timeout(Duration::from_secs(2), hb_rx.recv())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(payload["instanceId"], "mimi-weld-03");
    assert_eq!(payload["nodeType"], "SURE_MIMI");
    assert_eq!(payload["displayName"], "焊装3号线边缘数采");
    assert_eq!(payload["endpointUrl"], format!("http://{}", h.addr));
    assert_eq!(payload["site"], "Plant-North");
    assert_eq!(payload["workshop"], "WeldShop-L3");
    assert_eq!(payload["appVersion"], env!("CARGO_PKG_VERSION"));
    assert_eq!(payload["status"], "ONLINE");

    let meta = &payload["metadata"];
    assert_eq!(meta["deviceTagCount"], 4);
    assert_eq!(meta["memoryTagCount"], 0);
    assert_eq!(meta["derivedTagCount"], 0);
    assert!(meta["historianRecordsSaved"].is_u64());
    assert!(meta["uptimeSecs"].is_u64());
    assert_eq!(meta["wsEndpoint"], "/ws/v1/tags");
    assert_eq!(meta["activeWsClients"], 0);
    assert_eq!(meta["driverCount"], 2);

    hb_handle.abort();
    core_handle.abort();
}

async fn spawn_mock_modbus_tcp_server(
    holding_reg_100: Arc<std::sync::atomic::AtomicU16>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let reg = Arc::clone(&holding_reg_100);
            tokio::spawn(async move {
                let mut mbap = [0u8; 7];
                while sock.read_exact(&mut mbap).await.is_ok() {
                    let tx_id = u16::from_be_bytes([mbap[0], mbap[1]]);
                    let len = u16::from_be_bytes([mbap[4], mbap[5]]) as usize;
                    let unit_id = mbap[6];
                    if len < 2 {
                        break;
                    }
                    let mut pdu = vec![0u8; len - 1];
                    if sock.read_exact(&mut pdu).await.is_err() {
                        break;
                    }
                    let fc = pdu[0];
                    let resp_pdu = if fc == 0x03 {
                        let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                        let val = reg.load(Ordering::Relaxed);
                        let mut out = Vec::with_capacity(2 + qty * 2);
                        out.push(0x03);
                        out.push((qty * 2) as u8);
                        for _ in 0..qty {
                            out.extend_from_slice(&val.to_be_bytes());
                        }
                        out
                    } else {
                        vec![fc | 0x80, 0x01]
                    };
                    let mut frame = Vec::with_capacity(7 + resp_pdu.len());
                    frame.extend_from_slice(&tx_id.to_be_bytes());
                    frame.extend_from_slice(&0u16.to_be_bytes());
                    frame.extend_from_slice(&((1 + resp_pdu.len()) as u16).to_be_bytes());
                    frame.push(unit_id);
                    frame.extend_from_slice(&resp_pdu);
                    if sock.write_all(&frame).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (addr, handle)
}

#[tokio::test]
async fn hot_reload_modbus_tcp_driver_polls_live_ws_persists_restarts_and_deletes_cleanly() {
    use std::sync::atomic::{AtomicU16, Ordering};

    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-collector-it-hot-modbus-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    let http = Client::new();

    let reg_val = Arc::new(AtomicU16::new(2450));
    let (modbus_addr, modbus_handle) = spawn_mock_modbus_tcp_server(Arc::clone(&reg_val)).await;
    let tag_path = "Plant/Dynamic/Modbus01/PowerW";

    // Run 1: hot-add a real Modbus TCP driver via POST /api/v1/drivers while WS is connected!
    {
        let h1 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), false).await;

        // Invalid protocol must return 400 Bad Request
        let bad_proto = http
            .post(format!("{}/api/v1/drivers", h1.base_url()))
            .json(&json!({
                "id": "bad-drv",
                "name": "Invalid",
                "protocol": "bacnet_unsupported",
                "endpoint": "127.0.0.1:47808",
                "poll_interval_ms": 100,
                "enabled": true,
                "tags": []
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_proto.status(), 400);

        // Open late-bound Binary WS BEFORE hot-deploying the driver!
        let (mut ws_stream, _) = tokio_tungstenite::connect_async(h1.ws_url()).await.unwrap();
        ws_stream
            .send(WsMsg::Text(
                json!({ "op": "subscribe", "paths": [tag_path] })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let _ack = ws_stream.next().await.unwrap().unwrap();

        // Hot-deploy real Modbus TCP driver via POST /api/v1/drivers
        let resp = http
            .post(format!("{}/api/v1/drivers", h1.base_url()))
            .json(&json!({
                "id": "dyn-modbus-01",
                "name": "Hot Modbus Power Meter",
                "protocol": "modbus_tcp",
                "endpoint": format!("modbus://{modbus_addr}"),
                "poll_interval_ms": 40,
                "enabled": true,
                "params": { "unit_id": 1 },
                "tags": [
                    {
                        "path": tag_path,
                        "address": "hr:100:u16",
                        "data_type": "Float64",
                        "unit": "W",
                        "writable": false,
                        "history_enabled": true
                    }
                ]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let created: Value = resp.json().await.unwrap();
        assert_eq!(created["id"], "dyn-modbus-01");
        assert_eq!(created["protocol"], "modbus_tcp");
        assert_eq!(created["tagCount"], 1);
        assert_eq!(created["dynamic"], true);

        // Verify TagEngine receives live polled value 2450.0
        assert_eq!(
            wait_for_tag_value(&h1.tag_engine, tag_path, &TagValue::F64(2450.0), 3000).await,
            Some(TagValue::F64(2450.0))
        );

        // Verify Binary WS received 2450.0 AND live register mutation to 3120.0!
        reg_val.store(3120, Ordering::Relaxed);
        let mut ws_vals = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            if ws_vals.contains(&TagValue::F64(2450.0)) && ws_vals.contains(&TagValue::F64(3120.0)) {
                break;
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, ws_stream.next()).await {
                if msg.is_binary() {
                    for d in decode_delta_batch(msg.into_data().as_ref()).unwrap() {
                        ws_vals.push(TagValue::from_scalar_bits(d.data_type, d.value_bits));
                    }
                }
            }
        }
        assert!(
            ws_vals.contains(&TagValue::F64(2450.0)) && ws_vals.contains(&TagValue::F64(3120.0)),
            "expected WS to receive live Modbus values 2450.0 and 3120.0, got {ws_vals:?}"
        );

        // Verify GET /api/v1/drivers exposes connected status + tagCount + polls
        let drivers_body: Value = http
            .get(format!("{}/api/v1/drivers", h1.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let drv = drivers_body["drivers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["id"] == "dyn-modbus-01")
            .unwrap();
        assert_eq!(drv["connected"], true);
        assert_eq!(drv["tagCount"], 1);
        assert!(drv["polls"].as_u64().unwrap() >= 2);
        assert!(drv["lastPollMs"].is_i64());

        // Verify tag unit metadata is exposed on GET /api/v1/tags
        let tag_info: Value = http
            .get(format!("{}/api/v1/tags/{tag_path}", h1.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(tag_info["unit"], "W");
        assert_eq!(tag_info["value"], 3120.0);

        // Verify persisted into mimi-state.json
        let raw_state = std::fs::read_to_string(wal_dir.join("mimi-state.json")).unwrap();
        let state_json: Value = serde_json::from_str(&raw_state).unwrap();
        assert_eq!(state_json["drivers"].as_array().unwrap().len(), 1);
        assert_eq!(state_json["drivers"][0]["id"], "dyn-modbus-01");

        h1.state.shutdown_dynamic_drivers().await;
    }

    // Run 2: fresh collector automatically hot-starts persisted Modbus driver on boot, then DELETE stops it!
    {
        reg_val.store(4096, Ordering::Relaxed);
        let h2 = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), true).await;

        assert_eq!(
            wait_for_tag_value(&h2.tag_engine, tag_path, &TagValue::F64(4096.0), 3000).await,
            Some(TagValue::F64(4096.0))
        );

        // Delete driver via DELETE /api/v1/drivers/dyn-modbus-01
        let del = http
            .delete(format!("{}/api/v1/drivers/dyn-modbus-01", h2.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(del.status(), 200);
        let del_body: Value = del.json().await.unwrap();
        assert_eq!(del_body["deleted"], true);
        assert_eq!(del_body["id"], "dyn-modbus-01");

        // Deleting again returns 404
        let del_again = http
            .delete(format!("{}/api/v1/drivers/dyn-modbus-01", h2.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(del_again.status(), 404);

        // Verify removed from GET /api/v1/drivers and persisted mimi-state.json
        let drivers_after: Value = http
            .get(format!("{}/api/v1/drivers", h2.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(drivers_after["drivers"].as_array().unwrap().is_empty());

        let raw_state = std::fs::read_to_string(wal_dir.join("mimi-state.json")).unwrap();
        let state_json: Value = serde_json::from_str(&raw_state).unwrap();
        assert!(state_json["drivers"].as_array().unwrap().is_empty());

        // Mutate register to 5555 -> stopped driver MUST NOT poll it into TagEngine!
        reg_val.store(5555, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert_eq!(
            h2.tag_engine.read_by_path(tag_path).unwrap().value,
            TagValue::F64(4096.0),
            "deleted driver should no longer poll values"
        );
    }

    modbus_handle.abort();
}

#[tokio::test]
async fn corrupt_mimi_state_json_auto_quarantines_and_boots_cleanly() {
    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-collector-it-corrupt-state-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    std::fs::create_dir_all(&wal_dir).unwrap();
    let state_path = wal_dir.join("mimi-state.json");
    std::fs::write(
        &state_path,
        r#"{"schema_version": 1, "memory_tags": [{"path": "TRUNCATED_MID_WRITE"#,
    )
    .unwrap();

    let h = TestHarness::start_in_dir(wal_dir.clone(), NodeIdentity::default(), true).await;
    let http = Client::new();

    // Server booted cleanly instead of crashing
    let health: Value = http
        .get(format!("{}/health", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health["status"], "ok");

    // Corrupt file was renamed to `mimi-state.json.corrupt.<ts_ms>`
    let quarantined_files: Vec<_> = std::fs::read_dir(&wal_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("mimi-state.json.corrupt.")
        })
        .collect();
    assert_eq!(
        quarantined_files.len(),
        1,
        "expected exactly 1 quarantined corrupt state file"
    );

    // Subsequent mutations persist cleanly into a fresh valid mimi-state.json
    let r = http
        .post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": "Virtual/Recovered/Ok",
            "data_type": "Float64",
            "initial_value": 12.34
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(state_path.exists());
    let reloaded: Value =
        serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
    assert_eq!(reloaded["memory_tags"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn derived_tag_http_guardrails_and_runtime_nan_json_protection() {
    let h = TestHarness::start("derived-guardrails").await;
    let http = Client::new();

    // 1. Reject bit_index >= 64, round_decimals > 12, clamp_min > clamp_max, negative deadband with HTTP 400
    for bad_upsert in [
        json!({ "id": "b1", "source_path": "Plant/Paint/Oven/Zone1/ActTemp", "target_path": "Virtual/Bad/1", "bit_index": 64 }),
        json!({ "id": "b2", "source_path": "Plant/Paint/Oven/Zone1/ActTemp", "target_path": "Virtual/Bad/2", "round_decimals": 13 }),
        json!({ "id": "b3", "source_path": "Plant/Paint/Oven/Zone1/ActTemp", "target_path": "Virtual/Bad/3", "clamp_min": 50.0, "clamp_max": 10.0 }),
        json!({ "id": "b4", "source_path": "Plant/Paint/Oven/Zone1/ActTemp", "target_path": "Virtual/Bad/4", "deadband": -1.0 }),
    ] {
        let resp = http
            .post(format!("{}/api/v1/derived-tags", h.base_url()))
            .json(&bad_upsert)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 for {bad_upsert}");
    }

    for bad_preview in [
        json!({ "sample_value": 10, "bit_index": 64 }),
        json!({ "sample_value": 10.5, "round_decimals": 15 }),
        json!({ "sample_value": 10.5, "clamp_min": 20.0, "clamp_max": 5.0 }),
    ] {
        let resp = http
            .post(format!("{}/api/v1/derived-tags/preview", h.base_url()))
            .json(&bad_preview)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 preview for {bad_preview}");
    }

    // 2. Runtime Rhai division-by-zero (`x / 0.0`) records error & preserves previous valid TagEngine value
    let r_div = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "safe_div_rule",
            "source_path": "Plant/Paint/Oven/Zone1/ActTemp",
            "target_path": "Virtual/Guard/SafeDiv",
            "expression": "if x > 0.0 { x + 1.0 } else { x / 0.0 }"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_div.status(), 200);

    let temp_id = h.tag_engine.lookup("Plant/Paint/Oven/Zone1/ActTemp").unwrap();
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(10.0), 10_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_value(&h.tag_engine, "Virtual/Guard/SafeDiv", &TagValue::F64(11.0), 1000).await,
        Some(TagValue::F64(11.0))
    );

    // Trigger 0.0 / 0.0 -> NaN must be blocked!
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(0.0), 20_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        h.tag_engine.read_by_path("Virtual/Guard/SafeDiv").unwrap().value,
        TagValue::F64(11.0)
    );

    // 3. Malformed JSON into json_path rule keeps previous valid value cleanly
    let r_json = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "safe_json_rule",
            "source_path": "Plant/Paint/Oven/Zone1/RawJson",
            "target_path": "Virtual/Guard/ParsedVal",
            "json_path": "$.temp"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_json.status(), 200);

    let json_id = h.tag_engine.lookup("Plant/Paint/Oven/Zone1/RawJson").unwrap();
    h.tag_engine
        .write_value(
            json_id,
            &TagValue::Str(Arc::from(r#"{"temp": 77.5}"#)),
            30_000_000,
            Quality::GOOD,
        )
        .unwrap();
    assert_eq!(
        wait_for_tag_value(&h.tag_engine, "Virtual/Guard/ParsedVal", &TagValue::F64(77.5), 1000)
            .await,
        Some(TagValue::F64(77.5))
    );

    h.tag_engine
        .write_value(
            json_id,
            &TagValue::Str(Arc::from("{{not-valid-json")),
            40_000_000,
            Quality::GOOD,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        h.tag_engine.read_by_path("Virtual/Guard/ParsedVal").unwrap().value,
        TagValue::F64(77.5)
    );

    let rules_resp: Value = http
        .get(format!("{}/api/v1/derived-tags", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let rules = rules_resp["derived_tags"].as_array().unwrap();
    let div_rule = rules.iter().find(|r| r["id"] == "safe_div_rule").unwrap();
    assert!(div_rule["error_count"].as_u64().unwrap() >= 1);
    assert_eq!(
        div_rule["last_error"],
        "non-finite numeric output (NaN/Infinity)"
    );
    let json_rule = rules.iter().find(|r| r["id"] == "safe_json_rule").unwrap();
    assert!(json_rule["error_count"].as_u64().unwrap() >= 1);
    assert!(json_rule["last_error"].as_str().unwrap().contains("parse JSON"));
}

#[tokio::test]
async fn unicode_and_encoded_paths_historian_validation_and_slow_ws_recovery() {
    let h = TestHarness::start("unicode-ws-edge").await;
    let http = Client::new();

    let unicode_path = "Virtual/涂装 车间/Zone 1/烘房 温度";
    let unicode_path_2 = "Virtual/涂装 车间/Zone 2/烘房 温度";
    let base_ms: i64 = 1_735_000_000_000;

    // 1. Declare two Unicode + spaces + slashes memory tags with history enabled
    for p in [unicode_path, unicode_path_2] {
        let r = http
            .post(format!("{}/api/v1/memory-tags", h.base_url()))
            .json(&json!({
                "path": p,
                "data_type": "Float64",
                "initial_value": 100.0,
                "unit": "°C",
                "record_history": true
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
    }

    // 2. Write timestamped values via POST /api/v1/tags/write
    for i in 0..3i64 {
        let wr = http
            .post(format!("{}/api/v1/tags/write", h.base_url()))
            .json(&json!({
                "path": unicode_path,
                "value": 180.0 + i as f64,
                "timestamp_ns": (base_ms + i * 1_000) * 1_000_000
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(wr.status(), 200);
    }

    tokio::time::sleep(Duration::from_millis(120)).await;
    h.state
        .active_historian()
        .unwrap()
        .wait_until_drained(Duration::from_secs(2))
        .await
        .unwrap();

    // 3. Query historian with URL-encoded slashes, spaces, and Unicode
    let q_resp = http
        .get(format!("{}/api/v1/historian/query", h.base_url()))
        .query(&[("tagPath", unicode_path), ("limit", "999999")])
        .send()
        .await
        .unwrap();
    assert_eq!(q_resp.status(), 200);
    let q_json: Value = q_resp.json().await.unwrap();
    assert_eq!(q_json["tagPath"], unicode_path);
    assert!(q_json["count"].as_u64().unwrap() >= 3);

    // 4. Historian validation: missing tagPath -> 400, empty tagPath -> 400, fromMs > toMs -> 200 empty
    let q_missing = http
        .get(format!("{}/api/v1/historian/query", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(q_missing.status(), 400);

    let q_empty = http
        .get(format!("{}/api/v1/historian/query?tagPath=", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(q_empty.status(), 400);

    let q_inv: Value = http
        .get(format!("{}/api/v1/historian/query", h.base_url()))
        .query(&[
            ("tagPath", unicode_path),
            ("fromMs", &(base_ms + 10_000).to_string()),
            ("toMs", &base_ms.to_string()),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q_inv["count"], 0);

    // 5. GET /api/v1/tags/*path & DELETE /api/v1/memory-tags/*path work with BOTH raw slashes AND percent-encoded slashes + spaces + Unicode!
    let raw_slash_encoded = "Virtual/%E6%B6%82%E8%A3%85%20%E8%BD%A6%E9%97%B4/Zone%201/%E7%83%98%E6%88%BF%20%E6%B8%A9%E5%BA%A6";
    let get_tag = http
        .get(format!("{}/api/v1/tags/{raw_slash_encoded}", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(get_tag.status(), 200);
    let get_tag_json: Value = get_tag.json().await.unwrap();
    assert_eq!(get_tag_json["path"], unicode_path);

    let del_raw_slashes = http
        .delete(format!(
            "{}/api/v1/memory-tags/{raw_slash_encoded}",
            h.base_url()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_raw_slashes.status(), 200);
    let del_json: Value = del_raw_slashes.json().await.unwrap();
    assert_eq!(del_json["deleted"], true);
    assert_eq!(del_json["path"], unicode_path);

    let fully_encoded = "Virtual%2F%E6%B6%82%E8%A3%85%20%E8%BD%A6%E9%97%B4%2FZone%202%2F%E7%83%98%E6%88%BF%20%E6%B8%A9%E5%BA%A6";
    let del_pct = http
        .delete(format!(
            "{}/api/v1/memory-tags/{fully_encoded}",
            h.base_url()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(del_pct.status(), 200);
    let del_pct_json: Value = del_pct.json().await.unwrap();
    assert_eq!(del_pct_json["deleted"], true);
    assert_eq!(del_pct_json["path"], unicode_path_2);

    // 6. Slow WS subscriber burst recovery: stays connected and receives post-burst live deltas
    let dev_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let dev_tid = h.tag_engine.lookup(dev_path).unwrap();
    let (mut slow_ws, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    slow_ws
        .send(WsMsg::Text(
            json!({ "op": "subscribe", "paths": [dev_path] })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ack = slow_ws.next().await.unwrap().unwrap();

    // Burst 260 distinct writes while slow client does not read
    for i in 1..=260i64 {
        h.tag_engine
            .write_value(
                dev_tid,
                &TagValue::F64(i as f64),
                100_000_000 + i * 1_000,
                Quality::GOOD,
            )
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Client must still be active on hub (never disconnected or hung)
    let metrics: Value = http
        .get(format!("{}/api/v1/metrics", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(metrics["ws_hub"]["active_clients"], 1);

    // Write sentinel value after burst and verify slow WS client drains & receives it cleanly!
    h.tag_engine
        .write_value(dev_tid, &TagValue::F64(987.65), 999_000_000, Quality::GOOD)
        .unwrap();

    let mut saw_sentinel = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, slow_ws.next()).await {
            if msg.is_binary() {
                for d in decode_delta_batch(msg.into_data().as_ref()).unwrap() {
                    if TagValue::from_scalar_bits(d.data_type, d.value_bits)
                        == TagValue::F64(987.65)
                    {
                        saw_sentinel = true;
                        break;
                    }
                }
                if saw_sentinel {
                    break;
                }
            }
        }
    }
    assert!(
        saw_sentinel,
        "slow WS subscriber must recover after burst and receive post-burst delta 987.65"
    );
}

#[tokio::test]
async fn frame_type_2_string_deltas_stream_memory_and_derived_strings_live_over_ws() {
    let h = TestHarness::start("string-delta-frame2").await;
    let http = Client::new();

    let barcode_path = "Virtual/Barcode/Scanner1";
    let mode_label_path = "Virtual/Conveyor/ModeText";

    // 1. Subscribe BEFORE the string memory & derived tags exist (verifies late-binding + FrameType=2)
    let (mut ws_stream, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_stream
        .send(WsMsg::Text(
            json!({
                "op": "subscribe",
                "paths": [barcode_path, mode_label_path]
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let ack_raw = ws_stream.next().await.unwrap().unwrap();
    let ack: Value = serde_json::from_str(ack_raw.to_text().unwrap()).unwrap();
    assert_eq!(ack["op"], "subscribed");
    assert_eq!(ack["pending_paths"], json!([barcode_path, mode_label_path]));

    // 2. Declare string memory tag + value_map derived string tag
    let mem_res: Value = http
        .post(format!("{}/api/v1/memory-tags", h.base_url()))
        .json(&json!({
            "path": barcode_path,
            "data_type": "String",
            "initial_value": "VIN-INIT-001",
            "description": "Line 1 barcode scanner"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let barcode_id = mem_res["tag_id"].as_u64().unwrap() as u32;

    let der_res: Value = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "conv_mode_text_rule",
            "source_path": "Plant/Trim/Line1/Conveyor/ModeCode",
            "target_path": mode_label_path,
            "value_map": { "0": "IDLE", "1": "RUNNING", "2": "FAULT" }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let mode_label_id = der_res["target_tag_id"].as_u64().unwrap() as u32;

    // 3. Emit UTF-8 memory string write and value_map transitions (1 -> RUNNING, 2 -> FAULT)
    let wr = http
        .post(format!("{}/api/v1/memory-tags/write", h.base_url()))
        .json(&json!({
            "path": barcode_path,
            "value": "VIN-2026-涂装车间-0088"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(wr.status(), 200);

    let mode_code_id = h
        .tag_engine
        .lookup("Plant/Trim/Line1/Conveyor/ModeCode")
        .unwrap();
    h.tag_engine
        .write_value(mode_code_id, &TagValue::I64(1), 10_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    h.tag_engine
        .write_value(mode_code_id, &TagValue::I64(2), 20_000_000, Quality::GOOD)
        .unwrap();

    // 4. Collect FrameType=2 binary frames and assert exact string payloads arrived
    let mut seen: HashMap<u32, Vec<String>> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        let got_barcode = seen
            .get(&barcode_id)
            .map(|v| {
                v.iter().any(|s| s == "VIN-INIT-001")
                    && v.iter().any(|s| s == "VIN-2026-涂装车间-0088")
            })
            .unwrap_or(false);
        let got_modes = seen
            .get(&mode_label_id)
            .map(|v| v.iter().any(|s| s == "RUNNING") && v.iter().any(|s| s == "FAULT"))
            .unwrap_or(false);
        if got_barcode && got_modes {
            break;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, ws_stream.next()).await {
            if msg.is_binary() {
                let raw = msg.into_data();
                assert_eq!(
                    raw[3], FRAME_TYPE_TAG_STRING_DELTA_BATCH,
                    "expected FrameType=2 for string tag deltas"
                );
                for entry in decode_string_delta_batch(raw.as_ref()).unwrap() {
                    seen.entry(entry.tag_id.raw())
                        .or_default()
                        .push(entry.value.to_string());
                }
            }
        }
    }

    assert!(
        seen.get(&barcode_id)
            .map(|v| v.iter().any(|s| s == "VIN-INIT-001")
                && v.iter().any(|s| s == "VIN-2026-涂装车间-0088"))
            .unwrap_or(false),
        "missed barcode FrameType=2 deltas: {seen:?}"
    );
    assert!(
        seen.get(&mode_label_id)
            .map(|v| v.iter().any(|s| s == "RUNNING") && v.iter().any(|s| s == "FAULT"))
            .unwrap_or(false),
        "missed value_map derived string FrameType=2 deltas: {seen:?}"
    );
}

#[tokio::test]
async fn ws_last_seq_replay_ring_replays_missed_deltas_and_reports_gap_on_overflow() {
    let h = TestHarness::start("ws-last-seq-resume").await;

    let temp_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let json_path = "Plant/Paint/Oven/Zone1/RawJson";
    let temp_id = h.tag_engine.lookup(temp_path).unwrap();
    let json_id = h.tag_engine.lookup(json_path).unwrap();

    // 1. Emit an initial scalar write so hub current_seq >= 1
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(180.0), 1_000_000, Quality::GOOD)
        .unwrap();
    let baseline_seq = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let seq = h.state.subscription_hub.current_seq();
            if seq >= 1 || tokio::time::Instant::now() >= deadline {
                break seq;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    assert_eq!(baseline_seq, 1);

    // 2. While NO client is connected, emit 2 scalar writes + 1 string write (seq 2, 3, 4)
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(191.5), 2_000_000, Quality::GOOD)
        .unwrap();
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(192.5), 3_000_000, Quality::GOOD)
        .unwrap();
    h.tag_engine
        .write_value(
            json_id,
            &TagValue::Str(Arc::from(r#"{"step":2,"state":"OK"}"#)),
            4_000_000,
            Quality::GOOD,
        )
        .unwrap();

    // Wait for COV bridge to ingest all 3 missed events into replay ring
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while h.state.subscription_hub.current_seq() < baseline_seq + 3
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(h.state.subscription_hub.current_seq(), baseline_seq + 3);

    // 3. Reconnect with `subscribe_all` + `last_seq` -> receives replayed FrameType=1 & FrameType=2 + resume_ack
    let (mut ws_all, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_all
        .send(WsMsg::Text(
            json!({
                "op": "subscribe_all",
                "last_seq": baseline_seq
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let ack_msg = ws_all.next().await.unwrap().unwrap();
    let ack: Value = serde_json::from_str(ack_msg.to_text().unwrap()).unwrap();
    assert_eq!(ack["op"], "subscribed_all");

    let mut replayed_scalars = Vec::new();
    let mut replayed_strings = Vec::new();
    let mut resume_ack: Option<Value> = None;

    for _ in 0..8 {
        let msg = tokio::time::timeout(Duration::from_secs(2), ws_all.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if msg.is_binary() {
            let raw = msg.into_data();
            match raw[3] {
                FRAME_TYPE_TAG_DELTA_BATCH => {
                    for d in decode_delta_batch(raw.as_ref()).unwrap() {
                        replayed_scalars.push(TagValue::from_scalar_bits(d.data_type, d.value_bits));
                    }
                }
                FRAME_TYPE_TAG_STRING_DELTA_BATCH => {
                    for s in decode_string_delta_batch(raw.as_ref()).unwrap() {
                        replayed_strings.push(s.value.to_string());
                    }
                }
                other => panic!("unexpected frame type {other}"),
            }
        } else if msg.is_text() {
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            if v.get("type").and_then(Value::as_str) == Some("resume_ack") {
                resume_ack = Some(v);
                break;
            }
        }
    }

    let rack = resume_ack.expect("expected resume_ack JSON message");
    assert_eq!(rack["requested_seq"], baseline_seq);
    assert_eq!(rack["replayed"], 3);
    assert_eq!(rack["current_seq"], baseline_seq + 3);
    assert_eq!(rack["gap"], false);
    assert_eq!(
        replayed_scalars,
        vec![TagValue::F64(191.5), TagValue::F64(192.5)]
    );
    assert_eq!(replayed_strings, vec![r#"{"step":2,"state":"OK"}"#]);

    // 4. Filtered `subscribe` with `last_seq` replays ONLY subscribed tags
    let (mut ws_filtered, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_filtered
        .send(WsMsg::Text(
            json!({
                "op": "subscribe",
                "paths": [temp_path],
                "last_seq": baseline_seq
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _sub_ack = ws_filtered.next().await.unwrap().unwrap();
    let mut filtered_count = 0usize;
    let mut filtered_rack: Option<Value> = None;
    for _ in 0..8 {
        let msg = tokio::time::timeout(Duration::from_secs(2), ws_filtered.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if msg.is_binary() {
            let raw = msg.into_data();
            assert_eq!(raw[3], FRAME_TYPE_TAG_DELTA_BATCH);
            filtered_count += decode_delta_batch(raw.as_ref()).unwrap().len();
        } else if msg.is_text() {
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            if v.get("type").and_then(Value::as_str) == Some("resume_ack") {
                filtered_rack = Some(v);
                break;
            }
        }
    }
    let frack = filtered_rack.expect("expected filtered resume_ack");
    assert_eq!(filtered_count, 2);
    assert_eq!(frack["replayed"], 2);
    assert_eq!(frack["gap"], false);

    // 5. Overflow the 4096-entry replay ring -> resume from baseline_seq reports `gap: true`
    let overflow_batch: Vec<suremimi_core_types::CovEvent> = (0..4150u32)
        .map(|i| suremimi_core_types::CovEvent {
            value_bits: f64::from(i).to_bits(),
            timestamp_ns: 100_000_000 + i64::from(i),
            tag_id: temp_id,
            quality: Quality::GOOD,
            data_type: DataType::F64,
            _reserved: 0,
        })
        .collect();
    h.state.subscription_hub.publish_cov_batch(&overflow_batch);

    let (mut ws_gap, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws_gap
        .send(WsMsg::Text(
            json!({
                "op": "subscribe_all",
                "last_seq": baseline_seq
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _gap_sub_ack = ws_gap.next().await.unwrap().unwrap();
    let mut gap_rack: Option<Value> = None;
    for _ in 0..16 {
        let msg = tokio::time::timeout(Duration::from_secs(2), ws_gap.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if msg.is_text() {
            let v: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            if v.get("type").and_then(Value::as_str) == Some("resume_ack") {
                gap_rack = Some(v);
                break;
            }
        }
    }
    let grack = gap_rack.expect("expected overflow resume_ack");
    assert_eq!(grack["gap"], true);
    assert_eq!(grack["replayed"], 4096);
    assert!(grack["current_seq"].as_u64().unwrap() >= baseline_seq + 3 + 4150);
}

#[tokio::test]
async fn gan_outbound_duplex_tunnel_approval_live_deltas_and_reverse_rpc() {
    use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
    use axum::http::HeaderMap;

    let identity = NodeIdentity {
        instance_id: "mimi-gan-edge-01".to_string(),
        display_name: "南厂涂装2号线边缘节点".to_string(),
        role: "SURE_MIMI".to_string(),
        site: "Plant-South".to_string(),
        workshop: "Paint-L2".to_string(),
        bind_addr: String::new(),
        core_url: None,
    };
    let h = TestHarness::start_with_identity("gan-duplex-tunnel", identity).await;
    let http = Client::new();

    // Seed an archived historian sample on ActTemp so reverse RPC historian/query returns data
    let temp_path = "Plant/Paint/Oven/Zone1/ActTemp";
    let json_path = "Plant/Paint/Oven/Zone1/RawJson";
    let temp_id = h.tag_engine.lookup(temp_path).unwrap();
    let json_id = h.tag_engine.lookup(json_path).unwrap();
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(182.5), 1_735_000_000_000_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    h.state
        .active_historian()
        .unwrap()
        .wait_until_drained(Duration::from_secs(2))
        .await
        .unwrap();

    // Coordination channels between the embedded mock Augen WS server and the test driver
    let (pending_tx, pending_rx) = tokio::sync::oneshot::channel::<Value>();
    let (approve_tx, approve_rx) = tokio::sync::oneshot::channel::<()>();
    let (approved_tx, approved_rx) = tokio::sync::oneshot::channel::<()>();
    let (result_tx, result_rx) = tokio::sync::oneshot::channel::<Value>();

    let pending_tx = Arc::new(parking_lot::Mutex::new(Some(pending_tx)));
    let approve_rx = Arc::new(tokio::sync::Mutex::new(Some(approve_rx)));
    let approved_tx = Arc::new(parking_lot::Mutex::new(Some(approved_tx)));
    let result_tx = Arc::new(parking_lot::Mutex::new(Some(result_tx)));

    let mock_augen_app = axum::Router::new().route(
        "/ws/v1/gan/mimi",
        axum::routing::get({
            let pending_tx = Arc::clone(&pending_tx);
            let approve_rx = Arc::clone(&approve_rx);
            let approved_tx = Arc::clone(&approved_tx);
            let result_tx = Arc::clone(&result_tx);
            move |headers: HeaderMap, ws: WebSocketUpgrade| {
                let pending_tx = Arc::clone(&pending_tx);
                let approve_rx = Arc::clone(&approve_rx);
                let approved_tx = Arc::clone(&approved_tx);
                let result_tx = Arc::clone(&result_tx);
                let x_gan_token = headers
                    .get("x-gan-token")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let auth_header = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);

                async move {
                    ws.on_upgrade(move |mut socket| async move {
                        // 1. Expect `gan_hello` from Mimi
                        let hello_raw = socket.next().await.unwrap().unwrap();
                        let hello: Value = serde_json::from_str(hello_raw.to_text().unwrap()).unwrap();
                        assert_eq!(hello["type"], "gan_hello");
                        assert_eq!(hello["protocol_version"], 1);
                        assert_eq!(hello["instance_id"], "mimi-gan-edge-01");
                        assert_eq!(hello["tag_prefix"], "PlantSouth/PaintL2");
                        assert_eq!(hello["token"], "gan-secret-token-99");
                        assert_eq!(x_gan_token.as_deref(), Some("gan-secret-token-99"));
                        assert_eq!(auth_header.as_deref(), Some("Bearer gan-secret-token-99"));
                        assert_eq!(hello["fingerprint"].as_str().unwrap().len(), 64);
                        assert!(hello["catalog"].as_array().unwrap().len() >= 4);

                        // 2. Reply `PENDING_APPROVAL` first
                        socket
                            .send(AxumWsMsg::Text(
                                json!({
                                    "type": "gan_hello_ack",
                                    "approved": false,
                                    "status": "PENDING_APPROVAL",
                                    "resume_from_seq": 0,
                                    "message": "awaiting operator approval"
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();

                        // Send a WS Ping while pending and verify Mimi stays connected & responds Pong
                        socket
                            .send(AxumWsMsg::Ping(bytes::Bytes::from_static(b"gan-pending-ping")))
                            .await
                            .unwrap();
                        let pong = tokio::time::timeout(Duration::from_secs(2), socket.next())
                            .await
                            .unwrap()
                            .unwrap()
                            .unwrap();
                        assert!(matches!(pong, AxumWsMsg::Pong(p) if p.as_ref() == b"gan-pending-ping"));

                        if let Some(tx) = pending_tx.lock().take() {
                            let _ = tx.send(hello);
                        }

                        // Wait for test driver to finish inspecting PENDING_APPROVAL state
                        if let Some(rx) = approve_rx.lock().await.take() {
                            let _ = rx.await;
                        }

                        // 3. Send delayed `APPROVED` ack!
                        socket
                            .send(AxumWsMsg::Text(
                                json!({
                                    "type": "gan_hello_ack",
                                    "approved": true,
                                    "status": "APPROVED",
                                    "resume_from_seq": 0,
                                    "message": "welcome to SureAugen GAN"
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();

                        if let Some(tx) = approved_tx.lock().take() {
                            let _ = tx.send(());
                        }

                        // 4. Receive live FrameType=1 (scalar) AND FrameType=2 (string) binary frames
                        let mut saw_scalar = false;
                        let mut saw_string = false;
                        let stream_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                        while !(saw_scalar && saw_string)
                            && tokio::time::Instant::now() < stream_deadline
                        {
                            let rem = stream_deadline
                                .saturating_duration_since(tokio::time::Instant::now());
                            if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, socket.next()).await {
                                if let AxumWsMsg::Binary(raw) = msg {
                                    if raw.len() >= 4 && raw[3] == FRAME_TYPE_TAG_DELTA_BATCH {
                                        for d in decode_delta_batch(raw.as_ref()).unwrap() {
                                            if TagValue::from_scalar_bits(d.data_type, d.value_bits)
                                                == TagValue::F64(199.75)
                                            {
                                                saw_scalar = true;
                                            }
                                        }
                                    } else if raw.len() >= 4
                                        && raw[3] == FRAME_TYPE_TAG_STRING_DELTA_BATCH
                                    {
                                        for s in decode_string_delta_batch(raw.as_ref()).unwrap() {
                                            if s.value.as_ref() == r#"{"batch":"LOT-77"}"# {
                                                saw_string = true;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        assert!(saw_scalar, "mock Augen missed live FrameType=1 scalar delta 199.75");
                        assert!(saw_string, "mock Augen missed live FrameType=2 string delta LOT-77");

                        // 5. Execute 3 reverse RPC requests over the same full-duplex WS!
                        let rpc_requests = vec![
                            json!({
                                "type": "gan_rpc_req",
                                "request_id": "rpc-write-1",
                                "method": "POST",
                                "path": "/api/v1/tags/write",
                                "body": {
                                    "path": "Plant/Paint/Oven/Zone1/ActTemp",
                                    "value": 205.5
                                }
                            }),
                            json!({
                                "type": "gan_rpc_req",
                                "request_id": "rpc-hist-2",
                                "method": "GET",
                                "path": "/api/v1/historian/query?tagPath=Plant%2FPaint%2FOven%2FZone1%2FActTemp&limit=50"
                            }),
                            json!({
                                "type": "gan_rpc_req",
                                "request_id": "rpc-sync-3",
                                "method": "POST",
                                "path": "/api/v1/sync/apply",
                                "body": {
                                    "syncId": "gan-sync-001",
                                    "scope": "tags",
                                    "manifestRevision": "rev-gan-9",
                                    "dryRun": false,
                                    "snapshot": {
                                        "memoryTags": [
                                            {
                                                "path": "Virtual/Sync/GanRpcKpi",
                                                "data_type": "Float64",
                                                "initial_value": 88.8,
                                                "unit": "%"
                                            }
                                        ]
                                    }
                                }
                            }),
                        ];

                        for req in rpc_requests {
                            socket
                                .send(AxumWsMsg::Text(req.to_string().into()))
                                .await
                                .unwrap();
                        }

                        let mut rpc_responses: HashMap<String, Value> = HashMap::new();
                        let mut catalog_has_synced_tag = false;
                        let rpc_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                        while (rpc_responses.len() < 3 || !catalog_has_synced_tag)
                            && tokio::time::Instant::now() < rpc_deadline
                        {
                            let rem = rpc_deadline
                                .saturating_duration_since(tokio::time::Instant::now());
                            if let Ok(Some(Ok(msg))) = tokio::time::timeout(rem, socket.next()).await {
                                if let AxumWsMsg::Text(txt) = msg {
                                    let v: Value = serde_json::from_str(txt.as_str()).unwrap();
                                    match v.get("type").and_then(Value::as_str) {
                                        Some("gan_rpc_res") => {
                                            let rid = v["request_id"].as_str().unwrap().to_string();
                                            rpc_responses.insert(rid, v);
                                        }
                                        Some("gan_catalog") => {
                                            if v["catalog"]
                                                .as_array()
                                                .map(|arr| {
                                                    arr.iter().any(|item| {
                                                        item["path"] == "Virtual/Sync/GanRpcKpi"
                                                    })
                                                })
                                                .unwrap_or(false)
                                            {
                                                catalog_has_synced_tag = true;
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }

                        if let Some(tx) = result_tx.lock().take() {
                            let _ = tx.send(json!({
                                "rpc_write": rpc_responses.get("rpc-write-1").cloned().unwrap_or(Value::Null),
                                "rpc_hist": rpc_responses.get("rpc-hist-2").cloned().unwrap_or(Value::Null),
                                "rpc_sync": rpc_responses.get("rpc-sync-3").cloned().unwrap_or(Value::Null),
                                "catalog_has_synced_tag": catalog_has_synced_tag
                            }));
                        }

                        // Keep socket alive briefly so test can query /api/v1/instance while connected
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    })
                }
            }
        }),
    );

    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let mock_handle = tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_augen_app).await;
    });

    // Spawn Mimi's outbound GAN tunnel using `http://` base URL (auto-converts to `ws://.../ws/v1/gan/mimi`)
    let gan_handle = h.state.spawn_gan_tunnel(GanTunnelConfig {
        augen_url: format!("http://{mock_addr}"),
        gan_token: Some("gan-secret-token-99".to_string()),
        tag_prefix: Some("PlantSouth/PaintL2".to_string()),
        reconnect_min_ms: 100,
        reconnect_max_ms: 500,
    });

    // Wait until mock Augen received gan_hello and sent PENDING_APPROVAL + verified Pong
    let _hello = tokio::time::timeout(Duration::from_secs(3), pending_rx)
        .await
        .unwrap()
        .unwrap();

    // Verify GET /api/v1/instance reports live PENDING_APPROVAL state
    let inst_pending: Value = http
        .get(format!("{}/api/v1/instance", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inst_pending["gan_tunnel"]["connected"], true);
    assert_eq!(inst_pending["gan_tunnel"]["approved"], false);
    assert_eq!(inst_pending["gan_tunnel"]["approval_status"], "PENDING_APPROVAL");
    assert_eq!(
        inst_pending["gan_tunnel"]["augen_url"],
        format!("ws://{mock_addr}/ws/v1/gan/mimi")
    );

    // Release approval and wait for Mimi to activate subscription
    approve_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), approved_rx)
        .await
        .unwrap()
        .unwrap();
    // Wait until GET /api/v1/instance reflects approved == true
    let app_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < app_deadline {
        if h.state
            .gan_tunnel_status()
            .map(|s| s.approved)
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Emit live scalar + string deltas on Mimi
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(199.75), 1_735_000_005_000_000_000, Quality::GOOD)
        .unwrap();
    h.tag_engine
        .write_value(
            json_id,
            &TagValue::Str(Arc::from(r#"{"batch":"LOT-77"}"#)),
            1_735_000_006_000_000_000,
            Quality::GOOD,
        )
        .unwrap();

    // Collect mock Augen's RPC verification summary
    let summary = tokio::time::timeout(Duration::from_secs(5), result_rx)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(summary["rpc_write"]["status"], 200);
    assert_eq!(summary["rpc_write"]["body"]["ok"], true);
    assert_eq!(summary["rpc_write"]["body"]["value"], 205.5);

    assert_eq!(summary["rpc_hist"]["status"], 200);
    assert!(summary["rpc_hist"]["body"]["count"].as_u64().unwrap() >= 1);

    assert_eq!(summary["rpc_sync"]["status"], 200);
    assert_eq!(summary["rpc_sync"]["body"]["ok"], true);
    assert_eq!(summary["rpc_sync"]["body"]["appliedRevision"], "rev-gan-9");
    assert_eq!(summary["catalog_has_synced_tag"], true);

    // Verify GET /api/v1/instance reflects approved == true, tx_frames >= 2, rpc_handled >= 3
    let inst_approved: Value = http
        .get(format!("{}/api/v1/instance", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(inst_approved["gan_tunnel"]["connected"], true);
    assert_eq!(inst_approved["gan_tunnel"]["approved"], true);
    assert_eq!(inst_approved["gan_tunnel"]["approval_status"], "APPROVED");
    assert!(inst_approved["gan_tunnel"]["tx_frames"].as_u64().unwrap() >= 2);
    assert!(inst_approved["gan_tunnel"]["rpc_handled"].as_u64().unwrap() >= 3);

    gan_handle.abort();
    mock_handle.abort();
}

#[tokio::test]
async fn southbound_modbus_write_through_enforces_readonly_writes_coil_and_register_and_handles_offline() {
    use parking_lot::Mutex;
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let regs: Arc<Mutex<HashMap<u16, u16>>> = Arc::new(Mutex::new(HashMap::from([
        (100u16, 180u16),
        (101u16, 175u16),
    ])));
    let coils: Arc<Mutex<HashMap<u16, bool>>> =
        Arc::new(Mutex::new(HashMap::from([(10u16, false)])));

    let plc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plc_addr = plc_listener.local_addr().unwrap();
    let regs_srv = Arc::clone(&regs);
    let coils_srv = Arc::clone(&coils);

    let plc_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = plc_listener.accept().await else {
                break;
            };
            let regs_c = Arc::clone(&regs_srv);
            let coils_c = Arc::clone(&coils_srv);
            tokio::spawn(async move {
                let mut mbap = [0u8; 7];
                while sock.read_exact(&mut mbap).await.is_ok() {
                    let tx_id = u16::from_be_bytes([mbap[0], mbap[1]]);
                    let len = u16::from_be_bytes([mbap[4], mbap[5]]) as usize;
                    let unit_id = mbap[6];
                    if len < 2 {
                        break;
                    }
                    let mut pdu = vec![0u8; len - 1];
                    if sock.read_exact(&mut pdu).await.is_err() {
                        break;
                    }
                    let fc = pdu[0];
                    let resp_pdu = match fc {
                        // FC01 Read Coils
                        0x01 if pdu.len() >= 5 => {
                            let start = u16::from_be_bytes([pdu[1], pdu[2]]);
                            let qty = u16::from_be_bytes([pdu[3], pdu[4]]);
                            let byte_count = qty.div_ceil(8) as usize;
                            let mut out = vec![0u8; 2 + byte_count];
                            out[0] = 0x01;
                            out[1] = byte_count as u8;
                            let map = coils_c.lock();
                            for i in 0..qty {
                                if *map.get(&(start + i)).unwrap_or(&false) {
                                    out[2 + (i / 8) as usize] |= 1u8 << (i % 8);
                                }
                            }
                            out
                        }
                        // FC03 Read Holding Registers
                        0x03 if pdu.len() >= 5 => {
                            let start = u16::from_be_bytes([pdu[1], pdu[2]]);
                            let qty = u16::from_be_bytes([pdu[3], pdu[4]]);
                            let map = regs_c.lock();
                            let mut out = Vec::with_capacity(2 + (qty as usize) * 2);
                            out.push(0x03);
                            out.push((qty * 2) as u8);
                            for i in 0..qty {
                                let v = *map.get(&(start + i)).unwrap_or(&0);
                                out.extend_from_slice(&v.to_be_bytes());
                            }
                            out
                        }
                        // FC05 Write Single Coil
                        0x05 if pdu.len() >= 5 => {
                            let addr = u16::from_be_bytes([pdu[1], pdu[2]]);
                            let val = u16::from_be_bytes([pdu[3], pdu[4]]) == 0xFF00;
                            coils_c.lock().insert(addr, val);
                            pdu.clone()
                        }
                        // FC06 Write Single Register
                        0x06 if pdu.len() >= 5 => {
                            let addr = u16::from_be_bytes([pdu[1], pdu[2]]);
                            let val = u16::from_be_bytes([pdu[3], pdu[4]]);
                            regs_c.lock().insert(addr, val);
                            pdu.clone()
                        }
                        _ => vec![fc | 0x80, 0x01],
                    };
                    let mut frame = Vec::with_capacity(7 + resp_pdu.len());
                    frame.extend_from_slice(&tx_id.to_be_bytes());
                    frame.extend_from_slice(&0u16.to_be_bytes());
                    frame.extend_from_slice(&((1 + resp_pdu.len()) as u16).to_be_bytes());
                    frame.push(unit_id);
                    frame.extend_from_slice(&resp_pdu);
                    if sock.write_all(&frame).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let h = TestHarness::start("southbound_modbus_write").await;
    let http = Client::new();

    // 1. Hot-deploy real Modbus TCP driver with writable + read-only tags
    let deploy_resp = http
        .post(format!("{}/api/v1/drivers", h.base_url()))
        .json(&json!({
            "id": "modbus-plc-w1",
            "name": "Oven PLC Modbus",
            "protocol": "modbus_tcp",
            "endpoint": format!("modbus://{plc_addr}"),
            "poll_interval_ms": 50,
            "enabled": true,
            "params": { "unit_id": 1 },
            "tags": [
                { "path": "PLC/Oven/SetTemp", "address": "hr:100:u16", "data_type": "f64", "unit": "°C", "writable": true },
                { "path": "PLC/Oven/RunCmd", "address": "co:10", "data_type": "bool", "writable": true },
                { "path": "PLC/Oven/ActTemp", "address": "hr:101:u16", "data_type": "f64", "unit": "°C", "writable": false }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(deploy_resp.status(), reqwest::StatusCode::OK);

    // Wait until driver connects and polls initial PLC register value 180
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while tokio::time::Instant::now() < deadline {
        if let Some(vtq) = h.state.tag_engine.read_by_path("PLC/Oven/SetTemp") {
            if vtq.value == TagValue::F64(180.0) {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        h.state.tag_engine.read_by_path("PLC/Oven/SetTemp").unwrap().value,
        TagValue::F64(180.0)
    );

    // 2. Writing read-only tag (`writable: false`) MUST return 403 Forbidden and never mutate PLC/TagEngine
    let ro_resp = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({ "path": "PLC/Oven/ActTemp", "value": 999.0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_resp.status(), reqwest::StatusCode::FORBIDDEN);
    assert_eq!(*regs.lock().get(&101).unwrap(), 175);

    // 3. Subscribe on /ws/v1/tags and write HR:100 -> 285 and Coil:10 -> true via POST /api/v1/tags/write
    let (mut ws, _) = tokio_tungstenite::connect_async(h.ws_url()).await.unwrap();
    ws.send(WsMsg::Text(
        json!({ "op": "subscribe", "paths": ["PLC/Oven/SetTemp", "PLC/Oven/RunCmd"] })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ack = ws.next().await.unwrap().unwrap();

    let w_reg = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({ "path": "PLC/Oven/SetTemp", "value": 285 }))
        .send()
        .await
        .unwrap();
    assert_eq!(w_reg.status(), reqwest::StatusCode::OK);
    let w_reg_body: Value = w_reg.json().await.unwrap();
    assert_eq!(w_reg_body["ok"], true);
    assert_eq!(w_reg_body["southbound_written"], true);
    assert_eq!(w_reg_body["driver_id"], "modbus-plc-w1");
    assert_eq!(w_reg_body["source_address"], "hr:100:u16");
    assert_eq!(*regs.lock().get(&100).unwrap(), 285);

    let w_coil = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({ "path": "PLC/Oven/RunCmd", "value": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(w_coil.status(), reqwest::StatusCode::OK);
    let w_coil_body: Value = w_coil.json().await.unwrap();
    assert_eq!(w_coil_body["southbound_written"], true);
    assert_eq!(*coils.lock().get(&10).unwrap(), true);

    // Confirm live FrameType=1 delta streamed over WS immediately
    let set_temp_id = h.state.tag_engine.lookup("PLC/Oven/SetTemp").unwrap();
    let run_cmd_id = h.state.tag_engine.lookup("PLC/Oven/RunCmd").unwrap();
    let mut saw_reg = false;
    let mut saw_coil = false;
    let ws_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while (!saw_reg || !saw_coil) && tokio::time::Instant::now() < ws_deadline {
        if let Ok(Some(Ok(WsMsg::Binary(bin)))) =
            tokio::time::timeout(Duration::from_millis(200), ws.next()).await
        {
            if let Ok(events) = decode_delta_batch(&bin) {
                for ev in events {
                    if ev.tag_id == set_temp_id
                        && ev.data_type == DataType::F64
                        && (f64::from_bits(ev.value_bits) - 285.0).abs() < 1e-6
                    {
                        saw_reg = true;
                    }
                    if ev.tag_id == run_cmd_id
                        && ev.data_type == DataType::Bool
                        && ev.value_bits != 0
                    {
                        saw_coil = true;
                    }
                }
            }
        }
    }
    assert!(saw_reg && saw_coil, "expected both written Modbus tags to echo over binary WS");

    // 4. Offline PLC driver MUST fail fast (< 1s) with 503 Service Unavailable and NOT poison TagEngine
    let offline_deploy = http
        .post(format!("{}/api/v1/drivers", h.base_url()))
        .json(&json!({
            "id": "modbus-plc-offline",
            "name": "Offline PLC",
            "protocol": "modbus_tcp",
            "endpoint": "modbus://127.0.0.1:1",
            "poll_interval_ms": 100,
            "enabled": true,
            "params": { "unit_id": 1, "timeout_ms": 150 },
            "tags": [
                { "path": "PLC/Offline/Cmd", "address": "hr:10:u16", "data_type": "f64", "writable": true }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_deploy.status(), reqwest::StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(250)).await;

    let started = std::time::Instant::now();
    let offline_write = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({ "path": "PLC/Offline/Cmd", "value": 42 }))
        .send()
        .await
        .unwrap();
    let elapsed_ms = started.elapsed().as_millis();
    assert_eq!(offline_write.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        elapsed_ms < 1500,
        "offline PLC write should fail fast, took {elapsed_ms}ms"
    );
    if let Some(vtq) = h.state.tag_engine.read_by_path("PLC/Offline/Cmd") {
        assert_ne!(
            vtq.value,
            TagValue::F64(42.0),
            "TagEngine must NOT be polluted with 42.0 when physical PLC write fails"
        );
        assert_eq!(vtq.quality, Quality::UNCERTAIN_INITIAL);
    }

    h.state.shutdown_dynamic_drivers().await;
    plc_handle.abort();
}

#[tokio::test]
async fn api_token_and_read_only_security_guardrails() {
    let tag_engine = Arc::new(TagEngine::with_capacity(64, 16));
    let reg = TagRegistration::simple("Plant/Oven/Zone1/Setpoint", DataType::F64);
    tag_engine.register_tag(&reg).unwrap();

    let state = CollectorState::new(tag_engine)
        .with_api_token(Some("mimi-top-secret-token".to_string()))
        .with_read_only(true);
    let worker_token = state.script_manager.worker_token().to_string();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let base = format!("http://{addr}");
    let http = Client::new();

    // 1. `/health` stays accessible without token for Docker / K8s liveness probes
    let health = http.get(format!("{base}/health")).send().await.unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);

    // 2. Protected REST endpoints reject missing or wrong token with 401
    let no_auth = http.get(format!("{base}/api/v1/tags")).send().await.unwrap();
    assert_eq!(no_auth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let wrong_auth = http
        .get(format!("{base}/api/v1/tags"))
        .header("Authorization", "Bearer wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_auth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 3. Bearer, X-API-Key, query `?token=`, and valid `X-Worker-Token` all pass
    let bearer_ok = http
        .get(format!("{base}/api/v1/tags"))
        .header("Authorization", "Bearer mimi-top-secret-token")
        .send()
        .await
        .unwrap();
    assert_eq!(bearer_ok.status(), reqwest::StatusCode::OK);

    let apikey_ok = http
        .get(format!("{base}/api/v1/tags"))
        .header("X-API-Key", "mimi-top-secret-token")
        .send()
        .await
        .unwrap();
    assert_eq!(apikey_ok.status(), reqwest::StatusCode::OK);

    let query_ok = http
        .get(format!("{base}/api/v1/tags?token=mimi-top-secret-token"))
        .send()
        .await
        .unwrap();
    assert_eq!(query_ok.status(), reqwest::StatusCode::OK);

    let worker_ok = http
        .get(format!("{base}/api/v1/tags"))
        .header("X-Worker-Token", &worker_token)
        .send()
        .await
        .unwrap();
    assert_eq!(worker_ok.status(), reqwest::StatusCode::OK);

    // 4. WebSocket `/ws/v1/tags` rejects unauthenticated upgrade and accepts `?token=`
    let ws_unauth = tokio_tungstenite::connect_async(format!("ws://{addr}/ws/v1/tags")).await;
    assert!(ws_unauth.is_err(), "unauthenticated WS upgrade must be rejected");

    let (mut ws_stream, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/v1/tags?token=mimi-top-secret-token"
    ))
    .await
    .expect("authenticated WS upgrade via ?token= must succeed");
    let _ = ws_stream.close(None).await;

    // 5. `--read-only` rejects `POST /api/v1/tags/write` with 403 Forbidden even when authenticated
    let ro_write = http
        .post(format!("{base}/api/v1/tags/write"))
        .header("Authorization", "Bearer mimi-top-secret-token")
        .json(&json!({ "path": "Plant/Oven/Zone1/Setpoint", "value": 195.0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(ro_write.status(), reqwest::StatusCode::FORBIDDEN);

    server.abort();
}

/// Minimal in-process MQTT 3.1.1 mock broker packet reader for E2E verification.
async fn read_mock_broker_packet(
    stream: &mut tokio::net::TcpStream,
) -> Option<(u8, u8, Vec<u8>)> {
    use tokio::io::AsyncReadExt;
    let mut first = [0u8; 1];
    stream.read_exact(&mut first).await.ok()?;
    let pkt_type = first[0] >> 4;
    let flags = first[0] & 0x0F;
    let mut mult = 1usize;
    let mut rem = 0usize;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).await.ok()?;
        rem += usize::from(b[0] & 0x7F) * mult;
        if b[0] & 0x80 == 0 {
            break;
        }
        mult *= 128;
    }
    let mut body = vec![0u8; rem];
    if rem > 0 {
        stream.read_exact(&mut body).await.ok()?;
    }
    Some((pkt_type, flags, body))
}

#[tokio::test]
async fn prometheus_metrics_and_northbound_mqtt_sparkplug_b_e2e() {
    use suremimi_collector_server::{
        decode_spb_payload, encode_spb_payload, spb_datatype, MqttBridgeConfig, MqttPayloadFormat,
        SpbMetric, SpbPayload, SpbValue,
    };
    use tokio::io::AsyncWriteExt;

    let h = TestHarness::start("mqtt-spb-prom").await;
    let http = Client::new();

    // Seed an initial tag value before connecting MQTT so NBIRTH captures it
    let oven_id = h.tag_engine.lookup("Plant/Paint/Oven/Zone1/ActTemp").unwrap();
    h.tag_engine
        .write_value(oven_id, &TagValue::F64(182.5), 1_766_160_000_000_000_000, Quality::GOOD)
        .unwrap();

    // Start in-process mock MQTT 3.1.1 broker capturing CONNECT, SUBSCRIBE, and PUBLISH packets
    let broker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker_addr = broker_listener.local_addr().unwrap();

    let captured_publishes = Arc::new(std::sync::Mutex::new(Vec::<(String, Vec<u8>)>::new()));
    let captured_connect = Arc::new(std::sync::Mutex::new(Option::<Vec<u8>>::None));
    let cap_pub_bg = captured_publishes.clone();
    let cap_conn_bg = captured_connect.clone();

    let (rebirth_tx, mut rebirth_rx) = tokio::sync::mpsc::channel::<()>(2);

    let broker_handle = tokio::spawn(async move {
        let (mut sock, _) = broker_listener.accept().await.unwrap();
        // 1. Expect CONNECT
        let (pt, _, body) = read_mock_broker_packet(&mut sock).await.unwrap();
        assert_eq!(pt, 1, "expected MQTT CONNECT");
        *cap_conn_bg.lock().unwrap() = Some(body);
        // Reply CONNACK (accepted)
        sock.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();

        loop {
            tokio::select! {
                pkt = read_mock_broker_packet(&mut sock) => {
                    let Some((pkt_type, flags, body)) = pkt else { break; };
                    match pkt_type {
                        8 => {
                            // SUBSCRIBE -> SUBACK
                            let pid = u16::from_be_bytes([body[0], body[1]]);
                            sock.write_all(&[0x90, 0x03, (pid >> 8) as u8, (pid & 0xFF) as u8, 0x00]).await.unwrap();
                        }
                        3 => {
                            // PUBLISH
                            let tlen = u16::from_be_bytes([body[0], body[1]]) as usize;
                            let topic = std::str::from_utf8(&body[2..2 + tlen]).unwrap().to_string();
                            let qos = (flags >> 1) & 0x03;
                            let mut cur = 2 + tlen;
                            if qos == 1 {
                                let pid = u16::from_be_bytes([body[cur], body[cur + 1]]);
                                cur += 2;
                                sock.write_all(&[0x40, 0x02, (pid >> 8) as u8, (pid & 0xFF) as u8]).await.unwrap();
                            }
                            let payload = body[cur..].to_vec();
                            cap_pub_bg.lock().unwrap().push((topic, payload));
                        }
                        12 => {
                            // PINGREQ -> PINGRESP
                            sock.write_all(&[0xD0, 0x00]).await.unwrap();
                        }
                        _ => {}
                    }
                }
                Some(()) = rebirth_rx.recv() => {
                    // Send Sparkplug B NCMD Rebirth to SureMimi
                    let ncmd_topic = "spBv1.0/Plant-A/NCMD/mimi-edge-01";
                    let ncmd_payload = encode_spb_payload(&SpbPayload {
                        timestamp_ms: 1_766_160_005_000,
                        seq: None,
                        metrics: vec![SpbMetric {
                            name: Some("Node Control/Rebirth".to_string()),
                            alias: None,
                            timestamp_ms: None,
                            datatype: spb_datatype::BOOLEAN,
                            value: SpbValue::Boolean(true),
                        }],
                    });
                    let mut pkt = Vec::new();
                    pkt.push(0x30); // QoS 0 PUBLISH
                    let rem = 2 + ncmd_topic.len() + ncmd_payload.len();
                    assert!(rem < 128);
                    pkt.push(rem as u8);
                    pkt.extend_from_slice(&(ncmd_topic.len() as u16).to_be_bytes());
                    pkt.extend_from_slice(ncmd_topic.as_bytes());
                    pkt.extend_from_slice(&ncmd_payload);
                    sock.write_all(&pkt).await.unwrap();
                }
            }
        }
    });

    // Spawn Sparkplug B bridge with QoS 1
    let mut mqtt_cfg = MqttBridgeConfig::new(format!("mqtt://{broker_addr}"));
    mqtt_cfg.format = MqttPayloadFormat::SparkplugB;
    mqtt_cfg.group_id = "Plant-A".to_string();
    mqtt_cfg.edge_node_id = "mimi-edge-01".to_string();
    mqtt_cfg.qos = 1;
    let mqtt_handle = h.state.spawn_mqtt_bridge(mqtt_cfg);

    // Wait for NBIRTH
    for _ in 0..40 {
        if !captured_publishes.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Verify CONNECT carried LWT NDEATH topic
    let connect_raw = captured_connect.lock().unwrap().clone().expect("CONNECT captured");
    assert!(
        connect_raw
            .windows("spBv1.0/Plant-A/NDEATH/mimi-edge-01".len())
            .any(|w| w == b"spBv1.0/Plant-A/NDEATH/mimi-edge-01"),
        "CONNECT packet must register Sparkplug B NDEATH LWT topic"
    );

    // Trigger live COV write -> should publish NDATA (seq=1)
    h.tag_engine
        .write_value(oven_id, &TagValue::F64(191.25), 1_766_160_001_000_000_000, Quality::GOOD)
        .unwrap();
    for _ in 0..40 {
        if captured_publishes.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Trigger NCMD Rebirth -> should publish fresh NBIRTH (seq=0, bdSeq=1)
    rebirth_tx.send(()).await.unwrap();
    for _ in 0..40 {
        if captured_publishes.lock().unwrap().len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let pubs = captured_publishes.lock().unwrap().clone();
    assert!(pubs.len() >= 3, "expected NBIRTH + NDATA + Rebirth NBIRTH, got {}", pubs.len());

    // 1. Validate first NBIRTH (seq=0, bdSeq=0, includes Oven ActTemp=182.5)
    assert_eq!(pubs[0].0, "spBv1.0/Plant-A/NBIRTH/mimi-edge-01");
    let nbirth1 = decode_spb_payload(&pubs[0].1).unwrap();
    assert_eq!(nbirth1.seq, Some(0));
    assert!(nbirth1
        .metrics
        .iter()
        .any(|m| m.name.as_deref() == Some("bdSeq") && m.value == SpbValue::UInt64(0)));
    assert!(nbirth1.metrics.iter().any(|m| {
        m.name.as_deref() == Some("Plant/Paint/Oven/Zone1/ActTemp")
            && m.value == SpbValue::Double(182.5)
    }));

    // 2. Validate NDATA carries Oven ActTemp=191.25 (tolerating any prior seeded COV drained after NBIRTH)
    let ndata_matched = pubs.iter().skip(1).any(|(topic, payload)| {
        topic == "spBv1.0/Plant-A/NDATA/mimi-edge-01"
            && decode_spb_payload(payload)
                .map(|p| {
                    p.metrics.iter().any(|m| {
                        m.name.as_deref() == Some("Plant/Paint/Oven/Zone1/ActTemp")
                            && m.value == SpbValue::Double(191.25)
                    })
                })
                .unwrap_or(false)
    });
    assert!(
        ndata_matched,
        "expected an NDATA publish carrying Plant/Paint/Oven/Zone1/ActTemp=191.25"
    );

    // 3. Validate Rebirth NBIRTH (seq=0, bdSeq=1)
    let rebirth_pub = pubs
        .iter()
        .skip(2)
        .find(|(t, _)| t == "spBv1.0/Plant-A/NBIRTH/mimi-edge-01")
        .expect("expected NCMD Rebirth NBIRTH");
    let nbirth2 = decode_spb_payload(&rebirth_pub.1).unwrap();
    assert_eq!(nbirth2.seq, Some(0));
    assert!(nbirth2
        .metrics
        .iter()
        .any(|m| m.name.as_deref() == Some("bdSeq") && m.value == SpbValue::UInt64(1)));

    // 4. Verify Prometheus `/metrics` AND `/metric` exposition format 0.0.4
    for endpoint in ["/metrics", "/metric"] {
        let resp = http
            .get(format!("{}{endpoint}", h.base_url()))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert!(ct.contains("text/plain"), "unexpected content-type: {ct}");
        let body = resp.text().await.unwrap();
        assert!(body.contains("suremimi_build_info{"));
        assert!(body.contains("suremimi_tags_total{kind=\"device\"}"));
        assert!(body.contains("suremimi_tag_writes_total "));
        assert!(body.contains("suremimi_historian_wal_pending_frames "));
        assert!(body.contains("suremimi_mqtt_connected{format=\"sparkplug_b\"} 1"));
        assert!(body.contains("suremimi_mqtt_births_total{format=\"sparkplug_b\"} 2"));
    }

    mqtt_handle.abort();
    broker_handle.abort();
}

#[tokio::test]
async fn ontology_ot_contract_derives_udt_strips_ui_and_instantiates_live_uns_tags() {
    let h = TestHarness::start("ontology-ot-udt").await;
    let http = reqwest::Client::new();

    // Shared `*.ontology.yaml` containing BOTH OT contract and UI projections (symbol/drawer/detail)
    let shared_ontology_yaml = r#"
apiVersion: sureaugen.ontology/v1
kind: ObjectType
id: vfd_fan
name: 变频离心风机
group: 工艺驱动设备
parameters: [dbNo]
historyTarget: st_vfd_fan
properties:
  - key: FreqHz
    label: 变频输出频率
    dataType: Float32
    unit: Hz
    deadbandMode: Absolute
    deadbandValue: 0.1
    fallback: "44.5"
  - key: SafetyOk
    path: IL/SafetyOk
    dataType: Bool
actions:
  - key: Start
    path: CB/Start
    controlType: pulse
  - key: FreqSP
    path: CB/FreqSP
    controlType: setpoint
    unit: Hz
symbol:
  viewBox: "-24 -24 48 48"
  svgBody: "<circle cx='0' cy='0' r='20' />"
drawer:
  sections:
    - id: hero
      kind: hero_kv
      title: 实时工况
"#;

    // 1. PUT `/api/v1/ontology/vfd_fan`
    let put_resp = http
        .put(format!("{}/api/v1/ontology/vfd_fan", h.base_url()))
        .json(&serde_json::json!({ "yaml": shared_ontology_yaml }))
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), reqwest::StatusCode::OK);
    let put_body: serde_json::Value = put_resp.json().await.unwrap();
    assert_eq!(put_body["id"], "vfd_fan");
    assert_eq!(put_body["membersCount"], 4);
    assert_eq!(put_body["udt"]["name"], "vfd_fan");
    assert_eq!(put_body["udt"]["history_target"], "st_vfd_fan");

    // 2. GET `/api/v1/ontology` confirms headless SureMimi kept ONLY the OT data contract (no symbol/drawer)
    let list_body: serde_json::Value = http
        .get(format!("{}/api/v1/ontology", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items = list_body["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    let stored_yaml = items[0]["yaml"].as_str().unwrap();
    assert!(stored_yaml.contains("FreqHz"));
    assert!(!stored_yaml.contains("svgBody"), "headless SureMimi must not persist UI SVG");
    assert!(!stored_yaml.contains("drawer"), "headless SureMimi must not persist UI drawer");

    // 3. POST `/api/v1/ontology/vfd_fan/instantiate` expands UDT members into live UNS tags
    let inst_resp = http
        .post(format!("{}/api/v1/ontology/vfd_fan/instantiate", h.base_url()))
        .json(&serde_json::json!({ "basePath": "Plant/Paint/L1VVB1/513VA" }))
        .send()
        .await
        .unwrap();
    assert_eq!(inst_resp.status(), reqwest::StatusCode::OK);
    let inst_body: serde_json::Value = inst_resp.json().await.unwrap();
    let created = inst_body["tagsCreated"].as_array().unwrap();
    assert_eq!(created.len(), 4);
    assert!(created
        .iter()
        .any(|v| v.as_str() == Some("Plant/Paint/L1VVB1/513VA/FreqHz")));
    assert!(created
        .iter()
        .any(|v| v.as_str() == Some("Plant/Paint/L1VVB1/513VA/CB/FreqSP")));

    // 4. Live tags are immediately queryable via `/api/v1/tags`
    let tags_body: serde_json::Value = http
        .get(format!(
            "{}/api/v1/tags?prefix=Plant/Paint/L1VVB1/513VA",
            h.base_url()
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tags = tags_body["tags"].as_array().unwrap();
    assert!(tags.len() >= 4, "expected >=4 instantiated UNS tags, got {}", tags.len());

    // 5. DELETE `/api/v1/ontology/vfd_fan`
    let del_resp = http
        .delete(format!("{}/api/v1/ontology/vfd_fan", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn dynamic_runtime_config_hot_swaps_historian_enforces_readonly_syncs_core_and_persists() {
    use std::collections::BTreeMap;
    use suremimi_collector_server::{
        apply_core_pulled_runtime, parse_core_runtime_properties, BootstrapRuntimeInfo,
    };
    use suremimi_core_types::RuntimeConfig;

    let tmp_dir = std::env::temp_dir().join(format!(
        "suremimi-runtime-cfg-{}",
        uuid::Uuid::new_v4()
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let state_path = tmp_dir.join("mimi-state.json");

    // 1. Mock TDengine v3 REST SQL server capturing SQL & responding to SELECT SERVER_VERSION()
    let captured_sql: Arc<parking_lot::Mutex<Vec<(String, String)>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let captured_srv = Arc::clone(&captured_sql);
    let td_app = axum::Router::new()
        .route(
            "/rest/sql",
            axum::routing::post({
                let cap = Arc::clone(&captured_srv);
                move |body: String| async move {
                    cap.lock().push(("/rest/sql".to_string(), body));
                    axum::Json(serde_json::json!({
                        "code": 0,
                        "data": [["3.4.0.0.community"]],
                        "rows": 1
                    }))
                }
            }),
        )
        .route(
            "/rest/sql/{db}",
            axum::routing::post({
                let cap = Arc::clone(&captured_srv);
                move |axum::extract::Path(db): axum::extract::Path<String>, body: String| async move {
                    cap.lock().push((format!("/rest/sql/{db}"), body));
                    axum::Json(serde_json::json!({
                        "code": 0,
                        "data": [["3.4.0.0.community"]],
                        "rows": 1
                    }))
                }
            }),
        );
    let td_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let td_addr = td_listener.local_addr().unwrap();
    let td_handle = tokio::spawn(async move {
        axum::serve(td_listener, td_app).await.unwrap();
    });

    // 2. Boot collector with memory historian + state_store + runtime context
    let tag_engine = Arc::new(TagEngine::with_capacity(64, 32));
    let mut reg = TagRegistration::simple("Plant/Oven/Zone1/PV", DataType::F64);
    reg.history_enabled = true;
    let temp_id = tag_engine.register_tag(&reg).unwrap();
    let mem_sink = Arc::new(MemorySink::new());
    let hist_cfg = HistorianPipelineConfig::new(WalConfig::new(tmp_dir.clone()));
    let (pipeline, _) = HistorianPipeline::start_with_memory_sink_replay(hist_cfg, mem_sink.clone()).unwrap();
    let store = Arc::new(MimiStateStore::new(state_path.clone()));
    let state = CollectorState::new(tag_engine.clone())
        .with_historian(Arc::new(pipeline))
        .with_history_sink(mem_sink)
        .with_historian_sink_meta("memory", None)
        .with_state_store(store);
    state.configure_runtime_context(
        RuntimeConfig::default(),
        BootstrapRuntimeInfo {
            instance_id: "mimi-dyn-01".to_string(),
            bind_addr: "127.0.0.1:0".to_string(),
            wal_dir: Some(tmp_dir.display().to_string()),
            augen_urls: vec!["ws://127.0.0.1:8090/ws/v1/gan/mimi".to_string()],
            core_url: None,
            config_dir: None,
        },
        Some(tmp_dir.clone()),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    let cov_handle = state.spawn_cov_bridge(64);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = build_router(state.clone());
    let srv_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let base = format!("http://{addr}");
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // 3. Test historian probe against mock TDengine before switching
    let probe_res: Value = http
        .post(format!("{base}/api/v1/historian/test"))
        .json(&serde_json::json!({
            "historian": {
                "sink": "tdengine",
                "tdengine": {
                    "endpoint_url": format!("http://{td_addr}"),
                    "database": "suremimi",
                    "username": "root",
                    "password": "Secret#Password!"
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(probe_res["ok"], true, "probe_res={probe_res}");
    assert_eq!(probe_res["server_version"], "3.4.0.0.community");

    // 4. PUT /api/v1/runtime/config: hot-swap historian to TDengine + update node metadata + read_only
    let put_res: Value = http
        .put(format!("{base}/api/v1/runtime/config"))
        .json(&serde_json::json!({
            "node": {
                "display_name": "涂装车间主数采",
                "site": "Plant-SZ",
                "workshop": "PaintShop"
            },
            "server": {
                "read_only": true
            },
            "policy": {
                "inherit_core_historian": false,
                "inherit_core_mqtt": true
            },
            "historian": {
                "sink": "tdengine",
                "enable_sdt": false,
                "flush_interval_ms": 20,
                "tdengine": {
                    "endpoint_url": format!("http://{td_addr}"),
                    "database": "suremimi",
                    "super_table": "st_analog",
                    "username": "root",
                    "password": "Secret#Password!",
                    "auto_create_schema": true,
                    "super_tables": [
                        { "name": "st_analog", "mode": "narrow", "schema": "numeric", "extra_tags": ["workshop"] }
                    ]
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(put_res["ok"], true, "put_res={put_res}");
    assert_eq!(put_res["historian_restarted"], true);
    // Secret MUST be redacted on GET/PUT view
    assert_eq!(
        put_res["view"]["effective"]["historian"]["tdengine"]["password"],
        "***"
    );
    assert_eq!(put_res["view"]["secrets_present"]["tdengine_password"], true);
    assert_eq!(put_res["view"]["active_historian"]["sink"], "tdengine");

    // 5. Verify live write triggers TDengine CREATE STABLE + INSERT through hot-swapped pipeline!
    tag_engine
        .write_value(temp_id, &TagValue::F64(188.5), 1_735_000_010_000_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    state
        .active_historian()
        .unwrap()
        .wait_until_drained(Duration::from_secs(2))
        .await
        .unwrap();
    {
        let sqls = captured_sql.lock();
        assert!(
            sqls.iter().any(|(_, s)| s.contains("CREATE STABLE IF NOT EXISTS `st_analog`")),
            "expected CREATE STABLE on hot-swapped TDengine sink, got: {sqls:?}"
        );
        assert!(
            sqls.iter().any(|(_, s)| s.contains("INSERT INTO") && s.contains("188.5")),
            "expected INSERT INTO on hot-swapped TDengine sink, got: {sqls:?}"
        );
    }

    // 6. Verify read_only hot toggle blocks POST /api/v1/tags/write with 403
    let wr_resp = http
        .post(format!("{base}/api/v1/tags/write"))
        .json(&serde_json::json!({ "path": "Plant/Oven/Zone1/PV", "value": 190.0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(wr_resp.status(), reqwest::StatusCode::FORBIDDEN);

    // 7. Re-submit PUT /api/v1/runtime/config with blank password -> existing secret MUST be preserved!
    let keep_secret_res: Value = http
        .put(format!("{base}/api/v1/runtime/config"))
        .json(&serde_json::json!({
            "server": { "read_only": false },
            "historian": {
                "sink": "tdengine",
                "tdengine": {
                    "endpoint_url": format!("http://{td_addr}"),
                    "database": "suremimi",
                    "super_table": "st_analog",
                    "username": "root",
                    "password": ""
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(keep_secret_res["ok"], true);
    assert_eq!(
        state.runtime_store.read().effective().historian.tdengine.password.as_deref(),
        Some("Secret#Password!")
    );

    // 8. TCP Protocols API (YAML + structured JSON + disk file)
    let tcp_put: Value = http
        .put(format!("{base}/api/v1/tcp-protocols"))
        .json(&serde_json::json!({
            "restart_worker": false,
            "channels": {
                "plc_linksynk": {
                    "role": "server",
                    "host": "0.0.0.0",
                    "port": 9100,
                    "framing": { "mode": "delimiter", "delimiter": "\\r\\n" }
                }
            }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tcp_put["channel_count"], 1);
    assert!(tcp_put["yaml"].as_str().unwrap().contains("plc_linksynk"));

    // 9. Scan Classes API + Tag Config Patch API + Config Export API
    let sc_put: Value = http
        .put(format!("{base}/api/v1/scan-classes"))
        .json(&serde_json::json!({
            "scan_classes": [
                { "name": "ultra_50ms", "interval_ms": 50, "mode": "poll" },
                { "name": "default_1000ms", "interval_ms": 1000, "mode": "poll" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sc_put["scan_classes"].as_array().unwrap().len(), 2);

    let patch_res: Value = http
        .patch(format!("{base}/api/v1/tags/config"))
        .json(&serde_json::json!({
            "path": "Plant/Oven/Zone1/PV",
            "history_enabled": false,
            "history_target": "st_oven_custom",
            "sdt_deviation": 0.25
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patch_res["ok"], true);
    assert_eq!(patch_res["updated"], 1);
    assert!(!tag_engine.is_history_enabled(temp_id));

    let exp_res: Value = http
        .get(format!("{base}/api/v1/config/export"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(exp_res["runtime_yaml"].as_str().unwrap().contains("PaintShop"));
    assert!(!exp_res["runtime_yaml"].as_str().unwrap().contains("Secret#Password!"));
    assert!(exp_res["tcp_protocols_yaml"].as_str().unwrap().contains("plc_linksynk"));

    // 10. Core Config Server property parsing & inheritance guard
    let core_props = BTreeMap::from([
        ("suremimi.historian.sink".to_string(), "tdengine".to_string()),
        (
            "suremimi.historian.tdengine.endpoint-url".to_string(),
            "http://10.0.0.99:6041".to_string(),
        ),
        (
            "suremimi.historian.tdengine.database".to_string(),
            "core_shared_ts".to_string(),
        ),
    ]);
    let core_rt = parse_core_runtime_properties(&core_props);
    // Because policy.inherit_core_historian == false, applying Core snapshot MUST NOT overwrite local TDengine!
    let swapped = apply_core_pulled_runtime(&state, core_rt, "hash-core-1".to_string())
        .await
        .unwrap();
    assert!(!swapped);
    assert_eq!(
        state.runtime_store.read().effective().historian.tdengine.database.as_deref(),
        Some("suremimi")
    );

    // 11. Persistence check: flush & verify mimi-state.json reloads cleanly on a fresh state!
    state.persist_state();
    let fresh_engine = Arc::new(TagEngine::with_capacity(64, 32));
    let _ = fresh_engine.register_tag(&TagRegistration::simple("Plant/Oven/Zone1/PV", DataType::F64));
    let fresh_state =
        CollectorState::new(fresh_engine).with_state_store(Arc::new(MimiStateStore::new(state_path)));
    let _ = fresh_state.restore_persisted_state().unwrap();
    assert_eq!(
        fresh_state.runtime_store.read().override_runtime.historian.tdengine.database.as_deref(),
        Some("suremimi")
    );
    assert_eq!(fresh_state.scan_classes.read().len(), 2);
    assert!(fresh_state.tcp_protocols_yaml.read().contains("plc_linksynk"));

    cov_handle.abort();
    srv_handle.abort();
    td_handle.abort();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[tokio::test]
async fn historian_groups_periodic_watchdog_dirty_sanitizer_cleanup_and_tags_pagination_end_to_end() {
    use suremimi_historian::{HistorianPipeline, HistorianPipelineConfig, HistoryPoint, MemorySink, WalConfig};

    let tmp_dir = std::env::temp_dir().join(format!(
        "suremimi-hist-policy-e2e-{}",
        uuid::Uuid::new_v4().simple()
    ));
    let wal_dir = tmp_dir.join("wal");

    let tag_engine = Arc::new(TagEngine::with_capacity(64, 32));
    let reg_hist = |path: &str, dt: DataType| {
        let mut r = TagRegistration::simple(path, dt);
        r.history_enabled = true;
        tag_engine.register_tag(&r).unwrap()
    };
    let proc_id = reg_hist("Plant/Paint/Oven/Temp", DataType::F64);
    let energy_id = reg_hist("Plant/Energy/Meter01/PowerKW", DataType::F64);
    let quiet_id = reg_hist("Plant/Safety/Line1/ValveOpen", DataType::I64);
    let extra1_id = tag_engine
        .register_tag(&TagRegistration::simple("Plant/Z/TagA", DataType::F64))
        .unwrap();
    let extra2_id = tag_engine
        .register_tag(&TagRegistration::simple("Plant/Z/TagB", DataType::F64))
        .unwrap();
    let _ = (extra1_id, extra2_id);

    let mem_sink = Arc::new(MemorySink::with_max_points_per_tag(2000));
    let mut hcfg = HistorianPipelineConfig::new(WalConfig::new(wal_dir.clone()));
    hcfg.enable_sdt = false;
    hcfg.flush_interval_ms = 20;
    let pipeline = Arc::new(HistorianPipeline::start(hcfg, mem_sink.clone()).unwrap());

    let state = CollectorState::new(tag_engine.clone())
        .with_historian(pipeline.clone())
        .with_history_sink(mem_sink.clone())
        .with_historian_sink_meta("memory", None);

    let cov_handle = state.spawn_cov_bridge(256);
    let sched_handle = state.spawn_history_scheduler();

    let app = build_router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let base = format!("http://{addr}");
    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Configure Historian Storage Groups & global dirty-data sanitization via PUT /api/v1/historian/groups
    let grp_put: Value = http
        .put(format!("{base}/api/v1/historian/groups"))
        .json(&serde_json::json!({
            "default_group": "process_onchange",
            "groups": [
                {
                    "name": "process_onchange",
                    "mode": "on_change",
                    "min_interval_ms": 0,
                    "max_gap_ms": 60000,
                    "deadband_mode": "absolute",
                    "deadband_value": 1.0,
                    "min_change": 1.0,
                    "dirty_data": {
                        "reject_non_finite": true,
                        "quality_policy": "transition_only",
                        "valid_range": [0.0, 300.0],
                        "sentinel_values": [32767.0, -32768.0],
                        "max_future_skew_ms": 5000,
                        "reject_backward_timestamps": true,
                        "on_violation": "drop"
                    }
                },
                {
                    "name": "energy_periodic",
                    "mode": "periodic",
                    "sample_interval_ms": 100,
                    "deadband_mode": "none",
                    "dirty_data": {
                        "reject_non_finite": true,
                        "quality_policy": "drop_bad",
                        "valid_range": [0.0, 10000.0],
                        "on_violation": "drop"
                    }
                },
                {
                    "name": "quiet_watchdog",
                    "mode": "on_change",
                    "max_gap_ms": 250,
                    "deadband_mode": "none"
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(grp_put["default_group"], "process_onchange");
    assert_eq!(grp_put["groups"].as_array().unwrap().len(), 3);

    // 2. Bind per-tag groups live via PATCH /api/v1/tags/config
    let patch_res: Value = http
        .patch(format!("{base}/api/v1/tags/config"))
        .json(&serde_json::json!({
            "patches": [
                { "path": "Plant/Energy/Meter01/PowerKW", "history_group": "energy_periodic" },
                { "path": "Plant/Safety/Line1/ValveOpen", "history_group": "quiet_watchdog" }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(patch_res["ok"], true);
    assert_eq!(patch_res["updated"], 2);

    // Verify GET /api/v1/historian/groups reports the active 100ms periodic bucket!
    let grp_get: Value = http
        .get(format!("{base}/api/v1/historian/groups"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(grp_get["active_periodic_buckets"]["100"], 1);

    // 3. Seed values:
    //    - Process tag receives valid point, tiny jitter (filtered by deadband/min_change),
    //      NaN (dropped), sentinel 32767 (dropped), out-of-range 999 (dropped),
    //      and repeated BAD spam (only first BAD kept by transition_only!).
    //    - Energy tag initialized to 420.5 (periodic scheduler should sample it every 100ms even when static!).
    //    - Quiet tag initialized to 1 and NEVER touched again (max_gap_ms=250 watchdog must keep emitting heartbeats!).
    let base_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap() - 500_000_000;
    tag_engine
        .write_value(energy_id, &TagValue::F64(420.5), base_ns, Quality::GOOD)
        .unwrap();
    tag_engine
        .write_value(quiet_id, &TagValue::I64(1), base_ns, Quality::GOOD)
        .unwrap();

    tag_engine
        .write_value(proc_id, &TagValue::F64(180.0), base_ns, Quality::GOOD)
        .unwrap();
    tag_engine
        .write_value(proc_id, &TagValue::F64(180.3), base_ns + 10_000_000, Quality::GOOD)
        .unwrap(); // filtered by deadband=1.0
    tag_engine
        .write_value(proc_id, &TagValue::F64(f64::NAN), base_ns + 20_000_000, Quality::GOOD)
        .unwrap(); // dropped non_finite
    tag_engine
        .write_value(proc_id, &TagValue::F64(32767.0), base_ns + 30_000_000, Quality::GOOD)
        .unwrap(); // dropped sentinel
    tag_engine
        .write_value(proc_id, &TagValue::F64(999.0), base_ns + 40_000_000, Quality::GOOD)
        .unwrap(); // dropped out_of_range
    tag_engine
        .write_value(proc_id, &TagValue::F64(185.0), base_ns + 50_000_000, Quality::GOOD)
        .unwrap(); // accepted (delta >= 1.0)
    tag_engine
        .write_value(proc_id, &TagValue::F64(185.0), base_ns + 60_000_000, Quality::BAD)
        .unwrap(); // first BAD transition accepted
    tag_engine
        .write_value(proc_id, &TagValue::F64(185.0), base_ns + 70_000_000, Quality::BAD)
        .unwrap(); // duplicate BAD dropped (TagEngine may dedupe same VTQ, so bump value to trigger COV!)
    tag_engine
        .write_value(proc_id, &TagValue::F64(186.0), base_ns + 80_000_000, Quality::BAD)
        .unwrap(); // duplicate BAD with different value -> MUST be dropped by transition_only!

    // Wait ~650ms for periodic sampling (100ms) + silent max_gap watchdog (250ms) + WAL flush
    tokio::time::sleep(Duration::from_millis(650)).await;
    pipeline.wait_until_drained(Duration::from_secs(2)).await.unwrap();

    // Verify process tag archived ONLY [180.0 GOOD, 185.0 GOOD, 185.0 BAD] — zero NaN/sentinel/out-of-range/BAD-spam!
    let proc_pts = mem_sink.query("Plant/Paint/Oven/Temp", None, None, 100);
    assert_eq!(proc_pts.len(), 3, "unexpected process points: {proc_pts:?}");
    assert_eq!(proc_pts[0].value, TagValue::F64(180.0));
    assert_eq!(proc_pts[1].value, TagValue::F64(185.0));
    assert!(proc_pts[2].quality.is_bad());

    // Verify periodic energy tag collected >= 3 aligned periodic samples despite never changing!
    let energy_pts = mem_sink.query("Plant/Energy/Meter01/PowerKW", None, None, 100);
    assert!(
        energy_pts.len() >= 3,
        "expected >= 3 periodic samples, got {}",
        energy_pts.len()
    );
    assert!(energy_pts.iter().all(|p| p.value == TagValue::F64(420.5)));

    // Verify completely silent quiet_id received >= 2 points from the true Max-Gap Watchdog!
    let quiet_pts = mem_sink.query("Plant/Safety/Line1/ValveOpen", None, None, 100);
    assert!(
        quiet_pts.len() >= 2,
        "expected >= 2 points (initial + max_gap heartbeat) on silent tag, got {}",
        quiet_pts.len()
    );

    // 4. Verify /api/v1/historian/stats and /metrics expose categorized sanitizer & mode counters!
    let stats: Value = http
        .get(format!("{base}/api/v1/historian/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(stats["sanitizer"]["dropped_non_finite"].as_u64().unwrap() >= 1);
    assert!(stats["sanitizer"]["dropped_sentinel"].as_u64().unwrap() >= 1);
    assert!(stats["sanitizer"]["dropped_out_of_range"].as_u64().unwrap() >= 1);
    assert!(stats["sanitizer"]["dropped_quality"].as_u64().unwrap() >= 1);
    assert!(stats["sanitizer"]["periodic_points"].as_u64().unwrap() >= 3);
    assert!(stats["sanitizer"]["heartbeat_points"].as_u64().unwrap() >= 1);

    let prom = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(prom.contains("suremimi_historian_dirty_dropped_total{reason=\"sentinel\"}"));
    assert!(prom.contains("suremimi_historian_periodic_points_total"));
    assert!(prom.contains("suremimi_historian_heartbeat_points_total"));

    // 5. Verify retroactive cleanup API (POST /api/v1/historian/cleanup) dry-run + live purge!
    //    Inject a legacy dirty point directly into MemorySink to simulate pre-existing bad TSDB rows.
    mem_sink
        .preload(vec![HistoryPoint::new(
            proc_id,
            "Plant/Paint/Oven/Temp",
            TagValue::F64(9999.0),
            base_ns - 10_000_000_000,
            Quality::GOOD,
        )]);
    let dry_cleanup: Value = http
        .post(format!("{base}/api/v1/historian/cleanup"))
        .json(&serde_json::json!({
            "tag_path": "Plant/Paint/Oven/Temp",
            "purge_bad_quality": true,
            "valid_range": [0.0, 300.0],
            "dry_run": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dry_cleanup["dry_run"], true);
    assert_eq!(dry_cleanup["matched_points"], 2); // 1 BAD + 1 out-of-range 9999.0
    assert_eq!(dry_cleanup["deleted_points"], 0);

    let live_cleanup: Value = http
        .post(format!("{base}/api/v1/historian/cleanup"))
        .json(&serde_json::json!({
            "tag_path": "Plant/Paint/Oven/Temp",
            "purge_bad_quality": true,
            "valid_range": [0.0, 300.0],
            "dry_run": false
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(live_cleanup["deleted_points"], 2);
    assert_eq!(
        mem_sink.query("Plant/Paint/Oven/Temp", None, None, 100).len(),
        2
    );

    // 6. Verify GET /api/v1/tags pagination (offset + total + limit + has_more)
    let page1: Value = http
        .get(format!("{base}/api/v1/tags?limit=2&offset=0"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page1["total"], 5);
    assert_eq!(page1["offset"], 0);
    assert_eq!(page1["limit"], 2);
    assert_eq!(page1["has_more"], true);
    assert_eq!(page1["tags"].as_array().unwrap().len(), 2);

    let page2: Value = http
        .get(format!("{base}/api/v1/tags?limit=2&offset=2"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page2["total"], 5);
    assert_eq!(page2["has_more"], true);
    assert_eq!(page2["tags"].as_array().unwrap().len(), 2);

    let page3: Value = http
        .get(format!("{base}/api/v1/tags?limit=2&offset=4"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page3["total"], 5);
    assert_eq!(page3["has_more"], false);
    assert_eq!(page3["tags"].as_array().unwrap().len(), 1);

    let mut all_paths = std::collections::BTreeSet::new();
    for page in [&page1, &page2, &page3] {
        for item in page["tags"].as_array().unwrap() {
            all_paths.insert(item["path"].as_str().unwrap().to_string());
        }
    }
    assert_eq!(all_paths.len(), 5);

    sched_handle.abort();
    cov_handle.abort();
    srv_handle.abort();
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
