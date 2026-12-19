//! End-to-end integration tests for the Cross-Platform Managed Python 3.11+ Sidecar Script Engine:
//! 1. Real Rust Axum server spawning real `python3 -m suremimi.worker` over authenticated `/ws/v1/worker`
//!    (including `401 Unauthorized` token verification & worker restart)
//! 2. Multi-source Python `@derived_tag(sources=[...], target=...)` updating `TagEngine` & `/ws/v1/tags`
//! 3. Closed-loop `@on_tag_change` calling `await ctx.write_plc(...)` against a real loopback Modbus TCP server
//! 4. Sandboxed zero-side-effect `POST /api/v1/scripts/{id}/dry-run` & `/api/v1/scripts/dry-run`
//! 5. Fault isolation (`ZeroDivisionError`) & timeout enforcement (`timeout_ms=200`) alongside healthy sibling
//! 6. Cross-engine Rust + Python derived-tag DAG cycle rejection (`400 Bad Request`) in both directions
//! 7. Loop breaker (`trigger_depth > 4` -> `409 Conflict`) on `/api/v1/tags/write` & `/api/v1/memory-tags/write`
//! 8. Zero-orphan stdin EOF death-sentinel (dropping parent stdin pipe exits Python worker in < 2s)
//! 9. Persistence across restart (`mimi-state.json` + `{wal_dir}/scripts/{id}.py`)

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use suremimi_collector_server::{
    build_router, decode_delta_batch, resolve_python_binary, resolve_python_sdk_dir,
    CollectorState, MimiStateStore, NodeIdentity, PythonWorkerConfig,
};
use suremimi_core_types::{DataType, Quality, TagValue};
use suremimi_historian::{HistorianPipeline, HistorianPipelineConfig, MemorySink, WalConfig};
use suremimi_tag_engine::{TagEngine, TagRegistration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMsg;

struct ScriptTestHarness {
    addr: SocketAddr,
    state: CollectorState,
    tag_engine: Arc<TagEngine>,
    wal_dir: PathBuf,
    cleanup_on_drop: bool,
    server_handle: tokio::task::JoinHandle<()>,
    _bridge_handle: tokio::task::JoinHandle<()>,
}

impl ScriptTestHarness {
    async fn start(label: &str, start_worker: bool) -> Self {
        let unique = uuid::Uuid::new_v4().simple().to_string();
        let wal_dir = std::env::temp_dir().join(format!(
            "suremimi-py-script-it-{label}-{}-{}",
            std::process::id(),
            &unique[..8]
        ));
        let _ = std::fs::remove_dir_all(&wal_dir);
        Self::start_in_dir(wal_dir, true, start_worker).await
    }

    async fn start_in_dir(wal_dir: PathBuf, cleanup_on_drop: bool, start_worker: bool) -> Self {
        let tag_engine = Arc::new(TagEngine::with_capacity(128, 48));
        for (path, dt) in [
            ("Plant/Oven/Temp", DataType::F64),
            ("Plant/Oven/SetPoint", DataType::F64),
            ("Plant/Fault/Trigger", DataType::F64),
            ("Plant/Cycle/A", DataType::F64),
            ("Plant/Cycle2/X", DataType::F64),
            ("Plant/Persist/Input", DataType::F64),
        ] {
            let mut reg = TagRegistration::simple(path, dt);
            reg.history_enabled = true;
            tag_engine.register_tag(&reg).unwrap();
        }

        let mut hist_cfg = HistorianPipelineConfig::new(WalConfig::new(wal_dir.clone()));
        hist_cfg.enable_sdt = false;
        hist_cfg.flush_interval_ms = 25;
        let sink = Arc::new(MemorySink::new());
        let (historian_raw, _) =
            HistorianPipeline::start_with_memory_sink_replay(hist_cfg, sink.clone()).unwrap();
        let historian = Arc::new(historian_raw);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut identity = NodeIdentity::default();
        identity.bind_addr = addr.to_string();

        let state_store = Arc::new(MimiStateStore::new(wal_dir.join("mimi-state.json")));
        let state = CollectorState::new(tag_engine.clone())
            .with_identity(identity)
            .with_historian(historian)
            .with_history_sink(sink)
            .with_state_store(state_store);
        state.restore_persisted_state().unwrap();

        let bridge_handle = state.spawn_cov_bridge(256);
        let app = build_router(state.clone());

        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let harness = Self {
            addr,
            state,
            tag_engine,
            wal_dir,
            cleanup_on_drop,
            server_handle,
            _bridge_handle: bridge_handle,
        };

        if start_worker {
            harness
                .state
                .start_python_worker(harness.base_url(), PythonWorkerConfig::default());
            harness.wait_for_worker_connected(Duration::from_secs(10)).await;
        }

        harness
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn ws_tags_url(&self) -> String {
        format!("ws://{}/ws/v1/tags", self.addr)
    }

    fn ws_worker_url(&self) -> String {
        format!("ws://{}/ws/v1/worker", self.addr)
    }

    async fn wait_for_worker_connected(&self, timeout: Duration) -> Value {
        let http = Client::new();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let resp = http
                .get(format!("{}/api/v1/scripts/worker/status", self.base_url()))
                .send()
                .await
                .unwrap();
            if resp.status() == StatusCode::OK {
                let body: Value = resp.json().await.unwrap();
                if body["connected"].as_bool() == Some(true)
                    && body["state"].as_str() == Some("connected")
                    && body["pid"].as_u64().is_some()
                {
                    return body;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                let last = self.state.script_manager.worker_status();
                panic!("Python worker did not connect within {timeout:?}: {last:?}");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn shutdown(self) {
        self.state.shutdown_python_worker().await;
        self.state.shutdown_dynamic_drivers().await;
        self.server_handle.abort();
        // `Drop` cleans up `wal_dir` if `cleanup_on_drop` is true
    }
}

impl Drop for ScriptTestHarness {
    fn drop(&mut self) {
        self.server_handle.abort();
        if self.cleanup_on_drop {
            let _ = std::fs::remove_dir_all(&self.wal_dir);
        }
    }
}

async fn wait_for_tag_f64(
    te: &TagEngine,
    path: &str,
    expected: f64,
    timeout: Duration,
) -> Option<f64> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(vtq) = te.read_by_path(path) {
            if let Some(v) = vtq.value.as_f64() {
                if (v - expected).abs() < 1e-4 {
                    return Some(v);
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return te.read_by_path(path).and_then(|v| v.value.as_f64());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn spawn_loopback_modbus_plc(
    regs: Arc<Mutex<HashMap<u16, u16>>>,
    coils: Arc<Mutex<HashMap<u16, bool>>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let plc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plc_addr = plc_listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = plc_listener.accept().await else {
                break;
            };
            let regs_c = Arc::clone(&regs);
            let coils_c = Arc::clone(&coils);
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
                        0x05 if pdu.len() >= 5 => {
                            let addr = u16::from_be_bytes([pdu[1], pdu[2]]);
                            let val = u16::from_be_bytes([pdu[3], pdu[4]]) == 0xFF00;
                            coils_c.lock().insert(addr, val);
                            pdu.clone()
                        }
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
    (plc_addr, handle)
}

#[tokio::test]
async fn worker_ws_auth_rejects_bad_token_and_multi_source_derived_tag_streams_over_ws() {
    let h = ScriptTestHarness::start("derived_and_auth", true).await;
    let http = Client::new();

    // 1. Verify /ws/v1/worker rejects missing & invalid tokens with 401 Unauthorized
    let no_tok = http
        .get(format!("{}/ws/v1/worker", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(no_tok.status(), StatusCode::UNAUTHORIZED);

    let bad_hdr = http
        .get(format!("{}/ws/v1/worker", h.base_url()))
        .header("X-Worker-Token", "deadbeef-wrong-token")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_hdr.status(), StatusCode::UNAUTHORIZED);

    let bad_q = http
        .get(format!("{}/ws/v1/worker?token=wrong", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_q.status(), StatusCode::UNAUTHORIZED);

    // Also verify real WebSocket upgrade request with wrong X-Worker-Token receives HTTP 401
    let mut bad_ws_req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        h.ws_worker_url(),
    )
    .unwrap();
    bad_ws_req.headers_mut().insert(
        "X-Worker-Token",
        "invalid-token-0000".parse().unwrap(),
    );
    let ws_err = tokio_tungstenite::connect_async(bad_ws_req)
        .await
        .expect_err("WS upgrade with invalid token must be rejected");
    match ws_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), 401);
        }
        other => panic!("expected HTTP 401 rejection, got: {other:?}"),
    }

    // 2. Verify live worker status reports connected + PID + Python version
    let status: Value = http
        .get(format!("{}/api/v1/scripts/worker/status", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["state"], "connected");
    assert_eq!(status["connected"], true);
    let initial_pid = status["pid"].as_u64().expect("worker pid present");
    assert!(status["python_version"].as_str().unwrap_or("").starts_with('3'));

    // 3. Subscribe to late-bound `Virtual/Oven/DeltaT` on `/ws/v1/tags` BEFORE deploying script
    let (mut ws, _) = tokio_tungstenite::connect_async(h.ws_tags_url())
        .await
        .unwrap();
    ws.send(WsMsg::Text(
        json!({ "op": "subscribe", "paths": ["Virtual/Oven/DeltaT"] })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ack = ws.next().await.unwrap().unwrap();

    // 4. Deploy multi-source Python `@derived_tag` script
    let code = r#"
from suremimi import derived_tag

@derived_tag(sources=["Plant/Oven/Temp", "Plant/Oven/SetPoint"], target="Virtual/Oven/DeltaT", unit="°C")
async def calc_delta(ctx, ev):
    temp = await ctx.read("Plant/Oven/Temp")
    sp = await ctx.read("Plant/Oven/SetPoint")
    if temp is None or sp is None:
        return None
    delta = round(float(temp) - float(sp), 2)
    ctx.log(f"DeltaT={delta}")
    return delta
"#;
    let create_resp = http
        .post(format!("{}/api/v1/scripts", h.base_url()))
        .json(&json!({
            "id": "oven_delta",
            "name": "Oven DeltaT Calculator",
            "code": code,
            "enabled": true,
            "timeout_ms": 3000,
            "mode": "coalesce"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::OK);
    let created: Value = create_resp.json().await.unwrap();
    assert_eq!(created["id"], "oven_delta");
    assert_eq!(created["state"], "running");
    assert_eq!(created["declared_memory_tags"], json!(["Virtual/Oven/DeltaT"]));
    assert_eq!(
        created["declared_derived_tags"],
        json!([{
            "sources": ["Plant/Oven/Temp", "Plant/Oven/SetPoint"],
            "target": "Virtual/Oven/DeltaT"
        }])
    );

    // 5. Update SetPoint=185.0 and Temp=197.25 -> verify Virtual/Oven/DeltaT = 12.25 in TagEngine & WS!
    let sp_id = h.tag_engine.lookup("Plant/Oven/SetPoint").unwrap();
    let temp_id = h.tag_engine.lookup("Plant/Oven/Temp").unwrap();
    h.tag_engine
        .write_value(sp_id, &TagValue::F64(185.0), 1_000_000, Quality::GOOD)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(197.25), 2_000_000, Quality::GOOD)
        .unwrap();

    let delta_val = wait_for_tag_f64(
        &h.tag_engine,
        "Virtual/Oven/DeltaT",
        12.25,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(delta_val, Some(12.25));

    // Confirm binary WS delivered 12.25 on /ws/v1/tags
    let target_id = h.tag_engine.lookup("Virtual/Oven/DeltaT").unwrap();
    let mut saw_ws_delta = false;
    let ws_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !saw_ws_delta && tokio::time::Instant::now() < ws_deadline {
        if let Ok(Some(Ok(WsMsg::Binary(bin)))) =
            tokio::time::timeout(Duration::from_millis(200), ws.next()).await
        {
            if let Ok(events) = decode_delta_batch(&bin) {
                for ev in events {
                    if ev.tag_id == target_id
                        && ev.data_type == DataType::F64
                        && (f64::from_bits(ev.value_bits) - 12.25).abs() < 1e-4
                    {
                        saw_ws_delta = true;
                    }
                }
            }
        }
    }
    assert!(saw_ws_delta, "expected Virtual/Oven/DeltaT=12.25 over /ws/v1/tags");

    // 6. Update SetPoint=190.0 (second source!) -> verify DeltaT updates to 7.25!
    h.tag_engine
        .write_value(sp_id, &TagValue::F64(190.0), 3_000_000, Quality::GOOD)
        .unwrap();
    let delta_val2 = wait_for_tag_f64(
        &h.tag_engine,
        "Virtual/Oven/DeltaT",
        7.25,
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(delta_val2, Some(7.25));

    // 7. Verify POST /api/v1/scripts/worker/restart cleanly spawns new worker PID & auto-reloads scripts
    let restart_resp = http
        .post(format!("{}/api/v1/scripts/worker/restart", h.base_url()))
        .send()
        .await
        .unwrap();
    assert_eq!(restart_resp.status(), StatusCode::OK);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut new_pid = initial_pid;
    while tokio::time::Instant::now() < deadline {
        let st: Value = http
            .get(format!("{}/api/v1/scripts/worker/status", h.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if st["connected"].as_bool() == Some(true) {
            if let Some(p) = st["pid"].as_u64() {
                if p != initial_pid && st["restarts"].as_u64().unwrap_or(0) >= 1 {
                    new_pid = p;
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_ne!(new_pid, initial_pid, "worker restart should spawn a new PID");

    h.shutdown().await;
}

#[tokio::test]
async fn script_write_plc_mutates_real_modbus_tcp_and_dry_run_has_zero_side_effects() {
    let regs: Arc<Mutex<HashMap<u16, u16>>> = Arc::new(Mutex::new(HashMap::from([(100u16, 180u16)])));
    let coils: Arc<Mutex<HashMap<u16, bool>>> =
        Arc::new(Mutex::new(HashMap::from([(10u16, false)])));
    let (plc_addr, plc_handle) =
        spawn_loopback_modbus_plc(Arc::clone(&regs), Arc::clone(&coils)).await;

    let h = ScriptTestHarness::start("modbus_and_dryrun", true).await;
    let http = Client::new();

    // 1. Hot-deploy real Modbus TCP driver binding writable coil `Plant/PLC/AlarmCoil`
    let drv_resp = http
        .post(format!("{}/api/v1/drivers", h.base_url()))
        .json(&json!({
            "id": "plc-alarm-modbus",
            "name": "Alarm PLC",
            "protocol": "modbus_tcp",
            "endpoint": format!("modbus://{plc_addr}"),
            "poll_interval_ms": 50,
            "enabled": true,
            "params": { "unit_id": 1 },
            "tags": [
                { "path": "Plant/PLC/AlarmCoil", "address": "co:10", "data_type": "bool", "writable": true },
                { "path": "Plant/PLC/AlarmLevel", "address": "hr:100:u16", "data_type": "f64", "writable": true }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(drv_resp.status(), StatusCode::OK);

    // Wait until Modbus driver connects & polls initial register 180
    assert_eq!(
        wait_for_tag_f64(&h.tag_engine, "Plant/PLC/AlarmLevel", 180.0, Duration::from_secs(4))
            .await,
        Some(180.0)
    );

    // 2. Deploy `@on_tag_change` script writing both a memory tag and real PLC coil on overtemp
    let script_code = r#"
from suremimi import memory_tag, on_tag_change

@memory_tag("Virtual/Oven/AlarmCount", data_type="Int64", initial=0)
@on_tag_change("Plant/Oven/Temp")
async def overtemp_guard(ctx, ev):
    if float(ev.value) > 200.0:
        count = int(ctx.state.get("alarms", 0)) + 1
        ctx.state["alarms"] = count
        print(f"overtemp detected: {ev.value}")
        ctx.log(f"tripping alarm coil count={count}", level="WARN")
        await ctx.set_memory("Virtual/Oven/AlarmCount", count)
        await ctx.write_plc("Plant/PLC/AlarmCoil", True)
"#;
    let create_resp = http
        .post(format!("{}/api/v1/scripts", h.base_url()))
        .json(&json!({
            "id": "overtemp_guard",
            "name": "Overtemp PLC Guard",
            "code": script_code,
            "enabled": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::OK);
    let created: Value = create_resp.json().await.unwrap();
    assert_eq!(created["state"], "running");

    // 3. Dry-run FIRST -> verify memory_writes, plc_writes, logs captured WITHOUT mutating real PLC or TagEngine!
    let dry_resp = http
        .post(format!(
            "{}/api/v1/scripts/overtemp_guard/dry-run",
            h.base_url()
        ))
        .json(&json!({
            "tag_path": "Plant/Oven/Temp",
            "value": 245.5,
            "previous_value": 180.0,
            "quality": 192,
            "mock_tags": {},
            "timeout_ms": 3000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dry_resp.status(), StatusCode::OK);
    let dry: Value = dry_resp.json().await.unwrap();
    assert_eq!(dry["ok"], true);
    assert_eq!(dry["script_id"], "overtemp_guard");
    assert_eq!(dry["source"], "python-worker");
    assert_eq!(dry["handlers_invoked"], 1);
    assert!(dry["duration_ms"].as_f64().unwrap() >= 0.0);
    assert_eq!(dry["memory_writes"][0]["path"], "Virtual/Oven/AlarmCount");
    assert_eq!(dry["memory_writes"][0]["value"], 1);
    assert_eq!(dry["plc_writes"][0]["path"], "Plant/PLC/AlarmCoil");
    assert_eq!(dry["plc_writes"][0]["value"], true);
    let dry_logs = dry["logs"].as_array().unwrap();
    assert!(dry_logs
        .iter()
        .any(|v| v.as_str().unwrap_or("").contains("overtemp detected: 245.5")));
    assert!(dry_logs
        .iter()
        .any(|v| v.as_str().unwrap_or("").contains("tripping alarm coil")));

    // Confirm ZERO side effects on real Modbus coil and real TagEngine!
    assert_eq!(*coils.lock().get(&10).unwrap(), false);
    assert_eq!(
        h.tag_engine
            .read_by_path("Virtual/Oven/AlarmCount")
            .unwrap()
            .value,
        TagValue::I64(0)
    );

    // Also test scratch `POST /api/v1/scripts/dry-run` without saving
    let scratch_resp = http
        .post(format!("{}/api/v1/scripts/dry-run", h.base_url()))
        .json(&json!({
            "code": "from suremimi import on_tag_change\n@on_tag_change('Plant/Oven/Temp')\nasync def h(ctx, ev):\n    await ctx.set_memory('Virtual/Scratch', ev.value * 2)\n",
            "tag_path": "Plant/Oven/Temp",
            "value": 50.0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(scratch_resp.status(), StatusCode::OK);
    let scratch: Value = scratch_resp.json().await.unwrap();
    assert_eq!(scratch["ok"], true);
    assert_eq!(scratch["script_id"], "_scratch");
    assert_eq!(scratch["memory_writes"][0]["value"], 100.0);

    // 4. Now trigger REAL live overtemp in TagEngine -> verify actual Modbus TCP Coil #10 flipped to `true`!
    let temp_id = h.tag_engine.lookup("Plant/Oven/Temp").unwrap();
    h.tag_engine
        .write_value(temp_id, &TagValue::F64(215.0), 5_000_000, Quality::GOOD)
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if *coils.lock().get(&10).unwrap() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        *coils.lock().get(&10).unwrap(),
        true,
        "expected Python script `ctx.write_plc` to mutate real Modbus TCP coil 10 on the wire"
    );
    assert_eq!(
        wait_for_tag_f64(&h.tag_engine, "Virtual/Oven/AlarmCount", 1.0, Duration::from_secs(3))
            .await,
        Some(1.0)
    );

    plc_handle.abort();
    h.shutdown().await;
}

#[tokio::test]
async fn fault_isolation_and_timeout_never_impact_healthy_sibling_script() {
    let h = ScriptTestHarness::start("fault_isolation", true).await;
    let http = Client::new();

    // 1. Deploy buggy script raising ZeroDivisionError
    let div0_code = r#"
from suremimi import on_tag_change

@on_tag_change("Plant/Fault/Trigger")
async def explode(ctx, ev):
    _ = 1 / 0
"#;
    assert_eq!(
        http.post(format!("{}/api/v1/scripts", h.base_url()))
            .json(&json!({
                "id": "buggy_div0",
                "name": "Buggy ZeroDiv",
                "code": div0_code,
                "timeout_ms": 2000
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 2. Deploy slow script exceeding timeout_ms=200
    let timeout_code = r#"
import asyncio
from suremimi import on_tag_change

@on_tag_change("Plant/Fault/Trigger")
async def hang_forever(ctx, ev):
    await asyncio.sleep(5.0)
"#;
    assert_eq!(
        http.post(format!("{}/api/v1/scripts", h.base_url()))
            .json(&json!({
                "id": "buggy_timeout",
                "name": "Buggy Timeout",
                "code": timeout_code,
                "timeout_ms": 200
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 3. Deploy healthy sibling script updating `Virtual/Healthy/Echo`
    let healthy_code = r#"
from suremimi import memory_tag, on_tag_change

@memory_tag("Virtual/Healthy/Echo", data_type="Float64", initial=0.0)
@on_tag_change("Plant/Fault/Trigger")
async def healthy_echo(ctx, ev):
    await ctx.set_memory("Virtual/Healthy/Echo", float(ev.value) + 100.0)
"#;
    assert_eq!(
        http.post(format!("{}/api/v1/scripts", h.base_url()))
            .json(&json!({
                "id": "healthy_sibling",
                "name": "Healthy Sibling",
                "code": healthy_code,
                "timeout_ms": 2000
            }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 4. Fire trigger tag -> buggy scripts fault while healthy sibling succeeds!
    let trig_id = h.tag_engine.lookup("Plant/Fault/Trigger").unwrap();
    h.tag_engine
        .write_value(trig_id, &TagValue::F64(42.0), 10_000_000, Quality::GOOD)
        .unwrap();

    assert_eq!(
        wait_for_tag_f64(&h.tag_engine, "Virtual/Healthy/Echo", 142.0, Duration::from_secs(5))
            .await,
        Some(142.0)
    );

    // Poll until both buggy scripts report `state == "faulted"`
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let s1: Value = http
            .get(format!("{}/api/v1/scripts/buggy_div0", h.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let s2: Value = http
            .get(format!("{}/api/v1/scripts/buggy_timeout", h.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if s1["state"] == "faulted" && s2["state"] == "faulted" {
            assert!(s1["errors"].as_u64().unwrap_or(0) >= 1);
            assert!(s2["errors"].as_u64().unwrap_or(0) >= 1);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "buggy scripts did not transition to faulted: div0={s1}, timeout={s2}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Verify tracebacks in `/logs`
    let div0_logs: Value = http
        .get(format!("{}/api/v1/scripts/buggy_div0/logs", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        div0_logs["logs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["message"].as_str().unwrap_or("").contains("ZeroDivisionError")),
        "expected ZeroDivisionError traceback in logs: {div0_logs}"
    );

    let to_logs: Value = http
        .get(format!("{}/api/v1/scripts/buggy_timeout/logs", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        to_logs["logs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["message"].as_str().unwrap_or("").contains("timed out")),
        "expected timeout message in logs: {to_logs}"
    );

    // Fire a second event -> healthy sibling keeps running smoothly!
    h.tag_engine
        .write_value(trig_id, &TagValue::F64(88.0), 20_000_000, Quality::GOOD)
        .unwrap();
    assert_eq!(
        wait_for_tag_f64(&h.tag_engine, "Virtual/Healthy/Echo", 188.0, Duration::from_secs(5))
            .await,
        Some(188.0)
    );
    let healthy_st: Value = http
        .get(format!("{}/api/v1/scripts/healthy_sibling", h.base_url()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(healthy_st["state"], "running");
    assert_eq!(healthy_st["errors"], 0);

    h.shutdown().await;
}

#[tokio::test]
async fn cross_engine_dag_cycle_and_trigger_depth_loop_breaker_enforced() {
    let h = ScriptTestHarness::start("dag_and_depth", false).await;
    let http = Client::new();

    // 1. Rust derived rule `Plant/Cycle/A -> Virtual/Cycle/B`
    let rust_rule = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "rust_a_to_b",
            "source_path": "Plant/Cycle/A",
            "target_path": "Virtual/Cycle/B",
            "scale": 1.0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rust_rule.status(), StatusCode::OK);

    // 2. Python script `@derived_tag(sources=["Virtual/Cycle/B"], target="Plant/Cycle/A")` -> 400 Bad Request!
    let cyc_resp = http
        .post(format!("{}/api/v1/scripts", h.base_url()))
        .json(&json!({
            "id": "py_b_to_a",
            "name": "Cyclic Python Script",
            "code": "from suremimi import derived_tag\n@derived_tag(sources=[\"Virtual/Cycle/B\"], target=\"Plant/Cycle/A\")\nasync def loop(ctx, ev):\n    return ev.value\n"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cyc_resp.status(), StatusCode::BAD_REQUEST);
    let cyc_body: Value = cyc_resp.json().await.unwrap();
    assert!(
        cyc_body["error"]
            .as_str()
            .unwrap_or("")
            .contains("derived tag cycle detected"),
        "unexpected cycle error body: {cyc_body}"
    );

    // 3. Reverse direction: valid Python `Plant/Cycle2/X -> Virtual/Cycle2/Y`, then cyclic Rust `Y -> X` -> 400!
    let py_ok = http
        .post(format!("{}/api/v1/scripts", h.base_url()))
        .json(&json!({
            "id": "py_x_to_y",
            "name": "Valid X to Y",
            "code": "from suremimi import derived_tag\n@derived_tag(sources=[\"Plant/Cycle2/X\"], target=\"Virtual/Cycle2/Y\")\nasync def x_to_y(ctx, ev):\n    return ev.value\n"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(py_ok.status(), StatusCode::OK);

    let rust_cyc = http
        .post(format!("{}/api/v1/derived-tags", h.base_url()))
        .json(&json!({
            "id": "rust_y_to_x",
            "source_path": "Virtual/Cycle2/Y",
            "target_path": "Plant/Cycle2/X",
            "scale": 1.0
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rust_cyc.status(), StatusCode::BAD_REQUEST);
    let rust_cyc_body: Value = rust_cyc.json().await.unwrap();
    assert!(rust_cyc_body["error"]
        .as_str()
        .unwrap_or("")
        .contains("derived tag cycle detected"));

    // 4. Loop breaker: trigger_depth > 4 rejected with 409 Conflict on BOTH /tags/write & /memory-tags/write
    let depth5_tag = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({
            "path": "Plant/Oven/Temp",
            "value": 199.0,
            "origin": "script:loop_test",
            "trigger_depth": 5
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(depth5_tag.status(), StatusCode::CONFLICT);

    let depth4_tag = http
        .post(format!("{}/api/v1/tags/write", h.base_url()))
        .json(&json!({
            "path": "Plant/Oven/Temp",
            "value": 199.0,
            "origin": "script:loop_test",
            "trigger_depth": 4
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(depth4_tag.status(), StatusCode::OK);

    assert_eq!(
        http.post(format!("{}/api/v1/memory-tags", h.base_url()))
            .json(&json!({ "path": "Virtual/LoopTest/Mem", "data_type": "Float64", "initial_value": 0.0 }))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let depth5_mem = http
        .post(format!("{}/api/v1/memory-tags/write", h.base_url()))
        .json(&json!({
            "path": "Virtual/LoopTest/Mem",
            "value": 1.0,
            "origin": "script:loop_test",
            "trigger_depth": 5
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(depth5_mem.status(), StatusCode::CONFLICT);

    h.shutdown().await;
}

#[tokio::test]
async fn zero_orphan_stdin_eof_death_sentinel_exits_worker_within_2_seconds() {
    let h = ScriptTestHarness::start("stdin_sentinel", false).await;

    let (python_bin, _) = resolve_python_binary(None).expect("python3 available");
    let sdk_dir = resolve_python_sdk_dir(None).expect("python sdk dir available");

    let mut cmd = tokio::process::Command::new(&python_bin);
    cmd.args(["-u", "-m", "suremimi.worker"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .env("PYTHONUTF8", "1")
        .env("PYTHONUNBUFFERED", "1")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("SUREMIMI_WORKER_URL", h.base_url())
        .env("SUREMIMI_WORKER_WS_URL", h.ws_worker_url())
        .env("SUREMIMI_WORKER_TOKEN", h.state.script_manager.worker_token())
        .env("PYTHONPATH", &sdk_dir);

    let mut child = cmd.spawn().expect("spawn standalone worker");
    let child_stdin = child.stdin.take().expect("piped stdin");
    let worker_pid = child.id().expect("worker pid");

    // Wait until this manually spawned worker connects via /ws/v1/worker
    let st = h.wait_for_worker_connected(Duration::from_secs(8)).await;
    assert_eq!(st["pid"].as_u64(), Some(u64::from(worker_pid)));

    // Simulate sudden parent death (SIGKILL) by dropping stdin pipe without signaling child!
    drop(child_stdin);

    let exit_status = tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .expect("Python worker MUST exit within 2s of stdin EOF (zero-orphan guarantee)")
        .expect("child.wait succeeded");
    assert!(
        exit_status.success(),
        "expected clean exit(0) on stdin EOF, got {exit_status}"
    );

    h.shutdown().await;
}

#[tokio::test]
async fn scripts_persist_across_restart_and_auto_reload_into_worker() {
    let unique = uuid::Uuid::new_v4().simple().to_string();
    let wal_dir = std::env::temp_dir().join(format!(
        "suremimi-py-script-persist-{}-{}",
        std::process::id(),
        &unique[..8]
    ));
    let _ = std::fs::remove_dir_all(&wal_dir);
    let http = Client::new();

    // Phase 1: Start server #1, deploy script, verify `.py` & `mimi-state.json` on disk, stop server #1
    {
        let h1 = ScriptTestHarness::start_in_dir(wal_dir.clone(), false, true).await;
        let code = r#"
from suremimi import derived_tag

@derived_tag(sources=["Plant/Persist/Input"], target="Virtual/Persist/Doubled")
async def double_val(ctx, ev):
    return round(float(ev.value) * 2.0, 2)
"#;
        let resp = http
            .post(format!("{}/api/v1/scripts", h1.base_url()))
            .json(&json!({
                "id": "persist_double",
                "name": "Persistent Doubler",
                "code": code,
                "enabled": true,
                "timeout_ms": 4000,
                "mode": "coalesce"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["state"], "running");

        assert!(
            wal_dir.join("scripts").join("persist_double.py").is_file(),
            "expected atomic script file at {{wal_dir}}/scripts/persist_double.py"
        );
        assert!(wal_dir.join("mimi-state.json").is_file());

        h1.shutdown().await;
    }

    // Phase 2: Boot fresh server #2 from same `wal_dir` -> confirm script restored & executes live!
    {
        let h2 = ScriptTestHarness::start_in_dir(wal_dir.clone(), true, true).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        loop {
            let resp = http
                .get(format!("{}/api/v1/scripts/persist_double", h2.base_url()))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let st: Value = resp.json().await.unwrap();
            if st["state"] == "running" {
                assert_eq!(st["name"], "Persistent Doubler");
                assert_eq!(st["enabled"], true);
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "restored script did not reach running state: {st}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let in_id = h2.tag_engine.lookup("Plant/Persist/Input").unwrap();
        h2.tag_engine
            .write_value(in_id, &TagValue::F64(33.5), 1_000_000, Quality::GOOD)
            .unwrap();

        assert_eq!(
            wait_for_tag_f64(
                &h2.tag_engine,
                "Virtual/Persist/Doubled",
                67.0,
                Duration::from_secs(5)
            )
            .await,
            Some(67.0)
        );

        // Also test disable / enable / delete REST endpoints
        let dis: Value = http
            .post(format!(
                "{}/api/v1/scripts/persist_double/disable",
                h2.base_url()
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dis["enabled"], false);
        assert_eq!(dis["state"], "disabled");

        let en: Value = http
            .post(format!(
                "{}/api/v1/scripts/persist_double/enable",
                h2.base_url()
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(en["enabled"], true);
        assert_eq!(en["state"], "running");

        let del: Value = http
            .delete(format!("{}/api/v1/scripts/persist_double", h2.base_url()))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(del["deleted"], true);
        assert!(!wal_dir.join("scripts").join("persist_double.py").exists());

        h2.shutdown().await;
    }
}
