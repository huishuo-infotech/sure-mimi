//! Async Siemens S7 Classic driver implementing [`IndustrialDriver`] with contiguous byte coalescing
//! and RBE polling subscriptions.

use crate::address::{
    decode_s7_value, encode_s7_value, parse_s7_classic_address, S7Area, S7ClassicAddress,
    S7ClassicDataType,
};
use crate::config::S7ClassicConfig;
use crate::protocol::S7ClassicClient;
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_core_types::Quality;
use suremimi_driver_sdk::{
    quality_to_opcua_status_code, AddressNode, DataValueSnapshot, DriverEndpointConfig,
    DriverError, DriverHealth, IndustrialDriver, NodeClass, NodeInspectorSnapshot, ProtocolKind,
    Result,
};
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// Pure-Rust async Siemens S7 Classic (RFC1006 Put/Get) driver.
pub struct S7ClassicDriver {
    config: DriverEndpointConfig,
    validated: S7ClassicConfig,
    client: Arc<AsyncMutex<Option<S7ClassicClient>>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    sub_handles: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
}

#[derive(Clone, Debug)]
struct CoalescedBytePlan {
    area: S7Area,
    db_number: u16,
    start_byte: u32,
    total_len: usize,
    items: Vec<(usize, S7ClassicAddress)>,
}

fn build_coalesced_plans(
    parsed: &[(usize, S7ClassicAddress)],
    max_gap_bytes: u16,
    max_span_bytes: usize,
) -> Vec<CoalescedBytePlan> {
    let mut grouped: BTreeMap<(u8, u16), Vec<(usize, S7ClassicAddress)>> = BTreeMap::new();
    for (idx, addr) in parsed {
        grouped
            .entry((addr.area.code(), addr.db_number))
            .or_default()
            .push((*idx, addr.clone()));
    }

    let mut plans = Vec::new();
    for (_, mut items) in grouped {
        items.sort_by_key(|(_, a)| a.byte_offset);
        let mut current: Option<CoalescedBytePlan> = None;

        for (idx, addr) in items {
            let item_start = addr.byte_offset;
            let item_end = item_start + addr.byte_len() as u32;
            match current.as_mut() {
                Some(plan) => {
                    let plan_end = plan.start_byte + plan.total_len as u32;
                    let new_end = plan_end.max(item_end);
                    let gap = item_start.saturating_sub(plan_end);
                    let new_span = (new_end - plan.start_byte) as usize;
                    if gap <= max_gap_bytes as u32 && new_span <= max_span_bytes {
                        plan.total_len = new_span;
                        plan.items.push((idx, addr));
                    } else {
                        plans.push(current.take().unwrap());
                        current = Some(CoalescedBytePlan {
                            area: addr.area,
                            db_number: addr.db_number,
                            start_byte: item_start,
                            total_len: (item_end - item_start) as usize,
                            items: vec![(idx, addr)],
                        });
                    }
                }
                None => {
                    current = Some(CoalescedBytePlan {
                        area: addr.area,
                        db_number: addr.db_number,
                        start_byte: item_start,
                        total_len: (item_end - item_start) as usize,
                        items: vec![(idx, addr)],
                    });
                }
            }
        }
        if let Some(plan) = current {
            plans.push(plan);
        }
    }
    plans
}

impl S7ClassicDriver {
    /// Validate configuration and build a disconnected [`S7ClassicDriver`].
    pub fn new(config: DriverEndpointConfig) -> Result<Self> {
        let validated = S7ClassicConfig::from_endpoint_config(&config)?;
        Ok(Self {
            config,
            validated,
            client: Arc::new(AsyncMutex::new(None)),
            connected: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            last_latency_ms: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
            sub_handles: Arc::new(parking_lot::Mutex::new(Vec::new())),
        })
    }

    pub fn s7_config(&self) -> &S7ClassicConfig {
        &self.validated
    }

    fn ensure_connected(&self) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(DriverError::NotConnected(self.config.endpoint_url.clone()));
        }
        Ok(())
    }

    fn record_error(&self, msg: &str) {
        *self.last_error.write() = Some(msg.to_string());
    }

    fn record_latency(&self, started: Instant) {
        self.last_latency_ms
            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    async fn read_nodes_inner(
        client_arc: &Arc<AsyncMutex<Option<S7ClassicClient>>>,
        endpoint_url: &str,
        max_gap_bytes: u16,
        node_ids: &[String],
    ) -> Result<Vec<DataValueSnapshot>> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut parsed = Vec::with_capacity(node_ids.len());
        for (idx, nid) in node_ids.iter().enumerate() {
            parsed.push((idx, parse_s7_classic_address(nid)?));
        }

        let mut guard = client_arc.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(endpoint_url.to_string()))?;

        let max_span = (client.pdu_size() as usize).saturating_sub(18).max(32);
        let plans = build_coalesced_plans(&parsed, max_gap_bytes, max_span);
        let mut results: Vec<Option<DataValueSnapshot>> = vec![None; node_ids.len()];
        let now_ms = Utc::now().timestamp_millis();

        for plan in plans {
            let buf = client
                .read_area(plan.area, plan.db_number, plan.start_byte, plan.total_len)
                .await?;
            for (req_idx, addr) in plan.items {
                let rel = (addr.byte_offset - plan.start_byte) as usize;
                let end = rel + addr.byte_len() as usize;
                let val = decode_s7_value(&buf[rel..end], &addr)?;
                let q = Quality::GOOD;
                results[req_idx] = Some(DataValueSnapshot {
                    node_id: node_ids[req_idx].clone(),
                    value: val,
                    data_type: addr.data_type.canonical_name().to_string(),
                    quality: q.to_string(),
                    status_code: quality_to_opcua_status_code(q),
                    source_timestamp_ms: now_ms,
                    server_timestamp_ms: now_ms,
                });
            }
        }

        Ok(results.into_iter().flatten().collect())
    }
}

#[async_trait]
impl IndustrialDriver for S7ClassicDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::S7Classic
    }

    async fn connect(&mut self) -> Result<()> {
        let started = Instant::now();
        match S7ClassicClient::connect(&self.validated).await {
            Ok(cli) => {
                let pdu = cli.pdu_size();
                *self.client.lock().await = Some(cli);
                self.connected.store(true, Ordering::Release);
                *self.last_error.write() = None;
                self.record_latency(started);
                info!(
                    device = %self.config.id,
                    endpoint = %self.validated.socket_addr(),
                    rack = self.validated.rack,
                    slot = self.validated.slot,
                    pdu_size = pdu,
                    "S7 Classic (RFC1006) connected"
                );
                Ok(())
            }
            Err(e) => {
                self.connected.store(false, Ordering::Release);
                self.record_error(&e.to_string());
                Err(e)
            }
        }
    }

    async fn disconnect(&mut self) -> Result<()> {
        for h in self.sub_handles.lock().drain(..) {
            h.abort();
        }
        self.active_subscriptions.store(0, Ordering::Release);
        *self.client.lock().await = None;
        self.connected.store(false, Ordering::Release);
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        DriverHealth {
            connected: self.connected.load(Ordering::Acquire),
            protocol: ProtocolKind::S7Classic,
            endpoint_url: self.config.endpoint_url.clone(),
            latency_ms: Some(self.last_latency_ms.load(Ordering::Relaxed)),
            active_subscriptions: self.active_subscriptions.load(Ordering::Relaxed),
            last_error: self.last_error.read().clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        self.ensure_connected()?;
        if parent_node_id.is_some() {
            return Ok(Vec::new());
        }
        // Classic S7 Put/Get has no online symbolic browse table; expose logical area roots.
        Ok(vec![
            AddressNode {
                node_id: "DB".into(),
                browse_name: "DataBlocks".into(),
                display_name: "Data Blocks (DB<n>.DBX/DBB/DBW/DBD/CHAR/BYTES)".into(),
                node_class: NodeClass::Folder,
                data_type: None,
                has_children: false,
                access_level: Some("CurrentReadOrWrite".into()),
            },
            AddressNode {
                node_id: "I".into(),
                browse_name: "Inputs".into(),
                display_name: "Process Inputs (E/I)".into(),
                node_class: NodeClass::Folder,
                data_type: None,
                has_children: false,
                access_level: Some("CurrentRead".into()),
            },
            AddressNode {
                node_id: "Q".into(),
                browse_name: "Outputs".into(),
                display_name: "Process Outputs (A/Q)".into(),
                node_class: NodeClass::Folder,
                data_type: None,
                has_children: false,
                access_level: Some("CurrentReadOrWrite".into()),
            },
            AddressNode {
                node_id: "M".into(),
                browse_name: "Markers".into(),
                display_name: "Bit Memory / Merkers (M)".into(),
                node_class: NodeClass::Folder,
                data_type: None,
                has_children: false,
                access_level: Some("CurrentReadOrWrite".into()),
            },
        ])
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        self.ensure_connected()?;
        let addr = parse_s7_classic_address(node_id)?;
        let snaps = self.read_nodes(&[node_id.to_string()]).await?;
        let snap = snaps.into_iter().next();
        Ok(NodeInspectorSnapshot {
            node_id: node_id.to_string(),
            browse_name: node_id.to_string(),
            display_name: node_id.to_string(),
            node_class: NodeClass::Variable,
            data_type: Some(addr.data_type.canonical_name().to_string()),
            access_level: Some("CurrentReadOrWrite".into()),
            type_definition: Some("S7ClassicVariable".into()),
            browse_path: format!("S7Classic/{node_id}"),
            current_value: snap,
            attributes: vec![
                ("Area".into(), format!("0x{:02X}", addr.area.code())),
                ("DbNumber".into(), addr.db_number.to_string()),
                ("ByteOffset".into(), addr.byte_offset.to_string()),
                ("BitOffset".into(), addr.bit_offset.to_string()),
                ("ByteLength".into(), addr.byte_len().to_string()),
            ],
            references: Vec::new(),
        })
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        self.ensure_connected()?;
        let started = Instant::now();
        match Self::read_nodes_inner(
            &self.client,
            &self.config.endpoint_url,
            self.validated.max_gap_bytes,
            node_ids,
        )
        .await
        {
            Ok(snaps) => {
                self.record_latency(started);
                *self.last_error.write() = None;
                Ok(snaps)
            }
            Err(e) => {
                self.record_error(&e.to_string());
                Err(e)
            }
        }
    }

    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()> {
        self.ensure_connected()?;
        let addr = parse_s7_classic_address(node_id)?;
        let started = Instant::now();
        let mut guard = self.client.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(self.config.endpoint_url.clone()))?;

        let res = match addr.data_type {
            S7ClassicDataType::Bool => {
                let bytes = encode_s7_value(&value, &addr)?;
                client
                    .write_bit(
                        addr.area,
                        addr.db_number,
                        addr.byte_offset,
                        addr.bit_offset,
                        bytes[0] != 0,
                    )
                    .await
            }
            _ => {
                let bytes = encode_s7_value(&value, &addr)?;
                client
                    .write_area(addr.area, addr.db_number, addr.byte_offset, &bytes)
                    .await
            }
        };

        match res {
            Ok(()) => {
                self.record_latency(started);
                *self.last_error.write() = None;
                Ok(())
            }
            Err(e) => {
                self.record_error(&e.to_string());
                Err(e)
            }
        }
    }

    async fn subscribe(
        &self,
        node_ids: &[String],
        publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>> {
        self.ensure_connected()?;
        let (tx, rx) = mpsc::channel(2048);
        let ids = node_ids.to_vec();
        let interval = Duration::from_millis(publishing_interval_ms.max(50));
        let client_arc = Arc::clone(&self.client);
        let connected = Arc::clone(&self.connected);
        let last_error = Arc::clone(&self.last_error);
        let last_latency_ms = Arc::clone(&self.last_latency_ms);
        let active_subs = Arc::clone(&self.active_subscriptions);
        let cfg = self.validated.clone();
        let endpoint_url = self.config.endpoint_url.clone();

        active_subs.fetch_add(1, Ordering::Relaxed);
        let handle = tokio::spawn(async move {
            let mut last_values: HashMap<String, serde_json::Value> = HashMap::new();
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                ticker.tick().await;
                if tx.is_closed() {
                    break;
                }
                let started = Instant::now();
                let read_res = S7ClassicDriver::read_nodes_inner(
                    &client_arc,
                    &endpoint_url,
                    cfg.max_gap_bytes,
                    &ids,
                )
                .await;

                match read_res {
                    Ok(snaps) => {
                        connected.store(true, Ordering::Release);
                        last_latency_ms
                            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                        *last_error.write() = None;
                        for snap in snaps {
                            let changed = last_values
                                .get(&snap.node_id)
                                .map(|prev| prev != &snap.value)
                                .unwrap_or(true);
                            if changed {
                                last_values.insert(snap.node_id.clone(), snap.value.clone());
                                if tx.send(snap).await.is_err() {
                                    active_subs.fetch_sub(1, Ordering::Relaxed);
                                    return;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        warn!(endpoint = %endpoint_url, error = %e, "S7 classic poll error, attempting reconnect");
                        connected.store(false, Ordering::Release);
                        *last_error.write() = Some(e.to_string());
                        *client_arc.lock().await = None;
                        if let Ok(new_cli) = S7ClassicClient::connect(&cfg).await {
                            *client_arc.lock().await = Some(new_cli);
                            connected.store(true, Ordering::Release);
                            *last_error.write() = None;
                        }
                    }
                }
            }
            active_subs.fetch_sub(1, Ordering::Relaxed);
        });

        self.sub_handles.lock().push(handle);
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Tiny RFC1006 + COTP + S7Comm Classic mock PLC server serving DB1100 & DB1120 in memory.
    async fn spawn_mock_s7_classic_plc() -> (std::net::SocketAddr, Arc<parking_lot::Mutex<HashMap<u16, Vec<u8>>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut dbs = HashMap::new();
        let mut db1100 = vec![0u8; 3000];
        // Pre-seed StationNr at DB1100.DBW2684 = 3 (ST010)
        db1100[2684..2686].copy_from_slice(&3i16.to_be_bytes());
        // Pre-seed UnitSn at DB1100.CHAR2638.20 = "UNIT-04125"
        let eng = b"UNIT-04125";
        db1100[2638..2638 + eng.len()].copy_from_slice(eng);
        // Pre-seed CycleTime at DB1100.DBD2670 = 42.5f32
        db1100[2670..2674].copy_from_slice(&42.5f32.to_be_bytes());
        // Pre-seed PassStation trigger at DB1100.DBX2572.1 = true
        db1100[2572] = 0b0000_0010;
        dbs.insert(1100u16, db1100);
        dbs.insert(1120u16, vec![0xA5; 20]);
        let store = Arc::new(parking_lot::Mutex::new(dbs));
        let store_clone = Arc::clone(&store);

        let handle = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let dbs = Arc::clone(&store_clone);
                tokio::spawn(async move {
                    loop {
                        let mut hdr = [0u8; 4];
                        if sock.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let len = u16::from_be_bytes([hdr[2], hdr[3]]) as usize;
                        let mut body = vec![0u8; len.saturating_sub(4)];
                        if sock.read_exact(&mut body).await.is_err() {
                            break;
                        }
                        // COTP CR -> CC
                        if body.len() >= 2 && (body[1] & 0xF0) == 0xE0 {
                            let cc = [0x03, 0x00, 0x00, 0x0B, 0x06, 0xD0, 0x00, 0x01, 0x00, 0x01, 0x00];
                            let _ = sock.write_all(&cc).await;
                            continue;
                        }
                        // COTP DT -> S7
                        if body.len() < 15 || body[1] != 0xF0 {
                            continue;
                        }
                        let s7 = &body[3..];
                        let pdu_ref = [s7[4], s7[5]];
                        let func = s7[10];
                        let mut resp_s7 = Vec::new();
                        match func {
                            0xF0 => {
                                // SetupCommunication Ack
                                resp_s7.extend_from_slice(&[
                                    0x32, 0x03, 0x00, 0x00, pdu_ref[0], pdu_ref[1], 0x00, 0x08,
                                    0x00, 0x00, 0x00, 0x00, 0xF0, 0x00, 0x00, 0x01, 0x00, 0x01,
                                    0x00, 0xF0, // 240B PDU (like S7-300/ET200S)
                                ]);
                            }
                            0x04 => {
                                // ReadVar
                                let byte_len = u16::from_be_bytes([s7[16], s7[17]]) as usize;
                                let db_num = u16::from_be_bytes([s7[18], s7[19]]);
                                let bit_addr = ((s7[21] as u32) << 16)
                                    | ((s7[22] as u32) << 8)
                                    | (s7[23] as u32);
                                let start = (bit_addr / 8) as usize;
                                let data = {
                                    let g = dbs.lock();
                                    g.get(&db_num)
                                        .and_then(|v| v.get(start..start + byte_len))
                                        .map(|sl| sl.to_vec())
                                };
                                if let Some(bytes) = data {
                                    let dlen = (4 + bytes.len()) as u16;
                                    let blen = ((bytes.len() as u16) * 8).to_be_bytes();
                                    resp_s7.extend_from_slice(&[
                                        0x32, 0x03, 0x00, 0x00, pdu_ref[0], pdu_ref[1], 0x00, 0x02,
                                        (dlen >> 8) as u8, dlen as u8, 0x00, 0x00, 0x04, 0x01,
                                        0xFF, 0x04, blen[0], blen[1],
                                    ]);
                                    resp_s7.extend_from_slice(&bytes);
                                } else {
                                    resp_s7.extend_from_slice(&[
                                        0x32, 0x03, 0x00, 0x00, pdu_ref[0], pdu_ref[1], 0x00, 0x02,
                                        0x00, 0x04, 0x00, 0x00, 0x04, 0x01, 0x0A, 0x00, 0x00, 0x00,
                                    ]);
                                }
                            }
                            0x05 => {
                                // WriteVar
                                let transport = s7[15];
                                let count = u16::from_be_bytes([s7[16], s7[17]]) as usize;
                                let db_num = u16::from_be_bytes([s7[18], s7[19]]);
                                let bit_addr = ((s7[21] as u32) << 16)
                                    | ((s7[22] as u32) << 8)
                                    | (s7[23] as u32);
                                let start = (bit_addr / 8) as usize;
                                let bit = (bit_addr % 8) as u8;
                                let payload = &s7[28..];
                                {
                                    let mut g = dbs.lock();
                                    if let Some(mem) = g.get_mut(&db_num) {
                                        if transport == 0x01 {
                                            if payload.first().copied().unwrap_or(0) != 0 {
                                                mem[start] |= 1u8 << bit;
                                            } else {
                                                mem[start] &= !(1u8 << bit);
                                            }
                                        } else if start + count <= mem.len() && payload.len() >= count {
                                            mem[start..start + count].copy_from_slice(&payload[..count]);
                                        }
                                    }
                                }
                                resp_s7.extend_from_slice(&[
                                    0x32, 0x03, 0x00, 0x00, pdu_ref[0], pdu_ref[1], 0x00, 0x02,
                                    0x00, 0x01, 0x00, 0x00, 0x05, 0x01, 0xFF,
                                ]);
                            }
                            _ => {}
                        }
                        let total = (4 + 3 + resp_s7.len()) as u16;
                        let mut out = Vec::with_capacity(total as usize);
                        out.extend_from_slice(&[0x03, 0x00, (total >> 8) as u8, total as u8, 0x02, 0xF0, 0x80]);
                        out.extend_from_slice(&resp_s7);
                        let _ = sock.write_all(&out).await;
                    }
                });
            }
        });
        (addr, store, handle)
    }

    #[tokio::test]
    async fn s7_classic_driver_reads_writes_and_subscribes_against_mock_et200s() {
        let (addr, _store, srv) = spawn_mock_s7_classic_plc().await;
        let mut cfg = DriverEndpointConfig::new(
            "st010-et200s",
            "ST010 ET200S",
            ProtocolKind::S7Classic,
            format!("s7classic://{addr}"),
        );
        cfg.extra.insert("rack".into(), serde_json::json!(0));
        cfg.extra.insert("slot".into(), serde_json::json!(2));

        let mut drv = S7ClassicDriver::new(cfg).unwrap();
        drv.connect().await.unwrap();
        assert!(drv.health().connected);

        let nodes = vec![
            "DB1100.DBW2684".to_string(),
            "DB1100.CHAR2638.20".to_string(),
            "DB1100.DBD2670:f32".to_string(),
            "DB1100.DBX2572.1".to_string(),
            "db:1120:bytes:0:20".to_string(),
        ];
        let snaps = drv.read_nodes(&nodes).await.unwrap();
        assert_eq!(snaps.len(), 5);
        assert_eq!(snaps[0].value, serde_json::json!(3));
        assert_eq!(snaps[1].value, serde_json::json!("UNIT-04125"));
        assert!((snaps[2].value.as_f64().unwrap() - 42.5).abs() < 1e-4);
        assert_eq!(snaps[3].value, serde_json::json!(true));
        assert_eq!(snaps[4].value, serde_json::json!("A5".repeat(20)));

        // Write heartbeat bit DB1100.DBX0.0 = true and operator code DB1100.CHAR12.8 = "OP10023"
        drv.write_node("DB1100.DBX0.0", serde_json::json!(true)).await.unwrap();
        drv.write_node("DB1100.CHAR12.8", serde_json::json!("OP10023")).await.unwrap();

        let verify = drv
            .read_nodes(&["DB1100.DBX0.0".into(), "DB1100.CHAR12.8".into()])
            .await
            .unwrap();
        assert_eq!(verify[0].value, serde_json::json!(true));
        assert_eq!(verify[1].value, serde_json::json!("OP10023"));

        // Verify RBE subscription emits initial values
        let mut rx = drv.subscribe(&["DB1100.DBX0.0".into()], 50).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.value, serde_json::json!(true));

        drv.disconnect().await.unwrap();
        srv.abort();
    }
}
