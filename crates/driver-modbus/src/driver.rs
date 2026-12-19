//! Async Modbus TCP driver implementing [`IndustrialDriver`] with coalesced PDU batching and RBE subscriptions.

use crate::address::{
    decode_registers, encode_bit, encode_registers, parse_modbus_address, ModbusAddress,
    RegisterArea,
};
use crate::config::ModbusTcpConfig;
use crate::planner::{coalesce_read_plans, CoalesceOptions};
use crate::protocol::ModbusTcpClient;
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_core_types::Quality;
use suremimi_driver_sdk::{
    quality_to_opcua_status_code, AddressNode, DataValueSnapshot, DriverEndpointConfig,
    DriverError, DriverHealth, IndustrialDriver, NodeClass, NodeInspectorSnapshot, NodeReference,
    ProtocolKind, Result,
};
use tokio::sync::{mpsc, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// Pure-Rust async Modbus TCP driver.
pub struct ModbusTcpDriver {
    config: DriverEndpointConfig,
    validated: ModbusTcpConfig,
    client: Arc<AsyncMutex<Option<ModbusTcpClient>>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    sub_handles: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
}

impl ModbusTcpDriver {
    /// Validate configuration and construct a disconnected [`ModbusTcpDriver`].
    pub fn new(config: DriverEndpointConfig) -> Result<Self> {
        let validated = ModbusTcpConfig::from_endpoint_config(&config)?;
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

    /// Return the parsed Modbus TCP configuration.
    pub fn modbus_config(&self) -> &ModbusTcpConfig {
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

    fn is_transport_error(err: &DriverError) -> bool {
        match err {
            DriverError::Timeout { .. }
            | DriverError::ConnectionFailed { .. }
            | DriverError::NotConnected(_) => true,
            DriverError::Protocol(msg) => {
                msg.contains("Modbus TCP") || msg.contains("transaction id mismatch")
            }
            _ => false,
        }
    }

    async fn read_nodes_inner(
        client_arc: &Arc<AsyncMutex<Option<ModbusTcpClient>>>,
        endpoint_url: &str,
        default_unit_id: u8,
        coalesce_opts: &CoalesceOptions,
        node_ids: &[String],
    ) -> Result<Vec<DataValueSnapshot>> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut parsed: Vec<(usize, ModbusAddress)> = Vec::with_capacity(node_ids.len());
        for (idx, nid) in node_ids.iter().enumerate() {
            parsed.push((idx, parse_modbus_address(nid, default_unit_id)?));
        }

        let plans = coalesce_read_plans(&parsed, coalesce_opts);
        let mut results: Vec<Option<DataValueSnapshot>> = vec![None; node_ids.len()];
        let now_ms = Utc::now().timestamp_millis();

        let mut guard = client_arc.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(endpoint_url.to_string()))?;

        for plan in plans {
            match plan.area {
                RegisterArea::HoldingRegister => {
                    let regs = client
                        .read_holding_registers(plan.unit_id, plan.start_address, plan.quantity)
                        .await?;
                    for item in plan.items {
                        let slice = &regs
                            [item.offset as usize..(item.offset as usize + item.count as usize)];
                        let val = decode_registers(slice, item.address.data_type)?;
                        let q = Quality::GOOD;
                        results[item.request_index] = Some(DataValueSnapshot {
                            node_id: node_ids[item.request_index].clone(),
                            value: val,
                            data_type: item.address.data_type.canonical_name().to_string(),
                            quality: q.to_string(),
                            status_code: quality_to_opcua_status_code(q),
                            source_timestamp_ms: now_ms,
                            server_timestamp_ms: now_ms,
                        });
                    }
                }
                RegisterArea::InputRegister => {
                    let regs = client
                        .read_input_registers(plan.unit_id, plan.start_address, plan.quantity)
                        .await?;
                    for item in plan.items {
                        let slice = &regs
                            [item.offset as usize..(item.offset as usize + item.count as usize)];
                        let val = decode_registers(slice, item.address.data_type)?;
                        let q = Quality::GOOD;
                        results[item.request_index] = Some(DataValueSnapshot {
                            node_id: node_ids[item.request_index].clone(),
                            value: val,
                            data_type: item.address.data_type.canonical_name().to_string(),
                            quality: q.to_string(),
                            status_code: quality_to_opcua_status_code(q),
                            source_timestamp_ms: now_ms,
                            server_timestamp_ms: now_ms,
                        });
                    }
                }
                RegisterArea::Coil => {
                    let bits = client
                        .read_coils(plan.unit_id, plan.start_address, plan.quantity)
                        .await?;
                    for item in plan.items {
                        let bit = bits[item.offset as usize];
                        let q = Quality::GOOD;
                        results[item.request_index] = Some(DataValueSnapshot {
                            node_id: node_ids[item.request_index].clone(),
                            value: serde_json::Value::Bool(bit),
                            data_type: "Boolean".to_string(),
                            quality: q.to_string(),
                            status_code: quality_to_opcua_status_code(q),
                            source_timestamp_ms: now_ms,
                            server_timestamp_ms: now_ms,
                        });
                    }
                }
                RegisterArea::DiscreteInput => {
                    let bits = client
                        .read_discrete_inputs(plan.unit_id, plan.start_address, plan.quantity)
                        .await?;
                    for item in plan.items {
                        let bit = bits[item.offset as usize];
                        let q = Quality::GOOD;
                        results[item.request_index] = Some(DataValueSnapshot {
                            node_id: node_ids[item.request_index].clone(),
                            value: serde_json::Value::Bool(bit),
                            data_type: "Boolean".to_string(),
                            quality: q.to_string(),
                            status_code: quality_to_opcua_status_code(q),
                            source_timestamp_ms: now_ms,
                            server_timestamp_ms: now_ms,
                        });
                    }
                }
            }
        }
        drop(guard);

        Ok(results
            .into_iter()
            .enumerate()
            .map(|(idx, opt)| {
                opt.unwrap_or_else(|| {
                    let q = Quality::BAD;
                    DataValueSnapshot {
                        node_id: node_ids[idx].clone(),
                        value: serde_json::Value::Null,
                        data_type: "Null".to_string(),
                        quality: q.to_string(),
                        status_code: quality_to_opcua_status_code(q),
                        source_timestamp_ms: now_ms,
                        server_timestamp_ms: now_ms,
                    }
                })
            })
            .collect())
    }
}

#[async_trait]
impl IndustrialDriver for ModbusTcpDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::ModbusTcp
    }

    async fn connect(&mut self) -> Result<()> {
        let started = Instant::now();
        let addr = self.validated.socket_addr();
        let client = ModbusTcpClient::connect(
            &addr,
            Duration::from_millis(self.validated.connect_timeout_ms),
            Duration::from_millis(self.validated.io_timeout_ms),
        )
        .await
        .map_err(|e| {
            self.record_error(&e.to_string());
            e
        })?;

        *self.client.lock().await = Some(client);
        self.connected.store(true, Ordering::Release);
        *self.last_error.write() = None;
        self.record_latency(started);
        info!(
            endpoint = %self.config.endpoint_url,
            unit_id = self.validated.unit_id,
            "Modbus TCP connected"
        );
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        {
            let mut handles = self.sub_handles.lock();
            for h in handles.drain(..) {
                h.abort();
            }
        }
        self.active_subscriptions.store(0, Ordering::Release);
        self.connected.store(false, Ordering::Release);
        let _ = self.client.lock().await.take();
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let connected = self.connected.load(Ordering::Acquire);
        DriverHealth {
            connected,
            protocol: ProtocolKind::ModbusTcp,
            endpoint_url: self.config.endpoint_url.clone(),
            latency_ms: if connected {
                Some(self.last_latency_ms.load(Ordering::Relaxed))
            } else {
                None
            },
            active_subscriptions: self.active_subscriptions.load(Ordering::Acquire),
            last_error: self.last_error.read().clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        let parent = parent_node_id.map(str::trim).filter(|s| !s.is_empty());
        if parent.is_none() || parent == Some("root") {
            let areas = [
                RegisterArea::HoldingRegister,
                RegisterArea::InputRegister,
                RegisterArea::Coil,
                RegisterArea::DiscreteInput,
            ];
            return Ok(areas
                .into_iter()
                .map(|area| {
                    let has_mapped = self.validated.register_map.iter().any(|entry| {
                        parse_modbus_address(&entry.node_id, self.validated.unit_id)
                            .map(|a| a.area == area)
                            .unwrap_or(false)
                    });
                    AddressNode {
                        node_id: area.folder_name().to_string(),
                        browse_name: area.folder_name().to_string(),
                        display_name: area.folder_name().to_string(),
                        node_class: NodeClass::Folder,
                        data_type: None,
                        has_children: has_mapped,
                        access_level: None,
                    }
                })
                .collect());
        }

        let parent_str = parent.unwrap_or_default();
        let area = RegisterArea::from_folder_name(parent_str).ok_or_else(|| {
            DriverError::NodeNotFound(format!("unknown Modbus browse folder `{parent_str}`"))
        })?;

        let mut nodes = Vec::new();
        for entry in &self.validated.register_map {
            if let Ok(parsed) = parse_modbus_address(&entry.node_id, self.validated.unit_id) {
                if parsed.area == area {
                    nodes.push(AddressNode {
                        node_id: entry.node_id.clone(),
                        browse_name: entry.name.clone(),
                        display_name: entry.name.clone(),
                        node_class: NodeClass::Variable,
                        data_type: Some(parsed.data_type.canonical_name().to_string()),
                        has_children: false,
                        access_level: Some(if area.is_writable() {
                            "ReadWrite".to_string()
                        } else {
                            "ReadOnly".to_string()
                        }),
                    });
                }
            }
        }
        Ok(nodes)
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        if let Some(area) = RegisterArea::from_folder_name(node_id.trim()) {
            return Ok(NodeInspectorSnapshot {
                node_id: area.folder_name().to_string(),
                browse_name: area.folder_name().to_string(),
                display_name: area.folder_name().to_string(),
                node_class: NodeClass::Folder,
                data_type: None,
                access_level: None,
                type_definition: Some("ModbusRegisterArea".to_string()),
                browse_path: format!("/Modbus/{}", area.folder_name()),
                current_value: None,
                attributes: vec![
                    ("AreaPrefix".to_string(), area.prefix().to_string()),
                    ("Writable".to_string(), area.is_writable().to_string()),
                ],
                references: Vec::new(),
            });
        }

        let parsed = parse_modbus_address(node_id, self.validated.unit_id)?;
        let current_value = if self.connected.load(Ordering::Acquire) {
            self.read_nodes(&[node_id.to_string()])
                .await
                .ok()
                .and_then(|mut v| v.pop())
        } else {
            None
        };

        let mapped = self
            .validated
            .register_map
            .iter()
            .find(|e| e.node_id == node_id);
        let display_name = mapped
            .map(|m| m.name.clone())
            .unwrap_or_else(|| node_id.to_string());

        let fc_hint = match parsed.area {
            RegisterArea::HoldingRegister => "FC03/FC06/FC16",
            RegisterArea::InputRegister => "FC04",
            RegisterArea::Coil => "FC01/FC05",
            RegisterArea::DiscreteInput => "FC02",
        };

        let mut attributes = vec![
            ("UnitId".to_string(), parsed.unit_id.to_string()),
            ("Area".to_string(), parsed.area.folder_name().to_string()),
            ("RegisterAddress".to_string(), parsed.address.to_string()),
            ("DataType".to_string(), format!("{:?}", parsed.data_type)),
            (
                "RegisterWidth".to_string(),
                parsed.data_type.quantity().to_string(),
            ),
            ("FunctionCodes".to_string(), fc_hint.to_string()),
        ];
        if let Some(m) = mapped {
            if let Some(ref unit) = m.unit {
                attributes.push(("EngineeringUnit".to_string(), unit.clone()));
            }
            if let Some(ref desc) = m.description {
                attributes.push(("Description".to_string(), desc.clone()));
            }
        }

        Ok(NodeInspectorSnapshot {
            node_id: node_id.to_string(),
            browse_name: display_name.clone(),
            display_name,
            node_class: NodeClass::Variable,
            data_type: Some(parsed.data_type.canonical_name().to_string()),
            access_level: Some(if parsed.area.is_writable() {
                "ReadWrite".to_string()
            } else {
                "ReadOnly".to_string()
            }),
            type_definition: Some("ModbusRegisterVariable".to_string()),
            browse_path: format!("/Modbus/{}/{}", parsed.area.folder_name(), node_id),
            current_value,
            attributes,
            references: vec![NodeReference {
                reference_type: "Organizes".to_string(),
                is_forward: false,
                target_node_id: parsed.area.folder_name().to_string(),
                target_browse_name: parsed.area.folder_name().to_string(),
                target_node_class: NodeClass::Folder,
            }],
        })
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        self.ensure_connected()?;
        let started = Instant::now();
        let res = Self::read_nodes_inner(
            &self.client,
            &self.config.endpoint_url,
            self.validated.unit_id,
            &self.validated.coalesce_options(),
            node_ids,
        )
        .await;
        match &res {
            Ok(_) => self.record_latency(started),
            Err(e) => {
                self.record_error(&e.to_string());
                if Self::is_transport_error(e) {
                    self.connected.store(false, Ordering::Release);
                    *self.client.lock().await = None;
                }
            }
        }
        res
    }

    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()> {
        self.ensure_connected()?;
        let started = Instant::now();
        let parsed = parse_modbus_address(node_id, self.validated.unit_id)?;
        if !parsed.area.is_writable() {
            return Err(DriverError::NotWritable(node_id.to_string()));
        }

        let mut guard = self.client.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(self.config.endpoint_url.clone()))?;

        let write_res = match parsed.area {
            RegisterArea::Coil => {
                let bit = encode_bit(node_id, &value)?;
                client
                    .write_single_coil(parsed.unit_id, parsed.address, bit)
                    .await
            }
            RegisterArea::HoldingRegister => {
                let regs = encode_registers(node_id, &value, parsed.data_type)?;
                if regs.len() == 1 {
                    client
                        .write_single_register(parsed.unit_id, parsed.address, regs[0])
                        .await
                } else {
                    client
                        .write_multiple_registers(parsed.unit_id, parsed.address, &regs)
                        .await
                }
            }
            RegisterArea::InputRegister | RegisterArea::DiscreteInput => {
                Err(DriverError::NotWritable(node_id.to_string()))
            }
        };
        drop(guard);

        match write_res {
            Ok(()) => {
                self.record_latency(started);
                Ok(())
            }
            Err(e) => {
                self.record_error(&e.to_string());
                if Self::is_transport_error(&e) {
                    self.connected.store(false, Ordering::Release);
                    *self.client.lock().await = None;
                }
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
        if node_ids.is_empty() {
            return Err(DriverError::Subscription(
                "subscribe requires at least one node_id".to_string(),
            ));
        }
        for nid in node_ids {
            parse_modbus_address(nid, self.validated.unit_id)?;
        }

        let (tx, rx) = mpsc::channel::<DataValueSnapshot>(1024);
        let client_arc = Arc::clone(&self.client);
        let connected = Arc::clone(&self.connected);
        let endpoint_url = self.config.endpoint_url.clone();
        let default_unit_id = self.validated.unit_id;
        let coalesce_opts = self.validated.coalesce_options();
        let active_subs = Arc::clone(&self.active_subscriptions);
        let last_error = Arc::clone(&self.last_error);
        let nodes = node_ids.to_vec();
        let interval = Duration::from_millis(publishing_interval_ms.max(20));

        active_subs.fetch_add(1, Ordering::AcqRel);

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            let mut last_seen: HashMap<String, (serde_json::Value, u32)> = HashMap::new();

            loop {
                ticker.tick().await;
                if tx.is_closed() {
                    break;
                }

                match Self::read_nodes_inner(
                    &client_arc,
                    &endpoint_url,
                    default_unit_id,
                    &coalesce_opts,
                    &nodes,
                )
                .await
                {
                    Ok(snapshots) => {
                        for snap in snapshots {
                            let changed = match last_seen.get(&snap.node_id) {
                                Some((prev_v, prev_sc)) => {
                                    *prev_v != snap.value || *prev_sc != snap.status_code
                                }
                                None => true,
                            };
                            if changed {
                                last_seen.insert(
                                    snap.node_id.clone(),
                                    (snap.value.clone(), snap.status_code),
                                );
                                if tx.send(snap).await.is_err() {
                                    active_subs.fetch_sub(1, Ordering::AcqRel);
                                    return;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        warn!(
                            endpoint = %endpoint_url,
                            error = %e,
                            "Modbus TCP subscription poll failed; marking disconnected to trigger reconnect"
                        );
                        *last_error.write() = Some(e.to_string());
                        connected.store(false, Ordering::Release);
                        *client_arc.lock().await = None;
                        break;
                    }
                }
            }

            active_subs.fetch_sub(1, Ordering::AcqRel);
        });

        self.sub_handles.lock().push(handle);
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use parking_lot::Mutex;
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct MockModbusState {
        holding_regs: Vec<u16>,
        input_regs: Vec<u16>,
        coils: Vec<bool>,
        discrete_inputs: Vec<bool>,
        fc03_count: usize,
        fc06_count: usize,
        fc16_count: usize,
    }

    impl MockModbusState {
        fn new() -> Self {
            let mut holding_regs = vec![0u16; 1024];
            // hr:100 = 1234 (u16)
            holding_regs[100] = 1234;
            // hr:102 = -42 (i16)
            holding_regs[102] = (-42i16) as u16;
            // hr:104..105 = 3.5f32 (ABCD)
            let f_bits = 3.5f32.to_bits();
            holding_regs[104] = (f_bits >> 16) as u16;
            holding_regs[105] = (f_bits & 0xFFFF) as u16;
            // hr:500..501 = 42.25f32 (CDAB word-swapped)
            let cdab_bits = 42.25f32.to_bits();
            holding_regs[500] = (cdab_bits & 0xFFFF) as u16;
            holding_regs[501] = (cdab_bits >> 16) as u16;

            let mut input_regs = vec![0u16; 256];
            input_regs[10] = 777;

            let mut coils = vec![false; 256];
            coils[5] = true;

            let mut discrete_inputs = vec![false; 256];
            discrete_inputs[3] = true;

            Self {
                holding_regs,
                input_regs,
                coils,
                discrete_inputs,
                fc03_count: 0,
                fc06_count: 0,
                fc16_count: 0,
            }
        }
    }

    async fn spawn_mock_modbus_server() -> (SocketAddr, Arc<Mutex<MockModbusState>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockModbusState::new()));
        let state_clone = Arc::clone(&state);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let st = Arc::clone(&state_clone);
                tokio::spawn(async move {
                    loop {
                        let mut hdr = [0u8; 7];
                        if socket.read_exact(&mut hdr).await.is_err() {
                            break;
                        }
                        let tx_id = u16::from_be_bytes([hdr[0], hdr[1]]);
                        let len = u16::from_be_bytes([hdr[4], hdr[5]]) as usize;
                        let unit_id = hdr[6];
                        if len < 2 {
                            break;
                        }
                        let mut pdu = vec![0u8; len - 1];
                        if socket.read_exact(&mut pdu).await.is_err() {
                            break;
                        }

                        let fc = pdu[0];
                        let resp_pdu = {
                            let mut guard = st.lock();
                            match fc {
                                0x01 => {
                                    // Read Coils
                                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                                    let byte_count = qty.div_ceil(8);
                                    let mut out = vec![0u8; 2 + byte_count];
                                    out[0] = fc;
                                    out[1] = byte_count as u8;
                                    for i in 0..qty {
                                        if guard.coils.get(start + i).copied().unwrap_or(false) {
                                            out[2 + i / 8] |= 1 << (i % 8);
                                        }
                                    }
                                    out
                                }
                                0x02 => {
                                    // Read Discrete Inputs
                                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                                    let byte_count = qty.div_ceil(8);
                                    let mut out = vec![0u8; 2 + byte_count];
                                    out[0] = fc;
                                    out[1] = byte_count as u8;
                                    for i in 0..qty {
                                        if guard
                                            .discrete_inputs
                                            .get(start + i)
                                            .copied()
                                            .unwrap_or(false)
                                        {
                                            out[2 + i / 8] |= 1 << (i % 8);
                                        }
                                    }
                                    out
                                }
                                0x03 => {
                                    // Read Holding Registers
                                    guard.fc03_count += 1;
                                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                                    let mut out = BytesMut::with_capacity(2 + qty * 2);
                                    out.put_u8(fc);
                                    out.put_u8((qty * 2) as u8);
                                    for i in 0..qty {
                                        out.put_u16(
                                            guard.holding_regs.get(start + i).copied().unwrap_or(0),
                                        );
                                    }
                                    out.to_vec()
                                }
                                0x04 => {
                                    // Read Input Registers
                                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                                    let mut out = BytesMut::with_capacity(2 + qty * 2);
                                    out.put_u8(fc);
                                    out.put_u8((qty * 2) as u8);
                                    for i in 0..qty {
                                        out.put_u16(
                                            guard.input_regs.get(start + i).copied().unwrap_or(0),
                                        );
                                    }
                                    out.to_vec()
                                }
                                0x05 => {
                                    // Write Single Coil
                                    let addr = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let val = u16::from_be_bytes([pdu[3], pdu[4]]) != 0;
                                    if addr < guard.coils.len() {
                                        guard.coils[addr] = val;
                                    }
                                    pdu.clone()
                                }
                                0x06 => {
                                    // Write Single Register
                                    guard.fc06_count += 1;
                                    let addr = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let val = u16::from_be_bytes([pdu[3], pdu[4]]);
                                    if addr < guard.holding_regs.len() {
                                        guard.holding_regs[addr] = val;
                                    }
                                    pdu.clone()
                                }
                                0x10 => {
                                    // Write Multiple Registers
                                    guard.fc16_count += 1;
                                    let start = u16::from_be_bytes([pdu[1], pdu[2]]) as usize;
                                    let qty = u16::from_be_bytes([pdu[3], pdu[4]]) as usize;
                                    for i in 0..qty {
                                        let hi = pdu[6 + i * 2];
                                        let lo = pdu[7 + i * 2];
                                        if start + i < guard.holding_regs.len() {
                                            guard.holding_regs[start + i] =
                                                u16::from_be_bytes([hi, lo]);
                                        }
                                    }
                                    pdu[0..5].to_vec()
                                }
                                _ => vec![fc | 0x80, 0x01],
                            }
                        };

                        let mut frame = BytesMut::with_capacity(7 + resp_pdu.len());
                        frame.put_u16(tx_id);
                        frame.put_u16(0);
                        frame.put_u16((1 + resp_pdu.len()) as u16);
                        frame.put_u8(unit_id);
                        frame.put_slice(&resp_pdu);
                        if socket.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        (addr, state, handle)
    }

    #[tokio::test]
    async fn loopback_tcp_connect_coalesced_read_write_and_rbe_subscribe() {
        let (addr, server_state, server_handle) = spawn_mock_modbus_server().await;

        let mut ep = DriverEndpointConfig::new(
            "mb-loopback",
            "Mock Modbus PLC",
            ProtocolKind::ModbusTcp,
            format!("modbus://{addr}"),
        );
        ep.extra.insert(
            "register_map".into(),
            serde_json::json!([
                {"node_id": "hr:100:u16", "name": "MotorRpm", "unit": "rpm"},
                {"node_id": "ir:10:u16", "name": "AmbientTemp", "unit": "C"},
                {"node_id": "co:5", "name": "PumpEnable"},
                {"node_id": "di:3", "name": "SafetyDoorClosed"}
            ]),
        );

        let mut driver = ModbusTcpDriver::new(ep).unwrap();
        assert_eq!(driver.protocol(), ProtocolKind::ModbusTcp);

        // 1. Connect
        driver.connect().await.unwrap();
        assert!(driver.health().connected);

        // Browse folders & mapped holding registers
        let root = driver.browse(None).await.unwrap();
        assert_eq!(root.len(), 4);
        let hr_nodes = driver.browse(Some("HoldingRegisters")).await.unwrap();
        assert_eq!(hr_nodes.len(), 1);
        assert_eq!(hr_nodes[0].node_id, "hr:100:u16");

        // 2. Coalesced read across 4 holding registers (2 clusters: 100..105 + 500..501) + ir + co + di
        let read_list = vec![
            "hr:100:u16".to_string(),
            "hr:102:i16".to_string(),
            "hr:104:f32".to_string(),
            "hr:500:f32_cdab".to_string(),
            "ir:10:u16".to_string(),
            "co:5".to_string(),
            "di:3".to_string(),
        ];
        let snaps = driver.read_nodes(&read_list).await.unwrap();
        assert_eq!(snaps.len(), 7);
        assert_eq!(snaps[0].value, serde_json::json!(1234));
        assert_eq!(snaps[1].value, serde_json::json!(-42));
        assert!((snaps[2].value.as_f64().unwrap() - 3.5).abs() < 1e-5);
        assert!((snaps[3].value.as_f64().unwrap() - 42.25).abs() < 1e-5);
        assert_eq!(snaps[4].value, serde_json::json!(777));
        assert_eq!(snaps[5].value, serde_json::json!(true));
        assert_eq!(snaps[6].value, serde_json::json!(true));

        // Confirm the 4 holding registers were coalesced into ONLY 2 FC03 PDUs!
        assert_eq!(server_state.lock().fc03_count, 2);

        // 3. Write single register (FC06) and multi-register float (FC16) + coil (FC05)
        driver
            .write_node("hr:100:u16", serde_json::json!(2500))
            .await
            .unwrap();
        driver
            .write_node("hr:500:f32_cdab", serde_json::json!(99.75))
            .await
            .unwrap();
        driver
            .write_node("co:5", serde_json::json!(false))
            .await
            .unwrap();

        // Read-only area must reject writes
        assert!(driver
            .write_node("ir:10:u16", serde_json::json!(1))
            .await
            .is_err());

        {
            let st = server_state.lock();
            assert_eq!(st.fc06_count, 1);
            assert_eq!(st.fc16_count, 1);
        }

        // Verify updated values via read_nodes
        let updated = driver
            .read_nodes(&[
                "hr:100:u16".to_string(),
                "hr:500:f32_cdab".to_string(),
                "co:5".to_string(),
            ])
            .await
            .unwrap();
        assert_eq!(updated[0].value, serde_json::json!(2500));
        assert!((updated[1].value.as_f64().unwrap() - 99.75).abs() < 1e-5);
        assert_eq!(updated[2].value, serde_json::json!(false));

        // 4. Subscribe and verify initial value + RBE COV upon server-side register mutation
        let mut rx = driver
            .subscribe(&["hr:100:u16".to_string()], 30)
            .await
            .unwrap();

        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.node_id, "hr:100:u16");
        assert_eq!(first.value, serde_json::json!(2500));

        // Mutate register directly on the mock server to trigger RBE COV event
        server_state.lock().holding_regs[100] = 3150;

        let cov = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cov.node_id, "hr:100:u16");
        assert_eq!(cov.value, serde_json::json!(3150));

        driver.disconnect().await.unwrap();
        assert!(!driver.health().connected);
        server_handle.abort();
    }

    #[tokio::test]
    async fn subscribe_marks_disconnected_and_closes_stream_on_socket_drop() {
        // One-shot mock server: serves 1 FC03 response then closes the TCP connection.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut hdr = [0u8; 7];
            if socket.read_exact(&mut hdr).await.is_err() {
                return;
            }
            let tx_id = u16::from_be_bytes([hdr[0], hdr[1]]);
            let len = u16::from_be_bytes([hdr[4], hdr[5]]) as usize;
            let unit_id = hdr[6];
            let mut pdu = vec![0u8; len.saturating_sub(1)];
            if socket.read_exact(&mut pdu).await.is_err() {
                return;
            }
            let resp_pdu = [0x03u8, 0x02, 0x04, 0xD2]; // 1234
            let mut frame = BytesMut::with_capacity(7 + resp_pdu.len());
            frame.put_u16(tx_id);
            frame.put_u16(0);
            frame.put_u16((1 + resp_pdu.len()) as u16);
            frame.put_u8(unit_id);
            frame.put_slice(&resp_pdu);
            let _ = socket.write_all(&frame).await;
            drop(socket);
        });

        let ep = DriverEndpointConfig::new(
            "mb-drop",
            "Dropping Modbus PLC",
            ProtocolKind::ModbusTcp,
            format!("modbus://{addr}"),
        );
        let mut driver = ModbusTcpDriver::new(ep).unwrap();
        driver.connect().await.unwrap();
        assert!(driver.health().connected);

        let mut rx = driver
            .subscribe(&["hr:100:u16".to_string()], 25)
            .await
            .unwrap();

        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.value, serde_json::json!(1234));

        // Next poll hits EOF -> subscription exits (rx returns None) and health flips disconnected
        let next = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("subscription should close promptly on dead socket");
        assert!(next.is_none());

        let health = driver.health();
        assert!(!health.connected);
        assert!(health.last_error.is_some());
        assert!(driver.client.lock().await.is_none());

        server_handle.abort();
    }
}
