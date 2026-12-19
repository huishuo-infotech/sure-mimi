//! Async Siemens S7CommPlus driver implementing [`IndustrialDriver`].
//!
//! Supports TLS 1.3/1.2, Non-TLS V3 CSI (SessionKey), and Plain V1, full online global
//! symbolic variable tree browsing (`DataBlocks` + `IArea`/`QArea`/`MArea`/`S7Timers`/`S7Counters`),
//! symbolic & RID/LID read/write, hardware-accurate `WriteForm` encoding, multi-scan-class RBE
//! polling, and lock-free exponential backoff auto-reconnection.

use crate::config::S7PlusConfig;
use crate::convert::{
    chunk_by_limit, json_to_pvalue, json_to_s7_tag_value, parse_area_node_id,
    parse_datablock_node_id, parse_s7_node_id, partition_by_scan_class, pvalue_to_json,
    s7_tag_value_to_json, soft_datatype_name, S7TargetRef,
};
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use s7commplus_rs::consts::ids;
use s7commplus_rs::{
    CatalogChild, CommResources, DataBlockInfo, ItemAddress, PObject, S7CommPlusClient,
    SymbolCatalog, SymbolicTag, PROCESS_AREAS,
};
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
use tracing::{debug, info, warn};

/// Siemens S7CommPlus (`S7-1200` / `S7-1500` / `S7-PLCSIM`) southbound driver.
pub struct S7PlusDriver {
    config: DriverEndpointConfig,
    validated: S7PlusConfig,
    client: Arc<AsyncMutex<Option<S7CommPlusClient>>>,
    resources: Arc<RwLock<CommResources>>,
    datablocks: Arc<RwLock<Vec<DataBlockInfo>>>,
    symbol_catalog: Arc<RwLock<Option<SymbolCatalog>>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    sub_handles: Arc<parking_lot::Mutex<Vec<JoinHandle<()>>>>,
}

impl S7PlusDriver {
    /// Validate configuration and create a disconnected [`S7PlusDriver`].
    pub fn new(config: DriverEndpointConfig) -> Result<Self> {
        let validated = S7PlusConfig::from_endpoint_config(&config)?;
        Ok(Self {
            config,
            validated,
            client: Arc::new(AsyncMutex::new(None)),
            resources: Arc::new(RwLock::new(CommResources {
                tags_per_read_max: 20,
                tags_per_write_max: 20,
                ..Default::default()
            })),
            datablocks: Arc::new(RwLock::new(Vec::new())),
            symbol_catalog: Arc::new(RwLock::new(None)),
            connected: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            last_latency_ms: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
            sub_handles: Arc::new(parking_lot::Mutex::new(Vec::new())),
        })
    }

    pub fn s7_config(&self) -> &S7PlusConfig {
        &self.validated
    }

    pub fn comm_resources(&self) -> CommResources {
        self.resources.read().clone()
    }

    pub fn cached_datablocks(&self) -> Vec<DataBlockInfo> {
        self.datablocks.read().clone()
    }

    pub fn cached_symbol_catalog(&self) -> Option<SymbolCatalog> {
        self.symbol_catalog.read().clone()
    }

    fn record_error(&self, msg: &str) {
        *self.last_error.write() = Some(msg.to_string());
    }

    fn record_latency(&self, started: Instant) {
        self.last_latency_ms
            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    fn ensure_connected(&self) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(DriverError::NotConnected(self.config.endpoint_url.clone()));
        }
        Ok(())
    }

    async fn ensure_symbol_catalog(
        client_arc: &Arc<AsyncMutex<Option<S7CommPlusClient>>>,
        catalog_arc: &Arc<RwLock<Option<SymbolCatalog>>>,
        endpoint_url: &str,
    ) -> Result<SymbolCatalog> {
        if let Some(existing) = catalog_arc.read().clone() {
            return Ok(existing);
        }
        let mut guard = client_arc.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(endpoint_url.to_string()))?;
        let catalog = client
            .browse_symbols()
            .await
            .map_err(|e| DriverError::Protocol(format!("S7CommPlus browse_symbols failed: {e}")))?;
        *catalog_arc.write() = Some(catalog.clone());
        Ok(catalog)
    }

    async fn read_nodes_with_client(
        client_arc: &Arc<AsyncMutex<Option<S7CommPlusClient>>>,
        resources_arc: &Arc<RwLock<CommResources>>,
        catalog_arc: &Arc<RwLock<Option<SymbolCatalog>>>,
        endpoint_url: &str,
        node_ids: &[String],
    ) -> Result<Vec<DataValueSnapshot>> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut parsed = Vec::with_capacity(node_ids.len());
        let mut needs_catalog = false;
        for nid in node_ids {
            let p = parse_s7_node_id(nid)?;
            if matches!(p.target, S7TargetRef::Symbolic(_)) {
                needs_catalog = true;
            }
            parsed.push(p);
        }

        let catalog_opt = if needs_catalog {
            Some(Self::ensure_symbol_catalog(client_arc, catalog_arc, endpoint_url).await?)
        } else {
            None
        };

        let mut addrs: Vec<ItemAddress> = Vec::with_capacity(node_ids.len());
        let mut sym_tags: Vec<Option<SymbolicTag>> = Vec::with_capacity(node_ids.len());
        for (nid, p) in node_ids.iter().zip(parsed.iter()) {
            match &p.target {
                S7TargetRef::Direct(item) => {
                    addrs.push(item.clone());
                    sym_tags.push(None);
                }
                S7TargetRef::Symbolic(path) => {
                    let tag = catalog_opt
                        .as_ref()
                        .and_then(|c| c.resolve(path))
                        .ok_or_else(|| DriverError::InvalidNodeId {
                            node_id: nid.clone(),
                            reason: format!("symbolic tag `{path}` not found in PLC catalog"),
                        })?
                        .clone();
                    addrs.push(tag.address());
                    sym_tags.push(Some(tag));
                }
            }
        }

        let max_per_read = resources_arc.read().tags_per_read_max.max(1);
        let mut all_vals = Vec::with_capacity(addrs.len());
        let mut all_errs = Vec::with_capacity(addrs.len());

        let mut guard = client_arc.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(endpoint_url.to_string()))?;

        for chunk in chunk_by_limit(&addrs, max_per_read) {
            let (vals, errs) = client
                .read_multi(chunk)
                .await
                .map_err(|e| DriverError::Protocol(format!("S7CommPlus read_multi failed: {e}")))?;
            all_vals.extend(vals);
            all_errs.extend(errs);
        }
        drop(guard);

        let now_ms = Utc::now().timestamp_millis();
        let mut snapshots = Vec::with_capacity(node_ids.len());

        for (idx, nid) in node_ids.iter().enumerate() {
            let err_code = all_errs.get(idx).copied().unwrap_or(u64::MAX);
            let pval_opt = all_vals.get(idx).and_then(|v| v.as_ref());

            if err_code == 0 {
                if let Some(pval) = pval_opt {
                    let (json_val, data_type) = if let Some(tag) = &sym_tags[idx] {
                        let typed = tag.decode_pvalue(pval);
                        s7_tag_value_to_json(&typed, tag.softdatatype)
                    } else {
                        let (j, ty) = pvalue_to_json(pval);
                        (j, ty.to_string())
                    };
                    let q = Quality::GOOD;
                    snapshots.push(DataValueSnapshot {
                        node_id: nid.clone(),
                        value: json_val,
                        data_type,
                        quality: q.to_string(),
                        status_code: quality_to_opcua_status_code(q),
                        source_timestamp_ms: now_ms,
                        server_timestamp_ms: now_ms,
                    });
                    continue;
                }
            }

            let q = Quality::BAD;
            snapshots.push(DataValueSnapshot {
                node_id: nid.clone(),
                value: serde_json::Value::Null,
                data_type: "Null".to_string(),
                quality: format!("{q}(0x{err_code:X})"),
                status_code: quality_to_opcua_status_code(q),
                source_timestamp_ms: now_ms,
                server_timestamp_ms: now_ms,
            });
        }

        Ok(snapshots)
    }
}

#[async_trait]
impl IndustrialDriver for S7PlusDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::S7CommPlus
    }

    async fn connect(&mut self) -> Result<()> {
        let started = Instant::now();
        let addr = self.validated.socket_addr();
        let opts = self.validated.to_connect_options();

        let mut client = S7CommPlusClient::connect(&addr, opts).await.map_err(|e| {
            let msg = format!("S7CommPlus connect failed: {e}");
            self.record_error(&msg);
            DriverError::ConnectionFailed {
                endpoint: self.config.endpoint_url.clone(),
                reason: e.to_string(),
            }
        })?;

        let resources = client.resources().clone();
        let security_mode = client.active_security_mode();
        *self.resources.write() = resources.clone();
        *self.symbol_catalog.write() = None;

        match client.explore_datablocks().await {
            Ok(dbs) => {
                info!(
                    endpoint = %self.config.endpoint_url,
                    ?security_mode,
                    db_count = dbs.len(),
                    tags_per_read_max = resources.tags_per_read_max,
                    "S7CommPlus connected and discovered DataBlocks"
                );
                *self.datablocks.write() = dbs;
            }
            Err(e) => {
                warn!(
                    endpoint = %self.config.endpoint_url,
                    ?security_mode,
                    error = %e,
                    "S7CommPlus connected but initial explore_datablocks failed"
                );
            }
        }

        *self.client.lock().await = Some(client);
        self.connected.store(true, Ordering::Release);
        *self.last_error.write() = None;
        self.record_latency(started);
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
        *self.symbol_catalog.write() = None;

        let maybe_client = self.client.lock().await.take();
        if let Some(client) = maybe_client {
            if let Err(e) = client.disconnect().await {
                warn!(error = %e, "S7CommPlus disconnect returned error");
            }
        }
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let latency = self.last_latency_ms.load(Ordering::Relaxed);
        DriverHealth {
            connected: self.connected.load(Ordering::Acquire),
            protocol: ProtocolKind::S7CommPlus,
            endpoint_url: self.config.endpoint_url.clone(),
            latency_ms: if self.connected.load(Ordering::Acquire) {
                Some(latency)
            } else {
                None
            },
            active_subscriptions: self.active_subscriptions.load(Ordering::Acquire),
            last_error: self.last_error.read().clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        self.ensure_connected()?;
        let started = Instant::now();

        let parent = parent_node_id.map(str::trim).filter(|s| !s.is_empty());
        if parent.is_none() || parent == Some("root") {
            let mut dbs = self.datablocks.read().clone();
            if dbs.is_empty() {
                let mut guard = self.client.lock().await;
                if let Some(client) = guard.as_mut() {
                    if let Ok(discovered) = client.explore_datablocks().await {
                        *self.datablocks.write() = discovered.clone();
                        dbs = discovered;
                    }
                }
            }
            let mut nodes: Vec<AddressNode> = dbs
                .into_iter()
                .map(|db| {
                    let browse_name = if db.name.is_empty() {
                        format!("DB{}", db.block_number)
                    } else {
                        db.name
                    };
                    let display = format!("DB{} ({browse_name})", db.block_number);
                    AddressNode {
                        node_id: format!("db:{}:{browse_name}", db.block_number),
                        browse_name,
                        display_name: display,
                        node_class: NodeClass::DataBlock,
                        data_type: None,
                        has_children: true,
                        access_level: None,
                    }
                })
                .collect();

            // Expose the 5 global Siemens controller process areas alongside DataBlocks
            for &(area_name, _, _) in &PROCESS_AREAS {
                let short = match area_name {
                    "IArea" => "I",
                    "QArea" => "Q",
                    "MArea" => "M",
                    "S7Timers" => "T",
                    "S7Counters" => "C",
                    _ => area_name,
                };
                nodes.push(AddressNode {
                    node_id: format!("area:{short}"),
                    browse_name: area_name.to_string(),
                    display_name: area_name.to_string(),
                    node_class: NodeClass::Folder,
                    data_type: None,
                    has_children: true,
                    access_level: None,
                });
            }

            self.record_latency(started);
            return Ok(nodes);
        }

        let parent_str = parent.unwrap_or_default();

        // 1. Symbolic container browse: `db:<num>:<name>`, `area:<I|Q|M|T|C>`, or `sym:<prefix>`
        let symbol_prefix_opt = if let Some((db_num, name_opt)) = parse_datablock_node_id(parent_str)
        {
            let name = name_opt
                .or_else(|| {
                    self.datablocks
                        .read()
                        .iter()
                        .find(|db| db.block_number == db_num && !db.name.is_empty())
                        .map(|db| db.name.clone())
                })
                .unwrap_or_else(|| format!("DB{db_num}"));
            Some(name)
        } else if let Some((area_name, _, _)) = parse_area_node_id(parent_str) {
            Some(area_name.to_string())
        } else {
            parent_str
                .strip_prefix("sym:")
                .or_else(|| parent_str.strip_prefix("SYM:"))
                .map(|s| s.trim().to_string())
        };

        if let Some(prefix) = symbol_prefix_opt {
            let catalog = Self::ensure_symbol_catalog(
                &self.client,
                &self.symbol_catalog,
                &self.config.endpoint_url,
            )
            .await?;

            let children = catalog
                .direct_children(&prefix)
                .into_iter()
                .map(|child| match child {
                    CatalogChild::Container { segment, full_path } => AddressNode {
                        node_id: format!("sym:{full_path}"),
                        browse_name: segment.clone(),
                        display_name: segment,
                        node_class: NodeClass::Struct,
                        data_type: Some("STRUCT".to_string()),
                        has_children: true,
                        access_level: None,
                    },
                    CatalogChild::Leaf { segment, tag } => {
                        let access_level = if !tag.hmi_accessible {
                            "Restricted"
                        } else if tag.hmi_readonly {
                            "ReadOnly"
                        } else {
                            "ReadWrite"
                        };
                        AddressNode {
                            node_id: format!("sym:{}", tag.name),
                            browse_name: segment.clone(),
                            display_name: segment,
                            node_class: NodeClass::Variable,
                            data_type: Some(soft_datatype_name(tag.softdatatype).to_string()),
                            has_children: false,
                            access_level: Some(access_level.to_string()),
                        }
                    }
                })
                .collect();

            self.record_latency(started);
            return Ok(children);
        }

        // 2. Legacy raw RID browse (`rid:<u32>`)
        if let Some(rid_str) = parent_str
            .strip_prefix("rid:")
            .or_else(|| parent_str.strip_prefix("RID:"))
        {
            let rid = rid_str
                .split(':')
                .next()
                .and_then(|s| {
                    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
                        u32::from_str_radix(hex, 16).ok()
                    } else {
                        s.parse::<u32>().ok()
                    }
                })
                .ok_or_else(|| DriverError::InvalidNodeId {
                    node_id: parent_str.to_string(),
                    reason: "invalid RID parent node".to_string(),
                })?;

            let mut guard = self.client.lock().await;
            let client = guard
                .as_mut()
                .ok_or_else(|| DriverError::NotConnected(self.config.endpoint_url.clone()))?;

            let resp = client
                .explore(
                    rid,
                    vec![
                        ids::OBJECT_VARIABLE_TYPE_NAME,
                        ids::DATA_INTERFACE_DESCRIPTION,
                    ],
                )
                .await
                .map_err(|e| {
                    let msg = format!("S7CommPlus explore({rid}) failed: {e}");
                    self.record_error(&msg);
                    DriverError::Protocol(msg)
                })?;
            drop(guard);

            let mut children = Vec::new();
            for obj in &resp.objects {
                collect_variable_nodes(obj, rid, &mut children);
            }
            self.record_latency(started);
            return Ok(children);
        }

        Err(DriverError::InvalidNodeId {
            node_id: parent_str.to_string(),
            reason: "expected `root`, `db:<number>:<name>`, `area:<I|Q|M|T|C>`, `sym:<path>`, or `rid:<u32>`".to_string(),
        })
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        self.ensure_connected()?;

        if let Some((db_num, name_opt)) = parse_datablock_node_id(node_id) {
            let db_info = self
                .datablocks
                .read()
                .iter()
                .find(|db| db.block_number == db_num)
                .cloned();
            let name = db_info
                .as_ref()
                .map(|d| d.name.clone())
                .or(name_opt)
                .unwrap_or_else(|| format!("DB{db_num}"));
            let rel_id = db_info
                .as_ref()
                .map(|d| d.relation_id)
                .unwrap_or(ids::DB_ACCESS_AREA_BASE + u32::from(db_num));
            let res = self.resources.read().clone();
            return Ok(NodeInspectorSnapshot {
                node_id: node_id.to_string(),
                browse_name: name.clone(),
                display_name: format!("DB{db_num} ({name})"),
                node_class: NodeClass::DataBlock,
                data_type: None,
                access_level: None,
                type_definition: Some("S7CommPlusDataBlock".to_string()),
                browse_path: format!("/PLC/Program/{name}"),
                current_value: None,
                attributes: vec![
                    ("BlockNumber".to_string(), db_num.to_string()),
                    ("RelationId".to_string(), format!("0x{rel_id:08X}")),
                    ("TagsPerReadMax".to_string(), res.tags_per_read_max.to_string()),
                    ("TagsPerWriteMax".to_string(), res.tags_per_write_max.to_string()),
                ],
                references: Vec::new(),
            });
        }

        let parsed = parse_s7_node_id(node_id)?;
        let res = self.resources.read().clone();

        match parsed.target {
            S7TargetRef::Symbolic(sym_path) => {
                let catalog = Self::ensure_symbol_catalog(
                    &self.client,
                    &self.symbol_catalog,
                    &self.config.endpoint_url,
                )
                .await?;
                if let Some(tag) = catalog.resolve(&sym_path).cloned() {
                    let current_value = self
                        .read_nodes(&[node_id.to_string()])
                        .await
                        .ok()
                        .and_then(|mut v| v.pop());
                    let access_level = if !tag.hmi_accessible {
                        "Restricted"
                    } else if tag.hmi_readonly {
                        "ReadOnly"
                    } else {
                        "ReadWrite"
                    };
                    return Ok(NodeInspectorSnapshot {
                        node_id: node_id.to_string(),
                        browse_name: tag.name.clone(),
                        display_name: tag.name.clone(),
                        node_class: NodeClass::Variable,
                        data_type: Some(soft_datatype_name(tag.softdatatype).to_string()),
                        access_level: Some(access_level.to_string()),
                        type_definition: Some("S7CommPlusSymbolicTag".to_string()),
                        browse_path: format!("/PLC/{}", tag.name.replace('.', "/")),
                        current_value,
                        attributes: vec![
                            ("AccessArea".to_string(), format!("0x{:08X}", tag.access_area)),
                            (
                                "LIDs".to_string(),
                                tag.lids
                                    .iter()
                                    .map(|l| format!("{l:X}"))
                                    .collect::<Vec<_>>()
                                    .join("."),
                            ),
                            (
                                "SoftDatatype".to_string(),
                                format!("{} ({})", soft_datatype_name(tag.softdatatype), tag.softdatatype),
                            ),
                            (
                                "OptimizedOffset".to_string(),
                                format!("{}.{}", tag.opt_address, tag.opt_bitoffset),
                            ),
                            (
                                "StandardOffset".to_string(),
                                format!("{}.{}", tag.nonopt_address, tag.nonopt_bitoffset),
                            ),
                            ("TagsPerReadMax".to_string(), res.tags_per_read_max.to_string()),
                        ],
                        references: Vec::new(),
                    });
                }
                // Container struct node
                Ok(NodeInspectorSnapshot {
                    node_id: node_id.to_string(),
                    browse_name: sym_path.clone(),
                    display_name: sym_path.clone(),
                    node_class: NodeClass::Struct,
                    data_type: Some("STRUCT".to_string()),
                    access_level: None,
                    type_definition: Some("S7CommPlusStruct".to_string()),
                    browse_path: format!("/PLC/{}", sym_path.replace('.', "/")),
                    current_value: None,
                    attributes: vec![(
                        "ChildLeafCount".to_string(),
                        catalog.members(&sym_path).len().to_string(),
                    )],
                    references: Vec::new(),
                })
            }
            S7TargetRef::Direct(item) => {
                let current_value = self
                    .read_nodes(&[node_id.to_string()])
                    .await
                    .ok()
                    .and_then(|mut v| v.pop());
                let data_type = current_value
                    .as_ref()
                    .map(|s| s.data_type.clone())
                    .or(parsed.type_hint);

                Ok(NodeInspectorSnapshot {
                    node_id: node_id.to_string(),
                    browse_name: item.to_access_string(),
                    display_name: node_id.to_string(),
                    node_class: NodeClass::Variable,
                    data_type,
                    access_level: Some("ReadWrite".to_string()),
                    type_definition: Some("S7CommPlusVariable".to_string()),
                    browse_path: format!("/PLC/{}", item.to_access_string()),
                    current_value,
                    attributes: vec![
                        ("AccessArea".to_string(), format!("0x{:08X}", item.access_area)),
                        ("AccessSubArea".to_string(), item.access_sub_area.to_string()),
                        (
                            "LIDs".to_string(),
                            item.lids
                                .iter()
                                .map(|l| l.to_string())
                                .collect::<Vec<_>>()
                                .join(","),
                        ),
                        ("TagsPerReadMax".to_string(), res.tags_per_read_max.to_string()),
                    ],
                    references: vec![NodeReference {
                        reference_type: "Organizes".to_string(),
                        is_forward: false,
                        target_node_id: format!("rid:0x{:08X}", item.access_area),
                        target_browse_name: format!("0x{:08X}", item.access_area),
                        target_node_class: NodeClass::DataBlock,
                    }],
                })
            }
        }
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        self.ensure_connected()?;
        let started = Instant::now();
        let res = Self::read_nodes_with_client(
            &self.client,
            &self.resources,
            &self.symbol_catalog,
            &self.config.endpoint_url,
            node_ids,
        )
        .await;
        match &res {
            Ok(_) => self.record_latency(started),
            Err(e) => self.record_error(&e.to_string()),
        }
        res
    }

    async fn write_node(&self, node_id: &str, value: serde_json::Value) -> Result<()> {
        self.ensure_connected()?;
        let started = Instant::now();
        let parsed = parse_s7_node_id(node_id)?;

        let (item, pval) = match parsed.target {
            S7TargetRef::Direct(item) => {
                let pval = json_to_pvalue(node_id, &value, parsed.type_hint.as_deref())?;
                (item, pval)
            }
            S7TargetRef::Symbolic(sym_path) => {
                let catalog = Self::ensure_symbol_catalog(
                    &self.client,
                    &self.symbol_catalog,
                    &self.config.endpoint_url,
                )
                .await?;
                let tag = catalog.resolve(&sym_path).ok_or_else(|| DriverError::InvalidNodeId {
                    node_id: node_id.to_string(),
                    reason: format!("symbolic tag `{sym_path}` not found in PLC catalog"),
                })?;
                let typed = json_to_s7_tag_value(node_id, tag.softdatatype, &value)?;
                let pval = tag
                    .encode_write_pvalue(&typed)
                    .map_err(|e| DriverError::TypeConversion {
                        node_id: node_id.to_string(),
                        reason: e.to_string(),
                    })?;
                (tag.address(), pval)
            }
        };

        let mut guard = self.client.lock().await;
        let client = guard
            .as_mut()
            .ok_or_else(|| DriverError::NotConnected(self.config.endpoint_url.clone()))?;

        let errs = client.write_multi(&[(item, pval)]).await.map_err(|e| {
            let msg = format!("S7CommPlus write_multi failed: {e}");
            self.record_error(&msg);
            DriverError::Protocol(msg)
        })?;
        drop(guard);

        if let Some(&code) = errs.first() {
            if code != 0 {
                let msg =
                    format!("S7CommPlus PLC rejected write to `{node_id}` with status 0x{code:X}");
                self.record_error(&msg);
                return Err(DriverError::Protocol(msg));
            }
        }

        self.record_latency(started);
        Ok(())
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
            parse_s7_node_id(nid)?;
        }

        let buckets = partition_by_scan_class(
            node_ids,
            &self.validated.scan_classes,
            publishing_interval_ms.max(50),
        );

        let (tx, rx) = mpsc::channel::<DataValueSnapshot>(1024);

        for bucket in buckets {
            let tx = tx.clone();
            let client_arc = Arc::clone(&self.client);
            let resources_arc = Arc::clone(&self.resources);
            let catalog_arc = Arc::clone(&self.symbol_catalog);
            let connected = Arc::clone(&self.connected);
            let active_subs = Arc::clone(&self.active_subscriptions);
            let last_error = Arc::clone(&self.last_error);
            let validated = self.validated.clone();
            let endpoint_url = self.config.endpoint_url.clone();

            active_subs.fetch_add(1, Ordering::AcqRel);

            let handle = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(bucket.interval_ms));
                let mut last_seen: HashMap<String, (serde_json::Value, u32)> = HashMap::new();
                let mut backoff_ms = 500u64;

                loop {
                    ticker.tick().await;
                    if tx.is_closed() {
                        break;
                    }

                    if !connected.load(Ordering::Acquire) {
                        debug!(
                            bucket = %bucket.name,
                            backoff_ms,
                            "S7CommPlus poller attempting lock-free auto-reconnect"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        if tx.is_closed() {
                            break;
                        }
                        // Dial outside the client mutex before swapping in the fresh session.
                        let addr = validated.socket_addr();
                        let opts = validated.to_connect_options();
                        match S7CommPlusClient::connect(&addr, opts).await {
                            Ok(new_client) => {
                                *resources_arc.write() = new_client.resources().clone();
                                *catalog_arc.write() = None;
                                *client_arc.lock().await = Some(new_client);
                                connected.store(true, Ordering::Release);
                                *last_error.write() = None;
                                backoff_ms = 500;
                                info!(endpoint = %endpoint_url, "S7CommPlus auto-reconnected");
                            }
                            Err(e) => {
                                *last_error.write() =
                                    Some(format!("S7CommPlus reconnect failed: {e}"));
                                backoff_ms = (backoff_ms * 2).min(validated.max_reconnect_backoff_ms);
                                continue;
                            }
                        }
                    }

                    match Self::read_nodes_with_client(
                        &client_arc,
                        &resources_arc,
                        &catalog_arc,
                        &endpoint_url,
                        &bucket.node_ids,
                    )
                    .await
                    {
                        Ok(snapshots) => {
                            backoff_ms = 500;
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
                                bucket = %bucket.name,
                                error = %e,
                                "S7CommPlus subscription poll failed; marking disconnected for backoff reconnect"
                            );
                            *last_error.write() = Some(e.to_string());
                            connected.store(false, Ordering::Release);
                            *client_arc.lock().await = None;
                        }
                    }
                }

                active_subs.fetch_sub(1, Ordering::AcqRel);
            });

            self.sub_handles.lock().push(handle);
        }

        Ok(rx)
    }
}

fn collect_variable_nodes(obj: &PObject, access_area: u32, out: &mut Vec<AddressNode>) {
    if let (Some(types), Some(names)) = (&obj.vartype_list, &obj.varname_list) {
        for (idx, elem) in types.elements.iter().enumerate() {
            let name = names
                .names
                .get(idx)
                .cloned()
                .unwrap_or_else(|| format!("var_{}", elem.lid));
            let is_struct = elem.offset_info.relation_id().is_some();
            let access_level = if !elem.hmi_accessible() {
                "Restricted"
            } else if elem.hmi_readonly() {
                "ReadOnly"
            } else {
                "ReadWrite"
            };
            out.push(AddressNode {
                node_id: format!("rid:0x{access_area:08X}:lid:{}", elem.lid),
                browse_name: name.clone(),
                display_name: name,
                node_class: if is_struct {
                    NodeClass::Struct
                } else {
                    NodeClass::Variable
                },
                data_type: Some(soft_datatype_name(elem.soft_datatype).to_string()),
                has_children: is_struct,
                access_level: Some(access_level.to_string()),
            });
        }
    }

    for child in &obj.children {
        collect_variable_nodes(child, access_area, out);
    }
}
