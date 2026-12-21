//! Real OPC UA client driver implementing [`IndustrialDriver`] via `async-opcua`.

use crate::config::OpcUaConfig;
use crate::convert::{
    data_type_node_id_to_name, data_value_to_snapshot, format_access_level, json_to_variant,
    map_node_class, parse_node_id, reference_type_node_id_to_name,
    variant_to_builtin_data_type_node_id,
};
use opcua::client::{ClientBuilder, DataChangeCallback, Session};
use opcua::types::{
    AttributeId, BrowseDescription, BrowseDirection, BrowseResultMaskFlags, DataValue,
    ExtensionObject, MonitoredItemCreateRequest, MonitoringMode, MonitoringParameters,
    NodeClass as OpcNodeClass, NodeId, NumericRange, ObjectId, QualifiedName, ReadValueId,
    ReferenceDescription, ReferenceTypeId, StatusCode, TimestampsToReturn, Variant, WriteValue,
};
use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use suremimi_driver_sdk::{
    AddressNode, DataValueSnapshot, DriverEndpointConfig, DriverError, DriverHealth,
    IndustrialDriver, NodeInspectorSnapshot, NodeReference, ProtocolKind, Result,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn spawn_event_loop_watcher(
    raw_handle: JoinHandle<StatusCode>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    last_error: Arc<RwLock<Option<String>>>,
    endpoint_url: String,
) -> JoinHandle<StatusCode> {
    tokio::spawn(async move {
        let mut guard = AbortOnDrop(raw_handle);
        match (&mut guard.0).await {
            Ok(status) => {
                let was_connected = connected.swap(false, Ordering::AcqRel);
                active_subscriptions.store(0, Ordering::Release);
                if was_connected {
                    let msg = format!("OPC UA session event loop exited ({status})");
                    warn!(endpoint = %endpoint_url, %status, "OPC UA event loop exited; marking disconnected");
                    *last_error.write() = Some(msg);
                }
                status
            }
            Err(join_err) => {
                let was_connected = connected.swap(false, Ordering::AcqRel);
                active_subscriptions.store(0, Ordering::Release);
                if was_connected && !join_err.is_cancelled() {
                    let msg = format!("OPC UA session event loop task failed: {join_err}");
                    warn!(endpoint = %endpoint_url, %join_err, "OPC UA event loop task failed; marking disconnected");
                    *last_error.write() = Some(msg);
                }
                StatusCode::BadConnectionClosed
            }
        }
    })
}

/// Universal OPC UA (`opc.tcp://`) industrial driver built on `async-opcua`.
///
/// Supports Anonymous, Username/Password, and X.509 authentication, configurable security
/// policies (`None`, `Basic256Sha256`, `Aes128Sha256RsaOaep`, `Aes256Sha256RsaPss`),
/// paginated address-space browsing, rich Attribute + Reference inspection, batched reads,
/// type-aware writes, and RBE monitored-item subscriptions.
pub struct OpcUaDriver {
    config: DriverEndpointConfig,
    validated: OpcUaConfig,
    session: Option<Arc<Session>>,
    event_loop: Option<JoinHandle<StatusCode>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    subscription_ids: Arc<Mutex<Vec<u32>>>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    write_type_cache: Arc<RwLock<HashMap<String, NodeId>>>,
}

impl OpcUaDriver {
    /// Construct a new [`OpcUaDriver`] after validating the endpoint configuration.
    pub fn new(config: DriverEndpointConfig) -> Result<Self> {
        let validated = OpcUaConfig::from_endpoint_config(&config)?;
        Ok(Self {
            config,
            validated,
            session: None,
            event_loop: None,
            connected: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            subscription_ids: Arc::new(Mutex::new(Vec::new())),
            last_latency_ms: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
            write_type_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    /// Return the parsed OPC UA configuration.
    pub fn opcua_config(&self) -> &OpcUaConfig {
        &self.validated
    }

    fn require_session(&self) -> Result<Arc<Session>> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(DriverError::NotConnected(self.validated.endpoint_url.clone()));
        }
        self.session
            .as_ref()
            .cloned()
            .ok_or_else(|| DriverError::NotConnected(self.validated.endpoint_url.clone()))
    }

    fn record_error(&self, msg: &str) {
        *self.last_error.write() = Some(msg.to_string());
    }

    fn record_latency(&self, started: Instant) {
        self.last_latency_ms
            .store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    /// Browse all references for a single node following OPC UA continuation points.
    async fn browse_all_references(
        session: &Session,
        node_id: NodeId,
        direction: BrowseDirection,
        reference_type_id: NodeId,
        max_references_per_node: u32,
    ) -> Result<Vec<ReferenceDescription>> {
        let desc = BrowseDescription {
            node_id,
            browse_direction: direction,
            reference_type_id,
            include_subtypes: true,
            node_class_mask: 0, // all classes
            result_mask: BrowseResultMaskFlags::all().bits(),
        };

        let results = session
            .browse(&[desc], max_references_per_node, None)
            .await
            .map_err(|e| DriverError::Protocol(format!("OPC UA Browse failed: {e}")))?;

        let Some(first) = results.into_iter().next() else {
            return Ok(Vec::new());
        };
        if !first.status_code.is_good() {
            return Err(DriverError::Protocol(format!(
                "OPC UA Browse returned status {}",
                first.status_code
            )));
        }

        let mut all_refs = first.references.unwrap_or_default();
        let mut continuation = first.continuation_point;

        // Follow continuation points up to a safe guard limit so huge address spaces don't hang.
        let mut pages = 0usize;
        while !continuation.is_null_or_empty() && pages < 64 {
            pages += 1;
            let next_results = session
                .browse_next(false, &[continuation.clone()])
                .await
                .map_err(|e| DriverError::Protocol(format!("OPC UA BrowseNext failed: {e}")))?;

            let Some(next) = next_results.into_iter().next() else {
                continuation = opcua::types::ByteString::null();
                break;
            };
            if !next.status_code.is_good() {
                warn!(status = %next.status_code, "OPC UA BrowseNext returned non-good status");
                continuation = opcua::types::ByteString::null();
                break;
            }
            if let Some(refs) = next.references {
                all_refs.extend(refs);
            }
            continuation = next.continuation_point;
        }

        if !continuation.is_null_or_empty() {
            let _ = session.browse_next(true, &[continuation]).await;
        }

        Ok(all_refs)
    }
}

#[async_trait]
impl IndustrialDriver for OpcUaDriver {
    fn protocol(&self) -> ProtocolKind {
        ProtocolKind::OpcUa
    }

    async fn connect(&mut self) -> Result<()> {
        // Close any existing session before reconnecting.
        if self.session.is_some() {
            let _ = self.disconnect().await;
        }

        let started = Instant::now();
        let timeout = Duration::from_millis(self.validated.timeout_ms);

        let mut client = ClientBuilder::new()
            .application_name(&self.validated.application_name)
            .application_uri(&self.validated.application_uri)
            .pki_dir(&self.validated.pki_dir)
            .create_sample_keypair(true)
            .trust_server_certs(self.validated.trust_server_certs)
            .verify_server_certs(self.validated.verify_server_certs)
            .session_retry_limit(self.validated.session_retry_limit)
            .request_timeout(timeout)
            .keep_alive_interval(Duration::from_millis(self.validated.keep_alive_ms))
            .recreate_subscriptions(true)
            .client()
            .map_err(|errs| {
                let msg = errs.join("; ");
                self.record_error(&msg);
                DriverError::InvalidConfig(format!("failed to build OPC UA client: {msg}"))
            })?;

        let endpoint = self.validated.to_endpoint_description();
        let identity = self.validated.to_identity_token()?;

        let connect_fut = client.connect_to_matching_endpoint(endpoint, identity);
        let (session, event_loop) = tokio::time::timeout(timeout, connect_fut)
            .await
            .map_err(|_| {
                let err = DriverError::Timeout {
                    operation: format!("connect({})", self.validated.endpoint_url),
                    timeout_ms: self.validated.timeout_ms,
                };
                self.record_error(&err.to_string());
                err
            })?
            .map_err(|e| {
                let msg = format!("{e}");
                self.record_error(&msg);
                DriverError::ConnectionFailed {
                    endpoint: self.validated.endpoint_url.clone(),
                    reason: msg,
                }
            })?;

        let raw_handle = event_loop.spawn();

        let wait_ok = tokio::time::timeout(timeout, session.wait_for_connection())
            .await
            .map_err(|_| {
                raw_handle.abort();
                let err = DriverError::Timeout {
                    operation: format!("wait_for_connection({})", self.validated.endpoint_url),
                    timeout_ms: self.validated.timeout_ms,
                };
                self.record_error(&err.to_string());
                err
            })?;

        if !wait_ok {
            raw_handle.abort();
            let reason = "OPC UA session event loop exited before establishing connection".to_string();
            self.record_error(&reason);
            return Err(DriverError::ConnectionFailed {
                endpoint: self.validated.endpoint_url.clone(),
                reason,
            });
        }

        // Flip connected=true and clear last_error BEFORE spawning the exit watcher so an
        // immediate event-loop exit after handshake cannot race ahead of state initialization.
        *self.last_error.write() = None;
        self.connected.store(true, Ordering::Release);
        let watch_handle = spawn_event_loop_watcher(
            raw_handle,
            Arc::clone(&self.connected),
            Arc::clone(&self.active_subscriptions),
            Arc::clone(&self.last_error),
            self.validated.endpoint_url.clone(),
        );

        self.session = Some(session);
        self.event_loop = Some(watch_handle);
        self.record_latency(started);
        info!(
            endpoint = %self.validated.endpoint_url,
            latency_ms = self.last_latency_ms.load(Ordering::Relaxed),
            "OPC UA session connected"
        );
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.connected.store(false, Ordering::Release);
        self.write_type_cache.write().clear();

        let sub_ids: Vec<u32> = {
            let mut guard = self.subscription_ids.lock();
            std::mem::take(&mut *guard)
        };
        self.active_subscriptions.store(0, Ordering::Release);

        if let Some(session) = self.session.take() {
            if !sub_ids.is_empty() {
                let _ = session.delete_subscriptions(&sub_ids).await;
            }
            if let Err(err) = session.disconnect().await {
                warn!(%err, "error while disconnecting OPC UA session");
            }
        }

        if let Some(mut handle) = self.event_loop.take() {
            if tokio::time::timeout(Duration::from_secs(2), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
            }
        }

        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let loop_finished = self.event_loop.as_ref().is_some_and(|h| h.is_finished());
        let is_connected = self.connected.load(Ordering::Acquire) && !loop_finished;
        DriverHealth {
            connected: is_connected,
            protocol: self.config.protocol,
            endpoint_url: self.validated.endpoint_url.clone(),
            latency_ms: if is_connected {
                Some(self.last_latency_ms.load(Ordering::Relaxed))
            } else {
                None
            },
            active_subscriptions: self.active_subscriptions.load(Ordering::Relaxed),
            last_error: self.last_error.read().clone(),
        }
    }

    async fn browse(&self, parent_node_id: Option<&str>) -> Result<Vec<AddressNode>> {
        let session = self.require_session()?;
        let started = Instant::now();

        let root_node_id = match parent_node_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(id) => parse_node_id(id)?,
            None => NodeId::from(ObjectId::ObjectsFolder),
        };

        let refs = Self::browse_all_references(
            &session,
            root_node_id,
            BrowseDirection::Forward,
            NodeId::from(ReferenceTypeId::HierarchicalReferences),
            0,
        )
        .await?;

        if refs.is_empty() {
            self.record_latency(started);
            return Ok(Vec::new());
        }

        // Batched probe (1 reference max per child) for accurate `has_children` detection.
        let child_node_ids: Vec<NodeId> = refs.iter().map(|r| r.node_id.node_id.clone()).collect();
        let child_probe_descs: Vec<BrowseDescription> = child_node_ids
            .iter()
            .map(|nid| BrowseDescription {
                node_id: nid.clone(),
                browse_direction: BrowseDirection::Forward,
                reference_type_id: NodeId::from(ReferenceTypeId::HierarchicalReferences),
                include_subtypes: true,
                node_class_mask: 0,
                result_mask: BrowseResultMaskFlags::ReferenceTypeId.bits(),
            })
            .collect();

        let has_children_flags: Vec<bool> = match session.browse(&child_probe_descs, 1, None).await
        {
            Ok(probe_results) => probe_results
                .into_iter()
                .map(|res| {
                    res.status_code.is_good()
                        && res.references.map(|r| !r.is_empty()).unwrap_or(false)
                })
                .collect(),
            Err(err) => {
                debug!(%err, "child probe browse failed; falling back to node-class heuristic");
                refs.iter()
                    .map(|r| matches!(r.node_class, OpcNodeClass::Object | OpcNodeClass::View))
                    .collect()
            }
        };

        // Batch read DataType and AccessLevel for Variable children so UI tree nodes are rich.
        let mut var_read_ids = Vec::new();
        let mut var_indices = Vec::new();
        for (idx, r) in refs.iter().enumerate() {
            if r.node_class == OpcNodeClass::Variable {
                let nid = r.node_id.node_id.clone();
                var_indices.push(idx);
                var_read_ids.push(ReadValueId::new(nid.clone(), AttributeId::DataType));
                var_read_ids.push(ReadValueId::new(nid, AttributeId::AccessLevel));
            }
        }

        let mut var_meta: HashMap<usize, (Option<String>, Option<String>)> = HashMap::new();
        if !var_read_ids.is_empty() {
            if let Ok(values) = session
                .read(&var_read_ids, TimestampsToReturn::Neither, 0.0)
                .await
            {
                for (pair_idx, &ref_idx) in var_indices.iter().enumerate() {
                    let dt_dv = values.get(pair_idx * 2);
                    let al_dv = values.get(pair_idx * 2 + 1);

                    let data_type = dt_dv
                        .and_then(|dv| dv.value.as_ref())
                        .and_then(|v| match v {
                            Variant::NodeId(nid) => Some(data_type_node_id_to_name(nid)),
                            _ => None,
                        });
                    let access_level = al_dv
                        .and_then(|dv| dv.value.as_ref())
                        .and_then(|v| match v {
                            Variant::Byte(bits) => Some(format_access_level(*bits)),
                            _ => None,
                        });
                    var_meta.insert(ref_idx, (data_type, access_level));
                }
            }
        }

        let nodes = refs
            .into_iter()
            .enumerate()
            .map(|(idx, r)| {
                let type_def = if r.type_definition.node_id.is_null() {
                    None
                } else {
                    Some(&r.type_definition.node_id)
                };
                let (data_type, access_level) = var_meta.remove(&idx).unwrap_or((None, None));
                let browse_name = r.browse_name.to_string();
                let display_name = {
                    let text = r.display_name.text.as_ref();
                    if text.is_empty() {
                        browse_name.clone()
                    } else {
                        text.to_string()
                    }
                };
                AddressNode {
                    node_id: r.node_id.node_id.to_string(),
                    browse_name,
                    display_name,
                    node_class: map_node_class(r.node_class, type_def),
                    data_type,
                    has_children: has_children_flags.get(idx).copied().unwrap_or(false),
                    access_level,
                }
            })
            .collect();

        self.record_latency(started);
        Ok(nodes)
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        let session = self.require_session()?;
        let started = Instant::now();
        let nid = parse_node_id(node_id)?;

        // Read rich OPC UA node attributes in a single batched Read call.
        let attr_ids = [
            AttributeId::NodeClass,
            AttributeId::BrowseName,
            AttributeId::DisplayName,
            AttributeId::Description,
            AttributeId::DataType,
            AttributeId::AccessLevel,
            AttributeId::UserAccessLevel,
            AttributeId::ValueRank,
            AttributeId::Historizing,
            AttributeId::MinimumSamplingInterval,
            AttributeId::Value,
        ];
        let read_reqs: Vec<ReadValueId> = attr_ids
            .iter()
            .map(|&attr| ReadValueId::new(nid.clone(), attr))
            .collect();

        let attr_values = session
            .read(&read_reqs, TimestampsToReturn::Both, 0.0)
            .await
            .map_err(|e| DriverError::Protocol(format!("OPC UA Read attributes failed: {e}")))?;

        let raw_node_class = attr_values
            .first()
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Int32(code) => OpcNodeClass::try_from(*code).ok(),
                _ => None,
            })
            .unwrap_or(OpcNodeClass::Unspecified);

        // If NodeClass read returned BadNodeIdUnknown, surface NodeNotFound cleanly.
        if let Some(nc_dv) = attr_values.first() {
            if let Some(status) = nc_dv.status {
                if status == StatusCode::BadNodeIdUnknown {
                    return Err(DriverError::NodeNotFound(node_id.to_string()));
                }
            }
        }

        let browse_name = attr_values
            .get(1)
            .and_then(|dv| dv.value.as_ref())
            .map(|v| match v {
                Variant::QualifiedName(qn) => qn.to_string(),
                other => other.to_string(),
            })
            .unwrap_or_else(|| node_id.to_string());

        let display_name = attr_values
            .get(2)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::LocalizedText(lt) if !lt.text.is_empty() => {
                    Some(lt.text.as_ref().to_string())
                }
                _ => None,
            })
            .unwrap_or_else(|| browse_name.clone());

        let description = attr_values
            .get(3)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::LocalizedText(lt) if !lt.text.is_empty() => {
                    Some(lt.text.as_ref().to_string())
                }
                _ => None,
            });

        let data_type = attr_values
            .get(4)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::NodeId(dt_nid) => Some(data_type_node_id_to_name(dt_nid)),
                _ => None,
            });

        let access_level = attr_values
            .get(5)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Byte(bits) => Some(format_access_level(*bits)),
                _ => None,
            });

        let user_access_level = attr_values
            .get(6)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Byte(bits) => Some(format_access_level(*bits)),
                _ => None,
            });

        let value_rank = attr_values
            .get(7)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Int32(r) => Some(*r),
                _ => None,
            });

        let historizing = attr_values
            .get(8)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Boolean(b) => Some(*b),
                _ => None,
            });

        let min_sampling_ms = attr_values
            .get(9)
            .and_then(|dv| dv.value.as_ref())
            .and_then(|v| match v {
                Variant::Double(ms) => Some(*ms),
                _ => None,
            });

        let current_value = if raw_node_class == OpcNodeClass::Variable {
            attr_values
                .get(10)
                .map(|dv| data_value_to_snapshot(node_id, dv))
        } else {
            None
        };

        // Browse both Forward and Inverse references (children, parent, HasTypeDefinition, etc.).
        let refs_raw = Self::browse_all_references(
            &session,
            nid.clone(),
            BrowseDirection::Both,
            NodeId::from(ReferenceTypeId::References),
            0,
        )
        .await?;

        let mut type_def_nid: Option<NodeId> = None;
        let mut type_definition: Option<String> = None;
        let mut parent_name: Option<String> = None;

        let references: Vec<NodeReference> = refs_raw
            .into_iter()
            .map(|r| {
                let ref_type = reference_type_node_id_to_name(&r.reference_type_id);
                if r.is_forward && r.reference_type_id == NodeId::from(ReferenceTypeId::HasTypeDefinition)
                {
                    type_def_nid = Some(r.node_id.node_id.clone());
                    let td_name = if !r.display_name.text.is_empty() {
                        format!("{} ({})", r.node_id.node_id, r.display_name.text.as_ref())
                    } else {
                        r.node_id.node_id.to_string()
                    };
                    type_definition = Some(td_name);
                }
                if !r.is_forward && parent_name.is_none() {
                    let pname = if !r.display_name.text.is_empty() {
                        r.display_name.text.as_ref().to_string()
                    } else {
                        r.browse_name.to_string()
                    };
                    parent_name = Some(pname);
                }
                NodeReference {
                    reference_type: ref_type,
                    is_forward: r.is_forward,
                    target_node_id: r.node_id.node_id.to_string(),
                    target_browse_name: r.browse_name.to_string(),
                    target_node_class: map_node_class(r.node_class, None),
                }
            })
            .collect();

        let mapped_class = map_node_class(raw_node_class, type_def_nid.as_ref());

        let mut attributes = vec![
            ("NodeId".to_string(), nid.to_string()),
            ("NodeClass".to_string(), mapped_class.to_string()),
            ("BrowseName".to_string(), browse_name.clone()),
            ("DisplayName".to_string(), display_name.clone()),
        ];
        if let Some(desc) = description {
            attributes.push(("Description".to_string(), desc));
        }
        if let Some(dt) = &data_type {
            attributes.push(("DataType".to_string(), dt.clone()));
        }
        if let Some(vr) = value_rank {
            attributes.push(("ValueRank".to_string(), vr.to_string()));
        }
        if let Some(al) = &access_level {
            attributes.push(("AccessLevel".to_string(), al.clone()));
        }
        if let Some(ual) = user_access_level {
            attributes.push(("UserAccessLevel".to_string(), ual));
        }
        if let Some(hist) = historizing {
            attributes.push(("Historizing".to_string(), hist.to_string()));
        }
        if let Some(ms) = min_sampling_ms {
            attributes.push(("MinimumSamplingInterval".to_string(), format!("{ms} ms")));
        }

        let browse_path = match parent_name {
            Some(p) => format!("/.../{p}/{display_name}"),
            None => format!("/{display_name}"),
        };

        self.record_latency(started);
        Ok(NodeInspectorSnapshot {
            node_id: nid.to_string(),
            browse_name,
            display_name,
            node_class: mapped_class,
            data_type,
            access_level,
            type_definition,
            browse_path,
            current_value,
            attributes,
            references,
        })
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        let session = self.require_session()?;
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }

        let started = Instant::now();
        let mut read_reqs = Vec::with_capacity(node_ids.len());
        for raw in node_ids {
            let nid = parse_node_id(raw)?;
            read_reqs.push(ReadValueId::new(nid, AttributeId::Value));
        }

        let values = session
            .read(&read_reqs, TimestampsToReturn::Both, 0.0)
            .await
            .map_err(|e| DriverError::Protocol(format!("OPC UA Read failed: {e}")))?;

        let snapshots = node_ids
            .iter()
            .zip(values.iter())
            .map(|(id, dv)| data_value_to_snapshot(id, dv))
            .collect();

        self.record_latency(started);
        Ok(snapshots)
    }

    async fn write_node(&self, node_id: &str, value: Value) -> Result<()> {
        let session = self.require_session()?;
        let started = Instant::now();
        let nid = parse_node_id(node_id)?;

        // Resolve & cache the target node's built-in scalar DataType for exact Variant coercion.
        // For vendor-defined OPC UA subtypes (e.g., Siemens S7-1500 WORD `ns=3;i=3003` whose
        // `as_data_type_id()` is not in ns=0), inspect the current wire Variant in the same batch!
        let cached_dt = self.write_type_cache.read().get(node_id).cloned();
        let target_data_type = if let Some(cached) = cached_dt {
            Some(cached)
        } else {
            let resolved = match session
                .read(
                    &[
                        ReadValueId::new(nid.clone(), AttributeId::DataType),
                        ReadValueId::new(nid.clone(), AttributeId::Value),
                    ],
                    TimestampsToReturn::Neither,
                    0.0,
                )
                .await
            {
                Ok(dvs) => {
                    let from_attr = dvs
                        .first()
                        .and_then(|dv| match dv.value.as_ref() {
                            Some(Variant::NodeId(dt_nid)) if dt_nid.as_data_type_id().is_ok() => {
                                Some((**dt_nid).clone())
                            }
                            _ => None,
                        });
                    from_attr.or_else(|| {
                        dvs.get(1)
                            .and_then(|dv| dv.value.as_ref())
                            .and_then(variant_to_builtin_data_type_node_id)
                    })
                }
                Err(_) => None,
            };
            if let Some(ref dt) = resolved {
                self.write_type_cache
                    .write()
                    .insert(node_id.to_string(), dt.clone());
            }
            resolved
        };

        let variant = json_to_variant(node_id, &value, target_data_type.as_ref())?;
        // OPC UA Part 4 §5.10.4: servers such as Siemens S7-1500/1200 reject WriteValue
        // with `BadWriteNotSupported` if status or timestamps are populated on client writes.
        let write_req = WriteValue {
            node_id: nid,
            attribute_id: AttributeId::Value as u32,
            index_range: NumericRange::None,
            value: DataValue {
                value: Some(variant),
                status: None,
                source_timestamp: None,
                source_picoseconds: None,
                server_timestamp: None,
                server_picoseconds: None,
            },
        };

        let statuses = session
            .write(&[write_req])
            .await
            .map_err(|e| DriverError::Protocol(format!("OPC UA Write failed: {e}")))?;

        let status = statuses.into_iter().next().unwrap_or(StatusCode::Bad);
        if !status.is_good() {
            if status == StatusCode::BadNotWritable || status == StatusCode::BadUserAccessDenied {
                return Err(DriverError::NotWritable(node_id.to_string()));
            }
            if status == StatusCode::BadNodeIdUnknown {
                return Err(DriverError::NodeNotFound(node_id.to_string()));
            }
            if status == StatusCode::BadTypeMismatch {
                return Err(DriverError::TypeConversion {
                    node_id: node_id.to_string(),
                    reason: format!("server rejected value with {status}"),
                });
            }
            return Err(DriverError::Protocol(format!(
                "OPC UA Write to `{node_id}` failed with status {status}"
            )));
        }

        self.record_latency(started);
        Ok(())
    }

    async fn subscribe(
        &self,
        node_ids: &[String],
        publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>> {
        let session = self.require_session()?;
        if node_ids.is_empty() {
            return Err(DriverError::Subscription(
                "cannot create OPC UA subscription with zero node_ids".to_string(),
            ));
        }

        let mut parsed_ids = Vec::with_capacity(node_ids.len());
        for raw in node_ids {
            parsed_ids.push((raw.clone(), parse_node_id(raw)?));
        }

        let (tx, rx) = mpsc::channel(512);
        let callback_tx = tx.clone();
        let interval = Duration::from_millis(publishing_interval_ms.max(10));

        let callback = DataChangeCallback::new(move |data_value, item| {
            let item_node_id = item.item_to_monitor().node_id.to_string();
            let snapshot = data_value_to_snapshot(&item_node_id, &data_value);
            if let Err(err) = callback_tx.try_send(snapshot) {
                debug!(%item_node_id, %err, "OPC UA subscription channel full or closed");
            }
        });

        let subscription_id = session
            .create_subscription(interval, 100, 10, 0, 0, true, callback)
            .await
            .map_err(|e| {
                DriverError::Subscription(format!("OPC UA CreateSubscription failed: {e}"))
            })?;

        let items_to_create: Vec<MonitoredItemCreateRequest> = parsed_ids
            .into_iter()
            .map(|(_, nid)| MonitoredItemCreateRequest {
                item_to_monitor: ReadValueId {
                    node_id: nid,
                    attribute_id: AttributeId::Value as u32,
                    index_range: NumericRange::None,
                    data_encoding: QualifiedName::null(),
                },
                monitoring_mode: MonitoringMode::Reporting,
                requested_parameters: MonitoringParameters {
                    client_handle: 0, // assigned automatically by Session::create_monitored_items
                    sampling_interval: publishing_interval_ms.max(10) as f64,
                    filter: ExtensionObject::null(),
                    queue_size: 10,
                    discard_oldest: true,
                },
            })
            .collect();

        let created = match session
            .create_monitored_items(subscription_id, TimestampsToReturn::Both, items_to_create)
            .await
        {
            Ok(items) => items,
            Err(e) => {
                let _ = session.delete_subscription(subscription_id).await;
                return Err(DriverError::Subscription(format!(
                    "OPC UA CreateMonitoredItems failed: {e}"
                )));
            }
        };

        let good_count = created
            .iter()
            .filter(|c| c.result.status_code.is_good())
            .count();
        if good_count == 0 {
            let _ = session.delete_subscription(subscription_id).await;
            return Err(DriverError::Subscription(
                "all requested OPC UA monitored items were rejected by server".to_string(),
            ));
        }

        self.subscription_ids.lock().push(subscription_id);
        self.active_subscriptions.fetch_add(1, Ordering::AcqRel);
        info!(
            subscription_id,
            monitored_items = good_count,
            publishing_interval_ms,
            "created OPC UA RBE subscription"
        );
        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn driver_rejects_operations_before_connect() {
        let cfg = DriverEndpointConfig::new(
            "opcua-local",
            "Local OPC UA",
            ProtocolKind::OpcUa,
            "opc.tcp://127.0.0.1:4840",
        );
        let driver = OpcUaDriver::new(cfg).unwrap();
        assert_eq!(driver.protocol(), ProtocolKind::OpcUa);
        assert!(!driver.health().connected);
        assert!(matches!(
            driver.browse(None).await.unwrap_err(),
            DriverError::NotConnected(_)
        ));
        assert!(matches!(
            driver.inspect_node("i=85").await.unwrap_err(),
            DriverError::NotConnected(_)
        ));
        assert!(matches!(
            driver.read_nodes(&["i=2258".to_string()]).await.unwrap_err(),
            DriverError::NotConnected(_)
        ));
    }

    #[tokio::test]
    async fn event_loop_exit_flips_connected_false_and_records_last_error() {
        let connected = Arc::new(AtomicBool::new(true));
        let active_subs = Arc::new(AtomicUsize::new(2));
        let last_error = Arc::new(RwLock::new(None));

        let raw = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(15)).await;
            StatusCode::BadServerHalted
        });
        let watcher = spawn_event_loop_watcher(
            raw,
            Arc::clone(&connected),
            Arc::clone(&active_subs),
            Arc::clone(&last_error),
            "opc.tcp://127.0.0.1:4840".to_string(),
        );

        let status = watcher.await.unwrap();
        assert_eq!(status, StatusCode::BadServerHalted);
        assert!(!connected.load(Ordering::Acquire));
        assert_eq!(active_subs.load(Ordering::Acquire), 0);
        let err_msg = last_error.read().clone().expect("expected last_error recorded");
        assert!(err_msg.contains("BadServerHalted"));

        // Intentional disconnect (connected already false) does not overwrite last_error.
        let connected2 = Arc::new(AtomicBool::new(false));
        let active_subs2 = Arc::new(AtomicUsize::new(0));
        let last_error2 = Arc::new(RwLock::new(None));
        let raw2 = tokio::spawn(async { StatusCode::Good });
        let watcher2 = spawn_event_loop_watcher(
            raw2,
            Arc::clone(&connected2),
            Arc::clone(&active_subs2),
            Arc::clone(&last_error2),
            "opc.tcp://127.0.0.1:4840".to_string(),
        );
        let _ = watcher2.await.unwrap();
        assert!(last_error2.read().is_none());
    }
}
