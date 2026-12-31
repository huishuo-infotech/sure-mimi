//! Realistic built-in OPC UA automotive OEM PLC simulator implementing [`IndustrialDriver`].
//!
//! Models a hierarchical Siemens/OPC UA automotive plant address space covering:
//! - `DataBlocksGlobal -> DRIVE_HMI_IF_DB -> SEW3P -> [0..3]` (conveyor drives)
//! - `DataBlocksGlobal -> PAINT_OVEN_DB -> Zone1 / Zone2` (curing ovens)
//! - `DataBlocksGlobal -> WELD_ROBOT_DB -> KUKA_R01 / KUKA_R02` (spot weld robots)
//! - Standard OPC UA `Server` diagnostics node (`ns=0;i=2253`)

use crate::driver::IndustrialDriver;
use crate::error::{DriverError, Result};
use crate::model::{
    AddressNode, DataValueSnapshot, DriverEndpointConfig, DriverHealth, NodeClass,
    NodeInspectorSnapshot, NodeReference, ProtocolKind,
};
use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

/// Canonical OPC UA ObjectsFolder NodeId.
pub const OBJECTS_FOLDER_ID: &str = "i=85";

#[derive(Clone, Debug)]
enum DynamicBehavior {
    Static,
    Sine {
        base: f64,
        amplitude: f64,
        period_ticks: f64,
        phase: f64,
    },
    FollowTarget {
        target_node_id: String,
        ripple: f64,
        phase: f64,
    },
    Counter {
        step: i64,
    },
    SlowDrift {
        step_per_tick: f64,
    },
    ServerTime,
}

#[derive(Clone, Debug)]
struct SimNode {
    node_id: String,
    parent_id: Option<String>,
    parent_ref_type: String,
    browse_name: String,
    display_name: String,
    description: String,
    node_class: NodeClass,
    data_type: Option<String>,
    type_definition: String,
    writable: bool,
    children: Vec<String>,
    value: Option<Value>,
    quality: String,
    status_code: u32,
    source_timestamp_ms: i64,
    server_timestamp_ms: i64,
    behavior: DynamicBehavior,
}

impl SimNode {
    fn access_level(&self) -> Option<String> {
        if self.node_class == NodeClass::Variable {
            if self.writable {
                Some("CurrentRead | CurrentWrite".to_string())
            } else {
                Some("CurrentRead".to_string())
            }
        } else {
            None
        }
    }

    fn to_address_node(&self) -> AddressNode {
        AddressNode {
            node_id: self.node_id.clone(),
            browse_name: self.browse_name.clone(),
            display_name: self.display_name.clone(),
            node_class: self.node_class,
            data_type: self.data_type.clone(),
            has_children: !self.children.is_empty(),
            access_level: self.access_level(),
        }
    }

    fn to_data_value_snapshot(&self) -> Option<DataValueSnapshot> {
        let value = self.value.clone()?;
        Some(DataValueSnapshot {
            node_id: self.node_id.clone(),
            value,
            data_type: self
                .data_type
                .clone()
                .unwrap_or_else(|| "Variant".to_string()),
            quality: self.quality.clone(),
            status_code: self.status_code,
            source_timestamp_ms: self.source_timestamp_ms,
            server_timestamp_ms: self.server_timestamp_ms,
        })
    }
}

struct SimAddressSpace {
    nodes: HashMap<String, SimNode>,
    tick: u64,
}

impl SimAddressSpace {
    fn new_automotive_oem() -> Self {
        let now_ms = Utc::now().timestamp_millis();
        let mut space = Self {
            nodes: HashMap::new(),
            tick: 0,
        };

        // Root ObjectsFolder (i=85)
        space.insert_container(
            OBJECTS_FOLDER_ID,
            None,
            "Organizes",
            "0:Objects",
            "Objects",
            "OPC UA Objects Folder root",
            NodeClass::Folder,
            "i=61 (FolderType)",
            now_ms,
        );

        // Standard Server node
        space.insert_container(
            "ns=0;i=2253",
            Some(OBJECTS_FOLDER_ID),
            "Organizes",
            "0:Server",
            "Server",
            "OPC UA Server Diagnostics Object",
            NodeClass::Object,
            "i=2004 (ServerType)",
            now_ms,
        );
        space.insert_variable(
            "ns=0;i=2259",
            "ns=0;i=2253",
            "HasComponent",
            "0:ServerStatus.State",
            "ServerState",
            "Current OPC UA server operational state",
            "String",
            false,
            json!("Running"),
            DynamicBehavior::Static,
            now_ms,
        );
        space.insert_variable(
            "ns=0;i=2258",
            "ns=0;i=2253",
            "HasComponent",
            "0:ServerStatus.CurrentTime",
            "CurrentTime",
            "Current UTC timestamp on the server",
            "DateTime",
            false,
            json!(Utc::now().to_rfc3339()),
            DynamicBehavior::ServerTime,
            now_ms,
        );
        space.insert_variable(
            "ns=0;i=2255",
            "ns=0;i=2253",
            "HasComponent",
            "0:NamespaceArray",
            "NamespaceArray",
            "Registered OPC UA namespace URIs",
            "String[]",
            false,
            json!([
                "http://opcfoundation.org/UA/",
                "urn:suremimi:sim:oem-plc",
                "http://www.siemens.com/simatic-s7-opcua",
                "http://suremimi.io/automotive/trim-weld-paint"
            ]),
            DynamicBehavior::Static,
            now_ms,
        );

        // DataBlocksGlobal folder
        let db_global = "ns=3;s=DataBlocksGlobal";
        space.insert_container(
            db_global,
            Some(OBJECTS_FOLDER_ID),
            "Organizes",
            "3:DataBlocksGlobal",
            "DataBlocksGlobal",
            "SIMATIC S7-1500 Global Data Blocks",
            NodeClass::Folder,
            "i=61 (FolderType)",
            now_ms,
        );

        // 1. DRIVE_HMI_IF_DB -> SEW3P -> [0..3]
        let drive_db = "ns=3;s=\"DRIVE_HMI_IF_DB\"";
        space.insert_container(
            drive_db,
            Some(db_global),
            "Organizes",
            "3:DRIVE_HMI_IF_DB",
            "DRIVE_HMI_IF_DB",
            "Trim Line Conveyor SEW 3-Phase Drive HMI Interface DB",
            NodeClass::DataBlock,
            "ns=3;s=DT_DRIVE_HMI_IF_DB",
            now_ms,
        );

        let sew3p_arr = "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"";
        space.insert_container(
            sew3p_arr,
            Some(drive_db),
            "HasComponent",
            "3:SEW3P",
            "SEW3P",
            "Array[0..3] of SEW3P conveyor drive structures",
            NodeClass::Struct,
            "ns=3;s=UDT_SEW3P_Array",
            now_ms,
        );

        let plant_ids = [
            "TRIM_L1_ST01_CONV01",
            "TRIM_L1_ST02_CONV02",
            "TRIM_L1_ST03_CONV03",
            "TRIM_L1_ST04_CONV04",
        ];

        for (idx, plant_id) in plant_ids.iter().enumerate() {
            let elem_id = format!("ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[{idx}]");
            let elem_name = format!("SEW3P[{idx}]");
            space.insert_container(
                &elem_id,
                Some(sew3p_arr),
                "HasComponent",
                &format!("3:{elem_name}"),
                &elem_name,
                &format!("SEW 3-Phase Drive Unit #{idx} ({plant_id})"),
                NodeClass::Struct,
                "ns=3;s=UDT_SEW3P",
                now_ms,
            );

            let set_pos_id = format!("{elem_id}.\"SetPosition\"");
            let base_pos = 1250.0 + (idx as f64) * 150.0;
            let phase = (idx as f64) * 0.85;

            space.insert_variable(
                &format!("{elem_id}.\"Plant_Identifier\""),
                &elem_id,
                "HasComponent",
                "3:Plant_Identifier",
                "Plant_Identifier",
                "Unique automotive plant asset identifier",
                "String",
                false,
                json!(plant_id),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"Alarm\""),
                &elem_id,
                "HasComponent",
                "3:Alarm",
                "Alarm",
                "Active drive fault/alarm flag",
                "Boolean",
                false,
                json!(false),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"FaultCode\""),
                &elem_id,
                "HasComponent",
                "3:FaultCode",
                "FaultCode",
                "SEW MOVIDRIVE fault code (0 = OK)",
                "UInt16",
                false,
                json!(0u16),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &set_pos_id,
                &elem_id,
                "HasComponent",
                "3:SetPosition",
                "SetPosition",
                "Commanded conveyor target position (mm)",
                "Float",
                true,
                json!(base_pos),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"ActPosition\""),
                &elem_id,
                "HasComponent",
                "3:ActPosition",
                "ActPosition",
                "Actual encoder position feedback (mm)",
                "Float",
                false,
                json!(base_pos),
                DynamicBehavior::FollowTarget {
                    target_node_id: set_pos_id,
                    ripple: 1.8,
                    phase,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"Status\""),
                &elem_id,
                "HasComponent",
                "3:Status",
                "Status",
                "Drive status word (bitmask)",
                "UInt16",
                false,
                json!(0x0407u16),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"Control\""),
                &elem_id,
                "HasComponent",
                "3:Control",
                "Control",
                "Drive control word (bitmask)",
                "UInt16",
                true,
                json!(0x000Fu16),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"ActCurrent\""),
                &elem_id,
                "HasComponent",
                "3:ActCurrent",
                "ActCurrent",
                "Actual motor phase current (A)",
                "Float",
                false,
                json!(5.4 + idx as f64 * 0.3),
                DynamicBehavior::Sine {
                    base: 5.4 + idx as f64 * 0.3,
                    amplitude: 1.15,
                    period_ticks: 24.0,
                    phase,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"ActSpeed\""),
                &elem_id,
                "HasComponent",
                "3:ActSpeed",
                "ActSpeed",
                "Actual motor rotational speed (RPM)",
                "Float",
                false,
                json!(1450.0),
                DynamicBehavior::Sine {
                    base: 1450.0,
                    amplitude: 18.5,
                    period_ticks: 30.0,
                    phase: phase + 0.5,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"SetRamp1\""),
                &elem_id,
                "HasComponent",
                "3:SetRamp1",
                "SetRamp1",
                "Acceleration ramp time 1 (s)",
                "Float",
                true,
                json!(1.5),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{elem_id}.\"SetRamp2\""),
                &elem_id,
                "HasComponent",
                "3:SetRamp2",
                "SetRamp2",
                "Deceleration ramp time 2 (s)",
                "Float",
                true,
                json!(2.0),
                DynamicBehavior::Static,
                now_ms,
            );
        }

        // 2. PAINT_OVEN_DB -> Zone1 / Zone2
        let paint_db = "ns=3;s=\"PAINT_OVEN_DB\"";
        space.insert_container(
            paint_db,
            Some(db_global),
            "Organizes",
            "3:PAINT_OVEN_DB",
            "PAINT_OVEN_DB",
            "Topcoat Curing Paint Oven Telemetry DB",
            NodeClass::DataBlock,
            "ns=3;s=DT_PAINT_OVEN_DB",
            now_ms,
        );

        for (z_idx, (zone_name, sp_temp)) in [("Zone1", 185.0_f64), ("Zone2", 192.5_f64)]
            .iter()
            .enumerate()
        {
            let zone_id = format!("ns=3;s=\"PAINT_OVEN_DB\".\"{zone_name}\"");
            space.insert_container(
                &zone_id,
                Some(paint_db),
                "HasComponent",
                &format!("3:{zone_name}"),
                zone_name,
                &format!("Paint Curing Oven {zone_name} Thermal Control"),
                NodeClass::Struct,
                "ns=3;s=UDT_OvenZone",
                now_ms,
            );

            let sp_id = format!("{zone_id}.\"Temperature_SP\"");
            space.insert_variable(
                &sp_id,
                &zone_id,
                "HasComponent",
                "3:Temperature_SP",
                "Temperature_SP",
                "Oven zone temperature setpoint (°C)",
                "Float",
                true,
                json!(sp_temp),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{zone_id}.\"Temperature_PV\""),
                &zone_id,
                "HasComponent",
                "3:Temperature_PV",
                "Temperature_PV",
                "Oven zone measured temperature (°C)",
                "Float",
                false,
                json!(sp_temp),
                DynamicBehavior::FollowTarget {
                    target_node_id: sp_id,
                    ripple: 0.9,
                    phase: z_idx as f64 * 1.4,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{zone_id}.\"BurnerStatus\""),
                &zone_id,
                "HasComponent",
                "3:BurnerStatus",
                "BurnerStatus",
                "Gas burner flame active status",
                "Boolean",
                false,
                json!(true),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{zone_id}.\"FanSpeedRpm\""),
                &zone_id,
                "HasComponent",
                "3:FanSpeedRpm",
                "FanSpeedRpm",
                "Recirculation blower speed (RPM)",
                "Float",
                false,
                json!(1180.0),
                DynamicBehavior::Sine {
                    base: 1180.0,
                    amplitude: 12.0,
                    period_ticks: 20.0,
                    phase: z_idx as f64,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{zone_id}.\"AirflowM3h\""),
                &zone_id,
                "HasComponent",
                "3:AirflowM3h",
                "AirflowM3h",
                "Hot air volumetric flow rate (m³/h)",
                "Float",
                false,
                json!(4250.0),
                DynamicBehavior::Sine {
                    base: 4250.0,
                    amplitude: 45.0,
                    period_ticks: 28.0,
                    phase: z_idx as f64 * 0.7,
                },
                now_ms,
            );
        }

        // 3. WELD_ROBOT_DB -> KUKA_R01 / KUKA_R02
        let weld_db = "ns=3;s=\"WELD_ROBOT_DB\"";
        space.insert_container(
            weld_db,
            Some(db_global),
            "Organizes",
            "3:WELD_ROBOT_DB",
            "WELD_ROBOT_DB",
            "Body-in-White Spot Welding Robot Telemetry DB",
            NodeClass::DataBlock,
            "ns=3;s=DT_WELD_ROBOT_DB",
            now_ms,
        );

        for (r_idx, robot_name) in ["KUKA_R01", "KUKA_R02"].iter().enumerate() {
            let robot_id = format!("ns=3;s=\"WELD_ROBOT_DB\".\"{robot_name}\"");
            space.insert_container(
                &robot_id,
                Some(weld_db),
                "HasComponent",
                &format!("3:{robot_name}"),
                robot_name,
                &format!("BIW Spot Welding Cell Robot {robot_name}"),
                NodeClass::Struct,
                "ns=3;s=UDT_WeldRobot",
                now_ms,
            );

            space.insert_variable(
                &format!("{robot_id}.\"RobotState\""),
                &robot_id,
                "HasComponent",
                "3:RobotState",
                "RobotState",
                "Current robot controller state",
                "String",
                false,
                json!("AUTO_RUNNING"),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"WeldCurrent_kA\""),
                &robot_id,
                "HasComponent",
                "3:WeldCurrent_kA",
                "WeldCurrent_kA",
                "Secondary spot weld current (kA)",
                "Float",
                false,
                json!(11.8),
                DynamicBehavior::Sine {
                    base: 11.8,
                    amplitude: 0.65,
                    period_ticks: 16.0,
                    phase: r_idx as f64 * 1.1,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"WeldForce_kN\""),
                &robot_id,
                "HasComponent",
                "3:WeldForce_kN",
                "WeldForce_kN",
                "Servo gun electrode clamping force (kN)",
                "Float",
                false,
                json!(3.6),
                DynamicBehavior::Sine {
                    base: 3.6,
                    amplitude: 0.2,
                    period_ticks: 18.0,
                    phase: r_idx as f64 * 0.9,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"TipWear_mm\""),
                &robot_id,
                "HasComponent",
                "3:TipWear_mm",
                "TipWear_mm",
                "Cumulative copper electrode cap wear (mm)",
                "Float",
                false,
                json!(0.42 + r_idx as f64 * 0.15),
                DynamicBehavior::SlowDrift {
                    step_per_tick: 0.001,
                },
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"CycleCount\""),
                &robot_id,
                "HasComponent",
                "3:CycleCount",
                "CycleCount",
                "Completed spot welds since last shift reset",
                "Int32",
                false,
                json!(14_200 + (r_idx as i64) * 350),
                DynamicBehavior::Counter { step: 1 },
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"FaultActive\""),
                &robot_id,
                "HasComponent",
                "3:FaultActive",
                "FaultActive",
                "Robot weld controller fault active indicator",
                "Boolean",
                false,
                json!(false),
                DynamicBehavior::Static,
                now_ms,
            );
            space.insert_variable(
                &format!("{robot_id}.\"ProgramSelect\""),
                &robot_id,
                "HasComponent",
                "3:ProgramSelect",
                "ProgramSelect",
                "Active weld schedule / body style program number",
                "Int32",
                true,
                json!(101 + r_idx as i32),
                DynamicBehavior::Static,
                now_ms,
            );
        }

        space
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_container(
        &mut self,
        node_id: &str,
        parent_id: Option<&str>,
        parent_ref_type: &str,
        browse_name: &str,
        display_name: &str,
        description: &str,
        node_class: NodeClass,
        type_definition: &str,
        now_ms: i64,
    ) {
        if let Some(pid) = parent_id {
            if let Some(parent) = self.nodes.get_mut(pid) {
                parent.children.push(node_id.to_string());
            }
        }
        self.nodes.insert(
            node_id.to_string(),
            SimNode {
                node_id: node_id.to_string(),
                parent_id: parent_id.map(str::to_string),
                parent_ref_type: parent_ref_type.to_string(),
                browse_name: browse_name.to_string(),
                display_name: display_name.to_string(),
                description: description.to_string(),
                node_class,
                data_type: None,
                type_definition: type_definition.to_string(),
                writable: false,
                children: Vec::new(),
                value: None,
                quality: "Good".to_string(),
                status_code: 0,
                source_timestamp_ms: now_ms,
                server_timestamp_ms: now_ms,
                behavior: DynamicBehavior::Static,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_variable(
        &mut self,
        node_id: &str,
        parent_id: &str,
        parent_ref_type: &str,
        browse_name: &str,
        display_name: &str,
        description: &str,
        data_type: &str,
        writable: bool,
        initial_value: Value,
        behavior: DynamicBehavior,
        now_ms: i64,
    ) {
        if let Some(parent) = self.nodes.get_mut(parent_id) {
            parent.children.push(node_id.to_string());
        }
        self.nodes.insert(
            node_id.to_string(),
            SimNode {
                node_id: node_id.to_string(),
                parent_id: Some(parent_id.to_string()),
                parent_ref_type: parent_ref_type.to_string(),
                browse_name: browse_name.to_string(),
                display_name: display_name.to_string(),
                description: description.to_string(),
                node_class: NodeClass::Variable,
                data_type: Some(data_type.to_string()),
                type_definition: "i=63 (BaseDataVariableType)".to_string(),
                writable,
                children: Vec::new(),
                value: Some(initial_value),
                quality: "Good".to_string(),
                status_code: 0,
                source_timestamp_ms: now_ms,
                server_timestamp_ms: now_ms,
                behavior,
            },
        );
    }

    fn normalize_root_id(parent_node_id: Option<&str>) -> &str {
        match parent_node_id {
            None | Some("") | Some("i=85") | Some("ns=0;i=85") => OBJECTS_FOLDER_ID,
            Some(other) => other,
        }
    }

    fn browse_path(&self, node_id: &str) -> String {
        let mut segments = Vec::new();
        let mut cursor = Some(node_id);
        let mut guard = 0usize;
        while let Some(id) = cursor {
            if guard > 32 {
                break;
            }
            guard += 1;
            if let Some(node) = self.nodes.get(id) {
                segments.push(node.display_name.clone());
                cursor = node.parent_id.as_deref();
            } else {
                break;
            }
        }
        segments.reverse();
        format!("/{}", segments.join("/"))
    }

    fn step_dynamic_nodes(&mut self) {
        self.tick = self.tick.wrapping_add(1);
        let t = self.tick as f64;
        let now_ms = Utc::now().timestamp_millis();

        // Snapshot target values first so FollowTarget nodes see latest setpoints.
        let targets: HashMap<String, f64> = self
            .nodes
            .iter()
            .filter_map(|(id, node)| {
                node.value
                    .as_ref()
                    .and_then(|v| v.as_f64())
                    .map(|f| (id.clone(), f))
            })
            .collect();

        for node in self.nodes.values_mut() {
            let new_val = match &node.behavior {
                DynamicBehavior::Static => None,
                DynamicBehavior::Sine {
                    base,
                    amplitude,
                    period_ticks,
                    phase,
                } => {
                    let angle = (t / *period_ticks) * std::f64::consts::TAU + *phase;
                    let v = ((*base + *amplitude * angle.sin()) * 1000.0).round() / 1000.0;
                    Some(json!(v))
                }
                DynamicBehavior::FollowTarget {
                    target_node_id,
                    ripple,
                    phase,
                } => {
                    let target = targets.get(target_node_id).copied().unwrap_or(0.0);
                    let angle = (t / 14.0) * std::f64::consts::TAU + *phase;
                    let v = ((target + *ripple * angle.sin()) * 1000.0).round() / 1000.0;
                    Some(json!(v))
                }
                DynamicBehavior::Counter { step } => {
                    let prev = node.value.as_ref().and_then(|v| v.as_i64()).unwrap_or(0);
                    Some(json!(prev + *step))
                }
                DynamicBehavior::SlowDrift { step_per_tick } => {
                    let prev = node.value.as_ref().and_then(|v| v.as_f64()).unwrap_or(0.0);
                    let v = ((prev + *step_per_tick) * 10_000.0).round() / 10_000.0;
                    Some(json!(v))
                }
                DynamicBehavior::ServerTime => Some(json!(Utc::now().to_rfc3339())),
            };

            if let Some(val) = new_val {
                node.value = Some(val);
                node.source_timestamp_ms = now_ms;
                node.server_timestamp_ms = now_ms;
            }
        }
    }
}

#[derive(Clone, Debug)]
enum WildcardBehavior {
    AnalogSine {
        base: f64,
        amp: f64,
        period_ticks: f64,
        phase: f64,
    },
    Counter {
        base: i64,
        step_every_ticks: u64,
    },
    PulseBool {
        period_ticks: u64,
        duty_ticks: u64,
        phase_ticks: u64,
    },
    Static,
}

fn fnv1a_u64(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn classify_wildcard_node(node_id: &str) -> WildcardBehavior {
    let h = fnv1a_u64(node_id);
    let lower = node_id.to_ascii_lowercase();
    // Skip configuration limits / thresholds / static diagnostics from analog oscillation
    let is_cfg = lower.contains("limit")
        || lower.contains("scale")
        || lower.contains("offset")
        || lower.contains("hyst")
        || lower.contains("delay")
        || lower.contains("time")
        && !lower.contains("optime")
        || lower.contains("pn_dev_diag")
        || lower.contains("if_safe");

    if !is_cfg
        && (lower.contains("\"aa\"")
            || lower.contains("/aa/")
            || lower.contains("actval")
            || lower.contains("actcurr")
            || lower.contains("actspd")
            || lower.contains("actpos")
            || lower.contains("acttemp")
            || lower.contains("actfreq")
            || lower.contains("acttorq")
            || lower.contains("actload"))
    {
        let (base, amp) = if lower.contains("temp") {
            (145.0 + (h % 45) as f64, 2.5)
        } else if lower.contains("curr") || lower.contains("amp") {
            (6.5 + (h % 18) as f64, 1.2)
        } else if lower.contains("spd") || lower.contains("speed") || lower.contains("freq") {
            (42.0 + (h % 15) as f64, 1.8)
        } else if lower.contains("press") {
            (2.8 + ((h % 35) as f64) * 0.1, 0.25)
        } else if lower.contains("flow") {
            (120.0 + (h % 80) as f64, 6.0)
        } else if lower.contains("lvl") || lower.contains("level") {
            (62.0 + (h % 25) as f64, 3.0)
        } else {
            (35.0 + (h % 60) as f64, 2.2)
        };
        return WildcardBehavior::AnalogSine {
            base,
            amp,
            period_ticks: 12.0 + (h % 24) as f64,
            phase: ((h >> 8) % 628) as f64 / 100.0,
        };
    }

    if lower.contains("\"co\"")
        || lower.contains("/co/")
        || lower.contains("optime")
        || lower.contains("cycles")
        || lower.contains("counter")
    {
        return WildcardBehavior::Counter {
            base: 100 + (h % 5000) as i64,
            step_every_ticks: 3 + (h % 5),
        };
    }

    if (lower.contains("\"sb\"") || lower.contains("/sb/"))
        && (lower.contains("run")
            || lower.contains("busy")
            || lower.contains("occ")
            || lower.contains("fwd")
            || lower.contains("move")
            || lower.contains("s00")
            || lower.contains("s01")
            || lower.contains("s10"))
    {
        let period = 10 + (h % 16);
        return WildcardBehavior::PulseBool {
            period_ticks: period,
            duty_ticks: (period * 3 / 4).max(4),
            phase_ticks: (h >> 12) % period,
        };
    }

    WildcardBehavior::Static
}

fn eval_wildcard_behavior(beh: &WildcardBehavior, tick: u64) -> Option<(Value, &'static str)> {
    match beh {
        WildcardBehavior::AnalogSine {
            base,
            amp,
            period_ticks,
            phase,
        } => {
            let theta = (tick as f64) * std::f64::consts::TAU / (*period_ticks).max(1.0) + phase;
            let v = ((*base + *amp * theta.sin()) * 100.0).round() / 100.0;
            Some((json!(v), "Double"))
        }
        WildcardBehavior::Counter {
            base,
            step_every_ticks,
        } => {
            let inc = (tick / (*step_every_ticks).max(1)) as i64;
            Some((json!(base.saturating_add(inc)), "Int64"))
        }
        WildcardBehavior::PulseBool {
            period_ticks,
            duty_ticks,
            phase_ticks,
        } => {
            let pos = (tick + *phase_ticks) % (*period_ticks).max(1);
            Some((Value::Bool(pos < *duty_ticks), "Boolean"))
        }
        WildcardBehavior::Static => None,
    }
}

fn default_wildcard_value(node_id: &str) -> (Value, &'static str) {
    let lower = node_id.to_ascii_lowercase();
    if lower.contains("\"fv\"") || lower.contains("\"wv\"") || lower.contains("fault") || lower.contains("warn") || lower.contains("err") {
        (Value::Bool(false), "Boolean")
    } else if lower.contains("\"il\"") || lower.contains("\"ili\"") || lower.contains("\"ilo\"") || lower.contains("enbl") || lower.contains("rdy") {
        (Value::Bool(true), "Boolean")
    } else if lower.contains("\"aa\"") || lower.contains("\"as\"") || lower.contains("act") || lower.contains("set") {
        (json!(0.0), "Double")
    } else {
        (Value::Bool(false), "Boolean")
    }
}

/// Built-in realistic OPC UA simulator for Trim/Weld/Paint OEM PLC lines.
///
/// Works out of the box without any external PLC hardware and supports full address space
/// browsing, node attribute/reference inspection, typed writes, and live RBE subscriptions.
/// When `extra.wildcard_sim = true`, also accepts arbitrary PLC OPC-UA node IDs (e.g. Siemens
/// S7-1500 SICAR point tables) for high-scale stress testing with live dynamic telemetry and
/// instant write-echo.
pub struct SimulatedOpcUaDriver {
    config: DriverEndpointConfig,
    space: Arc<RwLock<SimAddressSpace>>,
    connected: Arc<AtomicBool>,
    active_subscriptions: Arc<AtomicUsize>,
    last_latency_ms: Arc<AtomicU64>,
    last_error: Arc<RwLock<Option<String>>>,
    shutdown_tx: watch::Sender<bool>,
    wildcard_sim: bool,
    max_dynamic_nodes: usize,
    wildcard_overrides: Arc<RwLock<HashMap<String, Value>>>,
    wildcard_write_tx: broadcast::Sender<(String, Value)>,
}

impl SimulatedOpcUaDriver {
    /// Create a simulated driver from an explicit [`DriverEndpointConfig`].
    pub fn new(config: DriverEndpointConfig) -> Self {
        let wildcard_sim = config
            .extra
            .get("wildcard_sim")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let max_dynamic_nodes = config
            .extra
            .get("max_dynamic_nodes")
            .and_then(Value::as_u64)
            .map(|v| v as usize)
            .unwrap_or(250);
        let (shutdown_tx, _) = watch::channel(false);
        let (wildcard_write_tx, _) = broadcast::channel(512);
        Self {
            config,
            space: Arc::new(RwLock::new(SimAddressSpace::new_automotive_oem())),
            connected: Arc::new(AtomicBool::new(false)),
            active_subscriptions: Arc::new(AtomicUsize::new(0)),
            last_latency_ms: Arc::new(AtomicU64::new(0)),
            last_error: Arc::new(RwLock::new(None)),
            shutdown_tx,
            wildcard_sim,
            max_dynamic_nodes,
            wildcard_overrides: Arc::new(RwLock::new(HashMap::new())),
            wildcard_write_tx,
        }
    }

    /// Create a pre-configured automotive OEM Trim/Weld/Paint PLC simulator.
    pub fn new_default() -> Self {
        Self::new(DriverEndpointConfig::new(
            "sim-oem-plc-01",
            "Automotive OEM Trim/Weld/Paint PLC (Simulated OPC UA)",
            ProtocolKind::Simulator,
            "opc.tcp://sim.suremimi.local:4840/oem-plc",
        ))
    }

    fn ensure_connected(&self) -> Result<()> {
        if !self.connected.load(Ordering::Acquire) {
            return Err(DriverError::NotConnected(self.config.endpoint_url.clone()));
        }
        Ok(())
    }

    fn coerce_write_value(node_id: &str, data_type: &str, value: Value) -> Result<Value> {
        match data_type {
            "Boolean" => match value {
                Value::Bool(b) => Ok(Value::Bool(b)),
                Value::Number(n) if n.as_i64() == Some(0) => Ok(Value::Bool(false)),
                Value::Number(n) if n.as_i64() == Some(1) => Ok(Value::Bool(true)),
                _ => Err(DriverError::TypeConversion {
                    node_id: node_id.to_string(),
                    reason: format!("expected Boolean, got {value}"),
                }),
            },
            "Float" | "Double" => value
                .as_f64()
                .map(|f| json!(f))
                .ok_or_else(|| DriverError::TypeConversion {
                    node_id: node_id.to_string(),
                    reason: format!("expected numeric {data_type}, got {value}"),
                }),
            "UInt16" => {
                let raw = value
                    .as_u64()
                    .ok_or_else(|| DriverError::TypeConversion {
                        node_id: node_id.to_string(),
                        reason: format!("expected UInt16 (0..=65535), got {value}"),
                    })?;
                u16::try_from(raw)
                    .map(|v| json!(v))
                    .map_err(|_| DriverError::TypeConversion {
                        node_id: node_id.to_string(),
                        reason: format!("value {raw} out of UInt16 range"),
                    })
            }
            "Int32" => {
                let raw = value
                    .as_i64()
                    .ok_or_else(|| DriverError::TypeConversion {
                        node_id: node_id.to_string(),
                        reason: format!("expected Int32, got {value}"),
                    })?;
                i32::try_from(raw)
                    .map(|v| json!(v))
                    .map_err(|_| DriverError::TypeConversion {
                        node_id: node_id.to_string(),
                        reason: format!("value {raw} out of Int32 range"),
                    })
            }
            "String" => match value {
                Value::String(s) => Ok(Value::String(s)),
                other => Ok(Value::String(other.to_string())),
            },
            _ => Ok(value),
        }
    }
}

#[async_trait]
impl IndustrialDriver for SimulatedOpcUaDriver {
    fn protocol(&self) -> ProtocolKind {
        self.config.protocol
    }

    async fn connect(&mut self) -> Result<()> {
        let _ = self.shutdown_tx.send(false);
        self.connected.store(true, Ordering::Release);
        self.last_latency_ms.store(1, Ordering::Relaxed);
        *self.last_error.write() = None;
        Ok(())
    }

    async fn disconnect(&mut self) -> Result<()> {
        let _ = self.shutdown_tx.send(true);
        self.connected.store(false, Ordering::Release);
        Ok(())
    }

    fn health(&self) -> DriverHealth {
        let is_connected = self.connected.load(Ordering::Acquire);
        DriverHealth {
            connected: is_connected,
            protocol: self.config.protocol,
            endpoint_url: self.config.endpoint_url.clone(),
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
        self.ensure_connected()?;
        let parent_key = SimAddressSpace::normalize_root_id(parent_node_id);
        let space = self.space.read();
        let parent = space
            .nodes
            .get(parent_key)
            .ok_or_else(|| DriverError::NodeNotFound(parent_key.to_string()))?;

        let children = parent
            .children
            .iter()
            .filter_map(|child_id| space.nodes.get(child_id).map(SimNode::to_address_node))
            .collect();
        Ok(children)
    }

    async fn inspect_node(&self, node_id: &str) -> Result<NodeInspectorSnapshot> {
        self.ensure_connected()?;
        let key = if node_id == "ns=0;i=85" {
            OBJECTS_FOLDER_ID
        } else {
            node_id
        };
        let space = self.space.read();
        let node = space
            .nodes
            .get(key)
            .ok_or_else(|| DriverError::NodeNotFound(node_id.to_string()))?;

        let mut attributes = vec![
            ("NodeId".to_string(), node.node_id.clone()),
            ("NodeClass".to_string(), node.node_class.to_string()),
            ("BrowseName".to_string(), node.browse_name.clone()),
            ("DisplayName".to_string(), node.display_name.clone()),
            ("Description".to_string(), node.description.clone()),
        ];
        if let Some(dt) = &node.data_type {
            attributes.push(("DataType".to_string(), dt.clone()));
            attributes.push(("ValueRank".to_string(), "-1 (Scalar)".to_string()));
        }
        if let Some(access) = node.access_level() {
            attributes.push(("AccessLevel".to_string(), access.clone()));
            attributes.push(("UserAccessLevel".to_string(), access));
            attributes.push(("Historizing".to_string(), "true".to_string()));
            attributes.push(("MinimumSamplingInterval".to_string(), "50 ms".to_string()));
        }

        let mut references = Vec::new();
        if let Some(parent_id) = &node.parent_id {
            if let Some(parent) = space.nodes.get(parent_id) {
                references.push(NodeReference {
                    reference_type: node.parent_ref_type.clone(),
                    is_forward: false,
                    target_node_id: parent.node_id.clone(),
                    target_browse_name: parent.browse_name.clone(),
                    target_node_class: parent.node_class,
                });
            }
        }
        references.push(NodeReference {
            reference_type: "HasTypeDefinition".to_string(),
            is_forward: true,
            target_node_id: node.type_definition.clone(),
            target_browse_name: node.type_definition.clone(),
            target_node_class: if node.node_class == NodeClass::Variable {
                NodeClass::VariableType
            } else {
                NodeClass::ObjectType
            },
        });
        for child_id in &node.children {
            if let Some(child) = space.nodes.get(child_id) {
                references.push(NodeReference {
                    reference_type: child.parent_ref_type.clone(),
                    is_forward: true,
                    target_node_id: child.node_id.clone(),
                    target_browse_name: child.browse_name.clone(),
                    target_node_class: child.node_class,
                });
            }
        }

        Ok(NodeInspectorSnapshot {
            node_id: node.node_id.clone(),
            browse_name: node.browse_name.clone(),
            display_name: node.display_name.clone(),
            node_class: node.node_class,
            data_type: node.data_type.clone(),
            access_level: node.access_level(),
            type_definition: Some(node.type_definition.clone()),
            browse_path: space.browse_path(&node.node_id),
            current_value: node.to_data_value_snapshot(),
            attributes,
            references,
        })
    }

    async fn read_nodes(&self, node_ids: &[String]) -> Result<Vec<DataValueSnapshot>> {
        self.ensure_connected()?;
        let space = self.space.read();
        let overrides = self.wildcard_overrides.read();
        let now_ms = Utc::now().timestamp_millis();
        let mut results = Vec::with_capacity(node_ids.len());
        for node_id in node_ids {
            if let Some(node) = space.nodes.get(node_id) {
                let snap = node.to_data_value_snapshot().ok_or_else(|| {
                    DriverError::Protocol(format!("node `{node_id}` does not carry a readable value"))
                })?;
                results.push(snap);
            } else if self.wildcard_sim {
                let (value, dt) = if let Some(ov) = overrides.get(node_id) {
                    (ov.clone(), "Variant")
                } else {
                    default_wildcard_value(node_id)
                };
                results.push(DataValueSnapshot {
                    node_id: node_id.clone(),
                    value,
                    data_type: dt.to_string(),
                    quality: "Good".to_string(),
                    status_code: 0,
                    source_timestamp_ms: now_ms,
                    server_timestamp_ms: now_ms,
                });
            } else {
                return Err(DriverError::NodeNotFound(node_id.clone()));
            }
        }
        Ok(results)
    }

    async fn write_node(&self, node_id: &str, value: Value) -> Result<()> {
        self.ensure_connected()?;
        let mut space = self.space.write();
        if let Some(node) = space.nodes.get_mut(node_id) {
            if node.node_class != NodeClass::Variable || !node.writable {
                return Err(DriverError::NotWritable(node_id.to_string()));
            }
            let dt = node.data_type.as_deref().unwrap_or("Variant");
            let coerced = Self::coerce_write_value(node_id, dt, value)?;
            let now_ms = Utc::now().timestamp_millis();
            node.value = Some(coerced);
            node.source_timestamp_ms = now_ms;
            node.server_timestamp_ms = now_ms;
            return Ok(());
        }
        drop(space);
        if self.wildcard_sim {
            self.wildcard_overrides
                .write()
                .insert(node_id.to_string(), value.clone());
            let _ = self.wildcard_write_tx.send((node_id.to_string(), value));
            return Ok(());
        }
        Err(DriverError::NodeNotFound(node_id.to_string()))
    }

    async fn subscribe(
        &self,
        node_ids: &[String],
        publishing_interval_ms: u64,
    ) -> Result<mpsc::Receiver<DataValueSnapshot>> {
        self.ensure_connected()?;
        if node_ids.is_empty() {
            return Err(DriverError::Subscription(
                "cannot create subscription with zero node_ids".to_string(),
            ));
        }

        // Partition known SimAddressSpace nodes vs wildcard stress-test nodes.
        let mut known_ids: Vec<String> = Vec::new();
        let mut wildcard_dynamic: Vec<(String, WildcardBehavior)> = Vec::new();
        {
            let space = self.space.read();
            for id in node_ids {
                if space.nodes.contains_key(id) {
                    known_ids.push(id.clone());
                } else if self.wildcard_sim {
                    if wildcard_dynamic.len() < self.max_dynamic_nodes {
                        let beh = classify_wildcard_node(id);
                        if !matches!(beh, WildcardBehavior::Static) {
                            wildcard_dynamic.push((id.clone(), beh));
                        }
                    }
                } else {
                    return Err(DriverError::NodeNotFound(id.clone()));
                }
            }
        }

        let (tx, rx) = mpsc::channel(4096);
        let space = Arc::clone(&self.space);
        let active_subs = Arc::clone(&self.active_subscriptions);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let mut wildcard_write_rx = self.wildcard_write_tx.subscribe();
        let wildcard_enabled = self.wildcard_sim;
        let wildcard_overrides = Arc::clone(&self.wildcard_overrides);
        let interval_ms = publishing_interval_ms.max(10);

        active_subs.fetch_add(1, Ordering::AcqRel);

        tokio::spawn(async move {
            struct SubGuard(Arc<AtomicUsize>);
            impl Drop for SubGuard {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::AcqRel);
                }
            }
            let _guard = SubGuard(active_subs);

            let mut last_sent: HashMap<String, Value> = HashMap::new();
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut wc_tick: u64 = 0;

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    Ok((written_id, written_val)) = wildcard_write_rx.recv(), if wildcard_enabled => {
                        let now_ms = Utc::now().timestamp_millis();
                        last_sent.insert(written_id.clone(), written_val.clone());
                        let snap = DataValueSnapshot {
                            node_id: written_id,
                            value: written_val,
                            data_type: "Variant".to_string(),
                            quality: "Good".to_string(),
                            status_code: 0,
                            source_timestamp_ms: now_ms,
                            server_timestamp_ms: now_ms,
                        };
                        if tx.send(snap).await.is_err() {
                            return;
                        }
                    }
                    _ = ticker.tick() => {
                        wc_tick = wc_tick.wrapping_add(1);
                        let mut snapshots: Vec<DataValueSnapshot> = if !known_ids.is_empty() {
                            let mut guard = space.write();
                            guard.step_dynamic_nodes();
                            known_ids
                                .iter()
                                .filter_map(|id| guard.nodes.get(id).and_then(SimNode::to_data_value_snapshot))
                                .collect()
                        } else {
                            Vec::new()
                        };

                        if wildcard_enabled && !wildcard_dynamic.is_empty() {
                            let now_ms = Utc::now().timestamp_millis();
                            let overrides = wildcard_overrides.read();
                            for (id, beh) in &wildcard_dynamic {
                                if overrides.contains_key(id) {
                                    continue;
                                }
                                if let Some((val, dt)) = eval_wildcard_behavior(beh, wc_tick) {
                                    snapshots.push(DataValueSnapshot {
                                        node_id: id.clone(),
                                        value: val,
                                        data_type: dt.to_string(),
                                        quality: "Good".to_string(),
                                        status_code: 0,
                                        source_timestamp_ms: now_ms,
                                        server_timestamp_ms: now_ms,
                                    });
                                }
                            }
                        }

                        for snap in snapshots {
                            let changed = last_sent
                                .get(&snap.node_id)
                                .map(|prev| prev != &snap.value)
                                .unwrap_or(true);
                            if changed {
                                last_sent.insert(snap.node_id.clone(), snap.value.clone());
                                if tx.send(snap).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::{Quality, TagId, TagValue};

    #[tokio::test]
    async fn browse_automotive_hierarchy_end_to_end() {
        let mut driver = SimulatedOpcUaDriver::new_default();
        assert!(!driver.health().connected);
        assert!(driver.browse(None).await.is_err());

        driver.connect().await.unwrap();
        assert!(driver.health().connected);

        let root = driver.browse(None).await.unwrap();
        assert!(root.iter().any(|n| n.node_id == "ns=3;s=DataBlocksGlobal"));
        assert!(root.iter().any(|n| n.node_id == "ns=0;i=2253"));

        let dbs = driver
            .browse(Some("ns=3;s=DataBlocksGlobal"))
            .await
            .unwrap();
        let db_names: Vec<&str> = dbs.iter().map(|n| n.display_name.as_str()).collect();
        assert!(db_names.contains(&"DRIVE_HMI_IF_DB"));
        assert!(db_names.contains(&"PAINT_OVEN_DB"));
        assert!(db_names.contains(&"WELD_ROBOT_DB"));

        let sew3p_elems = driver
            .browse(Some("ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\""))
            .await
            .unwrap();
        assert_eq!(sew3p_elems.len(), 4);

        let fields = driver
            .browse(Some("ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[0]"))
            .await
            .unwrap();
        let field_names: Vec<&str> = fields.iter().map(|n| n.display_name.as_str()).collect();
        for expected in [
            "Plant_Identifier",
            "Alarm",
            "FaultCode",
            "ActPosition",
            "Status",
            "Control",
            "SetPosition",
            "ActCurrent",
            "ActSpeed",
            "SetRamp1",
            "SetRamp2",
        ] {
            assert!(
                field_names.contains(&expected),
                "missing expected SEW3P field `{expected}`"
            );
        }
    }

    #[tokio::test]
    async fn inspect_node_returns_attributes_references_and_value() {
        let mut driver = SimulatedOpcUaDriver::new_default();
        driver.connect().await.unwrap();

        let node_id = "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[0].\"ActPosition\"";
        let snap = driver.inspect_node(node_id).await.unwrap();
        assert_eq!(snap.node_id, node_id);
        assert_eq!(snap.node_class, NodeClass::Variable);
        assert_eq!(snap.data_type.as_deref(), Some("Float"));
        assert_eq!(
            snap.browse_path,
            "/Objects/DataBlocksGlobal/DRIVE_HMI_IF_DB/SEW3P/SEW3P[0]/ActPosition"
        );
        assert!(snap.current_value.is_some());
        assert!(snap.attributes.iter().any(|(k, _)| k == "AccessLevel"));
        assert!(snap
            .references
            .iter()
            .any(|r| !r.is_forward && r.target_node_id == "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[0]"));
        assert!(snap
            .references
            .iter()
            .any(|r| r.is_forward && r.reference_type == "HasTypeDefinition"));
    }

    #[tokio::test]
    async fn read_and_write_nodes_enforce_permissions_and_types() {
        let mut driver = SimulatedOpcUaDriver::new_default();
        driver.connect().await.unwrap();

        let set_pos = "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[1].\"SetPosition\"".to_string();
        let plant_id = "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[1].\"Plant_Identifier\"".to_string();

        let before = driver
            .read_nodes(&[set_pos.clone(), plant_id.clone()])
            .await
            .unwrap();
        assert_eq!(before.len(), 2);
        assert_eq!(before[1].value, json!("TRIM_L1_ST02_CONV02"));
        assert_eq!(before[0].to_quality(), Quality::GOOD);

        // Write valid new setpoint
        driver.write_node(&set_pos, json!(1775.5)).await.unwrap();
        let after = driver.read_nodes(&[set_pos.clone()]).await.unwrap();
        assert_eq!(after[0].value, json!(1775.5));
        let vtq = after[0].to_vtq(TagId::new(42), 1);
        assert_eq!(vtq.value, TagValue::F32(1775.5));

        // Reject write to read-only node
        let err = driver
            .write_node(&plant_id, json!("ILLEGAL"))
            .await
            .unwrap_err();
        assert!(matches!(err, DriverError::NotWritable(_)));

        // Reject incompatible type write
        let err = driver
            .write_node(&set_pos, json!("not-a-float"))
            .await
            .unwrap_err();
        assert!(matches!(err, DriverError::TypeConversion { .. }));
    }

    #[tokio::test]
    async fn subscribe_streams_live_rbe_updates_and_cleans_up_on_disconnect() {
        let mut driver = SimulatedOpcUaDriver::new_default();
        driver.connect().await.unwrap();

        let act_pos = "ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[0].\"ActPosition\"".to_string();
        let cycle_cnt = "ns=3;s=\"WELD_ROBOT_DB\".\"KUKA_R01\".\"CycleCount\"".to_string();

        let mut rx = driver
            .subscribe(&[act_pos.clone(), cycle_cnt.clone()], 20)
            .await
            .unwrap();
        assert_eq!(driver.health().active_subscriptions, 1);

        let mut received = Vec::new();
        for _ in 0..6 {
            let item = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("timed out waiting for subscription update")
                .expect("subscription channel closed unexpectedly");
            received.push(item);
        }

        let cycle_values: Vec<i64> = received
            .iter()
            .filter(|s| s.node_id == cycle_cnt)
            .filter_map(|s| s.value.as_i64())
            .collect();
        assert!(
            cycle_values.len() >= 2 && cycle_values.last() > cycle_values.first(),
            "expected monotonically increasing CycleCount updates, got {cycle_values:?}"
        );

        driver.disconnect().await.unwrap();
        // Give the spawned subscription task a brief moment to exit cleanly.
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(driver.health().active_subscriptions, 0);
    }
}
