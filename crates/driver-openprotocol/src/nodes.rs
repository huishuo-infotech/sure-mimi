//! Static OPC UA-style address space schema for Open Protocol tightening controllers.

use suremimi_driver_sdk::{AddressNode, NodeClass};

/// Metadata describing a single Open Protocol variable node exposed by [`crate::OpenProtocolDriver`].
#[derive(Debug, Clone, Copy)]
pub struct NodeSpec {
    /// Canonical node ID (e.g. `"Result/Torque"`, `"Control/SelectPset"`).
    pub node_id: &'static str,
    /// Parent folder ID (`"Status"`, `"Result"`, `"Curve"`, `"Alarm"`, `"Control"`).
    pub folder: &'static str,
    /// Display name inside the parent folder.
    pub name: &'static str,
    /// OPC UA / SureMimi data type string (`"Double"`, `"Int32"`, `"Int64"`, `"Boolean"`, `"String"`).
    pub data_type: &'static str,
    /// Whether `write_node()` is permitted on this node.
    pub writable: bool,
    /// Short human-readable engineering description.
    pub description: &'static str,
}

/// Top-level folders in the Open Protocol address space.
pub const FOLDERS: &[(&str, &str)] = &[
    ("Status", "Controller connection & identity metadata"),
    ("Result", "Latest tightening cycle telemetry (MID 0061)"),
    ("Curve", "Latest trace curve telemetry (MID 0900)"),
    ("Alarm", "Active controller alarm telemetry (MID 0071/0076)"),
    ("Control", "Writable controller command endpoints (MID 0018/0019/0038/0042/0043/0050/0082/0127/0150)"),
];

/// Complete catalog of nodes exposed by [`crate::OpenProtocolDriver`].
pub const NODE_SPECS: &[NodeSpec] = &[
    // ── Status/* ─────────────────────────────────────────────────────────────
    NodeSpec { node_id: "Status/Connected", folder: "Status", name: "Connected", data_type: "Boolean", writable: false, description: "TCP Open Protocol session connected" },
    NodeSpec { node_id: "Status/ControllerName", folder: "Status", name: "ControllerName", data_type: "String", writable: false, description: "Controller name from MID 0002" },
    NodeSpec { node_id: "Status/SupplierCode", folder: "Status", name: "SupplierCode", data_type: "String", writable: false, description: "Supplier code (ATC/IRC/etc.)" },
    NodeSpec { node_id: "Status/CellId", folder: "Status", name: "CellId", data_type: "Int32", writable: false, description: "Controller Cell ID" },
    NodeSpec { node_id: "Status/ChannelId", folder: "Status", name: "ChannelId", data_type: "Int32", writable: false, description: "Controller Channel ID" },
    NodeSpec { node_id: "Status/OpenProtocolVersion", folder: "Status", name: "OpenProtocolVersion", data_type: "String", writable: false, description: "Controller Open Protocol version" },
    NodeSpec { node_id: "Status/ControllerSoftwareVersion", folder: "Status", name: "ControllerSoftwareVersion", data_type: "String", writable: false, description: "Controller firmware version" },
    NodeSpec { node_id: "Status/ControllerSerialNumber", folder: "Status", name: "ControllerSerialNumber", data_type: "String", writable: false, description: "Controller serial number" },
    NodeSpec { node_id: "Status/NegotiatedCommRevision", folder: "Status", name: "NegotiatedCommRevision", data_type: "Int32", writable: false, description: "Negotiated MID 0002 revision" },
    NodeSpec { node_id: "Status/NegotiatedResultRevision", folder: "Status", name: "NegotiatedResultRevision", data_type: "Int32", writable: false, description: "Negotiated MID 0060/0061 revision" },
    NodeSpec { node_id: "Status/ShotCount", folder: "Status", name: "ShotCount", data_type: "Int64", writable: false, description: "Total MID 0061 results received since connect" },
    NodeSpec { node_id: "Status/CurveCount", folder: "Status", name: "CurveCount", data_type: "Int64", writable: false, description: "Total MID 0900 curves received since connect" },
    NodeSpec { node_id: "Status/AlarmCount", folder: "Status", name: "AlarmCount", data_type: "Int64", writable: false, description: "Total MID 0071 alarms received since connect" },

    // ── Result/* ─────────────────────────────────────────────────────────────
    NodeSpec { node_id: "Result/Torque", folder: "Result", name: "Torque", data_type: "Double", writable: false, description: "Final measured torque" },
    NodeSpec { node_id: "Result/TorqueMin", folder: "Result", name: "TorqueMin", data_type: "Double", writable: false, description: "Minimum torque limit" },
    NodeSpec { node_id: "Result/TorqueMax", folder: "Result", name: "TorqueMax", data_type: "Double", writable: false, description: "Maximum torque limit" },
    NodeSpec { node_id: "Result/TorqueTarget", folder: "Result", name: "TorqueTarget", data_type: "Double", writable: false, description: "Target torque" },
    NodeSpec { node_id: "Result/TorqueUnit", folder: "Result", name: "TorqueUnit", data_type: "String", writable: false, description: "Torque engineering unit (Nm, Lbf.ft, ...)" },
    NodeSpec { node_id: "Result/TorqueStatus", folder: "Result", name: "TorqueStatus", data_type: "String", writable: false, description: "Torque limit status (Low/Ok/High)" },
    NodeSpec { node_id: "Result/Angle", folder: "Result", name: "Angle", data_type: "Int32", writable: false, description: "Final measured angle (degrees)" },
    NodeSpec { node_id: "Result/AngleMin", folder: "Result", name: "AngleMin", data_type: "Int32", writable: false, description: "Minimum angle limit (degrees)" },
    NodeSpec { node_id: "Result/AngleMax", folder: "Result", name: "AngleMax", data_type: "Int32", writable: false, description: "Maximum angle limit (degrees)" },
    NodeSpec { node_id: "Result/AngleTarget", folder: "Result", name: "AngleTarget", data_type: "Int32", writable: false, description: "Target angle (degrees)" },
    NodeSpec { node_id: "Result/AngleStatus", folder: "Result", name: "AngleStatus", data_type: "String", writable: false, description: "Angle limit status (Low/Ok/High)" },
    NodeSpec { node_id: "Result/Ok", folder: "Result", name: "Ok", data_type: "Boolean", writable: false, description: "Overall tightening pass/fail boolean" },
    NodeSpec { node_id: "Result/Status", folder: "Result", name: "Status", data_type: "String", writable: false, description: "Overall tightening status (OK/NOK)" },
    NodeSpec { node_id: "Result/PsetId", folder: "Result", name: "PsetId", data_type: "Int32", writable: false, description: "Parameter Set (Pset) ID" },
    NodeSpec { node_id: "Result/PsetName", folder: "Result", name: "PsetName", data_type: "String", writable: false, description: "Parameter Set name (Rev 3+)" },
    NodeSpec { node_id: "Result/JobId", folder: "Result", name: "JobId", data_type: "Int32", writable: false, description: "Active Job ID" },
    NodeSpec { node_id: "Result/BatchSize", folder: "Result", name: "BatchSize", data_type: "Int32", writable: false, description: "Configured batch size" },
    NodeSpec { node_id: "Result/BatchCounter", folder: "Result", name: "BatchCounter", data_type: "Int32", writable: false, description: "Current batch counter" },
    NodeSpec { node_id: "Result/BatchStatus", folder: "Result", name: "BatchStatus", data_type: "String", writable: false, description: "Batch status (Ok/Nok/NotUsed/Running)" },
    NodeSpec { node_id: "Result/Vin", folder: "Result", name: "Vin", data_type: "String", writable: false, description: "Workpiece / Vehicle ID Number" },
    NodeSpec { node_id: "Result/ToolSerialNumber", folder: "Result", name: "ToolSerialNumber", data_type: "String", writable: false, description: "Tool serial number (Rev 2+)" },
    NodeSpec { node_id: "Result/Timestamp", folder: "Result", name: "Timestamp", data_type: "String", writable: false, description: "Controller tightening timestamp" },
    NodeSpec { node_id: "Result/Json", folder: "Result", name: "Json", data_type: "String", writable: false, description: "Full serialized MID 0061 TighteningResult JSON" },
    NodeSpec { node_id: "Result/TighteningId", folder: "Result", name: "TighteningId", data_type: "String", writable: false, description: "Unique Tightening ID (emitted last per cycle)" },
    NodeSpec { node_id: "Result/Sequence", folder: "Result", name: "Sequence", data_type: "Int64", writable: false, description: "Monotonic tightening cycle sequence (emitted last per cycle)" },

    // ── Curve/* ──────────────────────────────────────────────────────────────
    NodeSpec { node_id: "Curve/LastType", folder: "Curve", name: "LastType", data_type: "String", writable: false, description: "Last trace curve channel type (Torque/Angle/...)" },
    NodeSpec { node_id: "Curve/LastResultId", folder: "Curve", name: "LastResultId", data_type: "String", writable: false, description: "Result Data Identifier of last trace curve" },
    NodeSpec { node_id: "Curve/LastSampleCount", folder: "Curve", name: "LastSampleCount", data_type: "Int32", writable: false, description: "Sample count of last trace curve" },
    NodeSpec { node_id: "Curve/TorqueJson", folder: "Curve", name: "TorqueJson", data_type: "String", writable: false, description: "Serialized torque trace curve JSON" },
    NodeSpec { node_id: "Curve/AngleJson", folder: "Curve", name: "AngleJson", data_type: "String", writable: false, description: "Serialized angle trace curve JSON" },
    NodeSpec { node_id: "Curve/LastJson", folder: "Curve", name: "LastJson", data_type: "String", writable: false, description: "Serialized latest trace curve JSON" },

    // ── Alarm/* ──────────────────────────────────────────────────────────────
    NodeSpec { node_id: "Alarm/Active", folder: "Alarm", name: "Active", data_type: "Boolean", writable: false, description: "Whether an alarm is currently active" },
    NodeSpec { node_id: "Alarm/Code", folder: "Alarm", name: "Code", data_type: "String", writable: false, description: "Latest alarm error code (e.g. E1021)" },
    NodeSpec { node_id: "Alarm/ControllerReady", folder: "Alarm", name: "ControllerReady", data_type: "Boolean", writable: false, description: "Controller ready flag from alarm" },
    NodeSpec { node_id: "Alarm/ToolReady", folder: "Alarm", name: "ToolReady", data_type: "Boolean", writable: false, description: "Tool ready flag from alarm" },
    NodeSpec { node_id: "Alarm/Timestamp", folder: "Alarm", name: "Timestamp", data_type: "String", writable: false, description: "Alarm timestamp" },
    NodeSpec { node_id: "Alarm/Text", folder: "Alarm", name: "Text", data_type: "String", writable: false, description: "Alarm text (Rev 3)" },
    NodeSpec { node_id: "Alarm/Json", folder: "Alarm", name: "Json", data_type: "String", writable: false, description: "Serialized latest alarm JSON" },

    // ── Control/* (Writable) ─────────────────────────────────────────────────
    NodeSpec { node_id: "Control/SelectPset", folder: "Control", name: "SelectPset", data_type: "Int32", writable: true, description: "Select active Parameter Set ID 1..=999 (MID 0018)" },
    NodeSpec { node_id: "Control/SelectJob", folder: "Control", name: "SelectJob", data_type: "Int32", writable: true, description: "Select active Job ID 1..=9999 (MID 0038)" },
    NodeSpec { node_id: "Control/AbortJob", folder: "Control", name: "AbortJob", data_type: "Boolean", writable: true, description: "Write true to abort active Job (MID 0127)" },
    NodeSpec { node_id: "Control/ToolEnabled", folder: "Control", name: "ToolEnabled", data_type: "Boolean", writable: true, description: "true=enable tool (MID 0043), false=disable tool (MID 0042)" },
    NodeSpec { node_id: "Control/SetBatchSize", folder: "Control", name: "SetBatchSize", data_type: "String", writable: true, description: "Set Pset batch size as \"psetId:batchSize\" or JSON (MID 0019)" },
    NodeSpec { node_id: "Control/Vin", folder: "Control", name: "Vin", data_type: "String", writable: true, description: "Download Vehicle / Workpiece ID Number (MID 0050)" },
    NodeSpec { node_id: "Control/Identifier", folder: "Control", name: "Identifier", data_type: "String", writable: true, description: "Download extended identifier up to 100 ASCII chars (MID 0150)" },
    NodeSpec { node_id: "Control/SyncTime", folder: "Control", name: "SyncTime", data_type: "String", writable: true, description: "Set controller clock YYYY-MM-DD:HH:MM:SS or write true for current UTC time (MID 0082)" },
];

/// Return all supported Open Protocol node specifications.
pub fn all_node_specs() -> &'static [NodeSpec] {
    NODE_SPECS
}

/// Look up a node specification by canonical node ID (case-insensitive fallback).
pub fn find_node_spec(node_id: &str) -> Option<&'static NodeSpec> {
    let trimmed = node_id.trim();
    NODE_SPECS
        .iter()
        .find(|s| s.node_id == trimmed)
        .or_else(|| {
            NODE_SPECS
                .iter()
                .find(|s| s.node_id.eq_ignore_ascii_case(trimmed))
        })
}

/// Build root folder browse nodes.
pub fn root_folder_nodes() -> Vec<AddressNode> {
    FOLDERS
        .iter()
        .map(|&(name, _desc)| AddressNode {
            node_id: name.to_string(),
            browse_name: name.to_string(),
            display_name: name.to_string(),
            node_class: NodeClass::Folder,
            data_type: None,
            has_children: true,
            access_level: None,
        })
        .collect()
}

/// Build child variable nodes under a specific folder (`Status`, `Result`, `Curve`, `Alarm`, `Control`).
pub fn folder_child_nodes(folder: &str) -> Vec<AddressNode> {
    NODE_SPECS
        .iter()
        .filter(|s| s.folder.eq_ignore_ascii_case(folder))
        .map(|s| AddressNode {
            node_id: s.node_id.to_string(),
            browse_name: s.name.to_string(),
            display_name: s.name.to_string(),
            node_class: NodeClass::Variable,
            data_type: Some(s.data_type.to_string()),
            has_children: false,
            access_level: Some(if s.writable {
                "ReadWrite".to_string()
            } else {
                "Read".to_string()
            }),
        })
        .collect()
}
