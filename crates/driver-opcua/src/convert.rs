//! Conversions between `async-opcua` types, JSON, `suremimi-driver-sdk`, and `suremimi-core-types`.

use opcua::types::{
    DataTypeId, DataValue, DateTime, NodeClass as OpcNodeClass, NodeId, ObjectTypeId, StatusCode,
    UAString, Variant,
};
use chrono::Utc;
use serde_json::{json, Value};
use std::str::FromStr;
use std::sync::Arc;
use suremimi_core_types::{Quality, TagValue};
use suremimi_driver_sdk::{
    opcua_status_code_to_quality, DataValueSnapshot, DriverError, NodeClass, Result,
};

/// Parse an OPC UA NodeId string (e.g. `i=85`, `ns=3;s="DB1"."Speed"`, `ns=2;g=...`).
pub fn parse_node_id(raw: &str) -> Result<NodeId> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidNodeId {
            node_id: raw.to_string(),
            reason: "empty NodeId".to_string(),
        });
    }
    NodeId::from_str(trimmed).map_err(|_| DriverError::InvalidNodeId {
        node_id: raw.to_string(),
        reason: "expected OPC UA NodeId syntax such as `i=85` or `ns=2;s=Tag`".to_string(),
    })
}

/// Map OPC UA [`OpcNodeClass`] and optional TypeDefinition NodeId to SureMimi [`NodeClass`].
pub fn map_node_class(opc_class: OpcNodeClass, type_def: Option<&NodeId>) -> NodeClass {
    match opc_class {
        OpcNodeClass::Object => {
            if let Some(td) = type_def {
                if *td == NodeId::from(ObjectTypeId::FolderType) {
                    return NodeClass::Folder;
                }
            }
            NodeClass::Object
        }
        OpcNodeClass::Variable => NodeClass::Variable,
        OpcNodeClass::Method => NodeClass::Method,
        OpcNodeClass::ObjectType => NodeClass::ObjectType,
        OpcNodeClass::VariableType => NodeClass::VariableType,
        OpcNodeClass::DataType => NodeClass::DataType,
        _ => NodeClass::Unknown,
    }
}

/// Decode OPC UA AccessLevel bitflags (`u8`) into a human-readable string.
pub fn format_access_level(bits: u8) -> String {
    let mut flags = Vec::new();
    if (bits & 0x01) != 0 {
        flags.push("CurrentRead");
    }
    if (bits & 0x02) != 0 {
        flags.push("CurrentWrite");
    }
    if (bits & 0x04) != 0 {
        flags.push("HistoryRead");
    }
    if (bits & 0x08) != 0 {
        flags.push("HistoryWrite");
    }
    if (bits & 0x10) != 0 {
        flags.push("SemanticChange");
    }
    if (bits & 0x20) != 0 {
        flags.push("StatusWrite");
    }
    if (bits & 0x40) != 0 {
        flags.push("TimestampWrite");
    }
    if flags.is_empty() {
        "None".to_string()
    } else {
        flags.join(" | ")
    }
}

/// Resolve a built-in OPC UA DataType NodeId to its canonical display name.
pub fn data_type_node_id_to_name(node_id: &NodeId) -> String {
    if let Ok(dt_id) = node_id.as_data_type_id() {
        format!("{dt_id:?}")
    } else {
        node_id.to_string()
    }
}

/// Resolve a built-in OPC UA ReferenceType NodeId to its canonical display name.
pub fn reference_type_node_id_to_name(node_id: &NodeId) -> String {
    if let Ok(ref_id) = node_id.as_reference_type_id() {
        format!("{ref_id:?}")
    } else {
        node_id.to_string()
    }
}

/// Canonical OPC UA type name for a [`Variant`].
pub fn variant_type_name(variant: &Variant) -> &'static str {
    match variant {
        Variant::Empty => "Null",
        Variant::Boolean(_) => "Boolean",
        Variant::SByte(_) => "SByte",
        Variant::Byte(_) => "Byte",
        Variant::Int16(_) => "Int16",
        Variant::UInt16(_) => "UInt16",
        Variant::Int32(_) => "Int32",
        Variant::UInt32(_) => "UInt32",
        Variant::Int64(_) => "Int64",
        Variant::UInt64(_) => "UInt64",
        Variant::Float(_) => "Float",
        Variant::Double(_) => "Double",
        Variant::String(_) => "String",
        Variant::DateTime(_) => "DateTime",
        Variant::Guid(_) => "Guid",
        Variant::StatusCode(_) => "StatusCode",
        Variant::ByteString(_) => "ByteString",
        Variant::XmlElement(_) => "XmlElement",
        Variant::QualifiedName(_) => "QualifiedName",
        Variant::LocalizedText(_) => "LocalizedText",
        Variant::NodeId(_) => "NodeId",
        Variant::ExpandedNodeId(_) => "ExpandedNodeId",
        Variant::ExtensionObject(_) => "ExtensionObject",
        Variant::Variant(_) => "Variant",
        Variant::DataValue(_) => "DataValue",
        Variant::DiagnosticInfo(_) => "DiagnosticInfo",
        Variant::Array(_) => "Array",
    }
}

/// Convert an OPC UA [`Variant`] into a JSON [`Value`].
pub fn variant_to_json(variant: &Variant) -> Value {
    match variant {
        Variant::Empty => Value::Null,
        Variant::Boolean(b) => json!(b),
        Variant::SByte(v) => json!(v),
        Variant::Byte(v) => json!(v),
        Variant::Int16(v) => json!(v),
        Variant::UInt16(v) => json!(v),
        Variant::Int32(v) => json!(v),
        Variant::UInt32(v) => json!(v),
        Variant::Int64(v) => json!(v),
        Variant::UInt64(v) => json!(v),
        Variant::Float(v) => json!(v),
        Variant::Double(v) => json!(v),
        Variant::String(s) => json!(s.as_ref()),
        Variant::DateTime(dt) => json!(dt.to_rfc3339()),
        Variant::Guid(g) => json!(g.to_string()),
        Variant::StatusCode(sc) => json!(sc.to_string()),
        Variant::ByteString(bs) => match bs.value.as_ref() {
            Some(bytes) => json!(bytes),
            None => Value::Null,
        },
        Variant::XmlElement(x) => json!(x.to_string()),
        Variant::QualifiedName(qn) => json!(qn.to_string()),
        Variant::LocalizedText(lt) => json!(lt.text.as_ref()),
        Variant::NodeId(nid) => json!(nid.to_string()),
        Variant::ExpandedNodeId(enid) => json!(enid.to_string()),
        Variant::ExtensionObject(eo) => json!(format!("{eo:?}")),
        Variant::Variant(inner) => variant_to_json(inner),
        Variant::DataValue(dv) => dv
            .value
            .as_ref()
            .map(variant_to_json)
            .unwrap_or(Value::Null),
        Variant::DiagnosticInfo(di) => json!(format!("{di:?}")),
        Variant::Array(arr) => Value::Array(arr.values.iter().map(variant_to_json).collect()),
    }
}

/// Convert an OPC UA [`Variant`] directly into a core [`TagValue`].
pub fn variant_to_tag_value(variant: &Variant) -> TagValue {
    match variant {
        Variant::Empty => TagValue::Null,
        Variant::Boolean(b) => TagValue::Bool(*b),
        Variant::SByte(v) => TagValue::I32(*v as i32),
        Variant::Byte(v) => TagValue::I32(*v as i32),
        Variant::Int16(v) => TagValue::I32(*v as i32),
        Variant::UInt16(v) => TagValue::I32(*v as i32),
        Variant::Int32(v) => TagValue::I32(*v),
        Variant::UInt32(v) => TagValue::I64(*v as i64),
        Variant::Int64(v) => TagValue::I64(*v),
        Variant::UInt64(v) => TagValue::I64(*v as i64),
        Variant::Float(v) => TagValue::F32(*v),
        Variant::Double(v) => TagValue::F64(*v),
        Variant::String(s) => TagValue::Str(Arc::from(s.as_ref())),
        Variant::DateTime(dt) => TagValue::Str(Arc::from(dt.to_rfc3339())),
        Variant::LocalizedText(lt) => TagValue::Str(Arc::from(lt.text.as_ref())),
        Variant::QualifiedName(qn) => TagValue::Str(Arc::from(qn.to_string())),
        Variant::NodeId(nid) => TagValue::Str(Arc::from(nid.to_string())),
        other => TagValue::Str(Arc::from(variant_to_json(other).to_string())),
    }
}

/// Map an OPC UA [`StatusCode`] to core [`Quality`].
pub fn status_code_to_quality(status: StatusCode) -> Quality {
    opcua_status_code_to_quality(status.bits())
}

/// Infer the built-in namespace-0 OPC UA `DataType` [`NodeId`] from a live [`Variant`] sample.
///
/// Needed for PLC OPC UA servers (such as Siemens S7-1500/1200) whose `AttributeId::DataType`
/// uses vendor-specific subtypes (`ns=3;i=3003` for `WORD`, `ns=3;i=3002` for `BYTE`, etc.)
/// while encoding values on the wire as standard built-in scalar variants (`UInt16`, `Byte`, ...).
pub fn variant_to_builtin_data_type_node_id(variant: &Variant) -> Option<NodeId> {
    let dt = match variant {
        Variant::Boolean(_) => DataTypeId::Boolean,
        Variant::SByte(_) => DataTypeId::SByte,
        Variant::Byte(_) => DataTypeId::Byte,
        Variant::Int16(_) => DataTypeId::Int16,
        Variant::UInt16(_) => DataTypeId::UInt16,
        Variant::Int32(_) => DataTypeId::Int32,
        Variant::UInt32(_) => DataTypeId::UInt32,
        Variant::Int64(_) => DataTypeId::Int64,
        Variant::UInt64(_) => DataTypeId::UInt64,
        Variant::Float(_) => DataTypeId::Float,
        Variant::Double(_) => DataTypeId::Double,
        Variant::String(_) => DataTypeId::String,
        Variant::DateTime(_) => DataTypeId::DateTime,
        _ => return None,
    };
    Some(NodeId::from(dt))
}

/// Convert a JSON [`Value`] into a typed OPC UA [`Variant`], honoring the node's target
/// `DataType` NodeId when known.
pub fn json_to_variant(
    node_id: &str,
    value: &Value,
    target_data_type: Option<&NodeId>,
) -> Result<Variant> {
    if let Some(dt_node) = target_data_type {
        if let Ok(dt) = dt_node.as_data_type_id() {
            return match dt {
                DataTypeId::Boolean => match value {
                    Value::Bool(b) => Ok(Variant::Boolean(*b)),
                    Value::Number(n) if n.as_i64() == Some(0) => Ok(Variant::Boolean(false)),
                    Value::Number(n) if n.as_i64() == Some(1) => Ok(Variant::Boolean(true)),
                    _ => Err(type_err(node_id, "Boolean", value)),
                },
                DataTypeId::SByte => value
                    .as_i64()
                    .and_then(|v| i8::try_from(v).ok())
                    .map(Variant::SByte)
                    .ok_or_else(|| type_err(node_id, "SByte", value)),
                DataTypeId::Byte => value
                    .as_u64()
                    .and_then(|v| u8::try_from(v).ok())
                    .map(Variant::Byte)
                    .ok_or_else(|| type_err(node_id, "Byte", value)),
                DataTypeId::Int16 => value
                    .as_i64()
                    .and_then(|v| i16::try_from(v).ok())
                    .map(Variant::Int16)
                    .ok_or_else(|| type_err(node_id, "Int16", value)),
                DataTypeId::UInt16 => value
                    .as_u64()
                    .and_then(|v| u16::try_from(v).ok())
                    .map(Variant::UInt16)
                    .ok_or_else(|| type_err(node_id, "UInt16", value)),
                DataTypeId::Int32 => value
                    .as_i64()
                    .and_then(|v| i32::try_from(v).ok())
                    .map(Variant::Int32)
                    .ok_or_else(|| type_err(node_id, "Int32", value)),
                DataTypeId::UInt32 => value
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .map(Variant::UInt32)
                    .ok_or_else(|| type_err(node_id, "UInt32", value)),
                DataTypeId::Int64 => value
                    .as_i64()
                    .map(Variant::Int64)
                    .ok_or_else(|| type_err(node_id, "Int64", value)),
                DataTypeId::UInt64 => value
                    .as_u64()
                    .map(Variant::UInt64)
                    .ok_or_else(|| type_err(node_id, "UInt64", value)),
                DataTypeId::Float => value
                    .as_f64()
                    .map(|v| Variant::Float(v as f32))
                    .ok_or_else(|| type_err(node_id, "Float", value)),
                DataTypeId::Double => value
                    .as_f64()
                    .map(Variant::Double)
                    .ok_or_else(|| type_err(node_id, "Double", value)),
                DataTypeId::String => match value {
                    Value::String(s) => Ok(Variant::String(UAString::from(s.as_str()))),
                    other => Ok(Variant::String(UAString::from(other.to_string()))),
                },
                DataTypeId::DateTime => match value {
                    Value::String(s) => DateTime::parse_from_rfc3339(s)
                        .map(|dt| Variant::DateTime(Box::new(dt)))
                        .map_err(|_| type_err(node_id, "DateTime (RFC3339)", value)),
                    _ => Err(type_err(node_id, "DateTime (RFC3339)", value)),
                },
                _ => infer_variant_from_json(value),
            };
        }
    }

    infer_variant_from_json(value)
}

fn infer_variant_from_json(value: &Value) -> Result<Variant> {
    match value {
        Value::Null => Ok(Variant::Empty),
        Value::Bool(b) => Ok(Variant::Boolean(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_val) = i32::try_from(i) {
                    Ok(Variant::Int32(i32_val))
                } else {
                    Ok(Variant::Int64(i))
                }
            } else if let Some(u) = n.as_u64() {
                Ok(Variant::UInt64(u))
            } else if let Some(f) = n.as_f64() {
                Ok(Variant::Double(f))
            } else {
                Ok(Variant::Empty)
            }
        }
        Value::String(s) => Ok(Variant::String(UAString::from(s.as_str()))),
        other => Ok(Variant::String(UAString::from(other.to_string()))),
    }
}

fn type_err(node_id: &str, expected: &str, actual: &Value) -> DriverError {
    DriverError::TypeConversion {
        node_id: node_id.to_string(),
        reason: format!("expected OPC UA `{expected}`, got JSON `{actual}`"),
    }
}

/// Convert an OPC UA [`DataValue`] into a [`DataValueSnapshot`].
pub fn data_value_to_snapshot(node_id: &str, dv: &DataValue) -> DataValueSnapshot {
    let now_ms = Utc::now().timestamp_millis();
    let status = dv.status.unwrap_or(StatusCode::Good);

    let (json_val, data_type) = match dv.value.as_ref() {
        Some(variant) => (
            variant_to_json(variant),
            variant_type_name(variant).to_string(),
        ),
        None => (Value::Null, "Null".to_string()),
    };

    let source_ts_ms = dv
        .source_timestamp
        .as_ref()
        .map(|dt| dt.as_chrono().timestamp_millis())
        .unwrap_or(now_ms);
    let server_ts_ms = dv
        .server_timestamp
        .as_ref()
        .map(|dt| dt.as_chrono().timestamp_millis())
        .unwrap_or(now_ms);

    DataValueSnapshot {
        node_id: node_id.to_string(),
        value: json_val,
        data_type,
        quality: status.to_string(),
        status_code: status.bits(),
        source_timestamp_ms: source_ts_ms,
        server_timestamp_ms: server_ts_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opcua::types::ObjectId;

    #[test]
    fn parses_standard_and_quoted_s7_opcua_node_ids() {
        let objects = parse_node_id("i=85").unwrap();
        assert_eq!(objects, NodeId::from(ObjectId::ObjectsFolder));

        let s7_node = parse_node_id("ns=3;s=\"DRIVE_HMI_IF_DB\".\"SEW3P\"[0].\"ActPosition\"")
            .unwrap();
        assert_eq!(s7_node.namespace, 3);

        assert!(parse_node_id("").is_err());
        assert!(parse_node_id("invalid-node-id").is_err());
    }

    #[test]
    fn converts_variants_to_json_and_core_tag_values() {
        assert_eq!(variant_to_json(&Variant::Boolean(true)), json!(true));
        assert_eq!(variant_to_tag_value(&Variant::Boolean(true)), TagValue::Bool(true));

        assert_eq!(variant_to_json(&Variant::Float(12.5)), json!(12.5f32));
        assert_eq!(variant_to_tag_value(&Variant::Float(12.5)), TagValue::F32(12.5));

        assert_eq!(variant_to_tag_value(&Variant::UInt16(4096)), TagValue::I32(4096));
        assert_eq!(
            variant_to_tag_value(&Variant::String(UAString::from("TRIM_L1"))),
            TagValue::Str(Arc::from("TRIM_L1"))
        );

        let arr = Variant::from(vec![1i32, 2, 3]);
        assert_eq!(variant_to_json(&arr), json!([1, 2, 3]));
    }

    #[test]
    fn typed_json_to_variant_enforces_opcua_target_data_type() {
        let float_dt = NodeId::from(DataTypeId::Float);
        let v = json_to_variant("ns=3;s=Temp", &json!(185.25), Some(&float_dt)).unwrap();
        assert_eq!(v, Variant::Float(185.25));

        let u16_dt = NodeId::from(DataTypeId::UInt16);
        let v = json_to_variant("ns=3;s=Control", &json!(15), Some(&u16_dt)).unwrap();
        assert_eq!(v, Variant::UInt16(15));
        assert!(json_to_variant("ns=3;s=Control", &json!(70_000), Some(&u16_dt)).is_err());

        let bool_dt = NodeId::from(DataTypeId::Boolean);
        assert_eq!(
            json_to_variant("ns=3;s=Run", &json!(true), Some(&bool_dt)).unwrap(),
            Variant::Boolean(true)
        );
        assert!(json_to_variant("ns=3;s=Run", &json!("yes"), Some(&bool_dt)).is_err());
    }

    #[test]
    fn maps_opcua_status_codes_to_core_quality() {
        assert_eq!(status_code_to_quality(StatusCode::Good), Quality::GOOD);
        assert_eq!(
            status_code_to_quality(StatusCode::UncertainInitialValue),
            Quality::UNCERTAIN_INITIAL
        );
        assert_eq!(
            status_code_to_quality(StatusCode::BadNoCommunication),
            Quality::BAD_COMM_FAILURE
        );
        assert_eq!(
            status_code_to_quality(StatusCode::BadNodeIdUnknown),
            Quality::BAD
        );
    }

    #[test]
    fn formats_access_level_flags() {
        assert_eq!(format_access_level(0x01), "CurrentRead");
        assert_eq!(format_access_level(0x03), "CurrentRead | CurrentWrite");
        assert_eq!(format_access_level(0x00), "None");
    }

    #[test]
    fn maps_folder_type_and_data_value_snapshots() {
        let folder_td = NodeId::from(ObjectTypeId::FolderType);
        assert_eq!(
            map_node_class(OpcNodeClass::Object, Some(&folder_td)),
            NodeClass::Folder
        );
        assert_eq!(
            map_node_class(OpcNodeClass::Object, None),
            NodeClass::Object
        );
        assert_eq!(
            data_type_node_id_to_name(&NodeId::from(DataTypeId::Float)),
            "Float"
        );
        assert_eq!(
            reference_type_node_id_to_name(&NodeId::from(
                opcua::types::ReferenceTypeId::HasComponent
            )),
            "HasComponent"
        );

        let dv = DataValue::new_now(Variant::Double(191.75));
        let snap = data_value_to_snapshot("ns=3;s=\"PAINT_OVEN_DB\".\"Zone1\".\"Temperature_PV\"", &dv);
        assert_eq!(snap.value, json!(191.75));
        assert_eq!(snap.data_type, "Double");
        assert!(snap.to_quality().is_good());
        assert_eq!(snap.to_tag_value(), TagValue::F64(191.75));
    }
}
