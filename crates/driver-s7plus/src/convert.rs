//! S7CommPlus node-ID parsing (symbolic paths, RID/LID, classic DB byte ranges),
//! `PValue` / `S7TagValue` <-> JSON / `TagValue` conversion, scan-class partitioning,
//! and read-batch chunking utilities.

use s7commplus_rs::consts::{ids, softdatatype as sdt};
use s7commplus_rs::{
    normalize_symbol_path, ItemAddress, PValue, S7Date, S7DateTime, S7TagValue,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use suremimi_core_types::{ScanClassConfig, TagValue};
use suremimi_driver_sdk::{DriverError, Result};

/// Target form parsed from a driver `node_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum S7TargetRef {
    /// Explicit wire address (`rid:...:lid:...`, `db:<n>:lid:...`, `db:<n>:bytes:<off>:<len>`, or raw hex `8A0E0001.A`).
    Direct(ItemAddress),
    /// Human-readable global symbolic variable path (`sym:DB1.Motor.Speed` or `"DB1"."Motor"."Speed"`).
    Symbolic(String),
}

/// Parsed S7CommPlus variable address with optional write type hint and scan class tag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S7NodeAddress {
    pub target: S7TargetRef,
    /// Present when `target` is `S7TargetRef::Direct(item)` (convenience field).
    pub item: Option<ItemAddress>,
    pub type_hint: Option<String>,
    pub scan_class: Option<String>,
}

/// Partitioned scan-class subscription bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanClassBucket {
    pub name: String,
    pub interval_ms: u64,
    pub mode: Option<String>,
    pub node_ids: Vec<String>,
}

/// Parse an S7CommPlus variable `node_id` into an [`S7NodeAddress`].
///
/// Supported formats (all accept optional `@<type>` write hint and/or `?scan=<class>`):
/// - `sym:<DB.Struct.Field>` (global symbolic path, e.g. `sym:MotorCtrl.Speed` or `sym:MArea.RunFlag`)
/// - `"DB1_Demo"."Motor"."Speed"` (TIA Portal / OPC-UA quoted symbolic path)
/// - `rid:<u32>:lid:<u32>[,<u32>...]` / `rid:<u32>:sub:<u32>:lid:<u32>[,<u32>...]`
/// - `db:<db_number>:lid:<u32>[,<u32>...]`
/// - `db:<db_number>:bytes:<offset>:<length>` (non-optimized classic DB raw byte slice)
/// - Raw dot-separated hex access string such as `8A0E0001.A` or `8A0E0001.A.1`
pub fn parse_s7_node_id(node_id: &str) -> Result<S7NodeAddress> {
    let trimmed = node_id.trim();
    if trimmed.is_empty() {
        return Err(DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "node_id must not be empty".to_string(),
        });
    }

    // Extract optional `?scan=<class>` query segment.
    let (without_query, scan_class) = match trimmed.split_once('?') {
        Some((base, query)) => {
            let mut sc = None;
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("scan") && !v.trim().is_empty() {
                        sc = Some(v.trim().to_string());
                    }
                }
            }
            (base.trim(), sc)
        }
        None => (trimmed, None),
    };

    // Extract optional `@<type>` suffix.
    let (addr_part, type_hint) = match without_query.rsplit_once('@') {
        Some((base, hint)) if !hint.trim().is_empty() => {
            (base.trim(), Some(hint.trim().to_ascii_lowercase()))
        }
        _ => (without_query, None),
    };

    // 1. Explicit symbolic prefix: `sym:<path>`
    if let Some(rest) = addr_part
        .strip_prefix("sym:")
        .or_else(|| addr_part.strip_prefix("SYM:"))
    {
        let sym = normalize_symbol_path(rest);
        if sym.is_empty() {
            return Err(DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: "symbolic node_id `sym:` must not be empty".to_string(),
            });
        }
        return Ok(S7NodeAddress {
            target: S7TargetRef::Symbolic(sym),
            item: None,
            type_hint,
            scan_class,
        });
    }

    // 2. Quoted TIA Portal symbolic path: `"DB1"."Field"`
    if addr_part.starts_with('"') {
        let sym = normalize_symbol_path(addr_part);
        if sym.is_empty() {
            return Err(DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: "quoted symbolic node_id must not be empty".to_string(),
            });
        }
        return Ok(S7NodeAddress {
            target: S7TargetRef::Symbolic(sym),
            item: None,
            type_hint,
            scan_class,
        });
    }

    // 3. Explicit `rid:...`
    if addr_part.starts_with("rid:") || addr_part.starts_with("RID:") {
        return parse_rid_lid_address(node_id, addr_part, type_hint, scan_class);
    }

    // 4. Explicit `db:<num>:lid:...` or `db:<num>:bytes:<offset>:<len>`
    if addr_part.starts_with("db:") || addr_part.starts_with("DB:") {
        let parts: Vec<&str> = addr_part.split(':').collect();
        if parts.len() == 4 && parts[2].eq_ignore_ascii_case("lid") {
            let db_num = parse_u16_flex(parts[1]).ok_or_else(|| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("invalid DB number `{}`", parts[1]),
            })?;
            let lids = parse_lid_list(node_id, parts[3])?;
            let item = ItemAddress::for_datablock(db_num, lids);
            return Ok(S7NodeAddress {
                target: S7TargetRef::Direct(item.clone()),
                item: Some(item),
                type_hint,
                scan_class,
            });
        }
        if parts.len() == 5 && parts[2].eq_ignore_ascii_case("bytes") {
            let db_num = parse_u16_flex(parts[1]).ok_or_else(|| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("invalid DB number `{}`", parts[1]),
            })?;
            let offset = parse_u32_flex(parts[3]).ok_or_else(|| DriverError::InvalidNodeId {
                node_id: node_id.to_string(),
                reason: format!("invalid byte offset `{}`", parts[3]),
            })?;
            let len = parse_u32_flex(parts[4])
                .filter(|&n| n > 0)
                .ok_or_else(|| DriverError::InvalidNodeId {
                    node_id: node_id.to_string(),
                    reason: format!("invalid byte length `{}`", parts[4]),
                })?;
            let item = ItemAddress::classic_db(db_num, offset, len);
            return Ok(S7NodeAddress {
                target: S7TargetRef::Direct(item.clone()),
                item: Some(item),
                type_hint,
                scan_class,
            });
        }
        return Err(DriverError::InvalidNodeId {
            node_id: node_id.to_string(),
            reason: "DB variable node_id must use `db:<number>:lid:<u32>[,...]` or `db:<number>:bytes:<offset>:<len>`".to_string(),
        });
    }

    // 5. Raw dot-separated hex access string (`8A0E0001.A` or `52.A`)
    if let Ok(item) = ItemAddress::from_access_string(addr_part) {
        return Ok(S7NodeAddress {
            target: S7TargetRef::Direct(item.clone()),
            item: Some(item),
            type_hint,
            scan_class,
        });
    }

    // 6. Fallback: bare symbolic dot-path containing a dot (e.g. `MotorCtrl.Speed` or `DB1.Axes[0].Pos`)
    if addr_part.contains('.') && !addr_part.contains(':') {
        return Ok(S7NodeAddress {
            target: S7TargetRef::Symbolic(addr_part.to_string()),
            item: None,
            type_hint,
            scan_class,
        });
    }

    Err(DriverError::InvalidNodeId {
        node_id: node_id.to_string(),
        reason: "expected `sym:<path>`, `rid:<u32>:lid:<u32,...>`, `db:<n>:lid:<u32,...>`, `db:<n>:bytes:<off>:<len>`, or hex access string".to_string(),
    })
}

/// Parse a DataBlock container browse node (`db:<block_number>:<name>` or `db:<block_number>`).
pub fn parse_datablock_node_id(node_id: &str) -> Option<(u16, Option<String>)> {
    let trimmed = node_id.trim();
    let rest = trimmed
        .strip_prefix("db:")
        .or_else(|| trimmed.strip_prefix("DB:"))?;
    let parts: Vec<&str> = rest.splitn(2, ':').collect();
    if let Some(second) = parts.get(1) {
        if second.starts_with("lid:")
            || second.starts_with("LID:")
            || second.starts_with("bytes:")
            || second.starts_with("BYTES:")
        {
            return None;
        }
    }
    let db_num = parse_u16_flex(parts[0])?;
    let name = parts
        .get(1)
        .filter(|s| !s.is_empty())
        .map(|s| (*s).to_string());
    Some((db_num, name))
}

/// Parse a controller area browse root (`area:I`, `area:Q`, `area:M`, `area:T`, `area:C`, or `area:IArea`, ...).
/// Returns `(canonical_area_name, access_area_rid, synthetic_type_info_rid)`.
pub fn parse_area_node_id(node_id: &str) -> Option<(&'static str, u32, u32)> {
    let rest = node_id
        .trim()
        .strip_prefix("area:")
        .or_else(|| node_id.trim().strip_prefix("AREA:"))?;
    match rest.trim().to_ascii_uppercase().as_str() {
        "I" | "IAREA" | "INPUTS" => {
            Some(("IArea", ids::NATIVE_OBJECTS_THE_I_AREA_RID, ids::TI_RID_I_AREA))
        }
        "Q" | "QAREA" | "OUTPUTS" => Some((
            "QArea",
            ids::NATIVE_OBJECTS_THE_Q_AREA_RID,
            ids::TI_RID_Q_AREA,
        )),
        "M" | "MAREA" | "MERKER" | "MARKERS" => Some((
            "MArea",
            ids::NATIVE_OBJECTS_THE_M_AREA_RID,
            ids::TI_RID_M_AREA,
        )),
        "T" | "S7TIMERS" | "TIMERS" => Some((
            "S7Timers",
            ids::NATIVE_OBJECTS_THE_S7_TIMERS_RID,
            ids::TI_RID_S7_TIMERS,
        )),
        "C" | "S7COUNTERS" | "COUNTERS" => Some((
            "S7Counters",
            ids::NATIVE_OBJECTS_THE_S7_COUNTERS_RID,
            ids::TI_RID_S7_COUNTERS,
        )),
        _ => None,
    }
}

fn parse_rid_lid_address(
    original: &str,
    addr_part: &str,
    type_hint: Option<String>,
    scan_class: Option<String>,
) -> Result<S7NodeAddress> {
    let parts: Vec<&str> = addr_part.split(':').collect();
    let (rid_str, sub_opt, lid_str) = match parts.as_slice() {
        [_, rid, k_lid, lids] if k_lid.eq_ignore_ascii_case("lid") => (*rid, None, *lids),
        [_, rid, k_sub, sub, k_lid, lids]
            if k_sub.eq_ignore_ascii_case("sub") && k_lid.eq_ignore_ascii_case("lid") =>
        {
            (*rid, Some(*sub), *lids)
        }
        _ => {
            return Err(DriverError::InvalidNodeId {
                node_id: original.to_string(),
                reason: "expected `rid:<u32>:lid:<u32>[,<u32>...]` or `rid:<u32>:sub:<u32>:lid:<u32>[,<u32>...]`".to_string(),
            });
        }
    };

    let access_area = parse_u32_flex(rid_str).ok_or_else(|| DriverError::InvalidNodeId {
        node_id: original.to_string(),
        reason: format!("invalid RID `{rid_str}`"),
    })?;

    let access_sub_area = if let Some(sub_s) = sub_opt {
        parse_u32_flex(sub_s).ok_or_else(|| DriverError::InvalidNodeId {
            node_id: original.to_string(),
            reason: format!("invalid sub-area `{sub_s}`"),
        })?
    } else if access_area >= ids::DB_ACCESS_AREA_BASE {
        ids::DB_VALUE_ACTUAL
    } else if matches!(
        access_area,
        ids::NATIVE_OBJECTS_THE_S7_TIMERS_RID
            | ids::NATIVE_OBJECTS_THE_S7_COUNTERS_RID
            | ids::NATIVE_OBJECTS_THE_I_AREA_RID
            | ids::NATIVE_OBJECTS_THE_Q_AREA_RID
            | ids::NATIVE_OBJECTS_THE_M_AREA_RID
    ) {
        ids::CONTROLLER_AREA_VALUE_ACTUAL
    } else {
        ids::DB_VALUE_ACTUAL
    };

    let lids = parse_lid_list(original, lid_str)?;
    let item = ItemAddress::new(access_area, access_sub_area, lids);
    Ok(S7NodeAddress {
        target: S7TargetRef::Direct(item.clone()),
        item: Some(item),
        type_hint,
        scan_class,
    })
}

fn parse_lid_list(original: &str, raw: &str) -> Result<Vec<u32>> {
    let mut lids = Vec::new();
    for seg in raw.split(',') {
        let s = seg.trim();
        if s.is_empty() {
            continue;
        }
        let v = parse_u32_flex(s).ok_or_else(|| DriverError::InvalidNodeId {
            node_id: original.to_string(),
            reason: format!("invalid LID `{s}`"),
        })?;
        lids.push(v);
    }
    if lids.is_empty() {
        return Err(DriverError::InvalidNodeId {
            node_id: original.to_string(),
            reason: "LID list must contain at least one element".to_string(),
        });
    }
    Ok(lids)
}

fn parse_u32_flex(s: &str) -> Option<u32> {
    let t = s.trim();
    if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        u32::from_str_radix(hex, 16).ok()
    } else {
        t.parse::<u32>().ok()
    }
}

fn parse_u16_flex(s: &str) -> Option<u16> {
    let t = s.trim();
    if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        u16::from_str_radix(hex, 16).ok()
    } else {
        t.parse::<u16>().ok()
    }
}

/// Convert a typed [`S7TagValue`] into `(serde_json::Value, canonical_type_name)`.
pub fn s7_tag_value_to_json(val: &S7TagValue, softdatatype: u8) -> (serde_json::Value, String) {
    let ty = soft_datatype_name(softdatatype).to_string();
    let j = match val {
        S7TagValue::Bool(b) => serde_json::json!(b),
        S7TagValue::Int(i) => {
            if let Ok(n) = i64::try_from(*i) {
                serde_json::json!(n)
            } else if let Ok(u) = u64::try_from(*i) {
                serde_json::json!(u)
            } else {
                serde_json::Value::String(i.to_string())
            }
        }
        S7TagValue::Float(f) => serde_json::json!(f),
        S7TagValue::Char(c) => serde_json::Value::String(c.to_string()),
        S7TagValue::String(s) => serde_json::Value::String(s.clone()),
        S7TagValue::Date(d) => serde_json::Value::String(d.format_iso8601()),
        S7TagValue::DurationNs(ns) => serde_json::json!(ns),
        S7TagValue::TimeOfDayNs(ns) => serde_json::json!(ns),
        S7TagValue::DateTime(dt) => serde_json::Value::String(dt.format_iso8601()),
        S7TagValue::Raw(bytes) => serde_json::json!(bytes),
    };
    (j, ty)
}

/// Convert a JSON value into a typed [`S7TagValue`] guided by the browsed Siemens `softdatatype`.
pub fn json_to_s7_tag_value(
    node_id: &str,
    softdatatype: u8,
    value: &serde_json::Value,
) -> Result<S7TagValue> {
    let err = |reason: &str| DriverError::TypeConversion {
        node_id: node_id.to_string(),
        reason: reason.to_string(),
    };
    match softdatatype {
        sdt::BOOL | sdt::BBOOL => value
            .as_bool()
            .or_else(|| value.as_i64().map(|n| n != 0))
            .map(S7TagValue::Bool)
            .ok_or_else(|| err("expected boolean value")),
        sdt::REAL | sdt::LREAL => value
            .as_f64()
            .map(S7TagValue::Float)
            .ok_or_else(|| err("expected numeric float value")),
        sdt::CHAR | sdt::WCHAR => value
            .as_str()
            .and_then(|s| s.chars().next())
            .map(S7TagValue::Char)
            .ok_or_else(|| err("expected single-character string")),
        sdt::STRING | sdt::WSTRING => value
            .as_str()
            .map(|s| S7TagValue::String(s.to_string()))
            .ok_or_else(|| err("expected string value")),
        sdt::DATE => {
            let s = value
                .as_str()
                .ok_or_else(|| err("expected ISO-8601 date string YYYY-MM-DD"))?;
            let parts: Vec<&str> = s.split('-').collect();
            if parts.len() != 3 {
                return Err(err("expected ISO-8601 date YYYY-MM-DD"));
            }
            let year = parts[0].parse::<i32>().map_err(|_| err("invalid year"))?;
            let month = parts[1].parse::<u8>().map_err(|_| err("invalid month"))?;
            let day = parts[2].parse::<u8>().map_err(|_| err("invalid day"))?;
            Ok(S7TagValue::Date(S7Date { year, month, day }))
        }
        sdt::TIME | sdt::LTIME | sdt::S5TIME => as_i64_strict(value)
            .map(S7TagValue::DurationNs)
            .ok_or_else(|| err("expected integer duration in nanoseconds")),
        sdt::TIMEOFDAY | sdt::LTOD => as_u64_strict(value)
            .map(S7TagValue::TimeOfDayNs)
            .ok_or_else(|| err("expected unsigned integer time-of-day in nanoseconds")),
        sdt::DATEANDTIME | sdt::LDT | sdt::DTL => {
            if let Some(ns) = as_i64_strict(value) {
                Ok(S7TagValue::DateTime(S7DateTime::from_unix_nanos(ns)))
            } else if let Some(s) = value.as_str() {
                parse_iso_datetime(s).ok_or_else(|| {
                    err("expected ISO-8601 datetime `YYYY-MM-DDTHH:MM:SS[.nnnnnnnnn]` or Unix ns")
                })
            } else {
                Err(err("expected ISO-8601 datetime string or Unix ns integer"))
            }
        }
        _ => {
            if let Some(i) = as_i64_strict(value) {
                Ok(S7TagValue::Int(i128::from(i)))
            } else if let Some(u) = as_u64_strict(value) {
                Ok(S7TagValue::Int(i128::from(u)))
            } else if let Some(arr) = value.as_array() {
                let bytes: std::result::Result<Vec<u8>, _> = arr
                    .iter()
                    .map(|v| {
                        v.as_u64()
                            .and_then(|n| u8::try_from(n).ok())
                            .ok_or_else(|| err("expected byte array 0..=255"))
                    })
                    .collect();
                Ok(S7TagValue::Raw(bytes?))
            } else {
                Err(err("unsupported JSON value for S7 symbolic tag"))
            }
        }
    }
}

fn parse_iso_datetime(s: &str) -> Option<S7TagValue> {
    let trimmed = s.trim().trim_end_matches('Z');
    let (date_part, time_part) = trimmed.split_once('T').or_else(|| trimmed.split_once(' '))?;
    let dp: Vec<&str> = date_part.split('-').collect();
    if dp.len() != 3 {
        return None;
    }
    let (hms, frac) = match time_part.split_once('.') {
        Some((t, f)) => (t, Some(f)),
        None => (time_part, None),
    };
    let tp: Vec<&str> = hms.split(':').collect();
    if tp.len() != 3 {
        return None;
    }
    let nanosecond = match frac {
        Some(f) if !f.is_empty() && f.len() <= 9 => {
            let mut padded = f.to_string();
            while padded.len() < 9 {
                padded.push('0');
            }
            padded.parse::<u32>().ok()?
        }
        None => 0,
        _ => return None,
    };
    Some(S7TagValue::DateTime(S7DateTime {
        year: dp[0].parse().ok()?,
        month: dp[1].parse().ok()?,
        day: dp[2].parse().ok()?,
        hour: tp[0].parse().ok()?,
        minute: tp[1].parse().ok()?,
        second: tp[2].parse().ok()?,
        nanosecond,
    }))
}

/// Convert an S7CommPlus [`PValue`] into `(serde_json::Value, canonical_type_name)`.
pub fn pvalue_to_json(val: &PValue) -> (serde_json::Value, &'static str) {
    match val {
        PValue::Null => (serde_json::Value::Null, "Null"),
        PValue::Bool(b) => (serde_json::json!(b), "Bool"),
        PValue::USInt(v) => (serde_json::json!(v), "USInt"),
        PValue::UInt(v) => (serde_json::json!(v), "UInt"),
        PValue::UDInt(v) => (serde_json::json!(v), "UDInt"),
        PValue::ULInt(v) => (serde_json::json!(v), "ULInt"),
        PValue::SInt(v) => (serde_json::json!(v), "SInt"),
        PValue::Int(v) => (serde_json::json!(v), "Int"),
        PValue::DInt(v) => (serde_json::json!(v), "DInt"),
        PValue::LInt(v) => (serde_json::json!(v), "LInt"),
        PValue::Byte(v) => (serde_json::json!(v), "Byte"),
        PValue::Word(v) => (serde_json::json!(v), "Word"),
        PValue::DWord(v) => (serde_json::json!(v), "DWord"),
        PValue::LWord(v) => (serde_json::json!(v), "LWord"),
        PValue::Real(v) => (serde_json::json!(v), "Real"),
        PValue::LReal(v) => (serde_json::json!(v), "LReal"),
        PValue::Timestamp(v) => (serde_json::json!(v), "Timestamp"),
        PValue::Timespan(v) => (serde_json::json!(v), "Timespan"),
        PValue::Rid(v) => (serde_json::json!(v), "Rid"),
        PValue::Aid(v) => (serde_json::json!(v), "Aid"),
        PValue::Blob(b) => (serde_json::json!(b.data), "Blob"),
        PValue::WString(s) => (serde_json::Value::String(s.clone()), "WString"),
        PValue::S7String(s) => (serde_json::Value::String(s.clone()), "String"),
        PValue::Struct { value, .. } => {
            let mut map = serde_json::Map::new();
            for (k, field_val) in &value.fields {
                let (jv, _) = pvalue_to_json(field_val);
                map.insert(k.to_string(), jv);
            }
            (serde_json::Value::Object(map), "Struct")
        }
        PValue::BoolArray { values, .. } => (serde_json::json!(values), "Bool[]"),
        PValue::USIntArray { values, .. } => (serde_json::json!(values), "USInt[]"),
        PValue::UIntArray { values, .. } => (serde_json::json!(values), "UInt[]"),
        PValue::UDIntArray { values, .. } => (serde_json::json!(values), "UDInt[]"),
        PValue::ULIntArray { values, .. } => (serde_json::json!(values), "ULInt[]"),
        PValue::SIntArray { values, .. } => (serde_json::json!(values), "SInt[]"),
        PValue::IntArray { values, .. } => (serde_json::json!(values), "Int[]"),
        PValue::DIntArray { values, .. } => (serde_json::json!(values), "DInt[]"),
        PValue::LIntArray { values, .. } => (serde_json::json!(values), "LInt[]"),
        PValue::ByteArray { values, .. } => (serde_json::json!(values), "Byte[]"),
        PValue::WordArray { values, .. } => (serde_json::json!(values), "Word[]"),
        PValue::DWordArray { values, .. } => (serde_json::json!(values), "DWord[]"),
        PValue::LWordArray { values, .. } => (serde_json::json!(values), "LWord[]"),
        PValue::RealArray { values, .. } => (serde_json::json!(values), "Real[]"),
        PValue::LRealArray { values, .. } => (serde_json::json!(values), "LReal[]"),
        PValue::TimestampArray { values, .. } => (serde_json::json!(values), "Timestamp[]"),
        PValue::TimespanArray { values, .. } => (serde_json::json!(values), "Timespan[]"),
        PValue::RidArray { values, .. } => (serde_json::json!(values), "Rid[]"),
        PValue::AidArray { values, .. } => (serde_json::json!(values), "Aid[]"),
        PValue::BlobArray { values, .. } => {
            let arr: Vec<serde_json::Value> =
                values.iter().map(|b| serde_json::json!(b.data)).collect();
            (serde_json::Value::Array(arr), "Blob[]")
        }
        PValue::WStringArray { values, .. } => (serde_json::json!(values), "WString[]"),
        PValue::DIntSparseArray(pairs) => {
            let map: serde_json::Map<String, serde_json::Value> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), serde_json::json!(v)))
                .collect();
            (serde_json::Value::Object(map), "DIntSparseArray")
        }
        PValue::UDIntSparseArray(pairs) => {
            let map: serde_json::Map<String, serde_json::Value> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), serde_json::json!(v)))
                .collect();
            (serde_json::Value::Object(map), "UDIntSparseArray")
        }
        PValue::BlobSparseArray(pairs) => {
            let map: serde_json::Map<String, serde_json::Value> = pairs
                .iter()
                .map(|(k, b)| (k.to_string(), serde_json::json!(b.data)))
                .collect();
            (serde_json::Value::Object(map), "BlobSparseArray")
        }
        PValue::WStringSparseArray(pairs) => {
            let map: serde_json::Map<String, serde_json::Value> = pairs
                .iter()
                .map(|(k, s)| (k.to_string(), serde_json::Value::String(s.clone())))
                .collect();
            (serde_json::Value::Object(map), "WStringSparseArray")
        }
    }
}

/// Convert an S7CommPlus [`PValue`] into a core [`TagValue`].
pub fn pvalue_to_tag_value(val: &PValue) -> TagValue {
    match val {
        PValue::Null => TagValue::Null,
        PValue::Bool(b) => TagValue::Bool(*b),
        PValue::USInt(v) | PValue::Byte(v) => TagValue::I32(i32::from(*v)),
        PValue::UInt(v) | PValue::Word(v) => TagValue::I32(i32::from(*v)),
        PValue::SInt(v) => TagValue::I32(i32::from(*v)),
        PValue::Int(v) => TagValue::I32(i32::from(*v)),
        PValue::DInt(v) => TagValue::I32(*v),
        PValue::UDInt(v) | PValue::DWord(v) | PValue::Rid(v) | PValue::Aid(v) => {
            if let Ok(i) = i32::try_from(*v) {
                TagValue::I32(i)
            } else {
                TagValue::I64(i64::from(*v))
            }
        }
        PValue::LInt(v) | PValue::Timespan(v) => TagValue::I64(*v),
        PValue::ULInt(v) | PValue::LWord(v) | PValue::Timestamp(v) => TagValue::I64(*v as i64),
        PValue::Real(v) => TagValue::F32(*v),
        PValue::LReal(v) => TagValue::F64(*v),
        PValue::WString(s) | PValue::S7String(s) => TagValue::Str(Arc::from(s.as_str())),
        other => {
            let (jv, _) = pvalue_to_json(other);
            TagValue::Str(Arc::from(jv.to_string()))
        }
    }
}

/// Convert a [`serde_json::Value`] into a strongly-typed S7CommPlus [`PValue`].
pub fn json_to_pvalue(
    node_id: &str,
    value: &serde_json::Value,
    type_hint: Option<&str>,
) -> Result<PValue> {
    let err = |reason: &str| DriverError::TypeConversion {
        node_id: node_id.to_string(),
        reason: reason.to_string(),
    };

    if let Some(hint) = type_hint {
        let h = hint.to_ascii_lowercase();
        return match h.as_str() {
            "bool" | "boolean" => value
                .as_bool()
                .or_else(|| value.as_i64().map(|n| n != 0))
                .map(PValue::Bool)
                .ok_or_else(|| err("expected boolean value")),
            "usint" => as_u64_strict(value)
                .and_then(|v| u8::try_from(v).ok())
                .map(PValue::USInt)
                .ok_or_else(|| err("expected USInt (0..=255)")),
            "byte" => as_u64_strict(value)
                .and_then(|v| u8::try_from(v).ok())
                .map(PValue::Byte)
                .ok_or_else(|| err("expected Byte (0..=255)")),
            "sint" => as_i64_strict(value)
                .and_then(|v| i8::try_from(v).ok())
                .map(PValue::SInt)
                .ok_or_else(|| err("expected SInt (-128..=127)")),
            "int" | "i16" => as_i64_strict(value)
                .and_then(|v| i16::try_from(v).ok())
                .map(PValue::Int)
                .ok_or_else(|| err("expected Int (i16)")),
            "uint" | "u16" => as_u64_strict(value)
                .and_then(|v| u16::try_from(v).ok())
                .map(PValue::UInt)
                .ok_or_else(|| err("expected UInt (u16)")),
            "word" => as_u64_strict(value)
                .and_then(|v| u16::try_from(v).ok())
                .map(PValue::Word)
                .ok_or_else(|| err("expected Word (u16)")),
            "dint" | "i32" | "int32" => as_i64_strict(value)
                .and_then(|v| i32::try_from(v).ok())
                .map(PValue::DInt)
                .ok_or_else(|| err("expected DInt (i32)")),
            "udint" | "u32" | "uint32" => as_u64_strict(value)
                .and_then(|v| u32::try_from(v).ok())
                .map(PValue::UDInt)
                .ok_or_else(|| err("expected UDInt (u32)")),
            "dword" => as_u64_strict(value)
                .and_then(|v| u32::try_from(v).ok())
                .map(PValue::DWord)
                .ok_or_else(|| err("expected DWord (u32)")),
            "lint" | "i64" | "int64" => as_i64_strict(value)
                .map(PValue::LInt)
                .ok_or_else(|| err("expected LInt (i64)")),
            "ulint" | "u64" | "uint64" => as_u64_strict(value)
                .map(PValue::ULInt)
                .ok_or_else(|| err("expected ULInt (u64)")),
            "lword" => as_u64_strict(value)
                .map(PValue::LWord)
                .ok_or_else(|| err("expected LWord (u64)")),
            "real" | "f32" | "float" => value
                .as_f64()
                .map(|v| PValue::Real(v as f32))
                .ok_or_else(|| err("expected Real (f32)")),
            "lreal" | "f64" | "double" => value
                .as_f64()
                .map(PValue::LReal)
                .ok_or_else(|| err("expected LReal (f64)")),
            "wstring" | "string" | "str" => value
                .as_str()
                .map(|s| PValue::WString(s.to_string()))
                .ok_or_else(|| err("expected WString")),
            "s7string" => value
                .as_str()
                .map(|s| PValue::S7String(s.to_string()))
                .ok_or_else(|| err("expected S7String")),
            other => Err(DriverError::TypeConversion {
                node_id: node_id.to_string(),
                reason: format!("unsupported S7 type hint `{other}`"),
            }),
        };
    }

    match value {
        serde_json::Value::Null => Ok(PValue::Null),
        serde_json::Value::Bool(b) => Ok(PValue::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(d) = i32::try_from(i) {
                    Ok(PValue::DInt(d))
                } else {
                    Ok(PValue::LInt(i))
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(ud) = u32::try_from(u) {
                    Ok(PValue::UDInt(ud))
                } else {
                    Ok(PValue::ULInt(u))
                }
            } else if let Some(f) = n.as_f64() {
                Ok(PValue::LReal(f))
            } else {
                Err(err("unrepresentable JSON number"))
            }
        }
        serde_json::Value::String(s) => Ok(PValue::WString(s.clone())),
        _ => Err(err(
            "complex JSON objects/arrays require an explicit S7 type hint",
        )),
    }
}

/// Convert a core [`TagValue`] to an S7CommPlus [`PValue`].
pub fn tag_value_to_pvalue(value: &TagValue) -> PValue {
    match value {
        TagValue::Null => PValue::Null,
        TagValue::Bool(b) => PValue::Bool(*b),
        TagValue::I32(v) => PValue::DInt(*v),
        TagValue::I64(v) => PValue::LInt(*v),
        TagValue::F32(v) => PValue::Real(*v),
        TagValue::F64(v) => PValue::LReal(*v),
        TagValue::Str(s) => PValue::WString(s.to_string()),
    }
}

fn as_i64_strict(v: &serde_json::Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
}

fn as_u64_strict(v: &serde_json::Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|i| u64::try_from(i).ok()))
}

/// Split a slice of items into non-empty chunks bounded by `max_per_request` (minimum 1).
pub fn chunk_by_limit<T>(items: &[T], max_per_request: usize) -> Vec<&[T]> {
    if items.is_empty() {
        return Vec::new();
    }
    let chunk_size = max_per_request.max(1);
    items.chunks(chunk_size).collect()
}

/// Partition subscribed `node_ids` into scan-class polling buckets.
pub fn partition_by_scan_class(
    node_ids: &[String],
    scan_classes: &[ScanClassConfig],
    default_interval_ms: u64,
) -> Vec<ScanClassBucket> {
    if node_ids.is_empty() {
        return Vec::new();
    }

    let fallback_interval = default_interval_ms.max(10);

    let (default_bucket_name, default_bucket_mode) = scan_classes
        .iter()
        .find(|sc| u64::from(sc.interval_ms) == fallback_interval)
        .map(|sc| (sc.name.clone(), Some(sc.mode.clone())))
        .unwrap_or_else(|| ("default".to_string(), None));

    let mut buckets: BTreeMap<(u64, String), (Option<String>, Vec<String>)> = BTreeMap::new();

    for node_id in node_ids {
        let requested_class = parse_s7_node_id(node_id)
            .ok()
            .and_then(|parsed| parsed.scan_class);

        let (bucket_name, interval_ms, bucket_mode) = if let Some(ref req) = requested_class {
            if let Some(sc) = scan_classes
                .iter()
                .find(|sc| sc.name.eq_ignore_ascii_case(req))
            {
                (
                    sc.name.clone(),
                    u64::from(sc.interval_ms).max(10),
                    Some(sc.mode.clone()),
                )
            } else {
                (
                    default_bucket_name.clone(),
                    fallback_interval,
                    default_bucket_mode.clone(),
                )
            }
        } else {
            (
                default_bucket_name.clone(),
                fallback_interval,
                default_bucket_mode.clone(),
            )
        };

        buckets
            .entry((interval_ms, bucket_name))
            .or_insert_with(|| (bucket_mode, Vec::new()))
            .1
            .push(node_id.clone());
    }

    buckets
        .into_iter()
        .map(|((interval_ms, name), (mode, nodes))| ScanClassBucket {
            name,
            interval_ms,
            mode,
            node_ids: nodes,
        })
        .collect()
}

/// Map Siemens S7CommPlus `soft_datatype` byte to a canonical human-readable Siemens type name.
pub fn soft_datatype_name(soft_datatype: u8) -> &'static str {
    s7commplus_rs::softdatatype_name(soft_datatype)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::default_scan_classes;

    #[test]
    fn parses_rid_lid_db_symbolic_and_classic_bytes_node_ids() {
        let a = parse_s7_node_id("rid:0x8A0E0001:lid:10,20,30@real?scan=fast").unwrap();
        let a_item = a.item.unwrap();
        assert_eq!(a_item.access_area, 0x8A0E_0001);
        assert_eq!(a_item.access_sub_area, ids::DB_VALUE_ACTUAL);
        assert_eq!(a_item.lids, vec![10, 20, 30]);
        assert_eq!(a.type_hint.as_deref(), Some("real"));
        assert_eq!(a.scan_class.as_deref(), Some("fast"));

        let c = parse_s7_node_id("db:100:lid:1,2@dint").unwrap();
        let c_item = c.item.unwrap();
        assert_eq!(c_item.access_area, 0x8A0E_0064);
        assert_eq!(c_item.lids, vec![1, 2]);

        let raw = parse_s7_node_id("db:10:bytes:4:16").unwrap();
        let raw_item = raw.item.unwrap();
        assert_eq!(raw_item.access_area, 0x8A0E_000A);
        assert_eq!(raw_item.lids, vec![3, 4, 16]);

        let d = parse_s7_node_id("8A0E0001.A.2").unwrap();
        let d_item = d.item.unwrap();
        assert_eq!(d_item.access_area, 0x8A0E_0001);
        assert_eq!(d_item.lids, vec![0x0A, 0x02]);

        let sym1 = parse_s7_node_id("sym:DB1_Demo.Motor.Speed?scan=fast").unwrap();
        assert_eq!(
            sym1.target,
            S7TargetRef::Symbolic("DB1_Demo.Motor.Speed".to_string())
        );
        assert_eq!(sym1.scan_class.as_deref(), Some("fast"));

        let sym2 = parse_s7_node_id("\"DB1_Demo\".\"Axes\"[0].\"Torque\"").unwrap();
        assert_eq!(
            sym2.target,
            S7TargetRef::Symbolic("DB1_Demo.Axes[0].Torque".to_string())
        );

        let sym3 = parse_s7_node_id("MotorCtrl.Label").unwrap();
        assert_eq!(
            sym3.target,
            S7TargetRef::Symbolic("MotorCtrl.Label".to_string())
        );

        assert!(parse_s7_node_id("rid:123:lid:").is_err());
        assert!(parse_s7_node_id("db:1:ProcessData").is_err());
        assert_eq!(
            parse_datablock_node_id("db:1:ProcessData"),
            Some((1, Some("ProcessData".to_string())))
        );
        assert_eq!(
            parse_area_node_id("area:M"),
            Some(("MArea", ids::NATIVE_OBJECTS_THE_M_AREA_RID, ids::TI_RID_M_AREA))
        );
    }

    #[test]
    fn pvalue_json_and_tag_value_roundtrip() {
        let cases = vec![
            (PValue::Bool(true), Some("bool"), serde_json::json!(true), "Bool"),
            (PValue::Int(-120), Some("int"), serde_json::json!(-120), "Int"),
            (PValue::DInt(42_000), Some("dint"), serde_json::json!(42_000), "DInt"),
            (PValue::UDInt(99_000), Some("udint"), serde_json::json!(99_000), "UDInt"),
            (PValue::Real(12.5), Some("real"), serde_json::json!(12.5), "Real"),
            (PValue::LReal(98.765), Some("lreal"), serde_json::json!(98.765), "LReal"),
            (
                PValue::WString("WELD_OK".into()),
                Some("wstring"),
                serde_json::json!("WELD_OK"),
                "WString",
            ),
        ];

        for (pval, hint, expected_json, expected_type) in cases {
            let (j, ty) = pvalue_to_json(&pval);
            assert_eq!(ty, expected_type);
            assert_eq!(j, expected_json);

            let back = json_to_pvalue("test", &j, hint).unwrap();
            assert_eq!(back, pval);
        }

        assert_eq!(soft_datatype_name(sdt::REAL), "REAL");
        assert_eq!(soft_datatype_name(sdt::DTL), "DTL");
        assert_eq!(soft_datatype_name(sdt::WSTRING), "WSTRING");

        // Symbolic DATE / DateTime JSON conversion
        let dt_val = json_to_s7_tag_value(
            "sym:DB1.Ts",
            sdt::LDT,
            &serde_json::json!("2026-12-19T10:20:30.123000000"),
        )
        .unwrap();
        let (j_dt, ty_dt) = s7_tag_value_to_json(&dt_val, sdt::LDT);
        assert_eq!(ty_dt, "LDT");
        assert_eq!(j_dt, serde_json::json!("2026-12-19T10:20:30.123000000"));
    }

    #[test]
    fn partitions_nodes_into_scan_class_buckets() {
        let classes = default_scan_classes();
        let nodes = vec![
            "sym:Motor.Speed?scan=fast".to_string(),
            "db:1:lid:2?scan=fast".to_string(),
            "db:1:lid:3?scan=slow".to_string(),
            "db:1:lid:4".to_string(),
            "db:1:lid:5?scan=unknown".to_string(),
        ];

        let buckets = partition_by_scan_class(&nodes, &classes, 500);
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0].name, "fast");
        assert_eq!(buckets[0].interval_ms, 100);
        assert_eq!(buckets[0].node_ids.len(), 2);
    }

    #[test]
    fn chunks_addresses_by_tags_per_read_max() {
        let addrs: Vec<u32> = (1..=45).collect();
        let chunks = chunk_by_limit(&addrs, 20);
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].len(), 20);
        assert_eq!(chunks[2].len(), 5);
    }
}
