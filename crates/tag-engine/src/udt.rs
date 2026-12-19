//! UDT (User-Defined Type) template expansion into flat UNS tag definitions.

use crate::{ExpressionEngine, TagEngine, TagEngineError, TagRegistration};
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use suremimi_core_types::{
    DataType, ProjectConfig, Quality, TagDefinition, TagId, TagValue, UdtDefinition,
};

fn current_epoch_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn coerce_initial_value(val: &TagValue, target: DataType) -> TagValue {
    match (target, val) {
        (_, TagValue::Null) | (DataType::Null, _) => TagValue::Null,
        (DataType::Bool, TagValue::Bool(b)) => TagValue::Bool(*b),
        (DataType::Bool, TagValue::I32(v)) => TagValue::Bool(*v != 0),
        (DataType::Bool, TagValue::I64(v)) => TagValue::Bool(*v != 0),
        (DataType::Bool, TagValue::F32(v)) => TagValue::Bool(*v != 0.0),
        (DataType::Bool, TagValue::F64(v)) => TagValue::Bool(*v != 0.0),
        (DataType::I32, TagValue::I32(v)) => TagValue::I32(*v),
        (DataType::I32, TagValue::I64(v)) => TagValue::I32(*v as i32),
        (DataType::I32, TagValue::F32(v)) => TagValue::I32(*v as i32),
        (DataType::I32, TagValue::F64(v)) => TagValue::I32(*v as i32),
        (DataType::I32, TagValue::Bool(b)) => TagValue::I32(i32::from(*b)),
        (DataType::I64, TagValue::I64(v)) => TagValue::I64(*v),
        (DataType::I64, TagValue::I32(v)) => TagValue::I64(i64::from(*v)),
        (DataType::I64, TagValue::F32(v)) => TagValue::I64(*v as i64),
        (DataType::I64, TagValue::F64(v)) => TagValue::I64(*v as i64),
        (DataType::I64, TagValue::Bool(b)) => TagValue::I64(i64::from(*b)),
        (DataType::F32, TagValue::F32(v)) => TagValue::F32(*v),
        (DataType::F32, TagValue::F64(v)) => TagValue::F32(*v as f32),
        (DataType::F32, TagValue::I32(v)) => TagValue::F32(*v as f32),
        (DataType::F32, TagValue::I64(v)) => TagValue::F32(*v as f32),
        (DataType::F32, TagValue::Bool(b)) => TagValue::F32(if *b { 1.0 } else { 0.0 }),
        (DataType::F64, TagValue::F64(v)) => TagValue::F64(*v),
        (DataType::F64, TagValue::F32(v)) => TagValue::F64(f64::from(*v)),
        (DataType::F64, TagValue::I32(v)) => TagValue::F64(f64::from(*v)),
        (DataType::F64, TagValue::I64(v)) => TagValue::F64(*v as f64),
        (DataType::F64, TagValue::Bool(b)) => TagValue::F64(if *b { 1.0 } else { 0.0 }),
        (DataType::Str, TagValue::Str(s)) => TagValue::Str(Arc::clone(s)),
        (DataType::Str, other) => TagValue::Str(Arc::from(format!("{other:?}"))),
        (_, other) => other.clone(),
    }
}

fn substitute_template(template: &str, params: &BTreeMap<String, String>) -> String {
    let mut out = template.to_owned();
    for (k, v) in params {
        let needle = format!("{{{{{k}}}}}");
        if out.contains(&needle) {
            out = out.replace(&needle, v);
        }
    }
    out
}

/// Expand all UDT instances and standalone tags in a `ProjectConfig` into concrete `TagDefinition`s.
pub fn expand_project_tags(project: &ProjectConfig) -> Result<Vec<TagDefinition>, TagEngineError> {
    let udt_map: FxHashMap<&str, &UdtDefinition> = project
        .udts
        .iter()
        .map(|u| (u.name.as_str(), u))
        .collect();

    let mut seen_paths: FxHashSet<String> = FxHashSet::default();
    let mut out = Vec::with_capacity(
        project.tags.len() + project.udt_instances.len().saturating_mul(8),
    );

    for inst in &project.udt_instances {
        let udt = udt_map
            .get(inst.udt_name.as_str())
            .ok_or_else(|| TagEngineError::UdtNotFound(inst.udt_name.clone()))?;

        let base = inst.base_path.trim_end_matches('/');
        for member in &udt.members {
            let full_path = format!("{base}/{}", member.name.trim_start_matches('/'));
            if !seen_paths.insert(full_path.clone()) {
                return Err(TagEngineError::DuplicatePath(full_path));
            }
            let source_address = member
                .source_address_template
                .as_deref()
                .map(|tpl| substitute_template(tpl, &inst.parameters));

            let expression = member
                .expression
                .as_deref()
                .map(|tpl| substitute_template(tpl, &inst.parameters));

            out.push(TagDefinition {
                path: full_path,
                data_type: member.data_type,
                unit: member.unit.clone(),
                deadband_mode: member.deadband_mode,
                deadband_value: member.deadband_value,
                scan_class: member.scan_class.clone(),
                device: inst.device.clone(),
                source_address,
                expression,
                writable: member.writable,
                history_enabled: member.history_enabled,
                initial_value: None,
            });
        }
    }

    for tag in &project.tags {
        if !seen_paths.insert(tag.path.clone()) {
            return Err(TagEngineError::DuplicatePath(tag.path.clone()));
        }
        out.push(tag.clone());
    }

    Ok(out)
}

/// Compile a `ProjectConfig`, validate any YAML tag expressions, bulk-register all expanded
/// tags into `TagEngine`, and seed any configured `TagDefinition.initial_value`s.
pub fn load_project_into_engine(
    project: &ProjectConfig,
    engine: &TagEngine,
) -> Result<Vec<TagId>, TagEngineError> {
    let scan_class_ids: FxHashMap<&str, u8> = project
        .scan_classes
        .iter()
        .enumerate()
        .map(|(i, sc)| (sc.name.as_str(), u8::try_from(i).unwrap_or(u8::MAX)))
        .collect();

    let expanded = expand_project_tags(project)?;

    // Validate all non-empty Rhai expressions eagerly so malformed YAML fails fast.
    if expanded
        .iter()
        .any(|t| t.expression.as_deref().is_some_and(|e| !e.trim().is_empty()))
    {
        let expr_engine = ExpressionEngine::new();
        for tag in &expanded {
            if let Some(expr) = tag.expression.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                expr_engine.compile(expr)?;
            }
        }
    }

    let regs: Vec<TagRegistration> = expanded
        .iter()
        .map(|t| TagRegistration {
            path: t.path.clone(),
            data_type: t.data_type,
            deadband_mode: t.deadband_mode,
            deadband_value: t.deadband_value,
            history_enabled: t.history_enabled,
            is_expression: t
                .expression
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
            scan_class_id: *scan_class_ids.get(t.scan_class.as_str()).unwrap_or(&0),
        })
        .collect();

    let ids = engine.register_batch(&regs)?;

    let ts_ns = current_epoch_ns();
    for (tag_def, &tag_id) in expanded.iter().zip(ids.iter()) {
        if let Some(init_val) = &tag_def.initial_value {
            let coerced = coerce_initial_value(init_val, tag_def.data_type);
            engine.write_value(tag_id, &coerced, ts_ns, Quality::GOOD)?;
        }
    }

    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::{DataType, DeadbandMode, UdtInstanceConfig, UdtMember};

    #[test]
    fn expands_udt_instances_with_parameter_substitution() {
        let mut project = ProjectConfig::default();
        project.udts.push(UdtDefinition {
            name: "WeldRobot".into(),
            description: Some("Spot welding robot".into()),
            parameters: vec!["db".into()],
            members: vec![
                UdtMember {
                    name: "Current".into(),
                    data_type: DataType::F64,
                    unit: Some("A".into()),
                    deadband_mode: DeadbandMode::Absolute,
                    deadband_value: 0.2,
                    scan_class: "fast_100ms".into(),
                    source_address_template: Some("\"DB_{{db}}\".WeldCurrent".into()),
                    expression: None,
                    writable: false,
                    history_enabled: true,
                },
                UdtMember {
                    name: "Fault".into(),
                    data_type: DataType::Bool,
                    unit: None,
                    deadband_mode: DeadbandMode::None,
                    deadband_value: 0.0,
                    scan_class: "fast_100ms".into(),
                    source_address_template: Some("\"DB_{{db}}\".Fault".into()),
                    expression: None,
                    writable: false,
                    history_enabled: true,
                },
            ],
        });

        let mut params = BTreeMap::new();
        params.insert("db".into(), "101".into());
        project.udt_instances.push(UdtInstanceConfig {
            base_path: "Plant/Weld/Line01/Rob01".into(),
            udt_name: "WeldRobot".into(),
            device: Some("PLC_WELD_L1".into()),
            parameters: params,
        });

        let tags = expand_project_tags(&project).unwrap();
        assert_eq!(tags.len(), 2);
        assert_eq!(tags[0].path, "Plant/Weld/Line01/Rob01/Current");
        assert_eq!(
            tags[0].source_address.as_deref(),
            Some("\"DB_101\".WeldCurrent")
        );
    }

    #[test]
    fn load_project_applies_initial_values_and_validates_expressions() {
        let mut project = ProjectConfig::default();
        project.tags.push(TagDefinition {
            path: "Plant/Oven/Zone1/TempC".into(),
            data_type: DataType::F64,
            unit: Some("C".into()),
            deadband_mode: DeadbandMode::None,
            deadband_value: 0.0,
            scan_class: "default_1000ms".into(),
            device: None,
            source_address: None,
            expression: None,
            writable: true,
            history_enabled: true,
            initial_value: Some(TagValue::I64(180)),
        });
        project.tags.push(TagDefinition {
            path: "Plant/Oven/Zone1/TempF".into(),
            data_type: DataType::F64,
            unit: Some("F".into()),
            deadband_mode: DeadbandMode::None,
            deadband_value: 0.0,
            scan_class: "default_1000ms".into(),
            device: None,
            source_address: Some("Plant/Oven/Zone1/TempC".into()),
            expression: Some("x * 1.8 + 32.0".into()),
            writable: false,
            history_enabled: true,
            initial_value: None,
        });

        let engine = TagEngine::new();
        let ids = load_project_into_engine(&project, &engine).unwrap();
        assert_eq!(ids.len(), 2);
        assert_eq!(
            engine.read_by_path("Plant/Oven/Zone1/TempC").unwrap().value,
            TagValue::F64(180.0)
        );

        // Malformed expression must fail eagerly
        let mut bad = ProjectConfig::default();
        bad.tags.push(TagDefinition {
            path: "Plant/Bad/Expr".into(),
            data_type: DataType::F64,
            unit: None,
            deadband_mode: DeadbandMode::None,
            deadband_value: 0.0,
            scan_class: "default_1000ms".into(),
            device: None,
            source_address: Some("Plant/Oven/Zone1/TempC".into()),
            expression: Some("x + * )(".into()),
            writable: false,
            history_enabled: false,
            initial_value: None,
        });
        assert!(matches!(
            load_project_into_engine(&bad, &TagEngine::new()),
            Err(TagEngineError::ExpressionCompile { .. })
        ));
    }
}
