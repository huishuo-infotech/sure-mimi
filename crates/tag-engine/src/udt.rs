//! UDT (User-Defined Type) template expansion into flat UNS tag definitions.

use crate::{ExpressionEngine, TagEngine, TagEngineError, TagRegistration};
use rustc_hash::{FxHashMap, FxHashSet};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use suremimi_core_types::{
    DataType, ProjectConfig, Quality, TagDefinition, TagId, TagOverride, TagValue, UdtDefinition,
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
    // Unified Equipment Ontology (`ontology_types`) is the canonical modeling source of truth;
    // legacy programmatic `udts` remain supported as a fallback when not already defined by ontology.
    let mut compiled_map: FxHashMap<String, UdtDefinition> = FxHashMap::default();
    for u in &project.udts {
        compiled_map.insert(u.name.clone(), u.clone());
    }
    for ot in &project.ontology_types {
        let compiled = ot.into_udt_definition();
        compiled_map.insert(compiled.name.clone(), compiled);
    }

    let mut seen_paths: FxHashSet<String> = FxHashSet::default();
    let mut out = Vec::with_capacity(
        project.tags.len() + project.udt_instances.len().saturating_mul(8),
    );

    for inst in &project.udt_instances {
        let udt = compiled_map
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

            // Precedence: member > instance > UDT definition
            let history_target = member
                .history_target
                .clone()
                .or_else(|| inst.history_target.clone())
                .or_else(|| udt.history_target.clone());

            let history_group = member
                .history_group
                .clone()
                .or_else(|| inst.history_group.clone())
                .or_else(|| udt.history_group.clone());

            let mut merged_policy = suremimi_core_types::HistoryPolicyOverride::default();
            if let Some(p) = &udt.history_policy {
                merged_policy.merge_from(p);
            }
            if let Some(p) = &inst.history_policy {
                merged_policy.merge_from(p);
            }
            if let Some(p) = &member.history_policy {
                merged_policy.merge_from(p);
            }
            let history_policy = if merged_policy.is_empty() {
                None
            } else {
                Some(merged_policy)
            };

            let mut history_tags = BTreeMap::new();
            for (k, v) in &udt.history_tags {
                history_tags.insert(k.clone(), substitute_template(v, &inst.parameters));
            }
            for (k, v) in &inst.history_tags {
                history_tags.insert(k.clone(), substitute_template(v, &inst.parameters));
            }
            for (k, v) in &member.history_tags {
                history_tags.insert(k.clone(), substitute_template(v, &inst.parameters));
            }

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
                history_target,
                history_tags,
                history_group,
                history_policy,
                entity_path: Some(base.to_string()),
                member_name: Some(member.name.clone()),
                udt_name: Some(udt.name.clone()),
                initial_value: member.initial_value.clone(),
            });
        }
    }

    for tag in &project.tags {
        if !seen_paths.insert(tag.path.clone()) {
            return Err(TagEngineError::DuplicatePath(tag.path.clone()));
        }
        out.push(tag.clone());
    }

    if !project.tag_overrides.is_empty() {
        for tag in &mut out {
            if let Some(ov) = project.tag_overrides.get(&tag.path) {
                apply_tag_override(tag, ov);
            }
        }
    }

    Ok(out)
}

fn apply_tag_override(tag: &mut TagDefinition, ov: &TagOverride) {
    if ov.device.is_some() {
        tag.device = ov.device.clone();
    }
    if ov.source_address.is_some() {
        tag.source_address = ov.source_address.clone();
    }
    if let Some(sc) = &ov.scan_class {
        tag.scan_class = sc.clone();
    }
    if let Some(dm) = ov.deadband_mode {
        tag.deadband_mode = dm;
    }
    if let Some(dv) = ov.deadband_value {
        tag.deadband_value = dv;
    }
    if let Some(w) = ov.writable {
        tag.writable = w;
    }
    if let Some(he) = ov.history_enabled {
        tag.history_enabled = he;
    }
    if ov.history_target.is_some() {
        tag.history_target = ov.history_target.clone();
    }
    for (k, v) in &ov.history_tags {
        tag.history_tags.insert(k.clone(), v.clone());
    }
    if ov.history_group.is_some() {
        tag.history_group = ov.history_group.clone();
    }
    if let Some(ov_pol) = &ov.history_policy {
        let pol = tag.history_policy.get_or_insert_with(Default::default);
        pol.merge_from(ov_pol);
    }
    if ov.initial_value.is_some() {
        tag.initial_value = ov.initial_value.clone();
    }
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
            history_target: Some("st_weld_robot".into()),
            history_tags: BTreeMap::from([("cell".into(), "DB{{db}}".into())]),
            history_group: None,
            history_policy: None,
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
                    history_target: None,
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    initial_value: None,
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
                    history_target: Some("st_discrete".into()),
                    history_tags: BTreeMap::new(),
                    history_group: None,
                    history_policy: None,
                    initial_value: None,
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
            history_target: None,
            history_tags: BTreeMap::from([("line".into(), "L1".into())]),
            history_group: None,
            history_policy: None,
        });

        let tags = expand_project_tags(&project).unwrap();
        assert_eq!(tags.len(), 2);
        assert_eq!(tags[0].path, "Plant/Weld/Line01/Rob01/Current");
        assert_eq!(
            tags[0].source_address.as_deref(),
            Some("\"DB_101\".WeldCurrent")
        );
        assert_eq!(tags[0].history_target.as_deref(), Some("st_weld_robot"));
        assert_eq!(tags[0].entity_path.as_deref(), Some("Plant/Weld/Line01/Rob01"));
        assert_eq!(tags[0].member_name.as_deref(), Some("Current"));
        assert_eq!(tags[0].udt_name.as_deref(), Some("WeldRobot"));
        assert_eq!(tags[0].history_tags.get("cell").map(String::as_str), Some("DB101"));
        assert_eq!(tags[0].history_tags.get("line").map(String::as_str), Some("L1"));
        assert_eq!(tags[1].history_target.as_deref(), Some("st_discrete"));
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
            history_target: None,
            history_tags: BTreeMap::new(),
            history_group: None,
            history_policy: None,
            entity_path: None,
            member_name: None,
            udt_name: None,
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
            history_target: None,
            history_tags: BTreeMap::new(),
            history_group: None,
            history_policy: None,
            entity_path: None,
            member_name: None,
            udt_name: None,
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
            history_target: None,
            history_tags: BTreeMap::new(),
            history_group: None,
            history_policy: None,
            entity_path: None,
            member_name: None,
            udt_name: None,
            initial_value: None,
        });
        assert!(matches!(
            load_project_into_engine(&bad, &TagEngine::new()),
            Err(TagEngineError::ExpressionCompile { .. })
        ));
    }
}
