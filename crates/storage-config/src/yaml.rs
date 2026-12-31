//! Bidirectional Git-first YAML project loader, `${ENV}` interpolator, multi-profile overlay
//! resolver, exporter, and starter project generator.

use crate::StorageConfigError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use suremimi_core_types::{
    DataType, DeadbandMode, DeviceConfig, DirtyDataAction, DirtyDataPolicyConfig,
    DirtyQualityPolicy, HistorianRuntimeConfig, HistoryDeadbandMode, HistoryGroupConfig,
    HistoryPolicyOverride, HistoryRouteRule, HistoryStorageMode, NarrowValueSchema,
    NodeRuntimeConfig, OntologyObjectTypeConfig, OntologyPropertyConfig, ProfileOverlayConfig,
    ProjectConfig, RuntimeConfig, ScanClassConfig, ServerRuntimeConfig, SuperTableMode,
    TagDefinition, TagOverride, TdengineRuntimeConfig, TdengineSuperTableSpec, UdtDefinition,
    UdtInstanceConfig,
};

#[derive(Serialize, Deserialize)]
struct ProjectManifest {
    name: String,
    #[serde(default = "default_version")]
    version: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default, skip_serializing_if = "RuntimeConfig::is_empty")]
    runtime: RuntimeConfig,
    #[serde(default)]
    scan_classes: Vec<ScanClassConfig>,
}

fn default_version() -> String {
    "0.1.0".to_string()
}

/// Expand `${VAR}`, `${VAR:-default}`, `${VAR:?error}`, and `$$` (literal `$`) placeholders in YAML text
/// using the current process environment.
pub fn interpolate_env_vars(raw: &str) -> Result<String, StorageConfigError> {
    interpolate_env_vars_with(raw, |key| std::env::var(key).ok())
}

/// Testable `${ENV}` placeholder interpolator with a custom variable lookup closure.
///
/// Respects YAML `#` line comments outside quoted strings so documentation comments like
/// `# token: ${SUREMIMI_TOKEN:?required}` are never mistakenly expanded.
pub fn interpolate_env_vars_with<F>(raw: &str, lookup: F) -> Result<String, StorageConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut out = String::with_capacity(raw.len());

    for segment in raw.split_inclusive('\n') {
        let bytes = segment.as_bytes();
        let mut i = 0usize;
        let mut in_single = false;
        let mut in_double = false;

        while i < bytes.len() {
            let b = bytes[i];
            if !in_single && !in_double && b == b'#' {
                let is_comment = i == 0 || bytes[i - 1].is_ascii_whitespace();
                if is_comment {
                    out.push_str(&segment[i..]);
                    break;
                }
            }
            if b == b'\\' && in_double && i + 1 < bytes.len() {
                let ch1 = segment[i..].chars().next().unwrap();
                out.push(ch1);
                i += ch1.len_utf8();
                if i < bytes.len() {
                    let ch2 = segment[i..].chars().next().unwrap();
                    out.push(ch2);
                    i += ch2.len_utf8();
                }
                continue;
            }
            if b == b'\'' && !in_double {
                in_single = !in_single;
                out.push('\'');
                i += 1;
                continue;
            }
            if b == b'"' && !in_single {
                in_double = !in_double;
                out.push('"');
                i += 1;
                continue;
            }

            if b == b'$' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                    out.push('$');
                    i += 2;
                    continue;
                }
                if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                    if let Some(rel_end) = segment[i + 2..].find('}') {
                        let expr = &segment[i + 2..i + 2 + rel_end];
                        let resolved = resolve_placeholder(expr, &lookup)?;
                        out.push_str(&resolved);
                        i = i + 2 + rel_end + 1;
                        continue;
                    }
                }
            }
            let ch = segment[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }

    Ok(out)
}

fn resolve_placeholder<F>(expr: &str, lookup: &F) -> Result<String, StorageConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some((var, default_val)) = expr.split_once(":-") {
        let key = var.trim();
        let val = lookup(key).filter(|v| !v.is_empty());
        return Ok(val.unwrap_or_else(|| default_val.to_string()));
    }
    if let Some((var, err_msg)) = expr.split_once(":?") {
        let key = var.trim();
        let val = lookup(key).filter(|v| !v.is_empty());
        return match val {
            Some(v) => Ok(v),
            None => Err(StorageConfigError::MissingEnvVar {
                var: key.to_string(),
                message: if err_msg.trim().is_empty() {
                    "environment variable is required".to_string()
                } else {
                    err_msg.trim().to_string()
                },
            }),
        };
    }
    let key = expr.trim();
    Ok(lookup(key).unwrap_or_default())
}

/// Discover available profile names in `<dir>/profiles/*.{yaml,yml}` and `<dir>/runtime.<name>.{yaml,yml}`.
pub fn list_profiles(dir: impl AsRef<Path>) -> Vec<String> {
    let dir = dir.as_ref();
    let mut names = Vec::new();

    let profiles_dir = dir.join("profiles");
    if profiles_dir.is_dir() {
        if let Ok(entries) = fs::read_dir(&profiles_dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|ext| matches!(ext, "yaml" | "yml"))
                {
                    if let Some(stem) = p.file_stem().and_then(|s| s.to_str()) {
                        names.push(stem.to_string());
                    }
                }
            }
        }
    }

    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                if let Some(rest) = fname.strip_prefix("runtime.") {
                    if let Some(stem) = rest
                        .strip_suffix(".yaml")
                        .or_else(|| rest.strip_suffix(".yml"))
                    {
                        if !stem.is_empty() && !names.iter().any(|n| n == stem) {
                            names.push(stem.to_string());
                        }
                    }
                }
            }
        }
    }

    names.sort();
    names
}

fn find_profile_file(dir: &Path, profile: &str) -> Option<PathBuf> {
    if profile.is_empty()
        || profile.contains('/')
        || profile.contains('\\')
        || profile.contains("..")
    {
        return None;
    }
    let candidates = [
        dir.join("profiles").join(format!("{profile}.yaml")),
        dir.join("profiles").join(format!("{profile}.yml")),
        dir.join(format!("runtime.{profile}.yaml")),
        dir.join(format!("runtime.{profile}.yml")),
    ];
    candidates.into_iter().find(|p| p.is_file())
}

/// Load a declarative SureMimi project directory (`project.yaml` + optional `runtime.yaml`,
/// `devices.yaml`, `udts.yaml` / `udts/*.yaml`, `instances.yaml` / `instances/*.yaml`,
/// `tags.yaml` / `tags/*.yaml`) with no extra profile overlays.
pub fn load_from_dir(dir: impl AsRef<Path>) -> Result<ProjectConfig, StorageConfigError> {
    load_from_dir_with_profiles(dir, &[])
}

/// Load a declarative SureMimi project directory and layer zero or more named profile overlays
/// (`profiles/<name>.yaml` or `runtime.<name>.yaml`) in order.
///
/// Later profiles override earlier ones across `runtime`, `devices_override`, `instances_override`,
/// `tags_override`, and additive topology sections.
pub fn load_from_dir_with_profiles(
    dir: impl AsRef<Path>,
    profiles: &[String],
) -> Result<ProjectConfig, StorageConfigError> {
    load_from_dir_with_profiles_and_env(dir, profiles, |k| std::env::var(k).ok())
}

fn load_from_dir_with_profiles_and_env<F>(
    dir: impl AsRef<Path>,
    profiles: &[String],
    env_lookup: F,
) -> Result<ProjectConfig, StorageConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let dir = dir.as_ref();
    let manifest_path = dir.join("project.yaml");
    if !manifest_path.exists() {
        return Err(StorageConfigError::MissingProjectFile(
            manifest_path.display().to_string(),
        ));
    }

    let manifest_raw = interpolate_env_vars_with(&fs::read_to_string(&manifest_path)?, &env_lookup)?;
    let manifest: ProjectManifest = serde_yaml::from_str(&manifest_raw)?;

    let mut runtime = manifest.runtime;
    for candidate in [dir.join("runtime.yaml"), dir.join("runtime.yml")] {
        if candidate.is_file() {
            let content = interpolate_env_vars_with(&fs::read_to_string(&candidate)?, &env_lookup)?;
            if !content.trim().is_empty() {
                let file_rt: RuntimeConfig = serde_yaml::from_str(&content)?;
                runtime.merge_from(&file_rt);
            }
        }
    }

    let devices: Vec<DeviceConfig> = load_list_file_and_dir(dir, "devices", &env_lookup)?;
    // Canonical modeling source of truth: unified Equipment Ontology (`ontology/*.ontology.yaml`).
    // Legacy `udts.yaml` is loaded read-only for backward compatibility and elevated into `ontology_types`.
    let mut ontology_types: Vec<OntologyObjectTypeConfig> = load_ontology_types(dir, &env_lookup)?;
    let legacy_udts: Vec<UdtDefinition> = load_list_file_and_dir(dir, "udts", &env_lookup)?;
    for legacy in &legacy_udts {
        if !ontology_types.iter().any(|o| o.id == legacy.name) {
            ontology_types.push(OntologyObjectTypeConfig::from_legacy_udt(legacy));
        }
    }
    ontology_types.sort_by(|a, b| a.id.cmp(&b.id));
    let udts: Vec<UdtDefinition> = ontology_types
        .iter()
        .map(OntologyObjectTypeConfig::into_udt_definition)
        .collect();
    let udt_instances: Vec<UdtInstanceConfig> =
        load_list_file_and_dir(dir, "instances", &env_lookup)?;
    let tags: Vec<TagDefinition> = load_list_file_and_dir(dir, "tags", &env_lookup)?;

    let mut project = ProjectConfig {
        name: manifest.name,
        version: manifest.version,
        description: manifest.description,
        active_profiles: Vec::new(),
        runtime,
        scan_classes: manifest.scan_classes,
        devices,
        udts,
        ontology_types,
        udt_instances,
        tags,
        tag_overrides: BTreeMap::new(),
    };

    // Apply requested profiles in order (deduplicated while preserving first-seen order)
    let mut applied = Vec::new();
    for raw_name in profiles {
        let name = raw_name.trim();
        if name.is_empty() || applied.iter().any(|p: &String| p == name) {
            continue;
        }
        let Some(profile_path) = find_profile_file(dir, name) else {
            let avail = list_profiles(dir);
            return Err(StorageConfigError::ProfileNotFound {
                profile: name.to_string(),
                dir: dir.display().to_string(),
                available: if avail.is_empty() {
                    "none".to_string()
                } else {
                    avail.join(", ")
                },
            });
        };

        let content =
            interpolate_env_vars_with(&fs::read_to_string(&profile_path)?, &env_lookup)?;
        if !content.trim().is_empty() {
            let overlay: ProfileOverlayConfig = serde_yaml::from_str(&content)?;
            apply_profile_overlay(&mut project, &overlay);
        }
        applied.push(name.to_string());
    }
    project.active_profiles = applied;

    Ok(project)
}

fn apply_profile_overlay(project: &mut ProjectConfig, overlay: &ProfileOverlayConfig) {
    let rt = overlay.effective_runtime();
    project.runtime.merge_from(&rt);

    // Upsert additive scan classes
    for sc in &overlay.scan_classes {
        if let Some(existing) = project.scan_classes.iter_mut().find(|x| x.name == sc.name) {
            *existing = sc.clone();
        } else {
            project.scan_classes.push(sc.clone());
        }
    }

    // Upsert additive devices
    for dev in &overlay.devices {
        if let Some(existing) = project.devices.iter_mut().find(|x| x.name == dev.name) {
            *existing = dev.clone();
        } else {
            project.devices.push(dev.clone());
        }
    }

    // Apply partial per-device overrides
    for (dev_name, ov) in &overlay.devices_override {
        if let Some(dev) = project.devices.iter_mut().find(|x| x.name == *dev_name) {
            if let Some(driver) = &ov.driver {
                dev.driver = driver.clone();
            }
            if let Some(endpoint) = &ov.endpoint {
                dev.endpoint = endpoint.clone();
            }
            if let Some(enabled) = ov.enabled {
                dev.enabled = enabled;
            }
            for (k, v) in &ov.params {
                dev.params.insert(k.clone(), v.clone());
            }
        }
    }

    // Upsert additive UDTs
    for udt in &overlay.udts {
        if let Some(existing) = project.udts.iter_mut().find(|x| x.name == udt.name) {
            *existing = udt.clone();
        } else {
            project.udts.push(udt.clone());
        }
    }

    // Upsert additive UDT instances
    for inst in &overlay.udt_instances {
        if let Some(existing) = project
            .udt_instances
            .iter_mut()
            .find(|x| x.base_path == inst.base_path)
        {
            *existing = inst.clone();
        } else {
            project.udt_instances.push(inst.clone());
        }
    }

    // Apply partial per-UDT-instance overrides
    for (base_path, ov) in &overlay.instances_override {
        if let Some(inst) = project
            .udt_instances
            .iter_mut()
            .find(|x| x.base_path == *base_path)
        {
            if ov.device.is_some() {
                inst.device = ov.device.clone();
            }
            for (k, v) in &ov.parameters {
                inst.parameters.insert(k.clone(), v.clone());
            }
            if ov.history_target.is_some() {
                inst.history_target = ov.history_target.clone();
            }
            for (k, v) in &ov.history_tags {
                inst.history_tags.insert(k.clone(), v.clone());
            }
            if ov.history_group.is_some() {
                inst.history_group = ov.history_group.clone();
            }
            if let Some(ov_pol) = &ov.history_policy {
                let pol = inst.history_policy.get_or_insert_with(Default::default);
                pol.merge_from(ov_pol);
            }
        }
    }

    // Upsert additive standalone tags
    for tag in &overlay.tags {
        if let Some(existing) = project.tags.iter_mut().find(|x| x.path == tag.path) {
            *existing = tag.clone();
        } else {
            project.tags.push(tag.clone());
        }
    }

    // Merge partial per-tag overrides (applied to both standalone tags and UDT-expanded tags)
    for (path, ov) in &overlay.tags_override {
        let entry = project.tag_overrides.entry(path.clone()).or_default();
        merge_tag_override(entry, ov);
    }
}

fn merge_tag_override(dst: &mut TagOverride, src: &TagOverride) {
    if src.device.is_some() {
        dst.device = src.device.clone();
    }
    if src.source_address.is_some() {
        dst.source_address = src.source_address.clone();
    }
    if src.scan_class.is_some() {
        dst.scan_class = src.scan_class.clone();
    }
    if src.deadband_mode.is_some() {
        dst.deadband_mode = src.deadband_mode;
    }
    if src.deadband_value.is_some() {
        dst.deadband_value = src.deadband_value;
    }
    if src.writable.is_some() {
        dst.writable = src.writable;
    }
    if src.history_enabled.is_some() {
        dst.history_enabled = src.history_enabled;
    }
    if src.history_target.is_some() {
        dst.history_target = src.history_target.clone();
    }
    for (k, v) in &src.history_tags {
        dst.history_tags.insert(k.clone(), v.clone());
    }
    if src.history_group.is_some() {
        dst.history_group = src.history_group.clone();
    }
    if let Some(src_pol) = &src.history_policy {
        let pol = dst.history_policy.get_or_insert_with(Default::default);
        pol.merge_from(src_pol);
    }
    if src.initial_value.is_some() {
        dst.initial_value = src.initial_value.clone();
    }
}

fn load_ontology_types<F>(
    root: &Path,
    env_lookup: &F,
) -> Result<Vec<OntologyObjectTypeConfig>, StorageConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let mut items = Vec::new();

    // 1. Optional `ontology.yaml` (YAML sequence of ObjectType documents)
    let single_file = root.join("ontology.yaml");
    if single_file.exists() {
        let raw = fs::read_to_string(&single_file)?;
        let content = interpolate_env_vars_with(&raw, env_lookup)?;
        if !content.trim().is_empty() {
            if let Ok(mut list) = serde_yaml::from_str::<Vec<OntologyObjectTypeConfig>>(&content) {
                items.append(&mut list);
            } else {
                let single: OntologyObjectTypeConfig = serde_yaml::from_str(&content)?;
                items.push(single);
            }
        }
    }

    // 2. Optional `ontology/*.ontology.yaml` or `ontology/*.{yaml,yml}` (each file is one ObjectType or list)
    let sub_dir = root.join("ontology");
    if sub_dir.is_dir() {
        let mut entries: Vec<_> = fs::read_dir(&sub_dir)?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.extension()
                    .and_then(|s| s.to_str())
                    .map(|ext| matches!(ext, "yaml" | "yml"))
                    .unwrap_or(false)
            })
            .collect();
        entries.sort();
        for file in entries {
            let raw = fs::read_to_string(&file)?;
            let content = interpolate_env_vars_with(&raw, env_lookup)?;
            if content.trim().is_empty() {
                continue;
            }
            if let Ok(single) = serde_yaml::from_str::<OntologyObjectTypeConfig>(&content) {
                items.push(single);
            } else {
                let mut list: Vec<OntologyObjectTypeConfig> = serde_yaml::from_str(&content)?;
                items.append(&mut list);
            }
        }
    }

    Ok(items)
}

fn load_list_file_and_dir<T, F>(
    root: &Path,
    stem: &str,
    env_lookup: &F,
) -> Result<Vec<T>, StorageConfigError>
where
    T: for<'de> Deserialize<'de>,
    F: Fn(&str) -> Option<String>,
{
    let mut items = Vec::new();

    let single_file = root.join(format!("{stem}.yaml"));
    if single_file.exists() {
        let raw = fs::read_to_string(&single_file)?;
        let content = interpolate_env_vars_with(&raw, env_lookup)?;
        if !content.trim().is_empty() {
            let mut parsed: Vec<T> = serde_yaml::from_str(&content)?;
            items.append(&mut parsed);
        }
    }

    let sub_dir = root.join(stem);
    if sub_dir.is_dir() {
        let mut entries: Vec<_> = fs::read_dir(&sub_dir)?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.extension()
                    .and_then(|s| s.to_str())
                    .map(|ext| matches!(ext, "yaml" | "yml"))
                    .unwrap_or(false)
            })
            .collect();
        entries.sort();
        for file in entries {
            let raw = fs::read_to_string(&file)?;
            let content = interpolate_env_vars_with(&raw, env_lookup)?;
            if !content.trim().is_empty() {
                let mut parsed: Vec<T> = serde_yaml::from_str(&content)?;
                items.append(&mut parsed);
            }
        }
    }

    Ok(items)
}

/// Export a `ProjectConfig` into clean deterministic Git-friendly YAML files.
pub fn export_to_dir(
    config: &ProjectConfig,
    dir: impl AsRef<Path>,
) -> Result<(), StorageConfigError> {
    let dir = dir.as_ref();
    fs::create_dir_all(dir)?;

    let manifest = ProjectManifest {
        name: config.name.clone(),
        version: config.version.clone(),
        description: config.description.clone(),
        runtime: RuntimeConfig::default(),
        scan_classes: config.scan_classes.clone(),
    };
    fs::write(dir.join("project.yaml"), serde_yaml::to_string(&manifest)?)?;

    if !config.runtime.is_empty() {
        fs::write(
            dir.join("runtime.yaml"),
            serde_yaml::to_string(&config.runtime)?,
        )?;
    }

    if !config.devices.is_empty() {
        let mut devices = config.devices.clone();
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        fs::write(dir.join("devices.yaml"), serde_yaml::to_string(&devices)?)?;
    }
    // Export unified Equipment Ontology (`ontology/*.ontology.yaml`) as the single modeling source of truth.
    // Never emit legacy `udts.yaml`; elevate any programmatic `udts` entries cleanly on export.
    let mut export_ontologies: Vec<OntologyObjectTypeConfig> = config.ontology_types.clone();
    for udt in &config.udts {
        if !export_ontologies.iter().any(|o| o.id == udt.name) {
            export_ontologies.push(OntologyObjectTypeConfig::from_legacy_udt(udt));
        }
    }
    export_ontologies.sort_by(|a, b| a.id.cmp(&b.id));
    if !export_ontologies.is_empty() {
        let ont_dir = dir.join("ontology");
        fs::create_dir_all(&ont_dir)?;
        for ot in &export_ontologies {
            fs::write(
                ont_dir.join(format!("{}.ontology.yaml", ot.id)),
                serde_yaml::to_string(ot)?,
            )?;
        }
    }
    if !config.udt_instances.is_empty() {
        let mut instances = config.udt_instances.clone();
        instances.sort_by(|a, b| a.base_path.cmp(&b.base_path));
        fs::write(
            dir.join("instances.yaml"),
            serde_yaml::to_string(&instances)?,
        )?;
    }
    if !config.tags.is_empty() {
        let mut tags = config.tags.clone();
        tags.sort_by(|a, b| a.path.cmp(&b.path));
        fs::write(dir.join("tags.yaml"), serde_yaml::to_string(&tags)?)?;
    }

    Ok(())
}

/// Scaffold a realistic automotive workshop starter project YAML directory (including `runtime.yaml`
/// and multi-profile overlays `profiles/dev.yaml` & `profiles/prod.yaml`).
pub fn write_starter_project(dir: impl AsRef<Path>) -> Result<ProjectConfig, StorageConfigError> {
    let dir = dir.as_ref();
    let mut cfg = ProjectConfig {
        name: "suremimi-demo-workshop".into(),
        description: Some("SureMimi automotive welding & assembly starter project".into()),
        runtime: RuntimeConfig {
        node: NodeRuntimeConfig {
            instance_id: Some("mimi-weld-01".into()),
            display_name: Some("SureMimi Welding Edge Collector".into()),
            site: Some("Plant-A".into()),
            workshop: Some("WeldShop".into()),
        },
        server: ServerRuntimeConfig {
            bind: Some("127.0.0.1:8091".into()),
            wal_dir: Some("./.suremimi-wal".into()),
            read_only: Some(false),
            ..ServerRuntimeConfig::default()
        },
        historian: HistorianRuntimeConfig {
            sink: Some("memory".into()),
            enable_sdt: Some(true),
            default_group: Some("process_onchange".into()),
            groups: vec![
                HistoryGroupConfig {
                    name: "process_onchange".into(),
                    mode: HistoryStorageMode::OnChange,
                    sample_interval_ms: None,
                    min_interval_ms: Some(200),
                    max_gap_ms: Some(60_000),
                    deadband_mode: Some(HistoryDeadbandMode::Sdt),
                    deadband_value: Some(0.15),
                    min_change: Some(0.05),
                    dirty_data: DirtyDataPolicyConfig {
                        reject_non_finite: Some(true),
                        quality_policy: Some(DirtyQualityPolicy::TransitionOnly),
                        sentinel_values: Some(vec![32767.0, -32768.0, 99999.0]),
                        on_violation: Some(DirtyDataAction::Drop),
                        ..DirtyDataPolicyConfig::default()
                    },
                },
                HistoryGroupConfig {
                    name: "energy_1s_group".into(),
                    mode: HistoryStorageMode::Periodic,
                    sample_interval_ms: Some(1_000),
                    min_interval_ms: None,
                    max_gap_ms: Some(60_000),
                    deadband_mode: Some(HistoryDeadbandMode::None),
                    deadband_value: None,
                    min_change: None,
                    dirty_data: DirtyDataPolicyConfig {
                        valid_range: Some([0.0, 50_000.0]),
                        ..DirtyDataPolicyConfig::default()
                    },
                },
            ],
            tdengine: TdengineRuntimeConfig {
                endpoint_url: Some("http://127.0.0.1:6041".into()),
                database: Some("suremimi".into()),
                super_table: Some("st_analog".into()),
                username: Some("root".into()),
                super_tables: vec![
                    TdengineSuperTableSpec {
                        name: "st_analog".into(),
                        database: None,
                        mode: SuperTableMode::Narrow,
                        value_schema: NarrowValueSchema::Numeric,
                        udt_name: None,
                        columns: Vec::new(),
                        align_window_ms: None,
                        carry_forward: None,
                        extra_tags: vec!["workshop".into(), "device".into(), "unit".into()],
                    },
                    TdengineSuperTableSpec {
                        name: "st_discrete".into(),
                        database: None,
                        mode: SuperTableMode::Narrow,
                        value_schema: NarrowValueSchema::Bool,
                        udt_name: None,
                        columns: Vec::new(),
                        align_window_ms: None,
                        carry_forward: None,
                        extra_tags: vec!["workshop".into(), "device".into()],
                    },
                    TdengineSuperTableSpec {
                        name: "st_weld_robot".into(),
                        database: Some("suremimi_weld".into()),
                        mode: SuperTableMode::Wide,
                        value_schema: NarrowValueSchema::Universal,
                        udt_name: Some("WeldRobot".into()),
                        columns: Vec::new(),
                        align_window_ms: Some(1000),
                        carry_forward: Some(true),
                        extra_tags: vec!["workshop".into(), "device".into()],
                    },
                ],
                routing: vec![HistoryRouteRule {
                    match_udt: None,
                    match_path: None,
                    match_data_type: vec![DataType::Bool],
                    target: "st_discrete".into(),
                    extra_tags: BTreeMap::new(),
                }],
                ..TdengineRuntimeConfig::default()
            },
            ..HistorianRuntimeConfig::default()
        },
        ..RuntimeConfig::default()
        },
        ..ProjectConfig::default()
    };

    cfg.devices = vec![
        DeviceConfig {
            name: "PLC_WELD_L1".into(),
            driver: "s7plus".into(),
            endpoint: "10.10.10.101:102".into(),
            enabled: true,
            params: BTreeMap::from([("tls".into(), "auto".into())]),
        },
        DeviceConfig {
            name: "OPCUA_PAINT_01".into(),
            driver: "opcua".into(),
            endpoint: "opc.tcp://10.10.10.120:4840".into(),
            enabled: true,
            params: BTreeMap::from([("security_policy".into(), "Basic256Sha256".into())]),
        },
        DeviceConfig {
            name: "MODBUS_POWER_01".into(),
            driver: "modbus".into(),
            endpoint: "10.10.10.150:502".into(),
            enabled: true,
            params: BTreeMap::from([("unit_id".into(), "1".into())]),
        },
    ];

    let weld_robot_ontology = OntologyObjectTypeConfig {
        api_version: "sureaugen.ontology/v1".into(),
        kind: "ObjectType".into(),
        id: "WeldRobot".into(),
        name: Some("WeldRobot".into()),
        group: Some("Welding".into()),
        description: Some("6-axis automotive spot welding robot".into()),
        parameters: vec!["db".into()],
        history_target: Some("st_weld_robot".into()),
        history_tags: BTreeMap::from([("equipment_type".into(), "WeldRobot".into())]),
        history_group: Some("process_onchange".into()),
        history_policy: None,
        properties: vec![
            OntologyPropertyConfig {
                key: "Current".into(),
                label: Some("Weld Current".into()),
                path: Some("Current".into()),
                data_type: DataType::F64,
                unit: Some("A".into()),
                role: Some("pv".into()),
                writable: false,
                source_address_template: Some("\"DB_{{db}}\".WeldCurrent".into()),
                expression: None,
                deadband_mode: DeadbandMode::Absolute,
                deadband_value: 0.2,
                scan_class: "fast_100ms".into(),
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: Some(HistoryPolicyOverride {
                    min_change: Some(0.1),
                    dirty_data: DirtyDataPolicyConfig {
                        valid_range: Some([0.0, 25_000.0]),
                        ..DirtyDataPolicyConfig::default()
                    },
                    ..HistoryPolicyOverride::default()
                }),
                fallback: None,
                initial_value: None,
            },
            OntologyPropertyConfig {
                key: "Voltage".into(),
                label: Some("Weld Voltage".into()),
                path: Some("Voltage".into()),
                data_type: DataType::F64,
                unit: Some("V".into()),
                role: Some("pv".into()),
                writable: false,
                source_address_template: Some("\"DB_{{db}}\".WeldVoltage".into()),
                expression: None,
                deadband_mode: DeadbandMode::Absolute,
                deadband_value: 0.1,
                scan_class: "fast_100ms".into(),
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                fallback: None,
                initial_value: None,
            },
            OntologyPropertyConfig {
                key: "CycleDone".into(),
                label: Some("Cycle Done".into()),
                path: Some("CycleDone".into()),
                data_type: DataType::Bool,
                unit: None,
                role: Some("status".into()),
                writable: false,
                source_address_template: Some("\"DB_{{db}}\".CycleDone".into()),
                expression: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "fast_100ms".into(),
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                fallback: None,
                initial_value: None,
            },
            OntologyPropertyConfig {
                key: "FaultCode".into(),
                label: Some("Fault Code".into()),
                path: Some("FaultCode".into()),
                data_type: DataType::I32,
                unit: None,
                role: Some("alarm".into()),
                writable: false,
                source_address_template: Some("\"DB_{{db}}\".FaultCode".into()),
                expression: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                fallback: None,
                initial_value: None,
            },
        ],
        actions: Vec::new(),
    };

    cfg.udts = vec![weld_robot_ontology.into_udt_definition()];
    cfg.ontology_types = vec![weld_robot_ontology];

    cfg.udt_instances = vec![
        UdtInstanceConfig {
            base_path: "Plant/Weld/Line01/St01/Rob01".into(),
            udt_name: "WeldRobot".into(),
            device: Some("PLC_WELD_L1".into()),
            parameters: BTreeMap::from([("db".into(), "101".into())]),
            history_target: None,
            history_tags: BTreeMap::from([("line".into(), "Line01".into())]),
            history_group: None,
            history_policy: None,
        },
        UdtInstanceConfig {
            base_path: "Plant/Weld/Line01/St01/Rob02".into(),
            udt_name: "WeldRobot".into(),
            device: Some("PLC_WELD_L1".into()),
            parameters: BTreeMap::from([("db".into(), "102".into())]),
            history_target: None,
            history_tags: BTreeMap::from([("line".into(), "Line01".into())]),
            history_group: None,
            history_policy: None,
        },
    ];

    cfg.tags = vec![TagDefinition {
        path: "Plant/Energy/MainIncomer/PowerKW".into(),
        data_type: DataType::F64,
        unit: Some("kW".into()),
        deadband_mode: DeadbandMode::Percent,
        deadband_value: 0.5,
        scan_class: "default_1000ms".into(),
        device: Some("MODBUS_POWER_01".into()),
        source_address: Some("HR:40001:f32".into()),
        expression: None,
        writable: false,
        history_enabled: true,
        history_target: Some("st_analog".into()),
        history_tags: BTreeMap::from([("meter".into(), "MainIncomer".into())]),
        history_group: Some("energy_1s_group".into()),
        history_policy: None,
        entity_path: None,
        member_name: None,
        udt_name: None,
        initial_value: None,
    }];

    cfg.devices.sort_by(|a, b| a.name.cmp(&b.name));
    export_to_dir(&cfg, dir)?;

    // Also scaffold starter dev/prod profile overlays under profiles/
    let profiles_dir = dir.join("profiles");
    fs::create_dir_all(&profiles_dir)?;
    fs::write(
        profiles_dir.join("dev.yaml"),
        r#"# Development / lab profile (`suremimi serve --config-dir <dir> --profile dev`)
description: "Local loopback development with in-memory historian"
server:
  bind: "127.0.0.1:8091"
historian:
  sink: "memory"
"#,
    )?;
    fs::write(
        profiles_dir.join("prod.yaml"),
        r#"# Production edge profile (`suremimi serve --config-dir <dir> --profile prod`)
description: "Production edge gateway with LAN auth and TDengine multi-supertable historian"
server:
  bind: "0.0.0.0:8091"
  api_token: "${SUREMIMI_API_TOKEN}"
historian:
  sink: "tdengine"
  tdengine:
    endpoint_url: "${SUREMIMI_TDENGINE_URL:-http://127.0.0.1:6041}"
    password: "${SUREMIMI_TDENGINE_PASS:-taosdata}"
"#,
    )?;

    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteConfigStore;
    use std::collections::HashMap;

    #[test]
    fn yaml_and_sqlite_bidirectional_sync() {
        let tmp = std::env::temp_dir().join(format!("suremimi_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);

        let starter = write_starter_project(&tmp).unwrap();
        let reloaded = load_from_dir(&tmp).unwrap();
        assert_eq!(starter, reloaded);

        let mut store = SqliteConfigStore::open_in_memory().unwrap();
        store.save_project(&reloaded).unwrap();
        let from_db = store.load_project().unwrap();
        assert_eq!(from_db, reloaded);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn interpolates_env_vars_defaults_required_and_escape() {
        let vars: HashMap<&str, &str> = HashMap::from([
            ("HOST", "10.0.0.8"),
            ("EMPTY", ""),
            ("SECRET", "s3cr3t"),
        ]);
        let lookup = |k: &str| vars.get(k).map(|v| (*v).to_string());

        let input = "# comment: ${MISSING:?ignored in comment}\nurl: http://${HOST}:6041 # inline ${NOPE:?ignored}\npass: \"${SECRET}#tag\"\nfallback: ${EMPTY:-taosdata}\nunset: ${MISSING}\nliteral: $$100";
        let out = interpolate_env_vars_with(input, lookup).unwrap();
        assert_eq!(
            out,
            "# comment: ${MISSING:?ignored in comment}\nurl: http://10.0.0.8:6041 # inline ${NOPE:?ignored}\npass: \"s3cr3t#tag\"\nfallback: taosdata\nunset: \nliteral: $100"
        );

        let err = interpolate_env_vars_with("token: ${REQ_TOK:?must set token}", lookup)
            .unwrap_err();
        assert!(matches!(
            err,
            StorageConfigError::MissingEnvVar { ref var, .. } if var == "REQ_TOK"
        ));
    }

    #[test]
    fn loads_runtime_yaml_and_stacks_multiple_profiles_with_overrides() {
        let tmp = std::env::temp_dir().join(format!(
            "suremimi_profiles_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp);
        write_starter_project(&tmp).unwrap();

        fs::write(
            tmp.join("profiles/line-b.yaml"),
            r#"
node:
  instance_id: "mimi-weld-02"
  workshop: "WeldLineB"
devices_override:
  PLC_WELD_L1:
    endpoint: "10.20.2.101:102"
    params:
      tls: "nontls"
instances_override:
  "Plant/Weld/Line01/St01/Rob01":
    history_tags:
      line: "Line02"
tags_override:
  "Plant/Energy/MainIncomer/PowerKW":
    history_target: "st_energy"
"#,
        )
        .unwrap();

        let vars: HashMap<&str, &str> = HashMap::from([
            ("SUREMIMI_API_TOKEN", "prod-tok-999"),
            ("SUREMIMI_TDENGINE_URL", "http://10.20.0.50:6041"),
        ]);
        let effective = load_from_dir_with_profiles_and_env(
            &tmp,
            &["prod".to_string(), "line-b".to_string()],
            |k| vars.get(k).map(|v| (*v).to_string()),
        )
        .unwrap();

        assert_eq!(effective.active_profiles, vec!["prod", "line-b"]);
        assert_eq!(effective.runtime.server.bind.as_deref(), Some("0.0.0.0:8091"));
        assert_eq!(
            effective.runtime.server.api_token.as_deref(),
            Some("prod-tok-999")
        );
        assert_eq!(
            effective.runtime.historian.sink.as_deref(),
            Some("tdengine")
        );
        assert_eq!(
            effective.runtime.historian.tdengine.endpoint_url.as_deref(),
            Some("http://10.20.0.50:6041")
        );
        assert_eq!(
            effective.runtime.node.instance_id.as_deref(),
            Some("mimi-weld-02")
        );
        assert_eq!(
            effective.runtime.node.workshop.as_deref(),
            Some("WeldLineB")
        );

        let plc = effective
            .devices
            .iter()
            .find(|d| d.name == "PLC_WELD_L1")
            .unwrap();
        assert_eq!(plc.endpoint, "10.20.2.101:102");
        assert_eq!(plc.params.get("tls").map(String::as_str), Some("nontls"));

        let inst = effective
            .udt_instances
            .iter()
            .find(|i| i.base_path == "Plant/Weld/Line01/St01/Rob01")
            .unwrap();
        assert_eq!(
            inst.history_tags.get("line").map(String::as_str),
            Some("Line02")
        );
        assert_eq!(
            effective
                .tag_overrides
                .get("Plant/Energy/MainIncomer/PowerKW")
                .and_then(|o| o.history_target.as_deref()),
            Some("st_energy")
        );

        // Redaction check
        let redacted = effective.runtime.redacted();
        assert_eq!(redacted.server.api_token.as_deref(), Some("***"));
        assert_eq!(redacted.historian.tdengine.password.as_deref(), Some("***"));

        // Missing profile returns helpful list of available profiles
        let missing = load_from_dir_with_profiles(&tmp, &["staging".to_string()]).unwrap_err();
        match missing {
            StorageConfigError::ProfileNotFound {
                profile, available, ..
            } => {
                assert_eq!(profile, "staging");
                assert!(available.contains("dev"));
                assert!(available.contains("prod"));
                assert!(available.contains("line-b"));
            }
            other => panic!("unexpected error: {other:?}"),
        }

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn loads_unified_ontology_yaml_and_compiles_into_udts_and_instances() {
        let tmp = std::env::temp_dir().join(format!(
            "suremimi-ontology-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(tmp.join("ontology")).unwrap();

        fs::write(
            tmp.join("project.yaml"),
            "name: ontology-demo\nversion: 0.1.0\n",
        )
        .unwrap();

        // Unified `*.ontology.yaml` carrying both OT data contract AND UI projections (symbol/drawer/detail + 5-lang i18n)
        fs::write(
            tmp.join("ontology/vfd_fan.ontology.yaml"),
            r#"
apiVersion: sureaugen.ontology/v1
kind: ObjectType
id: vfd_fan
name: 变频离心风机
nameI18n:
  en-US: VFD Centrifugal Fan
  ja-JP: インバータ遠心ファン
  ko-KR: 인버터 원심 팬
  de-DE: FU-Radialventilator
group: 工艺驱动设备
groupI18n:
  en-US: Process Drives
  de-DE: Prozessantriebe
descriptionI18n:
  en-US: Variable frequency supply/exhaust fan
parameters: [dbNo]
historyTarget: st_vfd_fan
properties:
  - key: FreqHz
    label: 变频输出频率
    labelI18n:
      en-US: VFD Output Frequency
      de-DE: FU-Ausgangsfrequenz
    dataType: Float32
    unit: Hz
    sourceAddressTemplate: "sym:DB_{{dbNo}}.FreqHz"
    deadbandMode: Absolute
    deadbandValue: 0.1
    scanClass: fast_100ms
  - key: SafetyOk
    path: IL/SafetyOk
    dataType: Bool
    sourceAddressTemplate: "sym:DB_{{dbNo}}.SafetyOk"
actions:
  - key: Start
    path: CB/Start
    controlType: pulse
    highRisk: false
  - key: FreqSP
    path: CB/FreqSP
    controlType: setpoint
    unit: Hz
symbol:
  viewBox: "-24 -24 48 48"
  primaryMetric: FreqHz
  svgBody: "<circle cx='0' cy='0' r='20' />"
drawer:
  sections:
    - id: hero
      kind: hero_kv
      title: 实时运行指标
"#,
        )
        .unwrap();

        // Pure-data logical ontology WITHOUT `symbol`
        fs::write(
            tmp.join("ontology/plc_diag.ontology.yaml"),
            r#"
apiVersion: sureaugen.ontology/v1
kind: ObjectType
id: plc_diag
name: PLC 扫描诊断
properties:
  - key: ScanCycleMs
    dataType: Float32
    unit: ms
"#,
        )
        .unwrap();

        // `instances.yaml` referencing `ontology_type` directly
        fs::write(
            tmp.join("instances.yaml"),
            r#"
- base_path: "Plant/Paint/L1VVB1/513VA"
  ontology_type: "vfd_fan"
  device: "PLC_PT01"
  parameters:
    dbNo: "101"
"#,
        )
        .unwrap();

        let loaded = load_from_dir(&tmp).unwrap();
        assert_eq!(loaded.ontology_types.len(), 2);
        assert!(loaded.ontology_types.iter().any(|o| o.id == "vfd_fan"));
        assert!(loaded.ontology_types.iter().any(|o| o.id == "plc_diag"));

        // Compiled seamlessly into `project.udts` (2 properties + 2 actions = 4 members)
        let fan_udt = loaded.udts.iter().find(|u| u.name == "vfd_fan").unwrap();
        assert_eq!(fan_udt.history_target.as_deref(), Some("st_vfd_fan"));
        assert_eq!(fan_udt.members.len(), 4);
        assert!(fan_udt.members.iter().any(|m| m.name == "FreqHz" && m.unit.as_deref() == Some("Hz")));
        assert!(fan_udt.members.iter().any(|m| m.name == "IL/SafetyOk" && m.data_type == DataType::Bool));
        assert!(fan_udt.members.iter().any(|m| m.name == "CB/Start" && m.writable && m.data_type == DataType::Bool));
        assert!(fan_udt.members.iter().any(|m| m.name == "CB/FreqSP" && m.writable && m.data_type == DataType::F32));

        // Instance resolved via `ontology_type` alias
        assert_eq!(loaded.udt_instances.len(), 1);
        assert_eq!(loaded.udt_instances[0].udt_name, "vfd_fan");

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn unified_ontology_starter_and_export_never_emit_udts_yaml_and_elevate_legacy_udts() {
        let make_tmp = |label: &str| {
            let p = std::env::temp_dir().join(format!(
                "suremimi_{label}_{}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&p);
            p
        };
        let tmp = make_tmp("unified-ontology-convergence");
        write_starter_project(&tmp).unwrap();

        // Starter project MUST write ontology/*.ontology.yaml and MUST NOT emit udts.yaml
        assert!(
            !tmp.join("udts.yaml").exists(),
            "starter project must not emit legacy parallel udts.yaml"
        );
        assert!(
            tmp.join("ontology/WeldRobot.ontology.yaml").exists(),
            "starter project must emit canonical ontology/WeldRobot.ontology.yaml"
        );
        let instances_raw = fs::read_to_string(tmp.join("instances.yaml")).unwrap();
        assert!(
            instances_raw.contains("ontology_type:"),
            "instances.yaml must serialize canonical `ontology_type`, got:\n{instances_raw}"
        );
        assert!(
            !instances_raw.contains("udt_name:"),
            "instances.yaml must not emit legacy `udt_name`"
        );

        // Legacy project with ONLY `udts.yaml` must load cleanly into `ontology_types` and export as ontology/*.ontology.yaml
        let legacy_dir = make_tmp("legacy-udts-only");
        fs::create_dir_all(&legacy_dir).unwrap();
        fs::write(
            legacy_dir.join("project.yaml"),
            "name: legacy-plant\nversion: \"0.1.0\"\n",
        )
        .unwrap();
        fs::write(
            legacy_dir.join("udts.yaml"),
            r#"
- name: LegacyPump
  description: Old UDT pump
  members:
    - name: FlowRate
      data_type: f64
      unit: m3/h
      history_enabled: true
"#,
        )
        .unwrap();
        fs::write(
            legacy_dir.join("instances.yaml"),
            r#"
- base_path: "Plant/Util/Pump01"
  udt_name: "LegacyPump"
"#,
        )
        .unwrap();

        let loaded = load_from_dir(&legacy_dir).unwrap();
        assert_eq!(loaded.ontology_types.len(), 1);
        assert_eq!(loaded.ontology_types[0].id, "LegacyPump");
        assert_eq!(loaded.udts.len(), 1);

        let exported_dir = make_tmp("legacy-udts-exported");
        export_to_dir(&loaded, &exported_dir).unwrap();
        assert!(!exported_dir.join("udts.yaml").exists());
        assert!(exported_dir.join("ontology/LegacyPump.ontology.yaml").exists());

        let _ = fs::remove_dir_all(&tmp);
        let _ = fs::remove_dir_all(&legacy_dir);
        let _ = fs::remove_dir_all(&exported_dir);
    }
}
