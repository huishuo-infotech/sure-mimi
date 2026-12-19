//! Bidirectional Git-first YAML project loader, exporter, and starter project generator.

use crate::StorageConfigError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use suremimi_core_types::{
    DataType, DeadbandMode, DeviceConfig, ProjectConfig, ScanClassConfig, TagDefinition,
    UdtDefinition, UdtInstanceConfig, UdtMember,
};

#[derive(Serialize, Deserialize)]
struct ProjectManifest {
    name: String,
    #[serde(default = "default_version")]
    version: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    scan_classes: Vec<ScanClassConfig>,
}

fn default_version() -> String {
    "0.1.0".to_string()
}

/// Load a declarative SureMimi project directory (`project.yaml` + optional `devices.yaml`,
/// `udts.yaml` / `udts/*.yaml`, `instances.yaml` / `instances/*.yaml`, `tags.yaml` / `tags/*.yaml`).
pub fn load_from_dir(dir: impl AsRef<Path>) -> Result<ProjectConfig, StorageConfigError> {
    let dir = dir.as_ref();
    let manifest_path = dir.join("project.yaml");
    if !manifest_path.exists() {
        return Err(StorageConfigError::MissingProjectFile(
            manifest_path.display().to_string(),
        ));
    }

    let manifest: ProjectManifest = serde_yaml::from_str(&fs::read_to_string(&manifest_path)?)?;

    let devices: Vec<DeviceConfig> = load_list_file_and_dir(dir, "devices")?;
    let udts: Vec<UdtDefinition> = load_list_file_and_dir(dir, "udts")?;
    let udt_instances: Vec<UdtInstanceConfig> = load_list_file_and_dir(dir, "instances")?;
    let tags: Vec<TagDefinition> = load_list_file_and_dir(dir, "tags")?;

    Ok(ProjectConfig {
        name: manifest.name,
        version: manifest.version,
        description: manifest.description,
        scan_classes: manifest.scan_classes,
        devices,
        udts,
        udt_instances,
        tags,
    })
}

fn load_list_file_and_dir<T: for<'de> Deserialize<'de>>(
    root: &Path,
    stem: &str,
) -> Result<Vec<T>, StorageConfigError> {
    let mut items = Vec::new();

    let single_file = root.join(format!("{stem}.yaml"));
    if single_file.exists() {
        let content = fs::read_to_string(&single_file)?;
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
            let content = fs::read_to_string(&file)?;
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
        scan_classes: config.scan_classes.clone(),
    };
    fs::write(dir.join("project.yaml"), serde_yaml::to_string(&manifest)?)?;

    if !config.devices.is_empty() {
        let mut devices = config.devices.clone();
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        fs::write(dir.join("devices.yaml"), serde_yaml::to_string(&devices)?)?;
    }
    if !config.udts.is_empty() {
        let mut udts = config.udts.clone();
        udts.sort_by(|a, b| a.name.cmp(&b.name));
        fs::write(dir.join("udts.yaml"), serde_yaml::to_string(&udts)?)?;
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

/// Scaffold a realistic automotive workshop starter project YAML directory.
pub fn write_starter_project(dir: impl AsRef<Path>) -> Result<ProjectConfig, StorageConfigError> {
    let mut cfg = ProjectConfig::default();
    cfg.name = "suremimi-demo-workshop".into();
    cfg.description = Some("SureMimi automotive welding & assembly starter project".into());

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

    cfg.udts = vec![UdtDefinition {
        name: "WeldRobot".into(),
        description: Some("6-axis automotive spot welding robot".into()),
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
                name: "Voltage".into(),
                data_type: DataType::F64,
                unit: Some("V".into()),
                deadband_mode: DeadbandMode::Absolute,
                deadband_value: 0.1,
                scan_class: "fast_100ms".into(),
                source_address_template: Some("\"DB_{{db}}\".WeldVoltage".into()),
                expression: None,
                writable: false,
                history_enabled: true,
            },
            UdtMember {
                name: "CycleDone".into(),
                data_type: DataType::Bool,
                unit: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "fast_100ms".into(),
                source_address_template: Some("\"DB_{{db}}\".CycleDone".into()),
                expression: None,
                writable: false,
                history_enabled: true,
            },
            UdtMember {
                name: "FaultCode".into(),
                data_type: DataType::I32,
                unit: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                source_address_template: Some("\"DB_{{db}}\".FaultCode".into()),
                expression: None,
                writable: false,
                history_enabled: true,
            },
        ],
    }];

    cfg.udt_instances = vec![
        UdtInstanceConfig {
            base_path: "Plant/Weld/Line01/St01/Rob01".into(),
            udt_name: "WeldRobot".into(),
            device: Some("PLC_WELD_L1".into()),
            parameters: BTreeMap::from([("db".into(), "101".into())]),
        },
        UdtInstanceConfig {
            base_path: "Plant/Weld/Line01/St01/Rob02".into(),
            udt_name: "WeldRobot".into(),
            device: Some("PLC_WELD_L1".into()),
            parameters: BTreeMap::from([("db".into(), "102".into())]),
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
        initial_value: None,
    }];

    cfg.devices.sort_by(|a, b| a.name.cmp(&b.name));
    export_to_dir(&cfg, dir)?;
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteConfigStore;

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
}
