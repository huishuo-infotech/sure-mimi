//! SQLite WAL-mode configuration repository.

use crate::StorageConfigError;
use rusqlite::{params, Connection};
use std::collections::BTreeMap;
use std::path::Path;
use suremimi_core_types::{
    DeviceConfig, ProjectConfig, RuntimeConfig, ScanClassConfig, TagDefinition, UdtDefinition,
    UdtInstanceConfig,
};

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS project_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scan_classes (
    name TEXT PRIMARY KEY,
    interval_ms INTEGER NOT NULL,
    mode TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS devices (
    name TEXT PRIMARY KEY,
    driver TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    params_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS udts (
    name TEXT PRIMARY KEY,
    definition_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ontology_types (
    id TEXT PRIMARY KEY,
    definition_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS udt_instances (
    base_path TEXT PRIMARY KEY,
    udt_name TEXT NOT NULL,
    device TEXT,
    params_json TEXT NOT NULL,
    history_target TEXT,
    history_tags_json TEXT NOT NULL DEFAULT '{}',
    history_group TEXT,
    history_policy_json TEXT
);

CREATE TABLE IF NOT EXISTS tags (
    path TEXT PRIMARY KEY,
    definition_json TEXT NOT NULL
);
"#;

pub struct SqliteConfigStore {
    conn: Connection,
}

impl SqliteConfigStore {
    /// Open or create a SQLite config database in WAL mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageConfigError> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.execute_batch(SCHEMA_SQL)?;
        ensure_migrations(&conn)?;
        Ok(Self { conn })
    }

    /// Create an in-memory SQLite config store (ideal for tests and dry runs).
    pub fn open_in_memory() -> Result<Self, StorageConfigError> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA_SQL)?;
        ensure_migrations(&conn)?;
        Ok(Self { conn })
    }

    /// Atomically replace the stored project configuration with `config`.
    pub fn save_project(&mut self, config: &ProjectConfig) -> Result<(), StorageConfigError> {
        let tx = self.conn.transaction()?;
        tx.execute_batch(
            "DELETE FROM project_meta;
             DELETE FROM scan_classes;
             DELETE FROM devices;
             DELETE FROM udts;
             DELETE FROM ontology_types;
             DELETE FROM udt_instances;
             DELETE FROM tags;",
        )?;

        tx.execute(
            "INSERT INTO project_meta (key, value) VALUES (?1, ?2)",
            params!["name", &config.name],
        )?;
        tx.execute(
            "INSERT INTO project_meta (key, value) VALUES (?1, ?2)",
            params!["version", &config.version],
        )?;
        if let Some(desc) = &config.description {
            tx.execute(
                "INSERT INTO project_meta (key, value) VALUES (?1, ?2)",
                params!["description", desc],
            )?;
        }
        if !config.runtime.is_empty() {
            let runtime_json = serde_json::to_string(&config.runtime)?;
            tx.execute(
                "INSERT INTO project_meta (key, value) VALUES (?1, ?2)",
                params!["runtime_json", runtime_json],
            )?;
        }

        {
            let mut stmt = tx.prepare(
                "INSERT INTO scan_classes (name, interval_ms, mode) VALUES (?1, ?2, ?3)",
            )?;
            for sc in &config.scan_classes {
                stmt.execute(params![sc.name, sc.interval_ms, sc.mode])?;
            }
        }

        {
            let mut stmt = tx.prepare(
                "INSERT INTO devices (name, driver, endpoint, enabled, params_json)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for dev in &config.devices {
                let params_json = serde_json::to_string(&dev.params)?;
                stmt.execute(params![
                    dev.name,
                    dev.driver,
                    dev.endpoint,
                    i64::from(dev.enabled),
                    params_json
                ])?;
            }
        }

        {
            let mut stmt =
                tx.prepare("INSERT INTO udts (name, definition_json) VALUES (?1, ?2)")?;
            for udt in &config.udts {
                let json = serde_json::to_string(udt)?;
                stmt.execute(params![udt.name, json])?;
            }
        }

        {
            let mut stmt =
                tx.prepare("INSERT INTO ontology_types (id, definition_json) VALUES (?1, ?2)")?;
            for ot in &config.ontology_types {
                let json = serde_json::to_string(ot)?;
                stmt.execute(params![ot.id, json])?;
            }
        }

        {
            let mut stmt = tx.prepare(
                "INSERT INTO udt_instances (base_path, udt_name, device, params_json, history_target, history_tags_json, history_group, history_policy_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            )?;
            for inst in &config.udt_instances {
                let params_json = serde_json::to_string(&inst.parameters)?;
                let history_tags_json = serde_json::to_string(&inst.history_tags)?;
                let history_policy_json = inst
                    .history_policy
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()?;
                stmt.execute(params![
                    inst.base_path,
                    inst.udt_name,
                    inst.device,
                    params_json,
                    inst.history_target,
                    history_tags_json,
                    inst.history_group,
                    history_policy_json
                ])?;
            }
        }

        {
            let mut stmt =
                tx.prepare("INSERT INTO tags (path, definition_json) VALUES (?1, ?2)")?;
            for tag in &config.tags {
                let json = serde_json::to_string(tag)?;
                stmt.execute(params![tag.path, json])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    /// Load the complete project configuration in deterministic sorted order.
    pub fn load_project(&self) -> Result<ProjectConfig, StorageConfigError> {
        let mut meta = BTreeMap::<String, String>::new();
        {
            let mut stmt = self.conn.prepare("SELECT key, value FROM project_meta")?;
            let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
            for row in rows {
                let (k, v) = row?;
                meta.insert(k, v);
            }
        }

        let mut scan_classes = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT name, interval_ms, mode FROM scan_classes ORDER BY interval_ms, name")?;
            let rows = stmt.query_map([], |row| {
                Ok(ScanClassConfig {
                    name: row.get(0)?,
                    interval_ms: row.get(1)?,
                    mode: row.get(2)?,
                })
            })?;
            for row in rows {
                scan_classes.push(row?);
            }
        }

        let mut devices = Vec::new();
        {
            let mut stmt = self.conn.prepare(
                "SELECT name, driver, endpoint, enabled, params_json FROM devices ORDER BY name",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)? != 0,
                    row.get::<_, String>(4)?,
                ))
            })?;
            for row in rows {
                let (name, driver, endpoint, enabled, params_json) = row?;
                let params: BTreeMap<String, String> = serde_json::from_str(&params_json)?;
                devices.push(DeviceConfig {
                    name,
                    driver,
                    endpoint,
                    enabled,
                    params,
                });
            }
        }

        let mut udts = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT definition_json FROM udts ORDER BY name")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for row in rows {
                udts.push(serde_json::from_str::<UdtDefinition>(&row?)?);
            }
        }

        let mut ontology_types = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT definition_json FROM ontology_types ORDER BY id")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for row in rows {
                ontology_types.push(serde_json::from_str::<
                    suremimi_core_types::OntologyObjectTypeConfig,
                >(&row?)?);
            }
        }

        let mut udt_instances = Vec::new();
        {
            let mut stmt = self.conn.prepare(
                "SELECT base_path, udt_name, device, params_json, history_target, history_tags_json, history_group, history_policy_json FROM udt_instances ORDER BY base_path",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                ))
            })?;
            for row in rows {
                let (
                    base_path,
                    udt_name,
                    device,
                    params_json,
                    history_target,
                    history_tags_json,
                    history_group,
                    history_policy_json,
                ) = row?;
                let parameters: BTreeMap<String, String> = serde_json::from_str(&params_json)?;
                let history_tags: BTreeMap<String, String> =
                    serde_json::from_str(&history_tags_json).unwrap_or_default();
                let history_policy = match history_policy_json {
                    Some(j) if !j.trim().is_empty() => serde_json::from_str(&j).ok(),
                    _ => None,
                };
                udt_instances.push(UdtInstanceConfig {
                    base_path,
                    udt_name,
                    device,
                    parameters,
                    history_target,
                    history_tags,
                    history_group,
                    history_policy,
                });
            }
        }

        let mut tags = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT definition_json FROM tags ORDER BY path")?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for row in rows {
                tags.push(serde_json::from_str::<TagDefinition>(&row?)?);
            }
        }

        let runtime: RuntimeConfig = match meta.remove("runtime_json") {
            Some(json) => serde_json::from_str(&json)?,
            None => RuntimeConfig::default(),
        };

        Ok(ProjectConfig {
            name: meta
                .remove("name")
                .unwrap_or_else(|| "suremimi-project".to_string()),
            version: meta
                .remove("version")
                .unwrap_or_else(|| "0.1.0".to_string()),
            description: meta.remove("description"),
            active_profiles: Vec::new(),
            runtime,
            scan_classes,
            devices,
            udts,
            ontology_types,
            udt_instances,
            tags,
            tag_overrides: BTreeMap::new(),
        })
    }
}

fn ensure_migrations(conn: &Connection) -> Result<(), StorageConfigError> {
    let mut existing = Vec::new();
    {
        let mut stmt = conn.prepare("PRAGMA table_info(udt_instances)")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(1))?;
        for r in rows {
            existing.push(r?);
        }
    }
    if !existing.iter().any(|c| c == "history_target") {
        conn.execute("ALTER TABLE udt_instances ADD COLUMN history_target TEXT", [])?;
    }
    if !existing.iter().any(|c| c == "history_tags_json") {
        conn.execute(
            "ALTER TABLE udt_instances ADD COLUMN history_tags_json TEXT NOT NULL DEFAULT '{}'",
            [],
        )?;
    }
    if !existing.iter().any(|c| c == "history_group") {
        conn.execute("ALTER TABLE udt_instances ADD COLUMN history_group TEXT", [])?;
    }
    if !existing.iter().any(|c| c == "history_policy_json") {
        conn.execute("ALTER TABLE udt_instances ADD COLUMN history_policy_json TEXT", [])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::{DataType, DeadbandMode, UdtMember};

    #[test]
    fn roundtrips_project_through_sqlite() {
        let mut store = SqliteConfigStore::open_in_memory().unwrap();
        let mut cfg = ProjectConfig {
            name: "suremimi-plant".into(),
            ..ProjectConfig::default()
        };
        cfg.devices.push(DeviceConfig {
            name: "PLC_WELD_01".into(),
            driver: "s7plus".into(),
            endpoint: "10.10.10.11:102".into(),
            enabled: true,
            params: BTreeMap::from([("rack".into(), "0".into()), ("slot".into(), "1".into())]),
        });
        cfg.udts.push(UdtDefinition {
            name: "WeldRobot".into(),
            description: None,
            parameters: vec!["db".into()],
            history_target: None,
            history_tags: BTreeMap::new(),
            history_group: None,
            history_policy: None,
            members: vec![UdtMember {
                name: "Current".into(),
                data_type: DataType::F64,
                unit: Some("A".into()),
                deadband_mode: DeadbandMode::Absolute,
                deadband_value: 0.1,
                scan_class: "fast_100ms".into(),
                source_address_template: Some("\"DB_{{db}}\".Current".into()),
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                initial_value: None,
            }],
        });

        store.save_project(&cfg).unwrap();
        let loaded = store.load_project().unwrap();
        assert_eq!(loaded, cfg);
    }
}
