//! Configuration storage (SQLite WAL) and Git-first declarative YAML sync for SureMimi.

pub mod sqlite;
pub mod yaml;

pub use sqlite::SqliteConfigStore;
pub use yaml::{
    export_to_dir, interpolate_env_vars, list_profiles, load_from_dir,
    load_from_dir_with_profiles, write_starter_project,
};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageConfigError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("YAML parse/serialize error: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("JSON parse/serialize error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("missing required project file: {0}")]
    MissingProjectFile(String),
    #[error("profile `{profile}` not found in `{dir}` (available: {available})")]
    ProfileNotFound {
        profile: String,
        dir: String,
        available: String,
    },
    #[error("required environment variable `{var}` is missing or empty: {message}")]
    MissingEnvVar { var: String, message: String },
}
