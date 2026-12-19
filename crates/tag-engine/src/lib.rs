//! SureMimi 64-shard data-oriented Tag Engine.
//!
//! Designed for 1,000,000+ active UNS tags in < 150 MB core RAM with zero hot-path allocations.

pub mod arena;
pub mod engine;
pub mod expr;
pub mod udt;

pub use arena::PathArena;
pub use engine::{BatchWriteStats, EngineMemoryStats, TagEngine, TagRegistration};
pub use expr::{CompiledExpression, ExpressionEngine};
pub use udt::expand_project_tags;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum TagEngineError {
    #[error("path arena capacity exceeded u32 offset limit")]
    ArenaOverflow,
    #[error("tag id {0} out of bounds")]
    InvalidTagId(u32),
    #[error("tag path not found: {0}")]
    PathNotFound(String),
    #[error("UDT definition not found: {0}")]
    UdtNotFound(String),
    #[error("duplicate tag path: {0}")]
    DuplicatePath(String),
    #[error("invalid expression `{expr}`: {reason}")]
    ExpressionCompile { expr: String, reason: String },
    #[error("expression evaluation failed: {0}")]
    ExpressionEval(String),
}
