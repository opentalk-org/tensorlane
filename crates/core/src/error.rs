use thiserror::Error;

/// Errors every layer can raise. The three user-visible kinds keep their API names
/// (`RecipeConflict`, `VersionGone`, `PermissionDenied`) so the Python package maps them 1:1.
#[derive(Debug, Error)]
pub enum Error {
    #[error("RecipeConflict: {0}")]
    RecipeConflict(String),
    #[error("VersionGone: {0}")]
    VersionGone(String),
    #[error("PermissionDenied: {0}")]
    PermissionDenied(String),
    #[error("invalid definition: {0}")]
    Definition(String),
    #[error("planning error: {0}")]
    Planning(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("storage: {0}")]
    Storage(String),
    #[error("catalog: {0}")]
    Catalog(String),
    #[error("sql: {0}")]
    Sql(String),
    #[error("worker: {0}")]
    Worker(String),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("cancelled")]
    Cancelled,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn storage(e: impl std::fmt::Display) -> Self {
        Error::Storage(e.to_string())
    }
    pub fn catalog(e: impl std::fmt::Display) -> Self {
        Error::Catalog(e.to_string())
    }
    pub fn sql(e: impl std::fmt::Display) -> Self {
        Error::Sql(e.to_string())
    }
    pub fn worker(e: impl std::fmt::Display) -> Self {
        Error::Worker(e.to_string())
    }
    pub fn protocol(e: impl std::fmt::Display) -> Self {
        Error::Protocol(e.to_string())
    }
}
