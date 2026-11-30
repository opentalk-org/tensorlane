//! Pure layouts defined once: ids, positions, keys, file formats, catalog rows, messages, errors,
//! config. No I/O.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod config;
pub mod fleet;
pub mod formats;
pub mod frame;
pub mod ids;
pub mod lease;
pub mod part;
pub mod record;
pub mod rpc;
pub mod wire;

pub use config::{Config, Mode};
pub use formats::Loc;

/// What callers branch on: the user's mistake, a missing name, memory, a retryable fault, a
/// permanent fault, bytes that do not decode, a refused plan, a recipe conflict, a collected
/// version or a denied access. Python sees `Plan` as `PlanningError`, `Conflict` as
/// `RecipeConflict`, `Gone` as `VersionGone`, `Denied` as `PermissionDenied`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("out of memory: {0}")]
    Oom(String),
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    Failed(String),
    #[error("corrupt {0}")]
    Corrupt(String),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("{0}")]
    Plan(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Gone(String),
    #[error("permission denied: {0}")]
    Denied(String),
}

impl Error {
    /// The wire form of an error answer (`Msg::Failed`).
    pub fn failure(&self) -> wire::Failure {
        let kind = match self {
            Error::Invalid(_) => wire::ErrorKind::Invalid,
            Error::NotFound(_) => wire::ErrorKind::NotFound,
            Error::Oom(_) => wire::ErrorKind::Oom,
            Error::Transient(_) => wire::ErrorKind::Transient,
            Error::Failed(_) => wire::ErrorKind::Failed,
            Error::Corrupt(_) => wire::ErrorKind::Corrupt,
            Error::Arrow(_) => wire::ErrorKind::Arrow,
            Error::Plan(_) => wire::ErrorKind::Plan,
            Error::Conflict(_) => wire::ErrorKind::Conflict,
            Error::Gone(_) => wire::ErrorKind::Gone,
            Error::Denied(_) => wire::ErrorKind::Denied,
        };
        let message = match self {
            Error::Arrow(e) => e.to_string(),
            Error::Invalid(m) | Error::NotFound(m) | Error::Oom(m) | Error::Transient(m) => m.clone(),
            Error::Failed(m) | Error::Corrupt(m) | Error::Plan(m) | Error::Conflict(m) => m.clone(),
            Error::Gone(m) | Error::Denied(m) => m.clone(),
        };
        wire::Failure { kind, message }
    }
}

impl From<wire::Failure> for Error {
    fn from(f: wire::Failure) -> Error {
        use wire::ErrorKind as K;
        let m = f.message;
        match f.kind {
            K::Invalid => Error::Invalid(m),
            K::NotFound => Error::NotFound(m),
            K::Oom => Error::Oom(m),
            K::Transient => Error::Transient(m),
            K::Failed | K::Arrow => Error::Failed(m),
            K::Corrupt => Error::Corrupt(m),
            K::Plan => Error::Plan(m),
            K::Conflict => Error::Conflict(m),
            K::Gone => Error::Gone(m),
            K::Denied => Error::Denied(m),
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
