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

/// `Error` ↔ `wire::ErrorKind`: each message variant maps to its namesake; `Arrow` arrives as `Failed`.
macro_rules! kinds {
    ($($v:ident),*) => {
        impl Error {
            /// The wire form of an error answer (`Msg::Failed`).
            pub fn failure(&self) -> wire::Failure {
                let (kind, message) = match self {
                    Error::Arrow(e) => (wire::ErrorKind::Arrow, e.to_string()),
                    $(Error::$v(m) => (wire::ErrorKind::$v, m.clone()),)*
                };
                wire::Failure { kind, message }
            }
        }
        impl From<wire::Failure> for Error {
            fn from(f: wire::Failure) -> Error {
                match f.kind {
                    wire::ErrorKind::Arrow => Error::Failed(f.message),
                    $(wire::ErrorKind::$v => Error::$v(f.message),)*
                }
            }
        }
    };
}
kinds!(Invalid, NotFound, Oom, Transient, Failed, Corrupt, Plan, Conflict, Gone, Denied);

pub type Result<T, E = Error> = std::result::Result<T, E>;
