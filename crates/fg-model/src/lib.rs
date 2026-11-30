//! Pure layouts defined once: ids, positions, keys, file formats, catalog rows, messages, errors,
//! config. No I/O.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod config;
pub mod formats;
pub mod frame;
pub mod ids;
pub mod record;
pub mod wire;

pub use config::{Config, Mode};
pub use formats::Loc;

/// What callers branch on: the user's mistake, a missing name, memory, a retryable fault, a
/// permanent fault, or bytes that do not decode.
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
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
