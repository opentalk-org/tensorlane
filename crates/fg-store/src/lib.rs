//! Pure Value-Edge storage I/O: object store, disk cache, Lance v2.2 group/edge files,
//! external Parquet roots, Value-Edge catalog/compaction/index/SQL, leases, auth, and sealing.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod auth;
pub mod cache_gc;
pub mod commit;
pub mod compact;
pub mod diskcache;
pub mod ext_parquet;
pub mod fleet;
pub mod functions;
pub mod index;
pub mod lance_write;
pub mod lancefile;
pub mod lease;
pub mod local;
pub mod objstore;
pub mod schema;
pub mod seal;
pub mod sql;
pub mod sqltext;
pub mod store;

use fg_model::Error;
use std::fmt::Display;

/// Maps a library error to a permanent failure, naming what failed.
pub(crate) fn failed(what: &str) -> impl Fn(&dyn Display) -> Error + '_ {
    move |e| {
        let e = e.to_string();
        let full = e.contains("database or disk is full").then_some(": No space left on device (ENOSPC)");
        Error::Failed(format!("{what}: {e}{}", full.unwrap_or_default()))
    }
}

pub(crate) trait Ctx<T> {
    fn ctx(self, what: &str) -> fg_model::Result<T>;
}

impl<T, E: Display> Ctx<T> for Result<T, E> {
    fn ctx(self, what: &str) -> fg_model::Result<T> {
        self.map_err(|e| failed(what)(&e))
    }
}
