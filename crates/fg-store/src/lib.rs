//! Storage I/O: object store, disk cache, Lance tables, cell runs, key maps, coverage, catalog,
//! SQL with the recipe overlay, system tables.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod auth;
pub mod blobs;
pub mod catalog;
pub mod cellrun_io;
pub mod classify;
mod commit;
pub mod compact;
mod diskcache;
pub mod ext_parquet;
mod functions;
pub mod gc;
pub mod index;
pub mod keep;
pub mod keymap;
mod lancefile;
pub mod lease;
mod local;
pub mod objstore;
mod overlaid;
mod overlay;
pub mod placement;
pub mod reconcile;
pub mod records;
pub mod schema;
pub mod seal;
pub mod serve;
pub mod snapshot;
pub mod sql;
mod sqltext;
mod stage;
pub mod system;
pub mod tables;
pub mod ve_commit;
pub mod ve_compact;
pub mod ve_index;
pub mod ve_sql;
pub mod ve_store;
mod versions;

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
