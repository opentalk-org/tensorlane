//! Storage I/O: object store, disk cache, Lance tables, cell runs, key maps, coverage, catalog,
//! SQL with the recipe overlay, system tables.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod catalog;
pub mod cellrun_io;
mod commit;
mod functions;
pub mod keymap;
pub mod objstore;
mod overlay;
pub mod schema;
pub mod sql;
pub mod system;
pub mod tables;

use fg_model::Error;
use std::fmt::Display;

/// Maps a library error to a permanent failure, naming what failed.
pub(crate) fn failed(what: &str) -> impl Fn(&dyn Display) -> Error + '_ {
    move |e| Error::Failed(format!("{what}: {e}"))
}

pub(crate) trait Ctx<T> {
    fn ctx(self, what: &str) -> fg_model::Result<T>;
}

impl<T, E: Display> Ctx<T> for Result<T, E> {
    fn ctx(self, what: &str) -> fg_model::Result<T> {
        self.map_err(|e| failed(what)(&e))
    }
}
