//! Coordinator metadata (design §7): projects, tables, versions, recipes, ops, jobs, calls,
//! workers, secrets. SQLite locally, Postgres on a cluster, through one schema. Nothing here
//! is per row.

mod catalog;
mod records;
mod schema;

pub use catalog::{Catalog, now_micros};
pub use records::{
    CallRow, DELETED, Identity, JobRow, OpRow, RecipeRow, SourceRow, ViewRow, WorkerRow,
    WorkerStatus, Writer, WriterCode,
};
