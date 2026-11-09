//! System tables (design §2): `fg.jobs`, `fg.calls`, `fg.ops`, `fg.errors`, `fg.logs`,
//! `fg.workers`, `fg.recipes`, `fg.tables`, `fg.edges`, `fg.projects`, `fg.nodes`. Catalog-backed ones are
//! built from coordinator records; `fg.calls`, `fg.errors` and `fg.logs` are Lance tables
//! written by node runtimes (they grow per call and per row, so they never live in the
//! coordinator); the fleet tables (`fg.edges`, `fg.projects`, `fg.nodes`) add what the
//! coordinator holds in memory, asked for by the queries that name them.

mod catalog_tables;
mod definitions;
mod fleet;
mod writer;

pub use catalog_tables::{CATALOG_TABLES, catalog_table};
pub use definitions::{Definitions, definitions, yielding_op};
pub use fleet::{
    FLEET_TABLES, Fleet, LeaseRow, NodeRow, ProjectRow, Running, Scope, fleet_table, gigabytes,
};
pub use writer::{
    APPENDED_TABLES, CallArgs, CallEvent, CallTimes, ErrorEvent, LogEvent, SystemSink,
    SystemWriter, empty_system_table, index_by_job,
};
