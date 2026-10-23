//! System tables (design §2): `fg.jobs`, `fg.calls`, `fg.ops`, `fg.errors`, `fg.logs`,
//! `fg.workers`, `fg.recipes`. Catalog-backed ones are built from coordinator records;
//! `fg.calls`, `fg.errors` and `fg.logs` are Lance tables written by node runtimes (they grow
//! per call and per row, so they never live in the coordinator).

mod catalog_tables;
mod writer;

pub use catalog_tables::{CATALOG_TABLES, catalog_table};
pub use writer::{
    APPENDED_TABLES, CallEvent, ErrorEvent, LANCE_TABLES, LogEvent, SystemSink, SystemWriter,
    empty_system_table,
};
