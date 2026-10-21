//! SQL over everything (design §3.7): DataFusion over project tables, system tables and
//! past versions (`t FOR VERSION AS OF '<job or call>'`), for `p.sql`, `fg sql` and views.

mod current;
mod engine;
mod rewrite;

pub use engine::{DELETED, Params, Snapshot, SqlEngine};
pub use rewrite::{VersionRef, bind_params, referenced_tables, rewrite_versions};
