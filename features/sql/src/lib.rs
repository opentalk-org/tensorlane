//! SQL over everything (design §3.7): DataFusion over project tables, system tables and
//! past versions (`t FOR VERSION AS OF '<job or call>'`), for `p.sql`, `fg sql` and views.

mod engine;
mod rewrite;

pub use engine::{Params, Snapshot, SqlEngine};
pub use rewrite::{bind_params, referenced_tables, rewrite_versions, VersionRef};
