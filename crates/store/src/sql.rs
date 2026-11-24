//! SQL over everything (design §3.7): DataFusion over project tables, system tables and
//! past versions (`t FOR VERSION AS OF '<job or call>'`), for `p.sql`, `fg sql` and views.

mod classify;
mod current;
mod engine;
mod external;
mod functions;
mod provider;
mod refs;
mod rewrite;
mod writers;

pub use crate::catalog::DELETED;
pub use classify::{Arm, ViewShape, classify, reads_unversioned, selects_id};
pub use engine::{
    POS_CARRY, Params, Projects, Snapshot, SqlEngine, bind, project_table, table_data,
};
pub use external::{current_snapshot, parse_external};
pub use refs::{RefShape, ref_shape};
pub use writers::{record_writers, resolve_writers};

pub use rewrite::{
    VersionRef, identifiers, normalized_sql, referenced_tables, rewrite_versions, sources_sql,
};
