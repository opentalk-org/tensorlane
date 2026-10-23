//! SQL over everything (design §3.7): DataFusion over project tables, system tables and
//! past versions (`t FOR VERSION AS OF '<job or call>'`), for `p.sql`, `fg sql` and views.

mod classify;
mod current;
mod engine;
mod external;
mod provider;
mod refs;
mod rewrite;

pub use classify::{Arm, ViewShape, classify, reads_unversioned, selects_id};
pub use engine::{
    DELETED, POS_CARRY, Params, ReadPosition, Snapshot, SqlEngine, bind, cursor_position,
};
pub use external::{ExternalKind, ExternalTable, parse_external};
pub use refs::{RefShape, ref_shape};
pub use rewrite::{VersionRef, bind_params, referenced_tables, rewrite_versions};
