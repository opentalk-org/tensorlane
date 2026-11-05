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
pub use engine::{POS_CARRY, Params, Snapshot, SqlEngine, bind};
pub use fg_catalog::DELETED;
pub use external::{current_snapshot, parse_external};
pub use refs::{RefShape, ref_shape};

pub use rewrite::{VersionRef, identifiers, referenced_tables, rewrite_versions};
