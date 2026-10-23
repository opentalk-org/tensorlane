//! Ordered, versioned tables (design §3.3, §8): Lance datasets under `store/tables/`, the
//! system columns, versions as commit numbers with job/call ids as Lance tags, editable
//! tables, and the reading contract.

mod changes;
mod columns;
mod diff;
mod editable;
mod refs;
mod schema;
mod tables;

pub use changes::Changes;
pub use columns::{
    HASH_COLUMN, KEY_COLUMN, ROWADDR_COLUMN, SystemColumns, cursor_type, internal_key_column,
    internal_recipe_column, is_internal, key_array, key_at, key_type, pos_array, pos_type,
    system_fields, with_system_columns,
};
pub use diff::{RowHasher, VersionDiff, diff_versions};
pub use refs::{RefTarget, RunBuilder, parse_ref_tag, read_refs, ref_tag};
pub use schema::{align_to_schema, cast_unified, unify, unify_schemas};
pub use tables::{CellWrite, FRAGMENT_ROWS, Prepared, Tables, is_commit_conflict, is_stale};
