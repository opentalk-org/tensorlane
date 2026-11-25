//! Ordered, versioned tables (design §3.3, §8): Lance datasets under `store/tables/`, the
//! system columns, versions as commit numbers with job/call ids as Lance tags, editable
//! tables, and the reading contract.

mod changes;
mod columns;
mod diff;
mod editable;
mod handle;
mod indexes;
mod order;
mod refs;
mod schema;
mod sizes;

pub use columns::{
    HASH_COLUMN, KEY_COLUMN, ROWADDR_COLUMN, SystemColumns, cursor_type, declared_schema,
    internal_key_column, internal_recipe_column, is_internal, key_array, key_at, key_type,
    of_schema, pos_array, pos_values, system_fields, with_system_columns,
};
pub use diff::{DIFF_ROWS, Diff, VersionDiff, diff_versions};
pub use editable::{Committed, Edit, EditCommitter, EditRequest};

pub use indexes::{check_index_columns, defer_upkeep_in, is_scalar};
pub use order::sort_by_pos;
pub use refs::{RefTarget, RunBuilder, parse_ref_tag, read_refs, ref_tag};

pub use handle::{
    COMPACT_AFTER, CellWrite, Compaction, FRAGMENT_ROWS, Prepared, Tables, index_search,
    is_commit_conflict, is_stale, warm_index,
};
pub use schema::{NO_VALUES, adopt, cast_unified, type_conflict, unify, widened};
pub use sizes::{BLOB_SAMPLE, BlobBytes, DiskBytes, ROW_SAMPLE};
