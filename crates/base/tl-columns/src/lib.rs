//! Pure Arrow column code: Lance encoding, type validation, blob descriptors, row identity and JSON decoding.
#![forbid(unsafe_code)]
mod batches;
mod codec;
mod descriptors;
mod identity;
mod json;
mod layout;
mod literal;

// Encode, decode and hash columns.
pub use codec::{column_id, decode_column, encode_column, hash_rows, mark_changes};

// Check columns against their declared types.
pub use codec::check::{validate_batch, validate_prefix, validate_values};

// Take, join, key and measure record batches.
pub use batches::{
    append_metadata, count_batch, filter_ordinals, index_block_keys, primary_keys, project_batch,
    surviving_positions, take_joined, take_rows, visible_bytes,
};

// Blob descriptors inside columns, and which types may hold them.
pub use descriptors::{
    BlobHint, Descriptors, blob_descriptor, blob_leaves, read_blob_hint, visible_blobs, walk_blobs,
    write_blob_hint,
};
pub use layout::{
    HoldBlob, common_field, common_layout, common_schema, concat_pages, describe_blobs, has_blob_descriptors,
    has_inline_blobs, has_promotable_values, mixes_blobs, rebind, rebind_type,
};

// Permanent row IDs.
pub use identity::{RowId, dense_ids, dense_position, render_ids};

// Rows from JSON and from literals in source.
pub use json::{StoredFile, decode_json_batch, decode_json_records, inline_schema};
pub use literal::{decode_jsonl, decode_literal, literal_pages};
