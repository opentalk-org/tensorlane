//! Exclusive ownership of one store: the fenced catalog database, payload
//! objects and their links, content-addressed pages, blobs, the value index
//! and administration. Only the storage crates may depend on this crate:
//! whoever holds an `Owner` can open a fenced transaction.
#![forbid(unsafe_code)]
mod admin;
mod blobs;
mod catalog;
mod links;
mod once;
mod owner;
mod pages;
mod payload;
mod postgres;
mod readers;
mod run;
mod selections;
mod values;

// Ownership of the catalog. Opening validates and advances the fence; `Fence`
// has no public constructor.
pub use owner::{Branch, Fence, LastOwner, Owner, RETIREMENT};

// What planning and publication read and write through the owner. The
// coordinator uses these through tl-store.
pub use catalog::{
    CallHistory, Catalog, CommitManifest, CompletedCall, Edit, FailedRun, Head, PinEntry, PlanningBase,
    Publication, RefEdit, RefEntry, RunSelection, RunStats,
};

// Backup, mirroring, Git archives and hosted control records, for the server
// and coordinator through `Store::admin`.
pub use admin::backup::{check_extent, pinned_by_backup};
pub use admin::{Admin, control::Control};

// Answers of changes a client may repeat.
pub use once::{answered, record as record_answer, unanswer};

// The saved run and the lease checks every fenced write starts with.
pub use run::{Run, active_run, check_head, load_run, unix_now};

// Payload objects: reads, uploads and their reservations.
pub use payload::{
    PendingUpload, Reservation,
    handle::{Payloads, Uploads, Writers},
    payload_location,
};

// Links from payloads to the tables that keep them. Losing or reinstating a
// payload moves along these.
pub use links::{
    PackRecord, advance_epoch, is_lost, link_history, link_parent, port_id, port_key, propagate_loss,
    reinstate_port, retire_pack, serves_offline,
};

// Content-addressed catalog pages, records and trees.
pub use pages::{
    LOOKUP_BATCH, MAX_PAGE, MAX_RECORD, Tree, frontier::Frontier, insert_record, load_page, load_page_bytes,
    load_record, ordinal_key, page_address, save_page, save_page_bytes, save_record,
};

// Blob descriptors checked against the catalog.
pub use blobs::{authorize_blob, blob_hints, blob_read_grants, check_blob};

// Persisted sets of changed work units.
pub use selections::{
    extend_selection, merge_selections, save_selection, save_unit, select_buckets, selected_positions,
    selection_within, try_save_selection, verify_selection,
};

// The index of reusable values.
pub use values::{ValueIndex, pending::PendingValues, records::value_segments, segment::ValueSegment};
