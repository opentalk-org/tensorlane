//! The payload data plane: physical locations, scoped read and write grants,
//! query grants and their decoding, and the worker's disposable residency
//! index and blob client. No catalog access.
#![forbid(unsafe_code)]
mod access;
mod blobs;
mod columns;
mod flight;
mod grants;
mod location;
mod overlay;
mod pack_grant;
mod query;
mod recent;
mod residency;
mod values;
mod verify;

// Reading and writing artifacts, the contract between an owner and a job.
pub use access::{
    ArtifactReader, ArtifactWriter, AssignedStreams, EarlierPages, EarlierScopes, OutputFrame,
    PredicateInput, QueryInputs, RETAINED_BYTES, RETAINED_ROWS, Replay, Retained, Scoped,
};

// Signed access to stored ranges. Only the owner issues these; a worker can
// only use them.
pub use grants::{PART_BYTES, ReadGrant, WriteGrant, window::coalesce_grants};
pub use pack_grant::{MediaRange, Outbound, PackCopy, PackGrant};

// Where payload bytes are stored.
pub use location::{DENSE_GAP, DENSE_SPAN, Location, MIB, PAYLOAD_KINDS};

// Signed scans of tables and the client that pages through them.
pub use overlay::{ColumnBounds, OverlayColumns, OverlaySlices, deserialize_overlay, serialize_overlay};
pub use query::{GrantBlock, QueryGrants, budget::InspectionBudget, media::Observed, pages::Pager};

// Blob values: their size classes, packing and content addresses.
pub use blobs::layout::{Pack, promote_blobs, unify_blob_layout, upload_blobs};
pub use blobs::value::{
    Blob, INLINE_BYTES, PACK_BYTES, PACKED_BYTES, Parts, References, blob_address, blob_part_size,
};

// The blob client of a job and its messages to the owner.
pub use blobs::{
    BlobChannel, BlobPacket, BlobReply, LocalTransfer, Operation, WorkerBlobs,
    scratch::{Bridge, Pool},
};

// Disposable local copies, and shared downloads of the same extent.
pub use columns::RetainedColumn;
pub use flight::{Flight, Flights};
pub use recent::Recent;
pub use residency::{Residency, partition::PartitionCache};
pub use tl_columns::visible_bytes;

// Values reused across rows and runs.
pub use values::{ValueEntry, ValueLookup};

// Checks of tables received from another store.
pub use verify::{BlobLinks, VerifyPack, linked_artifacts, primary_key_root};

// Transfer counters of this process.
pub use grants::traffic::{count_received, count_upload, queue_upload, take_node_traffic};

// Remote external inputs, opened by a worker through the data plane.
pub use tl_storage::{RemoteBody, RemoteInput};
