//! The store of one project: planning lookups, publication, references and
//! recovery, over the crates that hold tables, history, assignments and
//! collection. Every other crate reaches storage through this one.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod collection;
mod delta;
mod direct_blob;
mod history;
mod interfaces;
mod jobs;
mod store;

// Opening a store. `Store` validates its fence on every write.
pub use store::Store;
pub use tl_db::{DatabaseStats, PostgresConfig};

// What a caller may ask of a store. `Store` is the only implementation.
pub use interfaces::{
    Editable, Maintenance, PayloadCheck, PublicationStore, Reclaimer, References, Retirement, SyncStore,
    Usage, apply_gc,
};
pub use tl_owner::Catalog;

// Planning and publishing a run, for the coordinator.
pub use delta::StoreCommitDelta;
pub use history::{BuildGrant, FailurePage, JobResult, RefCursor, SpreadWriter};
pub use tl_owner::{
    CallHistory, CommitManifest, Edit, FailedRun, Head, PinEntry, PlanningBase, Publication, RefEdit,
    RunSelection, RunStats,
};

// Leased jobs, client edits and actor writers. Only `Store` issues the grants.
pub use tl_assign::{
    ActorActivation, ActorLog, BlobRequest, BlobScope, BlockWriter, EditBatch, EditGrant, EditWriter,
    IssuedInputs, JobAccess, JobBase, JobGrant, Predicates, ReceivedBlock, SliceWriter, StagedEdit,
};
pub use tl_table::{IssuedGrants, MapPrefix, MapStep};

// Rows and blobs streamed into a table outside a run, for the coordinator.
pub use direct_blob::{DirectBlobReceipt, PendingBlob, StreamingStore, coalesce_edit_batches};

// Authorized reads of a published snapshot, and its transfer between stores.
pub use tl_history::{
    CallState, CallStates, CopiedState, CopiedStates, EvictionNote, GrantedState, MediaGrant, MediaReader,
    QueryAccess, ReadSnapshot, ReadTable, RowLink, SeedInputs, SignedReads, TransferTarget, states_hash,
    transfer_versions,
};
pub use tl_storage::RemoteInput;

// Looks at a store without opening it, for the server's project list.
pub use history::{BranchPeek, HeadPeek, RunPeek, RunPhase, StoreCensus, peek_branch, store_census};

// Administration by the server: control records, collection and removal.
pub use tl_collect::{
    COLLECTION_LOG, Cleanup, CollectionRecord, EXPIRED_LOG, Holder, PurgeStep, Retired, Schedule, Standing,
    StoreRetirement, Superseded, Version, store_standing,
};
pub use tl_owner::Control;
