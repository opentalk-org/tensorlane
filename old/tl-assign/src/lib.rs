//! Work the owner grants on its tables: job assignments, their joined
//! readers and writers, hosted edits, table transfers and actor services.
//! Every grant is checked against the owner's fence, lease and epoch. Only
//! the storage crates may depend on this crate.
#![forbid(unsafe_code)]
mod assignment;
mod edits;
mod jobs;
mod service;

// The handle that issues grants, for tl-store.
pub use jobs::{Jobs, jobs};

// One leased job: its authority, inputs and what may start from.
pub use assignment::{
    JobAccess, JobBase, JobGrant, Predicates, blobs::BlobScope, peer::LiveInputs, read::IssuedInputs,
};

// Output blocks a worker sends back.
pub use assignment::{
    block::{BlockWriter, PendingBlock, received::ReceivedBlock},
    inventory::Upload,
};

// Edits of a table by a client.
pub use edits::{
    BlobRequest,
    files::EditBatch,
    remote::{EditGrant, EditWriter},
    stage::StagedEdit,
};

// Tables fetched from another store.
pub use assignment::transfer::slice::SliceWriter;

// The single active writer of an actor.
pub use service::{ActorActivation, ActorLog};
