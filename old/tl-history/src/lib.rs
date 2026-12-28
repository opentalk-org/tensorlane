//! Published history of one store: commits and their entries, execution
//! certificates, actor checkpoints, pending changes, and authorized reads of
//! a snapshot. Only the storage crates may depend on this crate.
#![forbid(unsafe_code)]
mod audit;
mod checkpoint;
mod commits;
mod entry;
mod evicted;
mod evictions;
mod history;
#[cfg(test)]
#[path = "tests/locations.rs"]
mod locations;
mod pending;
mod proofs;
mod reads;
mod seed;
mod system;
mod trace;
mod transfer;

// The handle over the published history of one owner, for the storage crates.
pub use history::{History, history};

// Commits, their entries and the outputs they name.
pub use commits::{Commit, Entry, advance_branch, entry_key};
pub use entry::{Entries, gc_policy, pinned_version, table_live};
pub use evicted::{CachedRoot, Evicted, StoredOutput, cached_root};
pub use evictions::EvictionNote;

// Certificates of past executions. Only sealing writes them.
pub use proofs::{
    Certificate, Computed,
    refresh::{Original, refresh_base},
    seal_proof, seal_source,
};

// Authorized reads of one snapshot.
pub use reads::{
    ReadSnapshot, ReadTable,
    media::{MediaGrant, MediaReader},
    query::{QueryAccess, SignedReads},
    verified_nodes,
};
pub use trace::{RowLink, parent_ends};

// Actor checkpoints and the order of loop deliveries.
pub use checkpoint::{
    Journal,
    feedback::{Barrier, barrier_coverage},
};

// Changes not yet consumed, for planning.
pub use pending::{ChangeObserver, collect_pending};

// Tables that come from another store.
pub use reads::offline::{
    actors::{CallState, CallStates, CopiedState, CopiedStates, GrantedState, states_hash},
    dependencies::{origin_proposal, record_origins},
    tracked_seed,
};
pub use seed::SeedInputs;
pub use transfer::{Schemas, TransferTarget, authorize_transfer, transfer_versions};
