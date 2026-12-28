//! What a store keeps and what it gives back: retention, withdrawal of
//! outputs, compaction, deletion of retired packs, storage accounting, and
//! the removal of a whole store. Only the storage crates may depend on this
//! crate.
#![forbid(unsafe_code)]
mod cleanup;
mod collector;
mod compact;
mod reclaim;
mod relocation;
mod retention;
mod retire;
mod schedule;
mod usage;
mod users;
mod versions;

// Old results `main` holds without needing them.
pub use retention::Superseded;

// The handle for retention, withdrawal and accounting, for tl-store.
pub use collector::{Collector, collector};

// The sole capability to delete retired packs, held by the owning project.
pub use cleanup::Cleanup;

// Removing a whole store. `Retired` is the only source of deletion by prefix.
pub use retire::{GRANT_QUIET_S, PurgeStep, Retired, Standing, StoreRetirement, store_standing};

// When a store cleans up by itself.
pub use schedule::Schedule;

// What storage holds and why.
pub use usage::{COLLECTION_LOG, CollectionRecord, EXPIRED_LOG, Footprint, Holder, Holding, Objects};

// Every stored version of every output, with the objects it consists of.
pub use versions::Version;
