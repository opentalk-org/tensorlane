//! What versions hold, lack and change, for whoever looks after a store.
mod collections;
mod compare;
mod evicted;
mod inventory;
mod other;
mod storage;
mod versions;

pub use collections::{Collection, gc_mode};
pub use compare::{CommitComparison, OutputChange, OutputSize};
pub use evicted::EvictedOutput;
pub use other::{StorageCachedOp, StorageIntermediate, StorageOther};
pub use storage::{Keeper, StorageBreakdown, StoredTable, StoredVersion};
