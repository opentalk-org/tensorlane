//! The per-cell cache (design §4): cell keys computed in Rust over Arrow arrays, and each
//! op's cache entries in `store/cache/<op>.lance`, probed by key through a scalar index, and
//! retention (`fg gc`).

mod gc;
mod history;
mod keys;
mod keyset;
mod probe;
mod store;

pub use gc::{GC_INTERVAL, GcReport, collect, retention, targets};
pub use history::{drop_job, remove_project};
pub use keys::{cell_keys, hash_row_values};
pub use keyset::KeySet;

pub use probe::merge_probe;

pub use store::{
    CACHE_KEY, OpCache, cell_entries, entries_of, entry_keys, index as index_cache, snapshot,
};
