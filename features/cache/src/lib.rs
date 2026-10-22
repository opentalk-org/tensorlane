//! The per-cell cache (design §4): cell keys computed in Rust over Arrow arrays, and each
//! op's cache entries in `store/cache/<op>.lance`, probed by key through a scalar index, and
//! retention (`fg gc`).

mod gc;
mod keys;
mod keyset;
mod probe;
mod store;

pub use gc::{DEFAULT_RETENTION, GcReport, collect, parse_retention};
pub use keys::{cell_keys, hash_row_values};
pub use keyset::{KEYSET_CAP, KeySet, SortedKeys, missing_from};
pub use probe::merge_probe;
pub use store::{CACHE_INDEX, CACHE_KEY, OpCache, cell_entries, entry_keys, index as index_cache};
