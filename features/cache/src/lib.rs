//! The per-cell cache (design §4): cell keys computed in Rust over Arrow arrays, and each
//! op's cache entries in `store/cache/<op>.lance`, probed by key through a scalar index.

mod keys;
mod store;

pub use keys::{cell_keys, hash_row_values};
pub use store::{CACHE_INDEX, CACHE_KEY, OpCache, entry_keys};
