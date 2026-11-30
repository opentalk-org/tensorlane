//! `index=` key-map runs. Owner: S-data.

use arrow_array::Array;
use fg_model::Result;
use fg_model::ids::Key;

/// 8-byte order-preserving prefix ‖ first 8 bytes of the value key, per row.
pub fn index_keys(_col: &dyn Array) -> Result<Vec<Key>> {
    todo!("S-data")
}
