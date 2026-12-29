//! What a writer knows about the blocks that it stored, so that a table can list them without reading them.
use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::storage::{RawHash, bytes};

/// Bound of an orderable column. Booleans and timestamps count as integers.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Stat {
    Int(i64),
    /// Never NaN, which has no place in the order that comparisons use.
    Float(f64),
    Bytes(#[serde(serialize_with = "bytes")] Vec<u8>),
}

impl Stat {
    /// Order of values as filters see them, in which -0.0 is below 0.0. `None` for different types.
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) => Some(a.total_cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

impl PartialEq for Stat {
    fn eq(&self, other: &Self) -> bool {
        self.compare(other) == Some(Ordering::Equal)
    }
}

impl Eq for Stat {}

/// Range of the values that are not null. A missing bound says nothing about the values.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    pub min: Option<Stat>,
    pub max: Option<Stat>,
    /// Number of nulls, or an upper bound of it if not `exact`.
    pub nulls: u64,
    /// Whether these describe one state of a chunk. Once it was overlaid they cover several, even after a
    /// rollback, and can no longer prove that every value is null.
    pub exact: bool,
}

/// One column of a stored block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnMeta {
    /// Hash of the values, equal for equal values in any encoding.
    pub col_id: RawHash,
    pub stats: Stats,
}

/// One stored block. The extents of its columns are the next ones in the output that lists it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockMeta {
    pub rows: u64,
    pub columns: Vec<ColumnMeta>,
}
