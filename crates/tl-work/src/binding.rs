//! How one query input reads the columns of stored tables.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::Schema;

/// Projected columns from a single stored occurrence. Empty sources mean
/// that the visible schema already has the physical ordinal order.
#[derive(Serialize, Deserialize)]
pub struct ReadBinding {
    pub root: Hash,
    pub fields: Schema,
    pub rows: u64,
    pub inline: Map<usize, u64>,
    pub sources: Vec<(Hash, Schema)>,
    pub columns: Vec<Option<(usize, usize)>>,
}

impl ReadBinding {
    /// Read a column's byte values as the descriptors that store them, next
    /// to `inline` rows of values without one. The stored schema stays bytes,
    /// so the visible column becomes a projection of it.
    pub fn read_by_reference(&mut self, column: usize, inline: u64) {
        if self.sources.is_empty() {
            self.sources.push((self.root.clone(), self.fields.clone()));
            self.columns = (0..self.fields.len()).map(|i| Some((0, i))).collect();
        }
        let ty = &mut self.fields[column].ty;
        *ty = ty.by_reference();
        if inline > 0 {
            self.inline.entry(column).or_insert(inline);
        }
    }
}
