//! What changed between two versions of a table, by `_id`. Versions share unchanged
//! fragments (design §8), so only fragments that differ are read: the cost follows the
//! change, not the table size.

use std::collections::HashMap;

use arrow::array::{ArrayRef, AsArray, RecordBatch};
use fg_core::{Error, Key, Result};
use futures::{Stream, TryStreamExt};
use lance::Dataset;
use lance::table::format::Fragment;

use crate::columns::is_internal;

/// Rows added or changed, and rows deleted, from `old` to `new`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct VersionDiff {
    pub changed: Vec<String>,
    pub deleted: Vec<String>,
}

impl VersionDiff {
    pub fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.deleted.is_empty()
    }

    /// Every `_id` whose row differs between the versions.
    pub fn ids(&self) -> impl Iterator<Item = &String> {
        self.changed.iter().chain(self.deleted.iter())
    }
}

/// Hash of the user-visible values of each row (`fg_cache::hash_row_values`).
pub type RowHasher = fn(&[ArrayRef], usize) -> Vec<Key>;

fn changed_fragments(a: &Dataset, b: &Dataset) -> Vec<Fragment> {
    let theirs: HashMap<u64, &Fragment> =
        b.manifest().fragments.iter().map(|f| (f.id, f)).collect();
    a.manifest()
        .fragments
        .iter()
        .filter(|f| theirs.get(&f.id).copied() != Some(f))
        .cloned()
        .collect()
}

async fn hashes(
    ds: &Dataset,
    fragments: Vec<Fragment>,
    hasher: RowHasher,
) -> Result<HashMap<String, Key>> {
    if fragments.is_empty() {
        return Ok(HashMap::new());
    }
    let columns: Vec<String> = ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .filter(|n| n == "_id" || n == "_parent" || !(n.starts_with('_') || is_internal(n)))
        .collect();
    let mut scan = ds.scan();
    scan.with_fragments(fragments);
    scan.project(&columns).map_err(Error::storage)?;
    let batches = scan.try_into_stream().await.map_err(Error::storage)?;
    hash_batches(batches.map_err(Error::storage), hasher).await
}

/// Each batch is hashed before the next is read: memory holds one batch of rows, plus an
/// `_id` and a hash per row.
async fn hash_batches(
    mut batches: impl Stream<Item = Result<RecordBatch>> + Unpin,
    hasher: RowHasher,
) -> Result<HashMap<String, Key>> {
    let mut out = HashMap::new();
    while let Some(b) = batches.try_next().await? {
        let ids = b
            .column_by_name("_id")
            .ok_or_else(|| Error::Storage("table without _id".into()))?
            .as_string::<i32>()
            .clone();
        let values: Vec<ArrayRef> = b
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() != "_id")
            .map(|(i, _)| b.column(i).clone())
            .collect();
        let h = hasher(&values, b.num_rows());
        for (i, h) in h.into_iter().enumerate() {
            out.insert(ids.value(i).to_string(), h);
        }
    }
    Ok(out)
}

/// The rows that differ between two versions of one dataset.
pub async fn diff_versions(old: &Dataset, new: &Dataset, hasher: RowHasher) -> Result<VersionDiff> {
    let before = hashes(old, changed_fragments(old, new), hasher).await?;
    let after = hashes(new, changed_fragments(new, old), hasher).await?;
    let mut diff = VersionDiff::default();
    for (id, h) in &after {
        if before.get(id) != Some(h) {
            diff.changed.push(id.clone());
        }
    }
    for id in before.keys() {
        if !after.contains_key(id) {
            diff.deleted.push(id.clone());
        }
    }
    diff.changed.sort();
    diff.deleted.sort();
    Ok(diff)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;

    use super::*;

    static HASHED: AtomicUsize = AtomicUsize::new(0);

    fn counting(_: &[ArrayRef], rows: usize) -> Vec<Key> {
        HASHED.fetch_add(1, Ordering::SeqCst);
        (0..rows).map(|i| Key::of(&[i as u8])).collect()
    }

    #[tokio::test]
    async fn the_diff_reads_the_next_batch_only_after_hashing_the_last() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("x", DataType::Int64, false),
        ]));
        let batches = futures::stream::iter(0..4).map(move |i: usize| {
            if HASHED.load(Ordering::SeqCst) != i {
                return Err(Error::Storage(format!(
                    "batch {i} read before batch {} was hashed",
                    i - 1
                )));
            }
            let ids = StringArray::from(vec![format!("a{i}"), format!("b{i}")]);
            let x = Int64Array::from(vec![i as i64, i as i64]);
            Ok(RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), Arc::new(x)]).unwrap())
        });
        let out = hash_batches(batches, counting).await.unwrap();
        assert_eq!(out.len(), 8);
    }
}
