//! What changed between two versions of a table, by `_id`. Versions share unchanged
//! fragments (design §8), so only fragments that differ are read: the cost follows the
//! change, not the table size.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use arrow::array::{ArrayRef, AsArray, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use fg_core::{Error, Key, Result};
use futures::{Stream, TryStreamExt};
use lance::Dataset;
use lance::table::format::Fragment;

use crate::tables::columns::is_internal;

/// Rows added, changed or moved (a new `_pos`), and rows deleted, from `old` to `new`.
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

/// What a diff found.
#[derive(Debug, PartialEq, Eq)]
pub enum Diff {
    Rows(VersionDiff),
    /// More rows differ than the diff's limit: the caller treats every row as changed.
    TooLarge,
}

/// The `limit` callers pass: a diff holds an `_id` and a hash for at most about this many
/// rows of each version at once, and returns at most this many `_id`s.
pub const DIFF_ROWS: usize = 1 << 18;

/// Passes a diff makes at most; past them it is `TooLarge` before reading anything, so a
/// diff reads each changed fragment at most this many times.
const PASSES: u64 = 4;

/// Hash of the user-visible values of each row (`crate::cache::hash_row_values`).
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

/// One of `count` disjoint sets of `_id`s that a diff compares in turn.
#[derive(Clone, Copy)]
struct Part {
    index: u64,
    count: u64,
}

impl Part {
    fn holds(&self, id: &str) -> bool {
        let mut h = DefaultHasher::new();
        id.hash(&mut h);
        h.finish() % self.count == self.index
    }
}

async fn hashes(
    ds: &Dataset,
    fragments: &[Fragment],
    hasher: RowHasher,
    part: Part,
) -> Result<HashMap<String, Key>> {
    if fragments.is_empty() {
        return Ok(HashMap::new());
    }
    let columns: Vec<String> = ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .filter(|n| {
            matches!(n.as_str(), "_id" | "_parent" | "_pos")
                || !(n.starts_with('_') || is_internal(n))
        })
        .collect();
    let mut scan = ds.scan();
    scan.with_fragments(fragments.to_vec());
    scan.project(&columns).map_err(Error::storage)?;
    let batches = scan.try_into_stream().await.map_err(Error::storage)?;
    hash_batches(batches.map_err(Error::storage), hasher, part).await
}

/// Each batch is hashed before the next is read: memory holds one batch of rows, plus an
/// `_id` and a hash per row of `part`.
async fn hash_batches(
    mut batches: impl Stream<Item = Result<RecordBatch>> + Unpin,
    hasher: RowHasher,
    part: Part,
) -> Result<HashMap<String, Key>> {
    let mut out = HashMap::new();
    while let Some(mut b) = batches.try_next().await? {
        let id = |b: &RecordBatch| {
            b.column_by_name("_id")
                .map(|c| c.as_string::<i32>().clone())
                .ok_or_else(|| Error::Storage("table without _id".into()))
        };
        if part.count > 1 {
            let ids = id(&b)?;
            let keep: BooleanArray = ids
                .iter()
                .map(|i| Some(part.holds(i.unwrap_or(""))))
                .collect();
            b = filter_record_batch(&b, &keep).map_err(Error::storage)?;
        }
        let ids = id(&b)?;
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

/// The rows that differ between two versions of one dataset, or `TooLarge` when more than
/// `limit` do or the changed fragments hold more than `PASSES` times `limit` rows. The
/// changed fragments are read in passes of about `limit` rows each.
pub async fn diff_versions(
    old: &Dataset,
    new: &Dataset,
    hasher: RowHasher,
    limit: usize,
) -> Result<Diff> {
    let (gone, came) = (changed_fragments(old, new), changed_fragments(new, old));
    let rows =
        |fs: &[Fragment]| -> usize { fs.iter().map(|f| f.physical_rows.unwrap_or(limit)).sum() };
    let count = rows(&gone).max(rows(&came)).div_ceil(limit.max(1)).max(1) as u64;
    if count > PASSES {
        return Ok(Diff::TooLarge);
    }
    let mut diff = VersionDiff::default();
    for index in 0..count {
        let part = Part { index, count };
        let before = hashes(old, &gone, hasher, part).await?;
        let after = hashes(new, &came, hasher, part).await?;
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
        if diff.changed.len() + diff.deleted.len() > limit {
            return Ok(Diff::TooLarge);
        }
    }
    diff.changed.sort();
    diff.deleted.sort();
    Ok(Diff::Rows(diff))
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
        let out = hash_batches(batches, counting, Part { index: 0, count: 1 })
            .await
            .unwrap();
        assert_eq!(out.len(), 8);
    }

    static MOST: AtomicUsize = AtomicUsize::new(0);

    /// Hashes the `x` column, recording the most rows hashed in one call.
    fn by_x(values: &[ArrayRef], rows: usize) -> Vec<Key> {
        MOST.fetch_max(rows, Ordering::SeqCst);
        let x = values
            .iter()
            .find_map(|v| v.as_any().downcast_ref::<Int64Array>())
            .unwrap();
        (0..rows)
            .map(|i| Key::of(&x.value(i).to_le_bytes()))
            .collect()
    }

    async fn two_versions(
        rows: usize,
        changed: usize,
    ) -> (fg_testing::TempStore, Dataset, Dataset) {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = crate::tables::Tables::new(store);
        let batch = |n: usize, add: i64| {
            let user = RecordBatch::try_from_iter([(
                "x",
                Arc::new(Int64Array::from_iter_values((0..n as i64).map(|i| i + add))) as ArrayRef,
            )])
            .unwrap();
            crate::tables::with_system_columns(
                crate::tables::SystemColumns {
                    ids: (0..n).map(|i| format!("r{i}")).collect(),
                    positions: (0..n as u64).map(|i| vec![i]).collect(),
                    job: None,
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        let v1 = t
            .upsert_rows("t", vec![batch(rows, 0)])
            .await
            .unwrap()
            .unwrap();
        let v2 = t
            .upsert_rows("t", vec![batch(changed, 1)])
            .await
            .unwrap()
            .unwrap();
        let (old, new) = (t.at("t", v1).await.unwrap(), t.at("t", v2).await.unwrap());
        (tmp, old, new)
    }

    #[tokio::test]
    async fn a_diff_reads_a_large_change_in_passes_of_its_limit() {
        let (_tmp, old, new) = two_versions(2000, 5).await;
        let d = diff_versions(&old, &new, by_x, 600).await.unwrap();
        let ids: Vec<String> = (0..5).map(|i| format!("r{i}")).collect();
        assert_eq!(
            d,
            Diff::Rows(VersionDiff {
                changed: ids,
                deleted: vec![]
            })
        );
        let most = MOST.load(Ordering::SeqCst);
        assert!(
            most <= 750,
            "{most} rows hashed at once with a limit of 600"
        );
    }

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    fn calls(_: &[ArrayRef], rows: usize) -> Vec<Key> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        vec![Key::of(&[]); rows]
    }

    #[tokio::test]
    async fn a_diff_past_its_passes_reads_nothing() {
        let (_tmp, old, new) = two_versions(100, 1).await;
        let d = diff_versions(&old, &new, calls, 100 / PASSES as usize - 1).await;
        assert_eq!(d.unwrap(), Diff::TooLarge);
        assert_eq!(CALLS.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_diff_of_more_rows_than_its_limit_is_too_large() {
        let (_tmp, old, new) = two_versions(100, 100).await;
        assert_eq!(
            diff_versions(&old, &new, by_x, 60).await.unwrap(),
            Diff::TooLarge
        );
        assert!(matches!(
            diff_versions(&old, &new, by_x, 100).await.unwrap(),
            Diff::Rows(d) if d.changed.len() == 100
        ));
    }
}
