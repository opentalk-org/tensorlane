//! Bucket run-length slicing helpers (`bucket_runs`, `bucket_ids`).
//! (Superseded lazy-bucket fragment skipping is replaced by Value-Edge supergroup O(1) skip.)

use crate::bucket::P;
use crate::chain::column;
use arrow_array::{Array, RecordBatch, cast::AsArray};
use fg_logic::{keys::value_keys, loops::bucket_of};
use fg_model::Result;
use fg_model::ids::{FileId, TableId};
use fg_model::wire::Msg;
use fg_store::objstore::Store;
use std::collections::BTreeSet;

pub(crate) struct LazyBucket;

/// Run-length `(bucket, start, len)` slices of `by` in `batch`.
pub(crate) fn bucket_runs(batch: &RecordBatch, by: &str) -> Result<Vec<(u32, usize, usize)>> {
    let col = column(batch, by)?;
    let mut runs: Vec<(u32, usize, usize)> = vec![];
    let mut push = |b, start, len| match runs.last_mut() {
        Some(last) if last.0 == b => last.2 += len,
        _ => runs.push((b, start, len)),
    };
    if let Some(ints) = col.as_primitive_opt::<arrow_array::types::Int64Type>()
        && ints.null_count() == 0
    {
        let (vals, mut i) = (ints.values(), 0);
        while i < vals.len() {
            let (v, start) = (vals[i], i);
            while i < vals.len() && vals[i] == v {
                i += 1;
            }
            push(bucket_of(&value_keys(&col.slice(start, 1))?[0], P), start, i - start);
        }
    } else {
        for (i, k) in value_keys(col)?.iter().enumerate() {
            push(bucket_of(k, P), i, 1);
        }
    }
    Ok(runs)
}

pub(crate) fn bucket_ids(batch: &RecordBatch, by: &str) -> Result<Vec<u32>> {
    let mut out = Vec::with_capacity(batch.num_rows());
    for (b, _, len) in bucket_runs(batch, by)? {
        out.resize(out.len() + len, b);
    }
    Ok(out)
}

impl LazyBucket {
    pub(crate) fn for_stream(
        _store: &Store,
        _lease: &crate::engine::Lease,
        _spec: &crate::chain::Spec,
        _by: &str,
    ) -> Option<LazyBucket> {
        None
    }

    pub(crate) fn skips(&self, _table: TableId) -> BTreeSet<FileId> {
        BTreeSet::new()
    }

    pub(crate) async fn step(
        &mut self,
        _msg: Msg,
    ) -> Result<Option<(BTreeSet<u32>, Vec<FileId>, Vec<RecordBatch>)>> {
        Ok(None)
    }
}
