//! Adapter bridging the store's object-backed `ValueIndex` to `tl_exec::ValueIndex`.
use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use tl_core::Result;
use tl_exec::{ValueEntry, ValueIndex, ValueKey};

/// The index and its store: concurrent jobs of one store share in-flight values.
pub(super) struct Cache(pub(super) Box<dyn tl_pack::ValueLookup>, pub(super) String);

impl Cache {
    /// Bind a job's index when its stage reuses values. Concurrent jobs of one
    /// store share in-flight values on this node (tl-exec single-flight).
    pub(super) fn bind(
        stage: &tl_work::StageWork,
        lease: &tl_job::Lease,
        lookup: impl FnOnce() -> Box<dyn tl_pack::ValueLookup>,
    ) -> Option<Self> {
        stage.value_policy.is_some().then(|| Self(lookup(), lease.store.0.clone()))
    }
}

fn items(entries: &[ValueEntry]) -> Vec<tl_pack::ValueEntry> {
    entries
        .iter()
        .map(|e| tl_pack::ValueEntry {
            arg_digest: e.digest.clone(),
            key_bytes: e.key.to_vec(),
            output: e.batch.clone(),
        })
        .collect()
}

impl ValueIndex for Cache {
    fn probe_batch<'a>(
        &'a self,
        op_hash: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        let queries: Vec<(String, Vec<u8>)> =
            keys.iter().map(|k| (k.digest.clone(), k.key.to_vec())).collect();
        Box::pin(async move { self.0.probe(op_hash, &queries).await })
    }

    fn record_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        let items = items(entries);
        Box::pin(async move { self.0.record(op_hash, &items).await })
    }

    fn commit_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        let items = items(entries);
        Box::pin(async move { self.0.commit(op_hash, &items).await })
    }

    fn flight_scope(&self) -> Option<&str> {
        Some(&self.1)
    }

    fn measured<'a>(&'a self, op_hash: &'a str) -> BoxFuture<'a, Option<u64>> {
        // Unreadable means unmeasured: the call runs and is measured again.
        Box::pin(async move { self.0.measured(op_hash).await.ok().flatten() })
    }

    fn remember<'a>(&'a self, op_hash: &'a str, ns: u64) -> BoxFuture<'a, ()> {
        // Disposable (docs/storage.md): a lost write only delays reuse.
        Box::pin(async move {
            let _ = self.0.remember(op_hash, ns).await;
        })
    }
}

impl<A> super::Bound<'_, A> {
    /// The value index is disposable (docs/storage.md): a failed flush only
    /// loses reuse, so it never fails the job.
    pub(super) async fn flush_values(&self) {
        if let Some(cache) = &self.value_index {
            let _ = cache.0.flush().await;
        }
    }
}
