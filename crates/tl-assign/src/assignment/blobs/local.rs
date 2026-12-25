//! The embedded store's side of a local job's blob client.
use crate::assignment::blobs::*;
use bytes::Bytes;
use futures::future::BoxFuture;
use std::sync::atomic::Ordering;
use tl_pack::{Blob, Operation, WorkerBlobs};

/// A local job's blob client, bound to the job's lease and scratch pool.
pub(crate) fn worker_blobs<'a, S: ObjectStore + Clone + 'static>(access: &JobAccess<S>) -> WorkerBlobs<'a> {
    let store = access.read_store(access.pin_blobs);
    let state = access.state.clone();
    let live = access.write.authorized.clone();
    let transfer = move |operation| -> BoxFuture<'static, Result<Vec<Bytes>>> {
        let (store, state, live) = (store.clone(), state.clone(), live.clone());
        Box::pin(async move {
            let check = || {
                if !live.load(Ordering::Acquire) {
                    return Err(Error::PlanStale);
                }
                current(&state)
            };
            check()?;
            let data = match operation {
                Operation::Check => Vec::new(),
                Operation::Read(d, r) => vec![store.blob_range(&Blob::Descriptor(d), r).await?],
                Operation::Dense(ds) => store.read_blobs(&ds).await?,
                Operation::File(file, len, ram) => vec![store.upload_file(file, len, ram).await?],
                Operation::Write(values) => {
                    store.pack_blobs(&values, false).await?;
                    Vec::new()
                }
            };
            check()?;
            Ok(data)
        })
    };
    WorkerBlobs::local(
        Box::new(transfer),
        access.auto.blob_temp.clone(),
        access.auto.own_blob_bytes.clone(),
        access.outbox.pool.clone(),
    )
}
