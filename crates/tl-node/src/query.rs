//! Execute authorized interactive queries on a node. Planning a schema is
//! synchronous. Input and physical execution start only on the first pull.
use arrow_array::RecordBatch;
use futures::{StreamExt, stream};
use tl_core::{Result, runtime};
use tl_pack::ArtifactReader;
use tl_sql::{Batches, CatalogView, DataFusion, PreparedQuery};
use tokio::sync::mpsc;

/// Run a single authorized pack transfer on the embedded worker.
pub fn upload(
    data: tl_pack::Outbound,
    grant: Vec<tl_pack::PackGrant>,
) -> futures::future::BoxFuture<'static, Result<Vec<String>>> {
    data(grant)
}

/// Keep enough scratch for every compute slot, even if an interactive
/// sort starts just before admission. Only the remaining bytes can spill.
pub(super) fn spill(capacity: &tl_job::Capacity) -> u64 {
    let slots = u64::from(capacity.cpu_millis / 1000).min(capacity.ram_bytes >> 29);
    capacity.disk_bytes.saturating_sub(slots << 29).min(2 << 30)
}

/// One execution context and shared memory pool per joined node.
pub fn query_worker<A: ArtifactReader + Send + 'static>(
    memory_bytes: usize,
    partitions: usize,
) -> Result<impl Fn(PreparedQuery, Vec<CatalogView>, A) -> Result<Batches> + Send + Sync> {
    let temp = crate::local_capacity(&std::env::temp_dir())?;
    let engine = DataFusion::with_spill(memory_bytes, partitions, spill(&temp))?;
    Ok(move |request, views: Vec<CatalogView>, access: A| {
        let rows =
            engine.query_pruned(request, &views, move |scan, prune| access.scan_pruned(scan, prune))?;
        Ok(deliver(rows))
    })
}

// A lost worker never becomes a successful EOF. Reserve the only handoff
// slot before polling so a slow client cannot cause an unbounded drain.
async fn serve(mut input: Batches, output: mpsc::Sender<Option<Result<RecordBatch>>>) {
    while let Ok(permit) = output.reserve().await {
        let item = tokio::select! {
            biased;
            () = output.closed() => return,
            batch = input.next() => batch,
        };
        let terminal = !matches!(&item, Some(Ok(_)));
        permit.send(item);
        if terminal {
            return;
        }
    }
}

fn deliver(input: Batches) -> Batches {
    let schema = input.schema().clone();
    let (output, rx) = mpsc::channel(1);
    let stream = stream::once(async move {
        tokio::spawn(serve(input, output));
        receive(rx)
    })
    .flatten();
    Batches::new(schema, stream)
}

fn receive(
    mut rx: mpsc::Receiver<Option<Result<RecordBatch>>>,
) -> impl futures::Stream<Item = Result<RecordBatch>> {
    stream::poll_fn(move |cx| {
        rx.poll_recv(cx).map(|item| match item {
            Some(batch) => batch,
            None => Some(Err(runtime("SQL worker stopped before EOF"))),
        })
    })
}

#[cfg(test)]
#[path = "../tests/query/mod.rs"]
mod tests;

/// Transfer immutable encoded columns in the embedded worker. Both owners
/// independently authorize the operation and neither receives the payload.
pub fn copy_pack(
    source: Vec<u8>,
    destination: Vec<u8>,
) -> futures::future::BoxFuture<'static, Result<Vec<String>>> {
    Box::pin(async move {
        let invalid = || tl_core::invalid("invalid copy assignment");
        let reads: Vec<tl_pack::ReadGrant> = serde_json::from_slice(&source).map_err(|_| invalid())?;
        let writes: Vec<tl_pack::PackGrant> = serde_json::from_slice(&destination).map_err(|_| invalid())?;
        if reads.is_empty() || reads.len() > 512 || writes.len() > 768 || writes.is_empty() {
            return Err(invalid());
        }
        let mut tags = Vec::new();
        for write in writes {
            tags.push(write.copy(&reads).await?);
        }
        Ok(tags)
    })
}
