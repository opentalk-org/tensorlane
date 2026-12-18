//! Execute authorized interactive queries on a node. Planning a schema is
//! synchronous. Input and physical execution start only on the first pull.
use arrow_array::RecordBatch;
use futures::{StreamExt, stream};
use tl_core::{Result, runtime};
use tl_sql::{Batches, CatalogView, DataFusion, PreparedQuery};
use tl_store::{ArtifactReader, QueryAccess};
use tokio::sync::mpsc;

/// One execution context and shared memory pool per joined node.
pub fn query_worker<S>(
    memory_bytes: usize,
    partitions: usize,
) -> Result<impl Fn(PreparedQuery, Vec<CatalogView>, QueryAccess<S>) -> Result<Batches> + Send + Sync>
where
    QueryAccess<S>: ArtifactReader + Send + 'static,
{
    let engine = DataFusion::new(memory_bytes, partitions)?;
    Ok(move |request, views: Vec<CatalogView>, access: QueryAccess<S>| {
        let rows = engine.query_prepared(request, &views, move |scan| access.scan(scan))?;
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
