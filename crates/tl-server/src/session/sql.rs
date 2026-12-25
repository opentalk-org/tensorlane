//! Read a query to its end, and encode it as Arrow IPC for a `tl` session.
use super::{Budget, Lane, stream};
use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use futures::StreamExt;
use tl_coord::QueryResult;
use tl_core::{Result, runtime};

/// What an encoder is given: the schema once, each batch, then the end.
pub(super) enum Item<'a> {
    Schema(&'a Schema),
    Batch(RecordBatch),
    End,
}

/// Run on a blocking thread. A reader that goes away (`closed`) wakes a
/// wait for the next batch and ends the query.
pub(super) fn drive<C: Future<Output = ()>>(
    mut result: QueryResult,
    mut budget: Budget,
    closed: impl Fn() -> C,
    mut write: impl FnMut(Item<'_>) -> Result<()>,
) -> Result<()> {
    let handle = tokio::runtime::Handle::current();
    let batches = result.batches();
    write(Item::Schema(batches.schema()))?;
    loop {
        let item = handle.block_on(async {
            tokio::select! {
                biased;
                () = closed() => Err(runtime("the reader is gone")),
                item = batches.next() => Ok(item),
            }
        })?;
        let Some(batch) = item else { return write(Item::End) };
        let batch = batch?;
        budget.batch(&batch)?;
        write(Item::Batch(batch))?;
    }
}

pub(super) async fn stream(lane: &Lane, result: QueryResult, budget: Budget) -> Result<()> {
    stream::encode(lane, 0, move |sink| {
        let sender = sink.sender.clone();
        let mut sink = Some(sink);
        let mut writer = None;
        drive(
            result,
            budget,
            || sender.closed(),
            |item| {
                if let Item::Schema(schema) = &item {
                    let sink = sink.take().ok_or_else(|| runtime("a query has one schema"))?;
                    writer = Some(StreamWriter::try_new(sink, schema).map_err(runtime)?);
                }
                let writer = writer.as_mut().ok_or_else(|| runtime("rows came before their schema"))?;
                match item {
                    Item::Schema(_) => writer.flush(),
                    Item::Batch(batch) => writer.write(&batch).and_then(|()| writer.flush()),
                    Item::End => writer.finish(),
                }
                .map_err(runtime)
            },
        )
    })
    .await
}
