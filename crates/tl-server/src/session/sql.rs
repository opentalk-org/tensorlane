//! Stream Arrow IPC and wake blocked encoders on cancellation.
use super::{Lane, stream};
use arrow_ipc::writer::StreamWriter;
use futures::StreamExt;
use tl_coord::QueryResult;
use tl_core::{Result, runtime};

pub(super) async fn stream(lane: &Lane, mut result: QueryResult) -> Result<()> {
    stream::encode(lane, 0, move |sink| {
        let handle = tokio::runtime::Handle::current();
        let sender = sink.sender.clone();
        let batches = result.batches();
        let mut writer = StreamWriter::try_new(sink, batches.schema()).map_err(runtime)?;
        writer.flush().map_err(runtime)?;
        loop {
            let item = handle.block_on(async {
                tokio::select! {
                    biased;
                    ()=sender.closed()=> None,
                    item=batches.next()=>item,
                }
            });
            let Some(batch) = item else { break };
            writer.write(&batch?).map_err(runtime)?;
            writer.flush().map_err(runtime)?;
        }
        writer.finish().map_err(runtime)
    })
    .await
}
