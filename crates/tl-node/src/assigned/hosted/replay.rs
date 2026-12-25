//! A failed call may retain checked successes, independently of any blocks
//! already sent to the provisional output writer. Only signed PUTs carry data.
use super::*;

impl recovery::Recovery for Remote<'_> {
    fn recovery_size(&self) -> Option<usize> {
        self.inputs.recovery_size
    }
    fn holds_rows(&self) -> bool {
        self.inputs.holds_rows
    }
    fn live_recovery(&self) -> bool {
        self.inputs.live_recovery
    }
    fn closed_iterator(&self) -> bool {
        self.inputs.closed_iterator
    }
    fn resuming(&self) -> bool {
        self.inputs.resuming()
    }
    async fn resume_rows(&self) -> Result<Option<tl_pack::Replay>> {
        self.inputs.resume_rows(self.task.operation.outputs.get("")).await
    }
    async fn save_rows(&self, coverage: tl_pack::Retained, batch: RecordBatch) -> Result<()> {
        let _guard = self.lane.exchange.lock().await;
        let mut header = vec![b'R'];
        serde_json::to_writer(&mut header, &(coverage, batch.num_rows())).map_err(runtime)?;
        self.lane.stream.send(Payload::Bytes(header.into())).await?;
        let mut blocks = BlockInfo::encode(&self.task.operation.outputs[""], None, stream::iter([Ok(batch)]));
        while let Some((info, data)) = blocks.try_next().await? {
            send(self.lane, Ok(Some(info))).await?;
            let grant: WriteGrant = receive(self.lane).await?;
            send(self.lane, Ok(grant.upload(data).await?)).await?;
        }
        send(self.lane, Ok(None::<BlockInfo>)).await?;
        receive(self.lane).await
    }
}
