//! The local job's worker interface: the embedded store serves the
//! worker's reads, writes and job queries in process.
use crate::assignment::*;

impl<S: ObjectStore + Clone + 'static> AssignedStreams for JobAccess<S> {
    fn delivery_order(&self, unit: &UnitKey, domain: &str, rows: usize) -> Result<Option<Vec<u32>>> {
        JobAccess::delivery_order(self, unit, domain, rows)
    }
    fn completion_order(&self) -> bool {
        JobAccess::completion_order(self)
    }
    fn has_bundle(&self) -> bool {
        JobAccess::has_bundle(self)
    }
    fn coverage(&self, scopes: u64) -> Result<tl_work::Coverage> {
        JobAccess::coverage(self, scopes)
    }
    fn fields(&self) -> Result<Map<SlotKey, Field>> {
        JobAccess::fields(self)
    }
    fn was_auto_dropped(&self) -> bool {
        JobAccess::was_auto_dropped(self)
    }
    fn own_blob_bytes(&self) -> u64 {
        JobAccess::own_blob_bytes(self)
    }
    fn set_wait_clock(&mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        JobAccess::set_wait_clock(self, clock)
    }
    fn partition_cache(&self) -> Option<tl_pack::PartitionCache> {
        JobAccess::partition_cache(self)
    }
    fn record_failure_logs(&self, lines: Vec<tl_work::LogLine>) -> Result<()> {
        JobAccess::record_failure_logs(self, lines)
    }
    fn recovery_size(&self) -> Option<usize> {
        JobAccess::recovery_size(self)
    }
    fn holds_rows(&self) -> bool {
        JobAccess::holds_rows(self)
    }
    fn live_recovery(&self) -> bool {
        JobAccess::live_recovery(self)
    }
    fn closed_iterator(&self) -> bool {
        JobAccess::closed_iterator(self)
    }
    fn resuming_rows(&self) -> bool {
        JobAccess::resuming_rows(self)
    }
    fn value_index(&self) -> Box<dyn tl_pack::ValueLookup> {
        Box::new(tl_owner::ValueIndex::new(self.store.clone()))
    }
    fn worker_blobs<'a>(&self) -> WorkerBlobs<'a> {
        blobs::local::worker_blobs(self)
    }
    fn input(&self, slot: &str, unit: &UnitKey) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.open_input(slot, unit)
    }
    fn selection_input(
        &self,
        actions: &[tl_work::SliceAction],
        port: &str,
    ) -> Result<tl_pack::PredicateInput> {
        self.previous(actions, port)
    }
    async fn select(
        &mut self,
        decisions: Map<String, BoxStream<'_, Result<Vec<usize>>>>,
    ) -> Result<tl_work::ChangedUnit> {
        self.apply(decisions).await
    }

    async fn actor_state(&self, actor: &tl_graph::ActorId, execution: &str) -> Result<Vec<u8>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        let state = self
            .journal
            .as_ref()
            .ok_or_else(|| invalid("no actor assigned"))?
            .load(&self.store, actor, execution)
            .await?;
        current(&self.state)?;
        self.write.live(&self.store)?;
        Ok(state)
    }
    async fn actor_states(&self, scopes: u64, states: Vec<u8>) -> Result<()> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        self.journal
            .as_ref()
            .ok_or_else(|| invalid("no actor assigned"))?
            .stage(&self.store, scopes, states)
            .await?;
        current(&self.state)?;
        self.write.live(&self.store)
    }

    async fn save_rows(&self, coverage: tl_pack::Retained, output: RecordBatch) -> Result<()> {
        self.save_successes(coverage, output).await
    }
    async fn resume_rows(&self) -> Result<Option<tl_pack::Replay>> {
        self.read_successes().await
    }
    async fn persist_outputs(
        &self,
        unit: UnitKey,
        frames: impl Stream<Item = Result<tl_pack::OutputFrame>> + Send,
    ) -> Result<Map<String, PortReceipt>> {
        self.save_outputs(unit, frames).await
    }
    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        if self.refresh.is_some() {
            return Err(Error::PlanStale);
        }
        let pages = self.write.literal()?;
        self.commit(destination, stream::iter(pages)).await
    }
}
