use crate::assignment::*;
use std::sync::atomic::{AtomicBool, AtomicU64};
use tl_owner::Payloads;

impl Drop for JobGrant {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            *state = State::Revoked;
        }
    }
}

impl JobGrant {
    pub fn matches<S>(&self, payloads: &Payloads<S>, node: &OpNode, receipt: &tl_work::UnitReceipt) -> bool {
        Arc::ptr_eq(&self.owner, payloads.writers())
            && self.node == node.id
            && self.operation == node.op_hash
            && receipt.node == self.node
            && self.unit == receipt.unit
            && receipt.ports.keys().eq(node.outputs.keys())
    }

    pub fn accept(self, receipt: &Map<String, PortReceipt>, coverage: &Coverage) -> Result<Box<Written>> {
        let mut guard = self.state.lock().map_err(|_| Error::PlanStale)?;
        match std::mem::replace(&mut *guard, State::Revoked) {
            State::Written(actual) if &actual.ports == receipt && &actual.coverage == coverage => Ok(actual),
            _ => Err(invalid("receipt does not match the live output grant")),
        }
    }
}

impl<S: ObjectStore + Clone + 'static> ArtifactWriter for JobAccess<S> {
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        if self.bundle.is_some() || self.refresh.is_some() {
            return Err(invalid("expected a complete output bundle"));
        }
        if self.write.is_literal() {
            return Err(invalid("literal grant refuses supplied batches"));
        }
        self.commit(destination, batches).await
    }
}

impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) async fn commit(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        self.begin()?;
        let (receipt, root, changes) = if let Some(pricing) = self.write.auto_pricing.clone() {
            let wait = self.auto.wait_ns.clone();
            let piloted = tl_stream::drive_pilot(
                self.feed.batches(batches),
                tl_stream::PilotHooks {
                    pricing,
                    blob_temp: self.auto.blob_temp.clone(),
                    wait_ns: move || wait(),
                    on_drop: |_| async {
                        self.write.mark_transient();
                        Ok(())
                    },
                    blobs: Some(blobs::local::worker_blobs(self)),
                },
            );
            self.write.persist(&self.store, destination, piloted, || current(&self.state)).await?
        } else {
            self.write
                .persist(&self.store, destination, self.feed.batches(batches), || current(&self.state))
                .await?
        };
        self.seal_dense(receipt, root, changes, None).await
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub(super) async fn seal_dense(
        &self,
        receipt: PortReceipt,
        root: TableRoot,
        changes: Option<tl_catalog::Changes>,
        ready: Option<tl_core::Hash>,
    ) -> Result<PortReceipt> {
        let scopes = if self.single_scope { 1 } else { receipt.rows };
        let original = match &self.kept {
            Some(kept) => {
                current(&self.state)?;
                let tables = tl_table::tables(&self.store);
                let carried =
                    tables.carry_original(&kept.published, &kept.original, &root, &kept.edit).await?;
                (carried != root).then_some(carried)
            }
            None => None,
        };
        let roots = Map::from([(String::new(), root)]);
        let coverage = tl_table::delivered_coverage(tl_table::table_coverage(scopes, &roots)?, ready);
        self.complete(Written {
            ports: Map::from([(String::new(), receipt.clone())]),
            roots,
            coverage,
            changes,
            original,
            merged: None,
            transient: self.write.is_transient(),
        })?;
        self.feed.close().await;
        Ok(receipt)
    }

    pub(super) fn begin(&self) -> Result<()> {
        // An actor call can matter for its state alone.
        if self.write.is_transient() && self.feed.is_empty() && self.journal.is_none() {
            return Err(invalid("temporary output has no live subscriber"));
        }
        let mut slot = self.state.lock().map_err(|_| Error::PlanStale)?;
        if !matches!(*slot, State::Open) {
            return Err(Error::PlanStale);
        }
        *slot = State::Writing;
        Ok(())
    }

    pub(super) fn complete(&self, mut written: Written) -> Result<()> {
        if let Some(log) = &self.journal {
            let offsets = if self.bundle.is_some() {
                let mut dense = tl_table::table_coverage(written.coverage.scopes, &written.roots)?;
                dense.routes = written.coverage.routes.take();
                Some(std::mem::replace(&mut written.coverage, dense).order)
            } else {
                None
            };
            written.coverage = log.bind(&self.store, written.coverage, offsets)?;
        }
        let mut state = self.state.lock().map_err(|_| Error::PlanStale)?;
        if !matches!(*state, State::Writing) {
            return Err(Error::PlanStale);
        }
        self.feed.publish(&written.roots)?;
        *state = State::Written(Box::new(written));
        Ok(())
    }
}

impl<S> JobAccess<S> {
    pub fn has_live_subscriber(&self) -> bool {
        !self.feed.is_empty()
    }

    pub fn enable_auto_drop(&mut self, grant: &mut JobGrant, pricing: tl_run::CostPricing) {
        grant.auto_droppable = true;
        self.write.auto_pricing = Some(pricing);
        self.auto.blob_temp.store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn was_auto_dropped(&self) -> bool {
        self.write.auto_pricing.is_some() && self.write.is_transient()
    }

    pub(crate) fn own_blob_bytes(&self) -> u64 {
        self.auto.own_blob_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn set_wait_clock(&mut self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        self.auto.wait_ns = clock;
    }

    /// The scoped writer creates the coverage from the durable root.
    /// A driver must close the exact number of assigned logical scopes.
    pub fn coverage(&self, scopes: u64) -> Result<Coverage> {
        match &*self.state.lock().map_err(|_| Error::PlanStale)? {
            State::Written(result) if result.coverage.scopes == scopes => Ok(result.coverage.clone()),
            _ => Err(invalid("unsealed or incomplete scope coverage")),
        }
    }
}
impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) async fn save_outputs(
        &self,
        unit: UnitKey,
        frames: impl Stream<Item = Result<tl_pack::OutputFrame>> + Send,
    ) -> Result<Map<String, PortReceipt>> {
        let frames = self.worker_blobs().promoting_frames(frames);
        if self.completion_order() && unit == self.unit {
            return self.persist_ready(frames).await;
        }
        let bundle = self
            .bundle
            .as_ref()
            .filter(|_| self.unit == unit && self.refresh.is_none())
            .ok_or_else(|| invalid("unassigned output bundle"))?;
        self.begin()?;
        let written = self
            .write
            .outputs(&self.store, bundle, self.feed.frames(frames).map_ok(tl_table::Frame::Local), || {
                current(&self.state)
            })
            .await?;
        let ports = written.ports.clone();
        self.complete(written)?;
        self.feed.close().await;
        Ok(ports)
    }
}

pub(super) struct AutoState {
    pub(super) blob_temp: Arc<AtomicBool>,
    pub(super) own_blob_bytes: Arc<AtomicU64>,
    pub(super) wait_ns: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl AutoState {
    pub(super) fn new(transient: bool) -> Self {
        Self {
            blob_temp: Arc::new(AtomicBool::new(transient)),
            own_blob_bytes: Arc::new(AtomicU64::new(0)),
            wait_ns: Arc::new(|| 0),
        }
    }
}
