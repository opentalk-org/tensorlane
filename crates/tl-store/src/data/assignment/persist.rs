use super::*;

impl<S: ObjectStore> ArtifactWriter for JobAccess<S> {
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        if self.bundle.is_some() || self.refresh.is_some() || self.feedback.is_some() {
            return Err(invalid("expected a complete output bundle"));
        }
        if self.write.is_literal() {
            return Err(invalid("literal grant refuses supplied batches"));
        }
        self.commit(destination, batches).await
    }
}

impl<S: ObjectStore> JobAccess<S> {
    pub(super) async fn commit(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        self.begin()?;
        let (receipt, root, changes) = self
            .write
            .persist(&self.store, destination, self.feed.batches(batches), || current(&self.state))
            .await?;
        let scopes = if self.single_scope { 1 } else { receipt.rows };
        let roots = Map::from([(String::new(), root)]);
        let mut coverage = crate::history::coverage(scopes, &roots)?;
        if let Some(log) = &self.journal {
            coverage = log.bind(&self.store, coverage)?;
        }
        self.complete(Written {
            ports: Map::from([(String::new(), receipt.clone())]),
            roots,
            coverage,
            changes,
        })?;
        self.feed.close().await;
        Ok(receipt)
    }

    pub(super) fn begin(&self) -> Result<()> {
        if self.write.transient() && self.feed.is_empty() {
            return Err(invalid("temporary output has no live subscriber"));
        }
        let mut slot = self.state.lock().map_err(|_| Error::PlanStale)?;
        if !matches!(*slot, State::Open) {
            return Err(Error::PlanStale);
        }
        *slot = State::Writing;
        Ok(())
    }

    pub(super) fn complete(&self, written: Written) -> Result<()> {
        let mut state = self.state.lock().map_err(|_| Error::PlanStale)?;
        if !matches!(*state, State::Writing) {
            return Err(Error::PlanStale);
        }
        self.feed.publish(&written.roots)?;
        *state = State::Written(Box::new(written));
        Ok(())
    }
}
