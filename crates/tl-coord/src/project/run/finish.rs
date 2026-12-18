//! Publish the completed run or preserve a fenced failure.
use super::{Admitted, Outcome, PublicationStore, Result, RunInfo, Store, terminal};
use tl_store::{CommitManifest, RunStats};

impl<S: Send + Sync + 'static> Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    pub(super) async fn finish(mut self) -> Result<RunInfo> {
        let failure = self.execute().await.err();
        let (outcome, status) = if self.recording.publishing()? {
            (Outcome::Cancelled, "cancelled")
        } else if let Some(error) = failure {
            self.info.failed_node = self.failed_assignment.as_ref().map(|a| a.node.0.clone());
            self.info.error = Some(error);
            (Outcome::Failed, "failed")
        } else {
            (Outcome::Complete, "complete")
        };
        self.info.workers.clear();
        self.info.progress.sequence += 1;
        self.info.cached = self.plan.report.cached;
        let head = self.scope.head;
        let ops = self
            .plan
            .resolved
            .nodes
            .keys()
            .filter_map(|id| self.plan.graph.nodes.get(id).map(|op| (id.clone(), op.op_hash.clone())))
            .collect();
        let manifest = CommitManifest {
            version_limits: self.version_limits,
            stats: Some(RunStats {
                retry_of: self.info.retry_of.clone(),
                failed_assignment: self.failed_assignment,
                plan_hash: self.info.plan_hash.clone(),
                leases: self.info.leases,
                cached: self.info.cached,
                sequence: self.info.progress.sequence,
                completed_rows: self.info.progress.completed_rows,
                failed_rows: self.info.progress.failed_rows,
                error: self.info.error.clone(),
            }),
            nodes: self.plan.resolved.nodes,
            targets: self.plan.targets,
            keep_map: self.plan.keep_map,
            ops,
            metrics: self.metrics,
            git: self.scope.source,
            branch: head.branch.clone(),
            parent: head.expected.clone().or_else(|| self.seed.clone()),
            eviction_epoch: head.eviction_epoch,
            created_at: self.scope.created_at_s,
            status: status.into(),
            ..Default::default()
        };
        let result = if self.plan.stages.is_empty() {
            self.store.publish_cached(head, self.seed, manifest)?
        } else {
            self.store.publish(head, manifest).await?
        };
        terminal(&mut self.info, outcome, result)?;
        self.recording.notify(&self.info);
        Ok(self.info)
    }
}
