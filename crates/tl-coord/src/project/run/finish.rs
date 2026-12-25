//! Publish the completed run or preserve a fenced failure.
use super::{Admitted, Outcome, PublicationStore, Result, RunInfo, Store, terminal};
use std::time::{SystemTime, UNIX_EPOCH};
use tl_catalog::SavedRows;
use tl_core::runtime;
use tl_store::{CommitManifest, RunStats};

impl<S: Send + Sync + 'static> Admitted<S>
where
    Store<S>: PublicationStore + Clone + Send + Sync + 'static,
{
    pub(super) async fn finish(mut self) -> Result<RunInfo> {
        let failure = self.execute().await.err();
        let (outcome, status) = if self.recording.publishing()? {
            (Outcome::Cancelled, "cancelled")
        } else if failure.is_some() || self.info.progress.failed_rows != 0 {
            let partial = failure.is_none()
                && (self.failures.values().any(|f| {
                    // An edit leaves the rows it did not select valid.
                    let others = |s: &SavedRows| s.part.as_ref().map_or(0, |part| part.others);
                    f.prefix.is_some()
                        || f.rows().any(|s| s.consumed.is_none() && s.root.rows + others(s) != 0)
                }) || self.plan.targets.iter().any(|target| {
                    use tl_catalog::NodePlanState::{Cached, Completed};
                    self.plan
                        .resolved
                        .nodes
                        .get(&target.node)
                        .is_some_and(|n| matches!(n.state, Cached | Completed))
                }));
            let first = self.failures.values().min_by_key(|f| f.sequence);
            self.info.error = failure.or_else(|| first.map(|f| tl_core::runtime(&f.message)));
            if partial { (Outcome::Partial, "partial") } else { (Outcome::Failed, "failed") }
        } else {
            (Outcome::Complete, "complete")
        };
        self.info.failed_node = super::super::observation::first_failure(&self.failures);
        self.info.live = None;
        self.info.workers.clear();
        self.info.progress.sequence += 1;
        self.info.cached = self.plan.report.cached;
        let head = self.scope.head;
        // Planned iterations after a loop's decided last one never run and
        // are not part of the result.
        let hidden = std::mem::take(&mut self.plan.hidden);
        self.plan.resolved.nodes.retain(|id, _| !hidden.contains(id));
        let ops = self
            .plan
            .resolved
            .nodes
            .keys()
            .filter_map(|id| self.plan.graph.nodes.get(id).map(|op| (id.clone(), op.op_hash.clone())))
            .collect();
        let finished = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
        let manifest = CommitManifest {
            overrides: self.overrides,
            version_limits: self.version_limits,
            stats: Some(RunStats {
                submitted_at: Some(self.submitted_at),
                call_history: self.call_history,
                options: Some(self.options),
                finished_at: Some(i64::try_from(finished).map_err(runtime)?),
                workers: self.placements,
                retry_of: self.info.retry_of.clone(),
                failures: self.failures,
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
            answers: self.plan.answers,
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
        let branch = head.branch.clone();
        let cached_hits = self.plan.report.cached as u64;
        let computed_misses = self.plan.stages.len() as u64;
        let result = if self.plan.stages.is_empty() {
            self.store.publish_cached(head, self.seed, manifest, self.once)?
        } else {
            self.store.publish(head, manifest).await?
        };
        let advanced = match &result {
            tl_store::Publication::Advanced(commit_id) => Some(commit_id.clone()),
            _ => None,
        };
        terminal(&mut self.info, outcome, result)?;
        if let Some(commit_id) = advanced {
            self.streaming.notify_head(&branch, commit_id);
            self.online.telemetry.record_commit(1);
        }
        self.online.telemetry.record_cache_lookup(cached_hits, computed_misses);
        self.recording.notify(&self.info);
        Ok(self.info)
    }
}
