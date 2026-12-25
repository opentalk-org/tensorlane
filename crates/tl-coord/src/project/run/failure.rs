//! Only a verified recovery checkpoint may outlive a failed assignment.
use super::*;

/// Bounds the failure record. A retry runs the rows of further blocks again.
const LATER_BLOCKS: usize = 256;

impl<S> Admitted<S> {
    /// A lost node never reported a result. Re-issue a self-contained
    /// assignment elsewhere under a new lease generation. Live chains,
    /// actor state and paged prefixes keep their progress under the failed
    /// ref instead, and a user error is never replayed here.
    pub(super) fn replace(
        &mut self,
        stage: usize,
        error: &Error,
        job: &tl_job::JobAssignment,
        writer: &JobAccess<S>,
    ) -> bool {
        let assignment = &self.plan.stages[stage];
        let lost = self.launch.iter().any(|slot| slot.worker == job.lease.worker.0 && slot.lost());
        let replaced = self.replaced.entry(stage).or_default();
        if matches!(error, Error::Call(_))
            || !lost
            || *replaced >= 2
            || !writer.isolated()
            || matches!(assignment.mask, MaskSpec::Pages(_))
            || !self.plan.graph.nodes[&assignment.node_id].actors.is_empty()
            || self.launch.iter().all(ComputeSlot::lost)
        {
            return false;
        }
        *replaced += 1;
        true
    }

    pub(super) fn log_failure(&mut self, stage: usize, writer: &JobAccess<S>, worker: &str) -> Result<()> {
        let logs = writer.take_failure_logs()?;
        if !logs.is_empty() {
            calls::validate_logs(&logs)?;
            let stats = self.metrics.entry(self.plan.stages[stage].node_id.clone()).or_default();
            calls::record_logs(stats, &mut self.logged, worker, logs);
        }
        Ok(())
    }

    pub(super) fn failed(
        &mut self,
        schedule: &mut Schedule,
        stage: usize,
        error: Error,
        writer: &JobAccess<S>,
        call: tl_work::CallInfo,
    ) -> Result<()> {
        let assignment = &self.plan.stages[stage];
        let id = &assignment.node_id;
        if let Some(op) = self.info.live.as_mut().map(|p| p.ops.entry(id.0.clone()).or_default()) {
            op.state = tl_api::OpState::Failed;
        }
        let saved = writer.retained_rows();
        let sparse = saved.filter(|s| s.consumed.is_none());
        let whole = self.plan.whole_call(stage);
        if whole || sparse.is_some() {
            // Leave room for escaped JSON, logs and summary fields
            // in the bounded terminal catalog record.
            let message = error.to_string();
            if self.failures.len() >= 64 || !self.reportable(sparse, &message) {
                return Err(runtime("failed assignment diagnostics exceed run limit"));
            }
            let failed = tl_catalog::FailedAssignment {
                call: Some(call),
                saved: saved.map(|s| Box::new(s.clone())),
                later: Vec::new(),
                prefix: writer.finished_blocks().map(Box::new),
                message,
                operation: self.plan.graph.nodes[id].op_hash.clone(),
                dependencies: self.plan.resolved.nodes[id].snapshot_hash.clone(),
                sequence: self.failures.values().map(|f| f.sequence + 1).max().unwrap_or(0),
            };
            record(&mut self.info.failures, id, super::super::observation::failure(&failed));
            // A node has one whole-domain stage, which is never resumed after
            // it fails, so the durable record holds one entry per operation.
            // Refuse a second instead of replacing the first.
            match self.failures.entry(id.clone()) {
                std::collections::btree_map::Entry::Vacant(slot) => slot.insert(failed),
                std::collections::btree_map::Entry::Occupied(_) => return Err(Error::PlanStale),
            };
        }
        // Preserve other verified targets under the failed ref.
        let Error::Call(message) = error else { return Err(error) };
        // An actor's state chain orders its calls. A failed call fails the
        // whole assignment, which a retry replays from its start state. A
        // live-fed map that retained its successes is as recoverable as an
        // isolated one: the store kept them only without live subscribers.
        if !writer.isolated() && sparse.is_none()
            || !whole && sparse.is_none()
            || sparse.is_none()
                && self.plan.graph.nodes[id].actors.is_empty()
                && !matches!(
                    self.plan.graph.nodes[id].kind,
                    OpKind::Compute { shape: tl_graph::ComputeShape::Once, .. }
                )
        {
            return Err(runtime(message));
        }
        let blocked = schedule.suspend(&self.plan, id).ok_or_else(|| runtime(message))?;
        if let Some(saved) = sparse {
            self.info.progress.failed_rows += saved.missing.len() as u64;
            self.info.progress.completed_rows += saved.root.rows;
        } else {
            self.info.progress.failed_rows += 1;
        }
        let p = self.info.live.as_mut().ok_or(Error::PlanStale)?;
        p.pending_stages = p.pending_stages.saturating_sub(1 + blocked);

        Ok(())
    }

    fn reportable(&self, rows: Option<&tl_catalog::SavedRows>, message: &str) -> bool {
        let used: usize = self.failures.values().flat_map(|f| f.errors()).map(|(_, m)| m.len()).sum();
        let missing: u64 = self.failures.values().map(tl_catalog::FailedAssignment::count).sum();
        let bytes = rows.map_or(message.len(), |s| s.messages.iter().map(String::len).sum());
        missing + rows.map_or(1, |s| s.missing.len() as u64) <= 2048
            && message.len() <= 32768
            && used + bytes <= 65536
    }

    /// A later block of a failed edit ended. Its rows only save calls of a
    /// retry: without them the run is still partial, and the block runs again.
    /// Returns whether to go on.
    pub(super) fn held(
        &mut self,
        stage: usize,
        error: Error,
        writer: &JobAccess<S>,
        worker: &str,
    ) -> Result<bool> {
        let Error::Call(message) = error else {
            let lost = self.launch.iter().any(|slot| slot.worker == worker && slot.lost());
            return if lost { Ok(false) } else { Err(error) };
        };
        let id = &self.plan.stages[stage].node_id;
        let Some(saved) = writer.retained_rows().filter(|s| self.reportable(Some(s), &message)) else {
            return Ok(false);
        };
        let failed = self.failures.get_mut(id).ok_or(Error::PlanStale)?;
        failed.later.push(saved.clone());
        self.info.progress.failed_rows += saved.missing.len() as u64;
        self.info.progress.completed_rows += saved.root.rows;
        if !saved.missing.is_empty() {
            let all = super::super::observation::failure(failed);
            self.info.failures.insert(id.0.clone(), vec![all]);
        }
        Ok(true)
    }

    /// Run the blocks of an edit after the one that failed, to keep their rows.
    pub(super) fn hold(
        &mut self,
        schedule: &mut Schedule,
        stage: usize,
        more: Option<crate::ranges::WorkCursor>,
        writer: &JobAccess<S>,
    ) {
        let kept = self.failures.get(&self.plan.stages[stage].node_id).map_or(0, |f| f.later.len());
        let more = more.filter(|_| kept < LATER_BLOCKS && !self.launch.iter().all(ComputeSlot::lost));
        if let Some((cursor, consumed)) = more.zip(writer.next_block()) {
            self.prefixes.insert(stage, Prefix { cursor, progress: Progress::Held(consumed) });
            schedule.resume(stage);
        }
    }
}

/// Append a failed assignment to its operation's diagnostics. Nothing is
/// replaced: watchers see every failure in arrival order.
fn record(failures: &mut Map<String, Vec<tl_api::Failure>>, id: &tl_graph::NodeId, failure: tl_api::Failure) {
    failures.entry(id.0.clone()).or_default().push(failure);
}

#[test]
fn failures_of_one_operation_accumulate_in_arrival_order() {
    let failure = |sequence: u64, message: &str| tl_api::Failure {
        sequence,
        call: Some(format!("call-{sequence}")),
        worker: None,
        attempts: Some(1),
        error_type: Some("Runtime".into()),
        rows: vec![(None, message.into())],
    };
    let (op, other) = (tl_graph::LineageId("decode".into()), tl_graph::LineageId("embed".into()));
    let mut failures = Map::new();
    record(&mut failures, &op, failure(0, "first"));
    record(&mut failures, &other, failure(1, "unrelated"));
    record(&mut failures, &op, failure(2, "second"));
    let listed: Vec<_> = failures["decode"].iter().map(|f| (f.sequence, f.rows[0].1.as_str())).collect();
    assert_eq!(listed, [(0, "first"), (2, "second")]);
    assert_eq!(failures["embed"].len(), 1);
}
