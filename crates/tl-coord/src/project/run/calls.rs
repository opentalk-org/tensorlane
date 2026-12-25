//! Only the owner can bind diagnostics to a run and worker. Count the
//! logical input rows of complete relational assignments, including
//! repeated occurrences of the same input but excluding projected fields.
use super::*;

pub(super) fn observe(
    plan: &ExecutionPlan,
    job: &JobAssignment,
    error: Option<&Error>,
) -> Result<tl_work::CallInfo> {
    let JobTask::Execute(work) = &job.task else { return Err(Error::PlanStale) };
    let whole = matches!(work.stage.mask, MaskSpec::None);
    let inputs = &work.operation.inputs;
    let rows_in = if inputs.is_empty() {
        Some(0)
    } else if whole && matches!(work.operation.kind, OpKind::Sql(_) | OpKind::Union) {
        inputs.values().filter(|r| r.column.is_none()).try_fold(0_u64, |total, r| {
            let parent = plan.resolved.nodes.get(&r.node)?;
            let table = parent.tables.get(r.port.as_deref().unwrap_or_default())?;
            total.checked_add(table.root.as_ref()?.rows)
        })
    } else {
        None
    };
    Ok(tl_work::CallInfo {
        id: job.lease.job.0.clone(),
        key: work.execution.clone(),
        op_hash: work.operation.op_hash.clone(),
        attempt: job.lease.generation,
        worker: job.lease.worker.0.clone(),
        error_type: error.map(|e| e.code().to_string()),
        rows_in,
        whole,
    })
}

impl<S> Admitted<S> {
    pub(super) fn record_metrics(
        &mut self,
        node: &tl_graph::NodeId,
        assignment: &JobAssignment,
        mut metrics: TelemetrySnapshot,
    ) -> Result<()> {
        self.info.progress.completed_rows += metrics.rows;
        if let Some(live) = self.info.live.as_mut() {
            live.ops.entry(node.0.clone()).or_default().rows_sealed += metrics.rows;
        }
        let stats = self.metrics.entry(node.clone()).or_default();
        let call = observe(&self.plan, assignment, None)?;
        if stats.placements.is_empty() {
            stats.activity = metrics.activity.take();
            stats.call = Some(call);
        } else {
            let job = &self.scope.source.run_id;
            if let Some(first) = stats.call.take() {
                self.store.record_call(&mut self.call_history, job, node, first, stats)?;
            }
            self.store.record_call(&mut self.call_history, job, node, call, &mut metrics)?;
        }
        let assigned = &assignment.lease.worker.0;
        let (rows, time) = stats.placements.entry(assigned.clone()).or_default();
        *rows += metrics.rows;
        *time += metrics.worker_s;
        record_logs(stats, &mut self.logged, assigned, metrics.logs);
        stats.rows += metrics.rows;
        stats.rows_cached += metrics.rows_cached;
        stats.worker_s += metrics.worker_s;
        stats.bytes += metrics.bytes;
        stats.usd += metrics.usd;
        stats.upload_s += metrics.upload_s;
        stats.upload_bytes += metrics.upload_bytes;
        Ok(())
    }

    pub(super) fn bind_provenance(
        &self,
        op: &tl_graph::OpNode,
        stage: &mut tl_work::StageWork,
    ) -> Result<()> {
        let OpKind::Sql(spec) = &op.kind else { return Ok(()) };
        let mut budget = 512usize << 10;
        for (slot, &parents) in &spec.provenance {
            let names = self.names.as_ref().ok_or(Error::PlanStale)?;
            let port = op.inputs.get(slot).ok_or(Error::PlanStale)?.target();
            let (writers, parents) = self.store.history().pipeline_writers(
                &self.scope.source.run_id,
                &self.plan.graph,
                &self.plan.resolved,
                port,
                parents,
                &self.metrics,
            )?;
            let writers = crate::project::query::writer_names(names, writers);
            for (_, label, ..) in &writers {
                budget = budget
                    .checked_sub(label.len() + 192)
                    .ok_or_else(|| invalid("SQL writer metadata exceeds assignment limit"))?;
            }
            let per_parent = match &parents {
                Some(tl_work::RowParents::Emitted(rows)) => rows.len(),
                Some(tl_work::RowParents::Union(ids)) => ids.len(),
                _ => 0,
            };
            budget = budget
                .checked_sub(per_parent * 96)
                .ok_or_else(|| invalid("SQL parent metadata exceeds assignment limit"))?;
            stage.provenance.insert(slot.clone(), tl_work::RowProvenance { writers, parents });
        }
        Ok(())
    }
}

/// Bounds a worker's log lines. Lines of secret-bearing operations are allowed:
/// the node, which alone holds the values, redacts them before sending
/// (tl-node `process::secret::redact`, docs/cli.md worker logs).
pub(super) fn validate_logs(logs: &[tl_work::LogLine]) -> Result<()> {
    if logs.len() > tl_work::LogLine::LINES
        || logs.iter().any(|e| e.line.len() > tl_work::LogLine::BYTES || e.time > i64::MAX as u64)
    {
        return Err(invalid("unexpected worker diagnostics"));
    }
    Ok(())
}

pub(super) fn record_logs(
    stats: &mut TelemetrySnapshot,
    logged: &mut usize,
    assigned: &str,
    logs: Vec<tl_work::LogLine>,
) {
    for mut record in logs.into_iter().take(tl_work::LogLine::LINES - *logged) {
        *logged += 1;
        record.truncated |= *logged == tl_work::LogLine::LINES;
        record.worker = assigned.to_owned();
        stats.logs.push(record);
    }
}
