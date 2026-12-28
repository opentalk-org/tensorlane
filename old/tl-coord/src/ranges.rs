//! Pure expansion of a protected catalog index into bounded assignments.
//! A cursor belongs to one admitted stage. Range pages are supplied by the
//! owner, never a worker or client. Logical order lives in the position masks.
use tl_catalog::NodePlanState;
use tl_core::{Digest, Error, Hash, Result, digest, invalid};
use tl_graph::OpNode;
use tl_plan::ExecutionPlan;
use tl_work::{ChangedUnit, CheckpointRef, MaskSpec, StageWork, UnitKey, WorkKind, WorkVolume};

/// Keep the cursor between requests without borrowing the running plan.
/// Unrelated completions can advance while a page is in flight.
pub struct WorkCursor {
    stage: usize,
    binding: Hash,
    token: Hash,
    after: Option<UnitKey>,
    remaining: u64,
    rows: u64,
    max_units: usize,
    max_bytes: usize,
}

struct PageSource<'a> {
    operation: &'a OpNode,
    stage: &'a StageWork,
    recovering: bool,
    binding: Hash,
    chunks: u64,
    rows: u64,
}

fn source(plan: &ExecutionPlan, stage: usize) -> Result<PageSource<'_>> {
    let stage = plan.stages.get(stage).ok_or_else(|| invalid("missing stage"))?;
    let operation = plan.graph.nodes.get(&stage.node_id).ok_or_else(|| invalid("missing operation"))?;
    let WorkVolume::Exact { chunks, rows_upper_bound } = stage.volume else {
        return Err(invalid("input domain is still open"));
    };
    let paged = match &stage.mask {
        MaskSpec::Pages(index) => index.valid() && index.units == chunks && index.rows == rows_upper_bound,
        MaskSpec::None => matches!(stage.work, WorkKind::Blocks(_)),
        _ => false,
    };
    if !paged || plan.plan_hash.is_empty() || matches!(stage.work, WorkKind::Actor(_) | WorkKind::Dynamic) {
        return Err(invalid("expected a bounded range request for an admitted stage"));
    }
    let state = plan.resolved.nodes.get(&stage.node_id).ok_or_else(|| invalid("missing stage state"))?;
    if matches!(state.state, NodePlanState::Cached | NodePlanState::Completed) {
        return Err(Error::PlanStale);
    }
    // A stage released after admission may have a narrower index or
    // different projected inputs under the very same plan hash.
    let mut token = Digest::new("work-page-v2");
    token.add(plan.plan_hash.as_bytes());
    token.add(stage.node_id.0.as_bytes());
    token.add(state.snapshot_hash.as_bytes());
    token.add(&chunks.to_le_bytes());
    token.add(&rows_upper_bound.to_le_bytes());
    if let MaskSpec::Pages(index) = &stage.mask {
        token.add(index.root.as_bytes());
        token.add(&index.generation.to_le_bytes());
    }
    let recovering = state.execution.is_some() && matches!(state.state, NodePlanState::Partial(_));
    Ok(PageSource { operation, stage, recovering, binding: token.finish(), chunks, rows: rows_upper_bound })
}

impl WorkCursor {
    pub fn open(plan: &ExecutionPlan, stage: usize, max_units: usize, max_bytes: usize) -> Result<Self> {
        if max_units == 0 || max_bytes == 0 {
            return Err(invalid("expected a bounded range request"));
        }
        let page = source(plan, stage)?;
        Ok(Self {
            stage,
            token: page.binding.clone(),
            binding: page.binding,
            after: None,
            remaining: page.chunks,
            rows: page.rows,
            max_units,
            max_bytes,
        })
    }

    /// The caller passes the continuation to the pinned index reader.
    pub fn next_request(&self) -> Option<(&str, Option<&UnitKey>)> {
        (self.remaining > 0).then_some((&self.token, self.after.as_ref()))
    }

    /// Consume one key-ordered leaf batch. Validate the entire batch before
    /// advancing. A rejected page leaves the cursor retryable.
    pub fn accept(
        &mut self,
        plan: &ExecutionPlan,
        token: &str,
        page: impl IntoIterator<Item = (ChangedUnit, Option<CheckpointRef>)>,
    ) -> Result<StageWork> {
        if self.remaining == 0 || token != self.token {
            return Err(Error::PlanStale);
        }
        let current = source(plan, self.stage)?;
        if self.binding != current.binding {
            return Err(Error::PlanStale);
        }
        let mut next = current.stage.clone();
        let mut changes = Vec::<ChangedUnit>::new();
        let mut rows = 0u64;
        let mut budget = self.max_bytes;
        for (change, saved) in page {
            let previous = changes.last().map(|u| &u.unit).or(self.after.as_ref());
            if changes.len() >= self.max_units
                || previous.is_some_and(|p| p >= &change.unit)
                || !change.unit.matches(current.operation)
                || change.positions.is_empty()
            {
                return Err(invalid("invalid, duplicate or out-of-order work unit"));
            }
            rows = rows.checked_add(change.rows).ok_or_else(|| invalid("page row count overflow"))?;
            charge(&mut budget, size_of::<ChangedUnit>())?;
            charge(&mut budget, change.positions.capacity())?;
            let key = change.unit.key();
            if let UnitKey::Chunk(id) | UnitKey::Bucket(id) = &change.unit {
                charge(&mut budget, id.capacity())?;
            }
            if let Some(cp) = saved {
                if !current.recovering || !cp.matches(current.operation, cp.attempt) {
                    return Err(invalid("invalid recovery checkpoint"));
                }
                charge(&mut budget, size_of::<String>() + key.len())?;
                charge_checkpoint(&mut budget, &cp)?;
                next.checkpoints.insert(key.into(), cp);
            }
            changes.push(change);
        }
        let chunks = changes.len() as u64;
        if chunks == 0
            || chunks > self.remaining
            || rows > self.rows
            || (chunks == self.remaining && rows != self.rows)
        {
            return Err(invalid("work page disagrees with index totals"));
        }
        let last = &changes.last().expect("nonempty page").unit;
        self.token = digest("work-continuation-v1", [self.token.as_str(), last.key()]);
        self.after = Some(last.clone());
        self.remaining -= chunks;
        self.rows -= rows;
        next.mask = MaskSpec::Changes(changes);
        next.volume = WorkVolume::Exact { chunks, rows_upper_bound: rows };
        if matches!(next.work, WorkKind::Blocks(_)) {
            next.work = WorkKind::Selected;
        }
        Ok(next)
    }
}

fn charge(left: &mut usize, n: usize) -> Result<()> {
    *left = left.checked_sub(n).ok_or_else(|| invalid("work page exceeds byte budget"))?;
    Ok(())
}

fn charge_checkpoint(left: &mut usize, cp: &CheckpointRef) -> Result<()> {
    charge(left, size_of::<CheckpointRef>())?;
    for field in [&cp.state.0, &cp.input_digest, &cp.executable, &cp.context].into_iter().chain(&cp.routing) {
        charge(left, field.capacity())?;
    }
    for (name, cursor) in cp.consumed.iter().chain(&cp.emitted) {
        charge(left, size_of_val(cursor) + size_of::<String>())?;
        charge(left, name.capacity())?;
        charge(left, cursor.digest.capacity())?;
    }
    Ok(())
}
