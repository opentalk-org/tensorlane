//! What a linked retry takes over from the failed run.
use crate::{FailedAssignment, Plan};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{NodeId, TypeSpec};
use tl_run::RunId;
use tl_types::{RetryMap, RowFilter, WorkVolume};

#[derive(Clone, Debug, Default)]
pub struct RetrySpec {
    pub failed: Map<NodeId, FailedAssignment>,
    pub skipped: Set<NodeId>,
    pub run_id: RunId,
    pub only_errors: bool,
    pub filter: Option<String>,
    /// Operations the failed run sealed, as its probe found them. An `until`
    /// loop plans ahead over them like over recorded iterations.
    pub accepted: Set<NodeId>,
}

impl RetrySpec {
    /// Whether a whole REFRESH is repeated. A retry of errors only repeats the
    /// one that failed, which needs its kept rows.
    pub(crate) fn refreshes(&self, id: &NodeId) -> bool {
        !self.only_errors && self.filter.is_none() || self.failed.get(id).is_some_and(FailedAssignment::whole)
    }

    pub(crate) fn completes_whole(&self, id: &NodeId) -> bool {
        self.failed.get(id).is_some_and(|f| f.saved.is_some() && f.whole())
    }
}

/// Keep unselected holes pending. Only verified matching row IDs enter
/// the retry, while each ordered offset stays bound to its saved snapshot.
/// Nothing changes unless the whole selection matches the failures.
pub fn select_rows(
    failures: &mut Map<NodeId, FailedAssignment>,
    selected: &Map<String, Set<String>>,
) -> Result<()> {
    if selected.keys().any(|id| !failures.keys().any(|known| known.0 == *id)) {
        return Err(Error::PlanStale);
    }
    let mut found = Vec::new();
    for (id, failure) in failures {
        let Some(ids) = selected.get(&id.0) else { continue };
        if failure.saved.as_ref().is_none_or(|s| s.consumed.is_some()) {
            continue;
        }
        let mut count = ids.len();
        let total: usize = failure.rows().map(|s| s.missing.len()).sum();
        for saved in failure.saved.iter_mut().chain(&mut failure.later) {
            if saved.ids.len() != saved.missing.len() {
                return Err(Error::PlanStale);
            }
            let rows = saved.ids.iter().zip(&saved.missing);
            let omitted: Vec<_> =
                rows.filter_map(|(uid, &pos)| (!ids.contains(uid)).then_some(pos)).collect();
            count += omitted.len();
            if !omitted.is_empty() {
                found.push((&mut saved.omitted, (omitted, failure.message.clone())));
            }
        }
        if ids.is_empty() || count != total {
            return Err(Error::PlanStale);
        }
    }
    for (slot, omitted) in found {
        *slot = Some(omitted);
    }
    Ok(())
}

impl Plan {
    /// Whether a stage has the code and the inputs that failed. One that waits for its inputs compares them when it
    /// starts.
    fn repeats(&self, stage: usize, failure: &FailedAssignment) -> bool {
        let work = &self.stages[stage];
        let id = &work.node_id;
        let waits =
            matches!(work.volume, WorkVolume::Dynamic { .. }) || self.execution.propagation.waits(stage);
        self.graph.nodes[id].op_hash == failure.operation
            && (waits || self.resolved.nodes[id].snapshot_hash == failure.dependencies)
    }

    /// An operation that failed with other code or other inputs than it has in this plan.
    pub fn changed_since(&self, retry: &RetrySpec) -> Option<&NodeId> {
        let ids = self.stages.iter().map(|stage| &stage.node_id).enumerate();
        ids.filter_map(|(i, id)| Some((i, id, retry.failed.get(id)?)))
            .find(|(i, _, failure)| !self.repeats(*i, failure))
            .map(|(_, id, _)| id)
    }

    /// Recover only the exact, immutable invocation set in a linked retry. A
    /// stage that waits for its inputs compares them when it starts.
    pub fn saved_rows<'a>(&self, retry: Option<&'a RetrySpec>) -> Result<Map<NodeId, &'a FailedAssignment>> {
        let mut rows = Map::new();
        for (i, stage) in self.stages.iter().enumerate() {
            let id = &stage.node_id;
            let Some((retry, failure)) = retry.and_then(|r| Some((r, r.failed.get(id)?))) else { continue };
            if failure.saved.is_none() {
                continue;
            }
            if failure.whole() && !self.whole_call(i) || !self.repeats(i, failure) {
                return Err(Error::PlanStale);
            }
            if !retry.skipped.contains(id) {
                rows.insert(id.clone(), failure);
            }
        }
        Ok(rows)
    }

    /// Project the same columns that will be read by the row invocation.
    /// The retry never reads more columns than the map itself.
    pub fn bind_retry_map(&mut self, retry: &RetrySpec) -> Result<&RetryMap> {
        let expected = || invalid("retry input predicates require one retained map");
        let i =
            self.stages.iter().position(|s| retry.failed.contains_key(&s.node_id)).ok_or_else(expected)?;
        let whole = self.whole_call(i);
        let stage = &mut self.stages[i];
        let RowFilter::RetrySql { predicate, only_errors: true } = &stage.row_filter else {
            return Err(expected());
        };
        let id = &stage.node_id;
        let failure = retry.failed.get(id).ok_or_else(expected)?;
        let saved = failure.saved.as_ref().ok_or_else(expected)?;
        let op = &self.graph.nodes[id];
        if retry.failed.len() != 1
            || !retry.skipped.is_empty()
            || failure.operation != op.op_hash
            || failure.dependencies != self.resolved.nodes[id].snapshot_hash
            || saved.consumed.is_some()
            || saved.omitted.is_some()
            // A predicate reads one batch of rows. An edit has one per block.
            || !failure.later.is_empty()
            || failure.prefix.is_some()
            || failure.whole() != whole
            || op.projection_slot() != Some("row")
        {
            return Err(expected());
        }
        let mut columns = Map::new();
        let mut seen = Set::new();
        for (slot, input) in &op.inputs {
            let Some(i) = input.column else { continue };
            if op.side_slot(slot) || !seen.insert(input) {
                continue;
            }
            let field = self
                .resolved
                .nodes
                .get(&input.node)
                .and_then(|n| n.tables.get(input.port.as_deref().unwrap_or_default()))
                .and_then(|t| t.schema.get(i))
                .ok_or(Error::PlanStale)?;
            let ty = match &field.ty {
                TypeSpec::Nullable(inner) => inner.as_ref(),
                ty => ty,
            };
            if !matches!(field.name.as_str(), "job" | "op" | "_id" | "message")
                && matches!(
                    ty,
                    TypeSpec::Int
                        | TypeSpec::Float
                        | TypeSpec::Str
                        | TypeSpec::Bool
                        | TypeSpec::Bytes
                        | TypeSpec::Timestamp
                )
            {
                columns.insert(slot.clone(), field.clone());
            }
        }
        let failures: Map<_, _> =
            saved
                .missing
                .iter()
                .copied()
                .zip(
                    saved.ids.iter().enumerate().map(|(i, uid)| {
                        (uid.clone(), saved.messages.get(i).unwrap_or(&failure.message).clone())
                    }),
                )
                .collect();
        if failures.len() != saved.missing.len()
            || failures.len() != saved.ids.len()
            || failures.len() > 2048
            || failures.values().map(|(_, m)| m.len()).sum::<usize>() > 65536
        {
            return Err(Error::PlanStale);
        }
        stage.row_filter = RowFilter::Map(Box::new(RetryMap {
            job: retry.run_id.clone(),
            predicate: predicate.clone(),
            columns,
            failures,
        }));
        let RowFilter::Map(map) = &stage.row_filter else { return Err(Error::PlanStale) };
        Ok(map)
    }
}
