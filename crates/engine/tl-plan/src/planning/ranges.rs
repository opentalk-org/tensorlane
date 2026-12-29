//! The part of an earlier result that an edit leaves in place.
use super::decisions::{Decision, Decisions, Facts};
use super::streams::only_live;
use super::{sparse, versions};
use crate::facts::proof;
use crate::work;
use tl_core::{Error, Result, Set};
use tl_graph::{OpNode, PersistMode};
use tl_types::{CompletionProof, MaskSpec};

impl<'a> Facts<'a> {
    pub(super) fn select_ranges(
        &self,
        node: &OpNode,
        parents: &Decisions<'a>,
        proof: Option<&'a CompletionProof>,
        blocked: bool,
        required: Option<&Set<&str>>,
        step: &mut Decision<'a>,
    ) -> Result<()> {
        let id = &node.id;
        let Some(old) = step.previous else { return Ok(()) };
        if let Some(after) = &step.source
            && let Some(change) = self.probe.changes.get(id)
        {
            let before = step
                .before
                .or_else(|| old.tables.get("").and_then(|t| t.root.as_ref()))
                .ok_or(Error::PlanStale)?;
            sparse::check(change, before, after, self.probe.epoch)?;
            step.edit = Some(&change.selection);
        }
        step.patched = sparse::accepted(node, self.probe)?;
        if let Some(change) = self.probe.appends.get(id) {
            let prior = step.before.or_else(|| old.tables.get("").and_then(|t| t.root.as_ref()));
            let Some((before, after)) = prior.zip(step.source.as_ref()) else { return Err(Error::PlanStale) };
            if !change.columns.is_empty()
                || change.previous != before.content
                || change.current != after.content
                || change.previous == change.current
                || !proof::valid_index(&change.selection)
                || change.selection.rows == 0
                || before.rows.checked_add(change.selection.rows) != Some(after.rows)
            {
                return Err(Error::PlanStale);
            }
            step.append = Some(&change.selection);
        }
        // Selected rows are read from storage and patch a stored result. A
        // temporary output has neither, for itself and for its readers.
        if step.seal.is_some() || node.persist == PersistMode::Ephemeral {
            return Ok(());
        }
        // Rows kept from a failed whole call complete only a whole call.
        if self.keys.req.retry.as_ref().is_some_and(|r| r.completes_whole(id)) {
            return Ok(());
        }
        let live = node.inputs.values().any(|r| only_live(&self.keys.req.graph.nodes[&r.node], parents));
        let Some(prior) = proof.filter(|p| {
            let ports = (blocked && !self.probe.changes.contains_key(id) && step.append.is_none())
                .then_some(required)
                .flatten();
            versions::covers_base(p, Some(old), ports)
        }) else {
            return Ok(());
        };
        // Pin a sealed prior execution for comparison, never a prediction.
        if live {
            step.reuse = old.execution.is_some().then_some(prior);
            return Ok(());
        }
        // Without known positions the worker compares the groups or windows.
        if !blocked && node.keeps_scopes() {
            step.reuse = Some(prior);
        }
        let selection = if let Some(change) = self.probe.changes.get(id).filter(|_| !blocked) {
            if change.previous != prior.dependencies
                || change.current != step.snapshot
                || change.previous == change.current
                || !proof::valid_index(&change.selection)
            {
                return Err(Error::PlanStale);
            }
            change.selection.clone()
        } else if let Some(tail) = step.append.or_else(|| versions::append_tail(node, parents, prior)) {
            // The input tail selects parents, never their variable-length children.
            if !work::changes_rows(node) {
                step.append = Some(tail);
            }
            tail.clone()
        } else if blocked {
            if old.execution.is_some() {
                step.reuse = Some(prior);
            }
            return Ok(());
        } else {
            if !self.probe.accumulated.contains_key(id)
                && !self.probe.accumulated_buckets.contains_key(id)
                && !node.inputs.values().any(|r| {
                    let parent = &parents[&r.node];
                    parent.edit.or(parent.append).is_some() || !parent.patched.is_empty()
                })
            {
                return Ok(());
            }
            let positions = sparse::select(
                node,
                prior,
                &self.probe.into(),
                |id, port| {
                    let parent = &parents[id];
                    let root = parent.projection(port).root?;
                    let before = parent
                        .before
                        .or_else(|| parent.previous.and_then(|p| p.tables.get(port)?.root.as_ref()));
                    let mask = parent.edit.or(parent.append);
                    let mask = mask.or_else(|| Some(&parent.patched.get(port)?.selection));
                    Some((root, mask.zip(before)))
                },
                |id, port| self.probe.changes.get(id).or_else(|| parents[id].patched.get(port)),
            );
            let Some(index) = positions else { return Ok(()) };
            index
        };
        step.mask = MaskSpec::Pages(selection);
        step.reuse = Some(prior);
        Ok(())
    }
}
