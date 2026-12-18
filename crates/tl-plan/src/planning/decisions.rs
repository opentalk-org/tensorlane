//! Propagate logical versions forward. Check physical availability on the
//! reverse demand walk so a retained child can outlive its producer.
use super::sparse;
use super::versions::{self, Projection};
use crate::{DerivedKeys, work};
use tl_catalog::{
    Completion, InputSnapshots, NodePlanState, ProbeResult, Reason, Recovery, ResolvedNode, TableRoot,
};
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::{InputSpec, NodeId, OpKind, OpNode};
use tl_work::{MaskSpec, SliceAction, WorkIndex};

pub(super) struct Facts<'a> {
    pub keys: &'a DerivedKeys<'a>,
    pub probe: &'a ProbeResult,
    pub inputs: &'a InputSnapshots,
    pub observations: &'a Map<NodeId, tl_catalog::Observations>,
}

#[derive(Default)]
pub(super) struct Decision<'a> {
    pub snapshot: Hash,
    pub previous: Option<&'a ResolvedNode>,
    before: Option<&'a TableRoot>,
    pub immutable: Option<ResolvedNode>,
    pub source: Option<TableRoot>,
    pub seal: Option<&'a Completion>,
    pub reuse: Option<&'a Completion>,
    pub recovery: Option<&'a Recovery>,
    pub reasons: Vec<Reason>,
    pub mask: MaskSpec,
    pub whole_refresh: bool,
    pub pending: bool,
    forced: bool,
    pub append: Option<&'a WorkIndex>,
    edit: Option<&'a WorkIndex>,
}

impl Decision<'_> {
    fn projection(&self, port: &str) -> Projection<'_> {
        let root = self
            .source
            .as_ref()
            .or_else(|| self.seal?.ports.get(port))
            .or_else(|| self.immutable.as_ref()?.tables.get(port)?.root.as_ref());
        Projection { snapshot: &self.snapshot, root }
    }

    fn unknown(&self) -> bool {
        self.forced
            || self.pending
            || (self.seal.is_none() && self.source.is_none() && self.immutable.is_none())
    }

    pub fn hit(&self, ports: &Set<&str>) -> bool {
        self.immutable.is_some() || self.seal.is_some_and(|c| ports.iter().all(|p| c.available.contains(*p)))
    }
}

pub(super) type Decisions<'a> = Map<&'a NodeId, Decision<'a>>;
pub(super) type Demand<'a> = Map<&'a NodeId, Set<&'a str>>;

impl<'a> Facts<'a> {
    pub fn analyze(&self) -> Result<Decisions<'a>> {
        let mut decisions = Decisions::new();
        let mut rules = work::Refreshes::new(&self.keys.req.cache);
        for id in &self.keys.order {
            let node = &self.keys.req.graph.nodes[id];
            let decision = self.decide(node, &decisions, rules.take(id))?;
            decisions.insert(id, decision);
        }
        Ok(decisions)
    }

    fn bind(&self, node: &OpNode, parents: &Decisions<'_>) -> Result<Decision<'a>> {
        let id = &node.id;
        let old = self.keys.base.nodes.get(id);
        let canonical = self.keys.keep.get(&node.op_hash).unwrap_or(&node.op_hash);
        if let Some(record) = old
            && ((!record.lineage_hash.is_empty() && record.lineage_hash != id.0)
                || (!record.canonical_op_hash.is_empty() && record.canonical_op_hash != *canonical))
        {
            return Err(Error::Planning(format!("mismatched metadata for {id}")));
        }
        let mut step =
            Decision { previous: old, before: self.probe.previous_sources.get(id), ..Decision::default() };
        let observed = self.observations.get(id);
        step.pending = versions::pending(node, observed)?;
        step.source = versions::source(node, self.probe, self.inputs, self.keys.imports.contains_key(id))?;
        if let Some(version) = self.probe.external_versions.get(id) {
            if version.is_empty()
                || step.source.is_some()
                || self.keys.imports.contains_key(id)
                || !matches!(node.kind, OpKind::Input(InputSpec::External { .. }))
            {
                return Err(invalid("invalid or conflicting external version"));
            }
            step.snapshot.clone_from(version);
            return Ok(step);
        }
        if let Some(prior) = self.keys.imports.get(id) {
            step.immutable = Some(versions::imported(node, prior, self.probe)?);
        } else if let OpKind::Input(input) = &node.kind {
            match input {
                InputSpec::Version { source, reference }
                | InputSpec::PinnedVersion { source, reference, .. } => {
                    step.immutable = Some(versions::historical(node, source, reference, self.probe)?);
                }
                InputSpec::Inline(rows) => step.source = Some(TableRoot::inline(id, rows.len() as u64)),
                InputSpec::Editable | InputSpec::External { .. } if step.source.is_none() => {
                    return Err(Error::Planning(format!("missing pinned input root for {id}")));
                }
                _ => {}
            }
        }
        step.snapshot = if let Some(bound) = &step.immutable {
            bound.snapshot_hash.clone()
        } else if let Some(root) = &step.source {
            if !root.valid(node.outputs.get("").map_or(0, Vec::len)) {
                return Err(invalid("invalid source root"));
            }
            root.content.clone()
        } else {
            versions::dependencies(
                node,
                |slot, parent, port| {
                    let prior = &parents[parent];
                    if slot == tl_graph::ACTOR_STATE {
                        return Some(Projection::state(prior.seal.map_or(&prior.snapshot, |p| &p.execution)));
                    }
                    self.keys.req.graph.nodes[parent].outputs.get(port)?;
                    Some(prior.projection(port))
                },
                observed,
            )?
        };
        Ok(step)
    }

    fn decide(&self, node: &OpNode, parents: &Decisions<'a>, slices: work::Slices) -> Result<Decision<'a>> {
        let mut step = self.bind(node, parents)?;
        if step.immutable.is_some() {
            return Ok(step);
        }
        let id = &node.id;
        let old = step.previous;
        let accepted = self.probe.accepted.get(id);
        if accepted.is_some_and(|p| {
            self.keys.req.retry.is_none()
                || !p.matches(node)
                || p.checked_epoch != self.probe.epoch
                || p.dependencies != step.snapshot
        }) {
            return Err(Error::PlanStale);
        }
        let proof = accepted.or_else(|| self.probe.certificates.get(id).filter(|c| c.matches(node)));
        let clear = slices.clear;
        let overrides = old.is_some_and(|o| o.overrides) || proof.is_some_and(|p| p.overrides);
        let conditional = slices.conditional;
        if accepted.is_none() {
            step.mask = slices.mask(clear && overrides);
        }
        // Selection predicates always observe the pinned starting view,
        // including earlier overrides, before executing the first change.
        // Actor state requires full replay, never a partial output patch.
        if node.actors.is_empty() && !matches!(step.mask, MaskSpec::None) {
            step.reuse = proof.filter(|p| p.dependencies == step.snapshot && covers_base(p, old));
        }
        if overrides && rolls_back(&step.mask) {
            let original = proof.filter(|p| p.overrides && covers_base(p, old));
            step.reuse = Some(original.ok_or_else(|| Error::VersionGone(id.0.clone()))?);
        }
        let graph = &self.keys.req.graph;
        let volatile = work::required_actors(node).iter().any(|a| !graph.actors[a].deterministic);
        let blocked = node.inputs.values().any(|r| parents[&r.node].unknown());
        let recovery = self.probe.recovered.get(id);
        let failed = recovery.is_some() || old.is_some_and(|o| matches!(o.state, NodePlanState::Partial(_)));
        let refresh = !matches!(step.mask, MaskSpec::None);
        // The text TRUE alone cannot distinguish WHERE TRUE from an absent predicate.
        step.whole_refresh = refresh
            && !conditional
            && !overrides
            && self.keys.req.retry.as_ref().is_none_or(|r| !r.only_errors && r.filter.is_none());
        step.forced = volatile || failed || refresh;
        step.seal = proof.filter(|c| {
            !step.forced
                && !step.pending
                && !blocked
                && c.dependencies == step.snapshot
                && step.source.as_ref().is_none_or(|root| c.ports.get("") == Some(root))
                && scope_matches(node, c, |id, port| parents[id].projection(port).root)
        });
        if volatile {
            step.reasons.push(Reason::NonDeterministicActor);
        }
        if refresh {
            step.reasons.push(Reason::RefreshSlice);
        }
        // Waiting for a first result is a scheduling dependency, not an invalidation.
        if (blocked || step.pending) && !self.keys.base.nodes.is_empty() {
            step.reasons.push(Reason::UpstreamChanged);
        }
        if failed {
            step.reasons.push(Reason::PriorFailures);
        }
        if old.is_some_and(|o| o.snapshot_hash != step.snapshot) {
            step.reasons.push(Reason::NewInputChunks);
        } else if old.is_none() && !self.keys.base.nodes.is_empty() {
            step.reasons.push(if matches!(node.kind, OpKind::Compute { .. }) {
                Reason::OpCodeChanged
            } else {
                Reason::ArgsOrSqlChanged
            });
        }
        if let Some(saved) = recovery {
            if &saved.lineage != id
                || saved.checked_epoch != self.probe.epoch
                || saved.execution.is_empty()
                || !saved.remaining.valid()
            {
                return Err(Error::Planning(format!("invalid recovery record for {id}")));
            }
            if self.keys.req.retry.is_some()
                && (saved.executable != node.op_hash
                    || (!blocked && !step.pending && saved.dependencies != step.snapshot))
            {
                return Err(Error::PlanStale);
            }
            if !volatile
                && !refresh
                && !clear
                && !blocked
                && !step.pending
                && saved.executable == node.op_hash
                && saved.dependencies == step.snapshot
            {
                step.mask = MaskSpec::Pages(saved.remaining.clone());
                step.recovery = Some(saved);
            }
        }
        if node.actors.is_empty() && !step.forced && !step.pending && !clear {
            self.select_ranges(node, parents, proof, blocked, &mut step)?;
        }
        Ok(step)
    }

    fn select_ranges(
        &self,
        node: &OpNode,
        parents: &Decisions<'a>,
        proof: Option<&'a Completion>,
        blocked: bool,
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
        if let Some(change) = self.probe.appends.get(id) {
            let prior = step.before.or_else(|| old.tables.get("").and_then(|t| t.root.as_ref()));
            let Some((before, after)) = prior.zip(step.source.as_ref()) else { return Err(Error::PlanStale) };
            if !change.columns.is_empty()
                || change.previous != before.content
                || change.current != after.content
                || change.previous == change.current
                || !change.selection.valid()
                || change.selection.rows == 0
                || before.rows.checked_add(change.selection.rows) != Some(after.rows)
            {
                return Err(Error::PlanStale);
            }
            step.append = Some(&change.selection);
        }
        if step.seal.is_some() {
            return Ok(());
        }
        let Some(prior) = proof.filter(|p| covers_base(p, Some(old))) else { return Ok(()) };
        let selection = if let Some(change) = self.probe.changes.get(id).filter(|_| !blocked) {
            if change.previous != prior.dependencies
                || change.current != step.snapshot
                || change.previous == change.current
                || !change.selection.valid()
            {
                return Err(Error::PlanStale);
            }
            change.selection.clone()
        } else if let Some(tail) = step.append.or_else(|| append_tail(node, parents, prior)) {
            // The input tail selects parents, never their variable-length children.
            if !work::changes_rows(node) {
                step.append = Some(tail);
            }
            tail.clone()
        } else if blocked {
            // Pin a sealed prior execution for comparison, never a prediction.
            if old.execution.is_some() {
                step.reuse = Some(prior);
            }
            return Ok(());
        } else {
            if !self.probe.accumulated.contains_key(id)
                && !node.inputs.values().any(|r| parents[&r.node].edit.is_some())
            {
                return Ok(());
            }
            let positions = sparse::select(node, prior, self.probe, |id, port| {
                let parent = &parents[id];
                let root = parent.projection(port).root?;
                let before =
                    parent.before.or_else(|| parent.previous.and_then(|p| p.tables.get(port)?.root.as_ref()));
                Some((root, parent.edit.zip(before)))
            });
            let Some(index) = positions else { return Ok(()) };
            index
        };
        step.mask = MaskSpec::Pages(selection);
        step.reuse = Some(prior);
        Ok(())
    }
}

fn covers_base(proof: &Completion, old: Option<&ResolvedNode>) -> bool {
    proof.available.len() == proof.ports.len()
        && old.is_none_or(|o| {
            o.snapshot_hash == proof.dependencies
                && o.execution.as_ref().is_none_or(|id| id == &proof.execution)
        })
}

fn rolls_back(mask: &MaskSpec) -> bool {
    let MaskSpec::PushdownSql(actions) = mask else { return false };
    actions.iter().any(|a| matches!(a, SliceAction::Unrefresh(_)))
}

/// A producer-only run can replace a selection before an append. Check the
/// exact prefix *the consumer observed*, including its column projections.
fn append_tail<'a>(node: &OpNode, parents: &Decisions<'a>, prior: &Completion) -> Option<&'a WorkIndex> {
    if node.has_side_inputs() || matches!(&node.kind, OpKind::Sql(s) if s.filtered()) {
        return None;
    }
    let tail = parents[&sparse::driver(node)?.node].append?;
    let old = versions::dependencies(
        node,
        |_, id, port| {
            let parent = &parents[id];
            if parent.append != Some(tail) {
                return None;
            }
            let previous = parent.previous?;
            let root = parent.before.or(previous.tables.get(port)?.root.as_ref());
            Some(Projection { snapshot: &previous.snapshot_hash, root })
        },
        None,
    )
    .ok()?;
    (old == prior.dependencies).then_some(tail)
}

pub(super) fn scope_matches<'a>(
    node: &OpNode,
    proof: &Completion,
    root: impl Fn(&NodeId, &str) -> Option<&'a TableRoot>,
) -> bool {
    let slots = node.inputs.iter().map(|(slot, input)| (slot.as_str(), input));
    tl_catalog::ParentCoverage::of(node).matches(proof, slots, root)
}

/// A missing intermediate is work only if another live demand reaches it.
/// Every consumer is visited before its producers, including shared fan-in.
pub(super) fn demand<'a>(keys: &'a DerivedKeys<'_>, decisions: &Decisions<'_>) -> Demand<'a> {
    let mut wanted = Demand::new();
    for target in &keys.req.targets {
        wanted.entry(&target.node).or_default().insert(target.port.as_deref().unwrap_or_default());
    }
    for id in keys.order.iter().rev() {
        let step = &decisions[id];
        let node = &keys.req.graph.nodes[id];
        if step.forced || node.hints.get("store").is_some_and(|s| s == "true") {
            wanted.entry(id).or_default().extend(node.outputs.keys().map(String::as_str));
        }
        let Some(ports) = wanted.get(id) else { continue };
        if step.hit(ports) {
            continue;
        }
        for r in node.inputs.values() {
            wanted.entry(&r.node).or_default().insert(r.port.as_deref().unwrap_or_default());
        }
    }
    wanted
}
