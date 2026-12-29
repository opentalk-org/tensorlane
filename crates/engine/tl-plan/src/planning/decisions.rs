//! Propagate logical versions forward. Check physical availability on the
//! reverse demand walk so a retained child can outlive its producer.
pub(super) use super::decision::Decision;
use super::versions;
use crate::facts::{Projection, literal, proof};
use crate::{DerivedKeys, InputSnapshots, NodePlanState, ProbeResult, Reason, refresh, work};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{InputSpec, NodeId, OpKind, OpNode, PersistMode};
use tl_types::{Answers, CompletionProof, MaskSpec, Observations};

pub(super) struct Facts<'a> {
    pub keys: &'a DerivedKeys<'a>,
    pub probe: &'a ProbeResult,
    pub inputs: &'a InputSnapshots,
    pub observations: &'a Map<NodeId, Observations>,
    /// Results that are proven but not stored, and run again for a new reader.
    /// They can come out different: random output, code continued by `KEEP`, a
    /// `temp` spread that numbers its rows by position once it is stored. The
    /// other readers wait and compare instead of trusting their old input.
    pub repeated: Set<NodeId>,
}

pub(super) type Decisions<'a> = Map<&'a NodeId, Decision<'a>>;

impl<'a> Facts<'a> {
    pub fn analyze(&self) -> Result<Decisions<'a>> {
        let required = work::required_ports(&self.keys.req.graph, &self.keys.req.targets);
        let mut decisions = Decisions::new();
        let mut rules = refresh::Refreshes::new(&self.keys.req.cache);
        for id in &self.keys.order {
            let node = &self.keys.req.graph.nodes[id];
            let decision = self.decide(node, &decisions, rules.take(id), required.get(id))?;
            decisions.insert(id, decision);
        }
        Ok(decisions)
    }

    fn bind(&self, node: &OpNode, parents: &Decisions<'_>) -> Result<Decision<'a>> {
        let id = &node.id;
        let old = self.keys.base.nodes.get(id);
        let canonical = self.keys.keep.get(&node.op_hash).unwrap_or(&node.op_hash);
        if let Some(record) = old
            && !record.canonical_op_hash.is_empty()
            && record.canonical_op_hash != *canonical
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
                InputSpec::Inline(_) => step.source = Some(literal(node)?),
                InputSpec::Editable | InputSpec::External { .. } if step.source.is_none() => {
                    return Err(Error::Planning(format!("missing pinned input root for {id}")));
                }
                _ => {}
            }
        }
        step.snapshot = if let Some(bound) = &step.immutable {
            bound.snapshot_hash.clone()
        } else if let Some(root) = &step.source {
            if !proof::valid_table(root, node.outputs.get("").map_or(0, Vec::len)) {
                return Err(invalid("invalid source root"));
            }
            root.content.clone()
        } else {
            versions::snapshot(
                node,
                |slot, parent, port| {
                    let prior = &parents[parent];
                    if tl_graph::is_actor_slot(slot) {
                        return Some(Projection::state(prior.state()));
                    }
                    self.keys.req.graph.nodes[parent].outputs.get(port)?;
                    Some(prior.projection(port))
                },
                observed,
                |source| parents.get(source).map(|step| &step.snapshot),
            )?
        };
        Ok(step)
    }

    /// KEEP lets new code continue the results of old code under one identity,
    /// never the reverse: once the kept code has computed rows, going back to
    /// the original code cannot tell them from its own.
    fn foreign(&self, node: &OpNode) -> bool {
        self.probe.continued.contains(&node.id) && !self.keys.keep.contains_key(&node.op_hash)
    }

    fn decide(
        &self,
        node: &OpNode,
        parents: &Decisions<'a>,
        slices: refresh::Slices,
        required: Option<&Set<&str>>,
    ) -> Result<Decision<'a>> {
        let mut step = self.bind(node, parents)?;
        if step.immutable.is_some() {
            return Ok(step);
        }
        let id = &node.id;
        let old = step.previous;
        let blocked = node.inputs.values().any(|r| parents[&r.node].unknown());
        let accepted = self.probe.accepted.get(id);
        if accepted.is_some_and(|p| {
            self.keys.req.retry.is_none() || !proof::proves(p, node) || p.checked_epoch != self.probe.epoch
        }) {
            return Err(Error::PlanStale);
        }
        // Behind a repeated parent even an accepted result waits and compares.
        // An attempt can also have ended after its parent came out different
        // and before this result followed.
        let accepted = accepted.filter(|p| blocked || p.dependencies == step.snapshot);
        let foreign = self.foreign(node);
        let certificate = self.probe.certificates.get(id).filter(|c| !foreign && proof::proves(c, node));
        let undoes = slices.undoes() && accepted.is_none() && !foreign;
        let undone = if undoes { versions::replaced(self.probe, node) } else { None };
        // Behind a repeated parent the inputs are compared once they are known.
        let current = undone.filter(|p| !blocked && p.dependencies == step.snapshot);
        current.map_or(Ok(()), |p| versions::present(node, p))?;
        let proof = accepted.or(current).or(certificate);
        let overrides = old.is_some_and(|o| o.overrides && !foreign) || proof.is_some_and(|p| p.overrides);
        // A retry keeps the undo that an earlier attempt finished.
        let clear = slices.clear && overrides && accepted.is_none();
        let conditional = slices.conditional;
        if accepted.is_none() {
            step.mask = slices.clone().mask(clear);
        }
        // Selection predicates always observe the pinned starting view,
        // including earlier overrides, before executing the first change.
        // Actor state requires full replay, never a partial output patch.
        // A blocked parent fixes the final snapshot only at release, which
        // keeps a conditional mask only if this view still matches it.
        if node.actors.is_empty() && !matches!(step.mask, MaskSpec::None) {
            step.reuse = proof.filter(|p| {
                (p.dependencies == step.snapshot || blocked && conditional)
                    && versions::covers_base(p, old, None)
            });
        }
        if overrides && versions::rolls_back(&step.mask) {
            let original = proof.filter(|p| p.overrides && versions::covers_base(p, old, None));
            step.reuse = Some(original.ok_or_else(|| Error::VersionGone(id.0.clone()))?);
        }
        let refresh = !matches!(step.mask, MaskSpec::None);
        // Without earlier overrides a whole refresh never reads the view.
        let outdated = undone.is_some() && current.is_none() && !blocked;
        let unseen = (conditional || overrides) && step.reuse.is_none_or(|p| p.dependencies != step.snapshot);
        if refresh && !blocked && !step.pending && (outdated || unseen) {
            // No starting view for these inputs, or none to go back to: every
            // parent executes, so the selection adds nothing (see versions::rebase).
            step.mask = MaskSpec::None;
            step.reuse = None;
        }
        let graph = &self.keys.req.graph;
        // Secret values can change independently of any observable input.
        // Never put their hashes into metadata or infer stability from a name.
        let secret = !node.secret_names().is_empty();
        let sql = work::volatile_sql(node);
        // A retry keeps such a result once an earlier attempt has finished it.
        let volatile = accepted.is_none()
            && (secret || sql || work::required_actors(node).iter().any(|a| !graph.actors[a].deterministic));
        let recovery = self.probe.recovered.get(id);
        let failed = recovery.is_some() || old.is_some_and(|o| matches!(o.state, NodePlanState::Partial(_)));
        if refresh && node.persist == PersistMode::Ephemeral {
            // It keeps no rows that a selection could leave in place.
            step.mask = MaskSpec::None;
            step.reuse = None;
        }
        let inherited = || Answers::inherit(self.keys.base.answers.get(&node.op_hash));
        step.answers = old.map_or_else(inherited, |o| o.answers.clone());
        if !old.is_some_and(|o| o.overrides) {
            step.answers.below.clone_from(&step.answers.marks);
        }
        slices.mark(&mut step.answers, refresh && matches!(step.mask, MaskSpec::None));
        if self.keys.req.retry.is_some() && step.answers.renewed() {
            // The failed attempt marked the rows that it completed.
            step.answers.renew();
        }
        // The text TRUE alone cannot distinguish WHERE TRUE from an absent predicate.
        step.whole_refresh = refresh
            && !conditional
            && !overrides
            && self.keys.req.retry.as_ref().is_none_or(|r| r.refreshes(id));
        if step.whole_refresh && !versions::undone_by_rows(node) {
            step.replaces = old.and_then(|o| o.execution.as_ref());
        }
        step.forced = volatile || failed || refresh || outdated;
        step.seal = proof.filter(|c| {
            !step.forced
                && !self.repeated.contains(id)
                && !step.pending
                && !blocked
                && c.dependencies == step.snapshot
                && step.source.as_ref().is_none_or(|root| c.ports.get("") == Some(root))
                && versions::scope_matches(node, c, |id, port| parents[id].projection(port).root)
        });
        if volatile {
            step.reasons.push(if secret {
                Reason::RuntimeSecret
            } else if sql {
                Reason::VolatileSql
            } else {
                Reason::NonDeterministicActor
            });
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
                || !proof::valid_index(&saved.remaining)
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
        if blocked && undone.is_some() {
            step.reuse = undone;
            return Ok(step);
        }
        if node.actors.is_empty() && !step.forced && !step.pending && !clear {
            self.select_ranges(node, parents, proof, blocked, required, &mut step)?;
        }
        if blocked && matches!(step.mask, MaskSpec::None) && node.persist != PersistMode::Ephemeral {
            // An actor replays all its calls or, over equal inputs, none.
            let same = |p: &&CompletionProof| {
                versions::covers_base(p, old.filter(|_| accepted.is_none()), None)
                    && (accepted.is_some() || old.is_some() && !step.forced && !step.pending && !clear)
            };
            if accepted.is_some() || !node.actors.is_empty() {
                step.reuse = proof.filter(same);
            }
        }
        Ok(step)
    }
}
