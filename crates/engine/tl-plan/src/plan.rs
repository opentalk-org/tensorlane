//! The outcome of planning. A run advances it as its stages complete.
use crate::{CacheRule, LoopRun, NodePlanState, ResolvedGraph, ResolvedNode, planning};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_graph::{DesiredGraph, InputSpec, NodeId, OpKind, PortId, TargetPort};
use tl_run::CostPricing;
use tl_types::{
    Answers, CasToken, CompletionProof, KeepMap, Observations, ReadSet, StageWork, TableChanges, TargetKey,
    UnitKey, WorkKind,
};

/// What a caller sees of a plan.
#[derive(Clone, Debug, Default)]
pub struct PlanReport {
    pub auto_drops: Map<NodeId, Hash>,
    pub cached: usize,
    /// Reuse cannot be decided until the engine binds replay facts.
    pub pending: Set<NodeId>,
    /// Prerequisites behind a proven result, with no demand of their own.
    pub pruned: Set<NodeId>,
    pub warnings: Vec<String>,
    /// Why a run must not publish this plan.
    pub refused: Option<String>,
    pub est_worker_s: Option<f64>,
    pub est_usd: Option<f64>,
}

/// Admitted work and the facts behind it. Only planning and the transitions
/// below change it, so what runs is what the admission hash covers.
#[derive(Clone, Debug, Default)]
pub struct Plan {
    pub(crate) report: PlanReport,
    pub(crate) plan_hash: Hash,
    pub(crate) read_set: ReadSet,
    pub(crate) stages: Vec<StageWork>,
    pub(crate) graph: DesiredGraph,
    pub(crate) targets: Vec<TargetPort>,
    pub(crate) resolved: ResolvedGraph,
    pub(crate) reuse: Map<NodeId, CompletionProof>,
    pub(crate) observations: Map<NodeId, Observations>,
    pub(crate) active: Set<NodeId>,
    pub(crate) hidden: Set<NodeId>,
    pub(crate) cache: Vec<CacheRule>,
    pub(crate) keep_map: KeepMap,
    pub(crate) answers: Map<Hash, Vec<Hash>>,
    pub(crate) auto_pricing: Map<NodeId, CostPricing>,
    pub(crate) execution: ExecutionPlan,
}

/// Progress that only the planner reads and changes.
#[derive(Clone, Debug, Default)]
pub(crate) struct ExecutionPlan {
    pub propagation: planning::Propagation,
    /// Loops whose iterations run in this plan.
    pub loops: Map<NodeId, LoopRun>,
    /// Answers of planned iterations after an open decision, not named yet.
    pub waiting: Map<NodeId, Answers>,
    pub reuse: planning::ReuseRules,
    pub run: Option<RunName>,
}

/// The run that computes the new answers of a plan, once it is admitted.
#[derive(Clone, Debug)]
pub(crate) struct RunName {
    pub id: String,
    /// Workers store single answers. Without them a later run could not tell
    /// which rows a selection has repeated.
    pub indexed: bool,
}

/// Verified output of one admitted stage. Each optional index covers all
/// changed positions between the old and new versions of that port.
#[derive(Clone, Debug)]
pub struct StageCompletion {
    pub plan_hash: Hash,
    pub stage: usize,
    pub proof: CompletionProof,
    pub changes: Map<PortId, TableChanges>,
}

/// Where a result is cached. The input versions already name the call, so equal
/// keys mean equal work. The marks tell repeated answers from earlier ones.
pub(crate) fn unit_key(id: &NodeId, node: &ResolvedNode) -> UnitKey {
    UnitKey(digest("unit-v1", [&id.0, &node.snapshot_hash].into_iter().chain(&node.answers.marks)))
}

impl Plan {
    pub fn report(&self) -> &PlanReport {
        &self.report
    }

    pub fn plan_hash(&self) -> &Hash {
        &self.plan_hash
    }

    /// What publication has to find unchanged.
    pub fn read_set(&self) -> &ReadSet {
        &self.read_set
    }

    pub fn stages(&self) -> &[StageWork] {
        &self.stages
    }

    /// Executable closure only. Dependencies bound to imported snapshots are leaves.
    pub fn graph(&self) -> &DesiredGraph {
        &self.graph
    }

    pub fn targets(&self) -> &[TargetPort] {
        &self.targets
    }

    pub fn resolved(&self) -> &ResolvedGraph {
        &self.resolved
    }

    /// Proofs of the earlier results that stay in place, whole or in part.
    pub fn reuse(&self) -> &Map<NodeId, CompletionProof> {
        &self.reuse
    }

    pub fn observations(&self) -> &Map<NodeId, Observations> {
        &self.observations
    }

    /// Live identities across the full graph, including unselected siblings for publication.
    pub fn active(&self) -> &Set<NodeId> {
        &self.active
    }

    /// Planned iterations after a loop's stop decision, never run or published.
    pub fn hidden(&self) -> &Set<NodeId> {
        &self.hidden
    }

    pub fn cache(&self) -> &[CacheRule] {
        &self.cache
    }

    pub fn keep_map(&self) -> &KeepMap {
        &self.keep_map
    }

    /// See `BaseSnapshot::answers`.
    pub fn answers(&self) -> &Map<Hash, Vec<Hash>> {
        &self.answers
    }

    /// Cold-start `PersistMode::Auto` stages authorized for mid-job pilot
    /// sampling when a live consumer attaches at dispatch.
    pub fn auto_pricing(&self) -> &Map<NodeId, CostPricing> {
        &self.auto_pricing
    }

    /// Bind sealed outputs and return newly runnable stage indices. Equal
    /// projected versions satisfy downstream demand without dispatch. Stage
    /// indices and the admission hash remain stable throughout the run; a
    /// loop's next iteration appends stages, and a loop stage stays held
    /// until its last iteration has sealed.
    pub fn complete_stage(&mut self, result: StageCompletion) -> Result<Vec<usize>> {
        let mut ready = planning::complete(self, result)?;
        ready.extend(self.advance_loops()?);
        ready.retain(|i| self.runnable(*i));
        Ok(ready)
    }

    /// Whether a stage has work left and nothing that it still waits for.
    pub(crate) fn runnable(&self, stage: usize) -> bool {
        let id = &self.stages[stage].node_id;
        !self.execution.propagation.waits(stage)
            && !self.held(stage)
            && !self.hidden.contains(id)
            && !self.sealed(id)
    }

    /// Whether the result of an operation is final.
    pub(crate) fn sealed(&self, id: &NodeId) -> bool {
        let node = self.resolved.nodes.get(id);
        node.is_some_and(|n| matches!(n.state, NodePlanState::Cached | NodePlanState::Completed))
    }

    /// Where a stage's result is recorded, after `name_answers`: before it, new
    /// answers have no name yet that tells them from those of another run. Planning has
    /// already decided that an earlier result under this key can not be used
    /// as it is, for example because of a REFRESH or a runtime secret. There is none
    /// for an actor, whose state is not a result, and none while an input or a
    /// replay fact is still open, because its version is only a prediction.
    /// A loop has none until its last iteration is known.
    pub fn unit_key(&self, stage: usize) -> Result<Option<UnitKey>> {
        let work = self.stages.get(stage).ok_or(Error::PlanStale)?;
        let id = &work.node_id;
        let open = matches!(work.work, WorkKind::Actor(_))
            || self.execution.propagation.waits(stage)
            || self.held(stage)
            || self.report.pending.contains(id);
        if open {
            return Ok(None);
        }
        let node = &self.resolved.nodes[id];
        if node.answers.renewed() {
            return Err(invalid("a result key needs the name of the run that computes it"));
        }
        Ok(Some(unit_key(id, node)))
    }

    /// The source versions that this plan was made from. A branch without a
    /// head has no tables yet that another writer could have changed. A file
    /// without a known object version could change unnoticed.
    pub(crate) fn bind_read_set(
        &mut self,
        branch: Option<String>,
        head: Option<&String>,
        published: impl Fn(&NodeId) -> bool,
        etags: &Map<String, CasToken>,
    ) -> Result<()> {
        let mut reads = ReadSet {
            branch: branch.unwrap_or_default(),
            expected_head: head.cloned(),
            ..ReadSet::default()
        };
        for (id, node) in &self.graph.nodes {
            match &node.kind {
                OpKind::Input(InputSpec::Editable) if head.is_some() && published(id) => {
                    let table = self.resolved.nodes.get(id).and_then(|n| n.tables.get("")?.root.as_ref());
                    if let Some(table) = table {
                        let target = TargetKey { node: id.clone(), port: None };
                        reads.inputs.insert(target, table.content.clone());
                    }
                }
                OpKind::Input(InputSpec::External { uri, .. }) => {
                    let token = etags.get(uri).ok_or(Error::PlanStale)?;
                    reads.external_etags.insert(uri.clone(), token.clone());
                }
                _ => {}
            }
        }
        self.read_set = reads;
        Ok(())
    }
}
