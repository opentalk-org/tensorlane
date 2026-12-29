//! Planning: one read of the branch, one probe, and the pure planner in between.
mod head;
mod probe;
mod seed;
mod summary;
mod targets;

use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{Compilation, NodeId, SourceMap};
use tl_plan::{Plan, PlanRequest, Pricing, RetrySpec, derive_keys, finalize_plan};
use tl_types::{AutoDropRecord, NodeState, TargetKey, Unkept};

use crate::PlanOutcome;
use crate::access::Access;
use crate::engine::LocalEngine;

pub(crate) use head::{
    Head, REMOTE, Resolved, attach, is_commit_id, key, origin_of, port, self_contained, writable,
};
pub(crate) use probe::{EPOCH, Given, SCOPE};
pub use targets::resolve;
pub(crate) use targets::{label, name, select};

/// What to plan.
#[derive(Clone, Copy)]
pub(crate) struct Order<'a> {
    /// What the caller may name.
    pub access: &'a Access<'a>,
    pub compilation: &'a Compilation,
    pub branch: &'a str,
    /// A version to start from instead of what the branch has. The caller may read it.
    pub from: Option<&'a str>,
    /// Whether the result takes the place of what the branch has.
    pub replaces: bool,
    pub targets: &'a [TargetKey],
    pub cache: Option<&'a str>,
    pub expected: Option<&'a Hash>,
    pub retry: Option<&'a Retry>,
}

/// What a failed run left for its retry.
#[derive(Clone, Default)]
pub(crate) struct Retry {
    pub spec: RetrySpec,
    /// Its decisions what not to keep. A retry repeats them, whatever prices apply by now.
    pub drops: Vec<AutoDropRecord>,
    /// Operations that the failed run completed.
    pub accepted: Map<NodeId, NodeState>,
    /// Successful rows of those that it did not.
    pub saved: Map<NodeId, NodeState>,
    /// Results of complete operations that nobody keeps, with the code that computed them.
    pub unkept: Map<NodeId, (Hash, Unkept)>,
    /// Failed rows that the retry was not asked to repeat, and why they failed.
    pub omitted: Map<NodeId, Map<u64, String>>,
}

/// A plan and everything that was read to make it.
pub(crate) struct Prepared {
    pub head: Head,
    pub plan: Plan,
    /// Names after KEEP.
    pub names: SourceMap,
    pub paths: Vec<String>,
    pub given: Given,
}

impl LocalEngine {
    pub(crate) async fn prepare(&self, order: Order<'_>) -> Result<Prepared> {
        let head = self.seeded(order.branch, order.from, order.replaces).await?;
        let base = head.base();
        let snapshot = head.snapshot(&base);
        let earlier = match (targets::compares(order.cache)?, &head.id) {
            (true, Some(_)) => Some(self.earlier(&head).await?),
            _ => None,
        };
        // The caller names nodes of the source. Binding a version gives those that read it another ID.
        let targets::Targets { paths, keys } =
            targets::select(&order.compilation.names, order.targets, order.access.limit());
        if !keys.is_empty() {
            order.access.unnamed()?;
        }
        let bind = |compilation: Compilation, cache: Option<&str>| -> Result<PlanRequest> {
            let mut request = if paths.is_empty() && cache.is_none() {
                PlanRequest {
                    graph: compilation.graph,
                    branch: Some(order.branch.to_owned()),
                    ..PlanRequest::default()
                }
            } else {
                let base = earlier.as_ref().map(|compilation| (&**compilation, &snapshot));
                PlanRequest::bind(compilation, &paths, order.branch.to_owned(), cache, base)?
            };
            if let Some(key) = keys.iter().find(|key| !request.graph.nodes.contains_key(&key.node)) {
                return Err(Error::Planning(format!("the source does not define the target {}", key.node)));
            }
            request.targets.extend(keys.iter().cloned());
            Ok(request)
        };
        let mut compilation = order.compilation.clone();
        if targets::has_versions(&compilation) {
            let names = compilation.names.clone();
            // Only the targets decide which versions to look up. The rest needs what those turn out to be.
            compilation = self.bind_references(order.access, bind(compilation, None)?, names).await?;
        }
        let (graph, mut names) = (compilation.graph.clone(), compilation.names.clone());
        let mut request = bind(compilation, order.cache)?;
        request.expected_plan_hash = order.expected.cloned();
        request.retry = order.retry.map(|retry| retry.spec.clone());
        let (keys, spec) = derive_keys(&request, &snapshot)?;
        keys.resolve_names(&graph, &mut names)?;
        let none = Map::new();
        let accepted = order.retry.map_or(&none, |retry| &retry.accepted);
        let (probe, given) = self.probe(&keys, &spec, &head, accepted).await?;
        head.same_sources(&given)?;
        let retry_drops = order
            .retry
            .map(|retry| retry.drops.iter().map(|drop| (drop.node.clone(), drop.op_hash.clone())).collect());
        let pricing = Pricing { retry_drops, ..self.services().pricing.clone() };
        let plan = finalize_plan(keys, &probe, &Map::new(), &pricing)?;
        plan.check_selections()?;
        Ok(Prepared { head, plan, names, paths, given })
    }

    /// The compilation that produced a branch.
    pub(crate) async fn earlier(&self, head: &Head) -> Result<std::sync::Arc<Compilation>> {
        let git = &head.commit.git;
        if let Some(known) = self.known_compilation(&git.run_id) {
            return if targets::has_versions(&known) {
                Ok(std::sync::Arc::new(self.restore_references((*known).clone()).await?))
            } else {
                Ok(known)
            };
        }
        let archive = self.services().archive.as_ref();
        let archive = archive.ok_or_else(|| {
            Error::Planning("KEEP needs the source of the last run, and this engine keeps no archive".into())
        })?;
        let compilation = self.restore_references(archive.compile(git).await?).await?;
        Ok(std::sync::Arc::new(compilation))
    }
}

impl Prepared {
    pub fn outcome(&self, branch: &str) -> Result<PlanOutcome> {
        let mut named = self.plan.clone();
        // Results of a REFRESH get the ID of their run, which does not exist yet.
        named.name_answers("", false);
        let keys =
            (0..named.stages().len()).map(|stage| named.unit_key(stage)).collect::<Result<Vec<_>>>()?;
        Ok(PlanOutcome {
            summary: self.summary(branch),
            plan_hash: self.plan.plan_hash().clone(),
            unit_keys: keys.into_iter().flatten().collect(),
            read_set: self.plan.read_set().clone(),
        })
    }

    /// What a run of this plan was asked for.
    pub fn name(&self, targets: &[TargetKey]) -> String {
        let names: Vec<_> = match self.paths.as_slice() {
            [] => targets.iter().map(|target| target.node.0.clone()).collect(),
            paths => paths.to_vec(),
        };
        names.join(", ")
    }

    /// Secrets that the pending stages use.
    pub fn secrets(&self) -> Set<String> {
        let graph = &self.plan.graph().nodes;
        let nodes = self.plan.stages().iter().filter_map(|stage| graph.get(&stage.node_id));
        nodes.flat_map(|node| node.secret_names()).map(str::to_owned).collect()
    }

    /// Declarations that have no permanent identity yet.
    pub fn check_locked(&self) -> Result<()> {
        for path in &self.names.unlocked {
            let used = |table: &tl_graph::PortRef| self.plan.graph().nodes.contains_key(&table.row.node);
            if self.names.tables.get(path).is_some_and(used) {
                return Err(Error::Definition(format!("{path} has no ID in tl.lock yet")));
            }
        }
        Ok(())
    }
}
