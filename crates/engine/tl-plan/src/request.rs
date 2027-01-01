//! What a caller asks to plan: a compiled graph, its targets and its cache rules.
use crate::targets::{cache_rules, resolve_targets};
use crate::{BaseSnapshot, RetrySpec, archives, keys, loops, planning};
use tl_core::{Error, Hash, Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, InputSpec, NodeId, OpKind, PortId, SourceMap, TargetPort};
use tl_run::CommitId;

#[derive(Clone, Debug)]
pub enum CacheRule {
    /// Constructed only by binding a compatible current and historical operation.
    #[non_exhaustive]
    Keep {
        node: NodeId,
        base: NodeId,
        wildcard: bool,
    },
    Unkeep(Hash),
    Refresh(NodeId, Option<String>),
    Unrefresh(NodeId, Option<String>),
    /// Predicates bind to one output, even when every sibling is refreshed.
    Port {
        node: NodeId,
        port: PortId,
        predicate: String,
        fields: Map<String, usize>,
        undo: bool,
    },
    UnrefreshAll,
}

#[derive(Clone, Debug, Default)]
pub struct PlanRequest {
    /// Selected source origins for the engine to resolve before deriving anonymous keys.
    pub origins: Set<String>,
    pub graph: DesiredGraph,
    pub targets: Vec<TargetPort>,
    /// Directly requested historical columns, before port deduplication.
    pub version_columns: Map<NodeId, Set<usize>>,
    pub branch: Option<String>,
    pub from_ref: Option<String>,
    pub retry: Option<RetrySpec>,
    pub cache: Vec<CacheRule>,
    /// Commit used to bind historical operation IDs, independent of the destination head.
    pub bound_commit: Option<CommitId>,
    pub expected_plan_hash: Option<Hash>,
}

/// Occurrences must stay distinct until each archived alias is resolved.
/// Columns are physical ordinals within the occurrence's original port.
#[derive(Default)]
pub struct VersionInputs {
    pub references: Map<String, Vec<(NodeId, TargetPort)>>,
    pub columns: Map<NodeId, Set<usize>>,
}

impl PlanRequest {
    /// Distinct archive references and the selected occurrences to resolve
    /// against each one. Selection does not depend on the resolved keys.
    /// Keep the requested column ordinals until the archive has resolved
    /// every alias, including inputs to computed fields.
    pub fn selected_versions(&self) -> Result<VersionInputs> {
        let mut versions = VersionInputs::default();
        for id in planning::closure(&self.graph, &self.targets)? {
            let node = &self.graph.nodes[&id];
            if let OpKind::Input(InputSpec::Version { source, reference }) = &node.kind {
                versions
                    .columns
                    .insert(id.clone(), self.version_columns.get(&id).cloned().unwrap_or_default());
                versions.references.entry(reference.clone()).or_default().push((id, source.clone()));
            }
            // The selected closure visits every parent before its children.
            for input in node.inputs.values() {
                if let Some(i) = input.column
                    && let Some(columns) = versions.columns.get_mut(&input.node)
                {
                    columns.insert(i);
                }
            }
        }
        Ok(versions)
    }

    /// Historical records needed before canonical IDs and the probe can be bound.
    pub fn base_nodes(&self) -> Result<Set<NodeId>> {
        self.graph.nodes.values().try_for_each(keys::check_version)?;
        let mut ids: Set<_> = planning::closure(&self.graph, &self.targets)?.into_iter().collect();
        ids.extend(self.cache.iter().filter_map(|rule| match rule {
            CacheRule::Keep { base, .. } => Some(base.clone()),
            _ => None,
        }));
        Ok(ids)
    }

    /// KEEP can also change the identities of downstream operations, and
    /// loop iterations add their own. Once predecessor records are present,
    /// request only newly named records. A loop with `until` names its next
    /// iteration once the current one is recorded, so the engine repeats this
    /// until nothing new is named.
    pub fn additional_nodes(&self, base: &BaseSnapshot<'_>) -> Result<Set<NodeId>> {
        loops::additional(self, base)
    }

    /// Whether planning unrolls a loop, whose plan can grow with records.
    pub fn has_loops(&self) -> bool {
        self.graph.nodes.values().any(|n| matches!(n.kind, OpKind::Loop { .. }))
    }

    /// Resolve file selectors and optional cache directives before discarding display names.
    /// Pair an archived compilation with the snapshot whose KEEP aliases it used.
    pub fn bind(
        current: Compilation,
        paths: &[String],
        branch: String,
        cache: Option<&str>,
        base: Option<(&Compilation, &BaseSnapshot<'_>)>,
    ) -> Result<Self> {
        let Compilation { graph, names } = current;
        let mut request = Self { graph, branch: Some(branch), ..Self::default() };
        request.select(&names, paths)?;
        if let Some(program) = cache {
            let prior = base.map(|(c, _)| (&c.graph, &c.names));
            let Self { graph, targets, origins, .. } = &mut request;
            request.cache = cache_rules(program, graph, &names, prior, targets, origins)?;
            if let Some((old, snapshot)) = base {
                keys::bind_prior(&mut request.cache, old, snapshot.keep_map)?;
            }
        }
        request.bound_commit = base.map(|(_, snapshot)| snapshot.id.clone());
        Ok(request)
    }

    /// Ask for these paths instead, without another copy of the graph.
    pub fn select(&mut self, names: &SourceMap, paths: &[String]) -> Result<()> {
        self.origins.clear();
        self.version_columns.clear();
        self.targets =
            resolve_targets(&self.graph, names, paths, &mut self.origins, &mut self.version_columns)?;
        Ok(())
    }

    /// Replace local version slots before applying the destination's KEEP
    /// rules. Unselected bindings revert to their source identities.
    pub fn bind_versions(
        self,
        names: SourceMap,
        versions: Map<NodeId, (TargetPort, CommitId)>,
    ) -> Result<Compilation> {
        let mut selected = 0;
        for id in planning::closure(&self.graph, &self.targets)? {
            if matches!(self.graph.nodes[&id].kind, OpKind::Input(InputSpec::Version { .. })) {
                if !versions.contains_key(&id) {
                    return Err(Error::PlanStale);
                }
                selected += 1;
            }
        }
        if selected != versions.len() {
            return Err(Error::PlanStale);
        }
        archives::bind(Compilation { graph: self.graph, names }, versions)
    }
}
