//! Which ready stages may be sealed from an equal earlier result.
//!
//! Value reuse is automatic for eligible operations (docs/requirements.md):
//! not actors, not secret readers, not ready-ordered, not temporary, and not
//! a forced recomputation (failures, refresh, volatile SQL). A stage that only
//! recomputes part of a node (a selection or a refresh mask) is checked by
//! lineage, because its result is a patch, not a whole scope.
use crate::facts::{Projection, closed_inputs};
use crate::plan::RunName;
use crate::{CacheRule, NodePlanState, Plan, Reason};
use tl_core::{Hash, Result, digest};
use tl_graph::{NodeId, OpKind, OpNode, PersistMode};
use tl_types::{Answers, MaskSpec, TableHandle, WorkKind};

impl RunName {
    pub(crate) fn name(&self, marks: &mut Vec<Hash>) {
        if !self.indexed && Answers::is_new(marks) {
            marks.truncate(1);
        }
        Answers::name(marks, &self.id);
    }
}

impl Plan {
    /// Mark what this run computes with its own name. Two runs over the same
    /// inputs can answer differently, also when one of them never publishes.
    /// `indexed` tells that its workers store single answers: without them a
    /// later run could not tell which rows a selection has repeated.
    pub fn name_answers(&mut self, run: &str, indexed: bool) {
        let run = RunName { id: run.into(), indexed };
        for node in self.resolved.nodes.values_mut() {
            run.name(&mut node.answers.marks);
            run.name(&mut node.answers.below);
        }
        self.answers.values_mut().for_each(|marks| run.name(marks));
        for stage in &mut self.stages {
            if !stage.answers.is_empty() {
                stage.answers.clone_from(&self.resolved.nodes[&stage.node_id].answers.marks);
            }
        }
        // Iterations that join later get the name when they do.
        self.execution.run = Some(run);
    }

    pub fn value_key(&self, stage: usize) -> Result<Option<Hash>> {
        let work = &self.stages[stage];
        let id = &work.node_id;
        let node = &self.graph.nodes[id];
        let recomputed = match &self.resolved.nodes[id].state {
            NodePlanState::New => true,
            NodePlanState::Stale(reasons) => reasons.iter().all(|r| {
                matches!(r, Reason::OpCodeChanged | Reason::ArgsOrSqlChanged | Reason::UpstreamChanged)
            }),
            _ => false,
        };
        if !recomputed
            || !matches!(work.mask, MaskSpec::None)
            || !matches!(work.work, WorkKind::Chunk { .. } | WorkKind::Blocks(_) | WorkKind::Bucketed)
            || node.persist == PersistMode::Ephemeral
            || self.cache.iter().any(|rule| overrides(rule, id))
        {
            return Ok(None);
        }
        let key =
            scope_key(node, |input, port| self.resolved.nodes.get(input)?.tables.get(port)?.root.as_ref())?;
        // A result of other answers is not this one, even over equal inputs.
        let marks = &self.resolved.nodes[id].answers.marks;
        Ok(key.map(|key| match marks.as_slice() {
            [] => key,
            marks => digest("value-answers-v1", std::iter::once(&key).chain(marks)),
        }))
    }
}

/// Explicit cache statements are honored as written: KEEP binds a prior
/// result and refresh forces a recomputation, so neither takes the value path.
fn overrides(rule: &CacheRule, id: &NodeId) -> bool {
    match rule {
        CacheRule::Keep { node, .. } | CacheRule::Port { node, .. } => node == id,
        CacheRule::Refresh(node, _) | CacheRule::Unrefresh(node, _) => node == id,
        CacheRule::Unkeep(_) | CacheRule::UnrefreshAll => true,
    }
}

/// Value-keyed scope identity (docs/storage.md, "Cache Checks").
///
/// The dependency fingerprint binds a computation to its upstream lineage, so
/// it changes whenever anything upstream is edited, even when the consumed
/// values are equal. The value key binds the executable to those values:
/// each slot's namespace-free membership (`shape`) and projected column
/// digests. Row identities, domains and upstream node IDs never enter it, so
/// an unchanged input reached through a different lineage gives the same key.
///
/// `None` when the node can observe anything beyond its consumed values:
/// actor state, a secret, row IDs (SQL system columns), live samples or
/// completion order. Also `None` when any consumed input lacks a value digest. Such a
/// node never takes the value path; it is checked by lineage only.
pub(crate) fn scope_key<'a>(
    node: &OpNode,
    mut root: impl FnMut(&NodeId, &str) -> Option<&'a TableHandle>,
) -> Result<Option<Hash>> {
    let observable = match &node.kind {
        OpKind::Compute { .. } => true,
        OpKind::Sql(spec) => spec.system_inputs.is_empty() && !spec.volatile,
        _ => false,
    };
    if !observable
        || !node.actors.is_empty()
        || !node.secret_names().is_empty()
        || closed_inputs(node).is_some()
    {
        return Ok(None);
    }
    let mut parts =
        vec![node.op_hash.clone().into_bytes(), vec![u8::from(Projection::ordered_domains(node))]];
    parts.push((node.outputs.len() as u64).to_le_bytes().to_vec());
    // Output names are display projections; types and keys are values.
    for (port, schema) in &node.outputs {
        parts.extend([port.clone().into_bytes(), tl_graph::schema_hash(schema).into_bytes()]);
    }
    for (slot, input, whole) in Projection::slots(node) {
        if tl_graph::is_actor_slot(slot) {
            return Ok(None);
        }
        let Some(table) = root(&input.node, input.port.as_deref().unwrap_or_default()) else {
            return Ok(None);
        };
        if table.shape.is_empty() || table.columns.is_empty() {
            return Ok(None);
        }
        parts.extend([slot.as_bytes().to_vec(), table.shape.clone().into_bytes()]);
        // Mirrors `Projection::fingerprint` with the namespace-free shape in
        // place of the domain: a driving slot without a column consumes only
        // membership; a whole slot consumes every column.
        if whole {
            parts.push(b"whole".to_vec());
            parts.extend(table.columns.iter().map(|c| c.clone().into_bytes()));
        } else if let Some(column) = input.column {
            let Some(value) = table.columns.get(column) else { return Ok(None) };
            parts.extend([column.to_le_bytes().to_vec(), value.clone().into_bytes()]);
        }
    }
    Ok(Some(digest("scope-value-v1", parts)))
}
