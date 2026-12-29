//! Where rows come from, for operations that ask: SQL can read `_id`, `_source` and the other system columns of
//! its inputs.
use std::sync::Arc;

use tl_core::{Map, Result, invalid};
use tl_graph::{OpKind, OpNode};
use tl_types::{NodeState, RowSource, TargetKey};

use crate::engine::LocalEngine;
use crate::plan::{key, name, port};
use crate::run::Run;
use crate::run::refresh::Before;
use crate::run::units::Assignment;
use crate::sql::{Labelled, Wanted};

/// Evidence about an input that a stage reads before it starts.
pub(crate) struct Question {
    target: TargetKey,
    own: RowSource,
    node: Option<NodeState>,
    wanted: Wanted,
}

impl Run {
    /// What an operation has to know about the rows of its inputs.
    pub(crate) fn questions(&self, op: &OpNode) -> Result<Vec<Question>> {
        let OpKind::Sql(spec) = &op.kind else { return Ok(Vec::new()) };
        let mut wanted = Map::<TargetKey, Wanted>::new();
        for slot in &spec.system_inputs {
            let input = op.inputs.get(slot).ok_or_else(|| invalid("a query names an unknown input"))?;
            let asked = spec.provenance.get(slot);
            let known = wanted.entry(TargetKey::from(input.target())).or_default();
            known.writers |= asked.is_some();
            known.parents |= asked.is_some_and(|parents| *parents);
        }
        let question = |(target, wanted): (TargetKey, Wanted)| {
            let gone = || invalid("the IDs of the rows of an input are not known here");
            let node = self.results.get(&target.node).cloned();
            let own = match self.prepared.given.rows.get(&target.node) {
                Some(source) => source.clone(),
                None => {
                    let rows = self.handle(&target).ok_or_else(gone)?.rows;
                    RowSource { node: target.node.clone(), rows, index: None }
                }
            };
            Ok(Question { target, own, node, wanted })
        };
        wanted.into_iter().map(question).collect()
    }
}

/// Read the evidence and hand it to the units with their inputs.
pub(crate) async fn answer(
    engine: &LocalEngine,
    before: &Arc<Before>,
    questions: Vec<Question>,
    assignment: &mut Assignment,
) -> Result<()> {
    for Question { target, own, node, wanted } in questions {
        let input = assignment.inputs.get_mut(&target);
        let input = input.ok_or_else(|| invalid("a stage started without its inputs"))?;
        let tables = engine.stores().tables().with_origins(&input.origins);
        let port = port(&target);
        let labelled = Labelled { root: &input.root, port: &port, own, node: node.as_ref() };
        let labels = labelled.labels(&tables, wanted, |id| name(&before.names, &key(id, ""))).await?;
        input.labels = Some(labels);
    }
    Ok(())
}
