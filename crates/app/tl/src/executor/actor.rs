//! Calls of actors from outside a run.
use std::sync::Arc;

use tl_core::{Map, Result};
use tl_engine::{ActorOutcome, ActorTurn, Feed};
use tl_graph::{ActorSpec, ComputeShape, NodeId, OpKind, OpNode, PersistMode, Runtime};
use tl_worker::OpProcess;

use super::operators::{Operators, create};
use crate::source::blocking;

/// The actor as an operation without rows, which is how the worker describes a process.
fn operation(id: &str, spec: ActorSpec) -> OpNode {
    let ActorSpec { call, hints, .. } = spec;
    let (shape, runtime) = (ComputeShape::Once, Runtime::Python);
    OpNode {
        id: NodeId::default(),
        kind: OpKind::Compute { shape, runtime, call: Box::new(call) },
        inputs: Map::new(),
        actors: vec![id.to_owned()],
        outputs: Map::new(),
        op_hash: id.to_owned(),
        persist: PersistMode::Ephemeral,
        hints,
    }
}

/// Call a method, perhaps with an argument whose values still come.
pub async fn invoke(operators: &Operators, turn: ActorTurn, feed: Option<Feed>) -> Result<ActorOutcome> {
    let ActorTurn { checkpoint, state, method, payload, secrets } = turn;
    let actor = checkpoint.actor;
    let (spec, tree) = operators.catalog.actor(&actor).await?;
    let (op, total) = (Arc::new(operation(&actor, spec)), operators.total);
    let process = blocking(move || create(op, &tree, &secrets, &total)).await?;
    let state = state.as_deref();
    let (state, reply) = match feed {
        None => process.invoke_actor(&actor, state, &method, &payload).await?,
        Some(feed) => process.feed_actor(&actor, state, &method, &payload, feed).await?,
    };
    Ok(ActorOutcome { state, reply })
}
