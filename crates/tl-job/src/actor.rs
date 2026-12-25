//! A passivated actor can move only at a complete lease boundary.
use super::*;

impl Execution {
    pub(super) fn validate_inputs(&self) -> Result<()> {
        let op = &self.operation;
        let stage = &self.stage;
        if self.inputs.len() != op.inputs.len() {
            return Err(invalid("job input slots differ from the operation"));
        }
        for ((slot, input), (name, reference)) in self.inputs.iter().zip(&op.inputs) {
            if slot != name {
                return Err(invalid("job input slots differ from the operation"));
            }
            match input {
                JobInput::Actor { execution }
                    if tl_graph::is_actor_slot(slot)
                        && !execution.is_empty()
                        && op.actor_input(slot).is_some()
                        && reference.node != op.id
                        && reference.port.is_none()
                        && reference.column.is_none() => {}
                JobInput::Actor { .. } => return Err(invalid("unexpected actor checkpoint")),
                _ if tl_graph::is_actor_slot(slot) => return Err(invalid("missing actor checkpoint")),
                _ => (),
            }
        }
        if op.actors.is_empty() {
            return Ok(());
        }
        use tl_graph::ComputeShape::{Expand1ToN, ManyToMany, Map1To1, Once, Reduce, Source};
        let live = matches!(stage.volume, WorkVolume::Dynamic { .. });
        let whole = matches!(
            (&op.kind, &stage.work),
            (OpKind::Compute { shape: Map1To1 | Expand1ToN, .. }, WorkKind::Dynamic) if live
        ) || matches!(
            (&op.kind, &stage.work),
            (OpKind::Compute { shape: Map1To1 | Expand1ToN, .. }, WorkKind::Chunked(_))
                | (OpKind::Compute { shape: Once | Source, .. }, WorkKind::Source)
                | (OpKind::Compute { shape: Reduce | ManyToMany, .. }, WorkKind::Bucketed)
        );
        if !op.scalar_actor() || !whole || !matches!(stage.mask, MaskSpec::None) || self.units.len() != 1 {
            return Err(invalid("invalid actor assignment"));
        }
        Ok(())
    }
}

/// Service startup accepts a frozen declaration, never an invocation or a
/// substituted table projection (including inside structured arguments).
pub(super) fn declaration(id: &ActorId, call: &tl_graph::CallSpec) -> Result<()> {
    fn constant(arg: &tl_graph::Arg) -> bool {
        use tl_graph::Arg;
        match arg {
            Arg::Input { .. } => false,
            Arg::List(items) | Arg::Tuple(items) => items.iter().all(constant),
            Arg::Record(_, fields) => fields.values().all(constant),
            Arg::Literal(_) | Arg::Tensor(..) | Arg::Secret(_) => true,
        }
    }
    if id.is_empty()
        || call.symbol.is_empty()
        || call.file.is_empty()
        || !call.args.is_empty()
        || !call.key.is_empty()
        || !call.constructor.values().all(constant)
        || call.scope != InvocationScope::Row
        || call.order != tl_graph::InputOrder::Input
        || call.output != tl_graph::OutputDelivery::Single
    {
        return Err(invalid("invalid actor declaration"));
    }
    Ok(())
}

/// TLS or task-local grant, never a field of an assignment or event.
/// Only the literal value enters the worker control frame.
#[derive(Serialize, Deserialize)]
pub struct SecretGrant {
    pub value: String,
    pub checkpoint: Option<[u8; 32]>,
}
