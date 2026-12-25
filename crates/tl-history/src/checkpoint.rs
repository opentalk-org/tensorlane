//! A single payload records ordered actor transitions. Inputs are referenced
//! by the certificate's immutable dependencies and position. Replies use
//! the same positions in the aligned output. No per-transition catalog rows.
pub(crate) mod feedback;
mod joined;
use std::sync::OnceLock;
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_db::Transaction;
use tl_graph::ActorId;
use tl_owner::Owner;
use tl_storage::ObjectStore;
use tl_stream::{Checkpoint, final_actor_state};
use tl_work::Coverage;

pub struct Journal {
    actor: ActorId,
    previous: Option<(tl_graph::NodeId, Hash)>,
    initial: OnceLock<Option<Hash>>,
    record: OnceLock<Checkpoint>,
}

impl Journal {
    pub fn new(actor: &ActorId, previous: Option<(tl_graph::NodeId, Hash)>) -> Self {
        Self { actor: actor.clone(), previous, initial: OnceLock::new(), record: OnceLock::new() }
    }

    pub async fn load<S: ObjectStore>(
        &self,
        store: &Owner<S>,
        actor: &ActorId,
        execution: &str,
    ) -> Result<Vec<u8>> {
        let (parent, prior) = self.previous.as_ref().ok_or(Error::PlanStale)?;
        if execution != prior || &self.actor != actor || self.initial.get().is_some() {
            return Err(Error::PlanStale);
        }
        let resolved =
            store.read(|tx, f| crate::proofs::actor_checkpoint(tx, f, parent, execution, actor))?;
        let Some((_, location)) = resolved else {
            self.initial.set(None).map_err(|_| Error::PlanStale)?;
            return Ok(Vec::new());
        };
        let pages = store.ranges(&[location]).await?;
        let (state, initial) = final_actor_state(&pages[0])?;
        self.initial.set(initial).map_err(|_| Error::PlanStale)?;
        Ok(state)
    }

    pub async fn stage<S: ObjectStore>(
        &self,
        store: &Owner<S>,
        scopes: u64,
        mut states: Vec<u8>,
    ) -> Result<()> {
        if self.record.get().is_some() {
            return Err(invalid("repeated actor journal"));
        }
        // An empty assignment propagates a previous snapshot unchanged.
        let prior =
            if self.previous.is_some() { self.initial.get().ok_or(Error::PlanStale)?.as_ref() } else { None };
        let checkpoint = Checkpoint::prepare(&self.actor, prior, scopes, &mut states)?;
        store.upload("actors/states", &[(checkpoint.states.clone(), states.into())], false).await?;
        self.record.set(checkpoint).map_err(|_| invalid("repeated actor journal"))
    }

    pub fn bind<S>(&self, store: &Owner<S>, coverage: Coverage, offsets: Option<Hash>) -> Result<Coverage> {
        let mut checkpoint = self.record.get().ok_or_else(|| invalid("missing actor journal"))?.clone();
        if checkpoint.scopes != coverage.scopes {
            return Err(invalid("incomplete actor journal"));
        }
        checkpoint.offsets = offsets;
        let order = store.write(|tx, _| tl_owner::save_page(tx, &checkpoint))?;
        Ok(actor_coverage(coverage, order))
    }
}

pub(crate) fn actor_coverage(mut dense: Coverage, order: Hash) -> Coverage {
    // The journal page also authenticates the offset directory. Include
    // the interleaved route order independently of each port's row order.
    dense.root = match &dense.routes {
        Some(routes) => digest("actor-routes-v1", [&dense.root, &order, routes]),
        None => digest("actor-transitions-v1", [&dense.root, &order]),
    };
    dense.order = order;
    dense
}

pub(crate) fn verify(log: &Checkpoint, tx: &dyn Transaction, scopes: u64) -> Result<tl_pack::Location> {
    let location = tl_owner::payload_location(tx, &log.states)?;
    if log.actor.is_empty()
        || log.scopes != scopes
        || log.states.0.is_empty()
        || location.len != log.bytes
        || tl_owner::is_lost(tx, &log.states.0)?
    {
        return Err(Error::PlanStale);
    }
    Ok(location)
}

pub(crate) fn attach<'a>(
    tx: &dyn Transaction,
    actor: &ActorId,
    coverage: &Coverage,
    execution: &str,
    ports: impl Iterator<Item = &'a String>,
) -> Result<()> {
    let saved: Checkpoint = tl_owner::load_page(tx, &coverage.order)?;
    if saved.actor != *actor {
        return Err(Error::PlanStale);
    }
    verify(&saved, tx, coverage.scopes)?;
    for port in ports {
        tx.attach(&tl_owner::port_id(execution, port), &[&saved.states.0])?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/barrier.rs"]
mod barrier;
