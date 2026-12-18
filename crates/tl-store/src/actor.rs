//! A single payload records ordered actor transitions. Inputs are referenced
//! by the certificate's immutable dependencies and position. Replies use
//! the same positions in the aligned output. No per-transition catalog rows.
mod batch;
pub(super) mod service;
#[cfg(test)]
mod tests;
use crate::{Store, db::Transaction, pages, payload};
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_graph::ActorId;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
use tl_work::Coverage;

pub(crate) struct Journal {
    actor: ActorId,
    previous: Option<(tl_graph::NodeId, Hash)>,
    initial: OnceLock<Option<Hash>>,
    record: OnceLock<Checkpoint>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint {
    actor: ActorId,
    scopes: u64,
    states: ArtifactId,
    bytes: u64,
}

impl Journal {
    pub fn new(actor: &ActorId, previous: Option<(tl_graph::NodeId, Hash)>) -> Self {
        Self { actor: actor.clone(), previous, initial: OnceLock::new(), record: OnceLock::new() }
    }

    pub async fn load<S: ObjectStore>(
        &self,
        store: &Store<S>,
        actor: &ActorId,
        execution: &str,
    ) -> Result<Vec<u8>> {
        let (parent, prior) = self.previous.as_ref().ok_or(Error::PlanStale)?;
        if execution != prior || &self.actor != actor || self.initial.get().is_some() {
            return Err(Error::PlanStale);
        }
        let location = store.read(|tx, f| {
            let record = crate::history::actor_checkpoint(tx, f, parent, execution)?;
            if record.actor != *actor || record.bytes > 64 * payload::MIB as u64 {
                return Err(Error::PlanStale);
            }
            payload::location(tx, &record.states)
        })?;
        let pages = store.ranges(&[location]).await?;
        let last = pages[0].rsplit(|b| *b == b'\n').next().ok_or(Error::PlanStale)?;
        let state = if last == b"[]" { &[][..] } else { last };
        let initial = (!state.is_empty()).then(|| digest("actor-state-v1", [state]));
        self.initial.set(initial).map_err(|_| Error::PlanStale)?;
        Ok(state.to_vec())
    }

    pub async fn stage<S: ObjectStore>(
        &self,
        store: &Store<S>,
        scopes: u64,
        mut states: Vec<u8>,
    ) -> Result<()> {
        if self.record.get().is_some()
            || states.len() > 64 * payload::MIB
            || states.is_empty() && scopes != 0
            || states.iter().filter(|&&b| b == b'\n').count() as u64 != scopes
        {
            return Err(invalid("invalid actor journal coverage"));
        }
        // An empty assignment propagates a previous snapshot unchanged.
        let prior =
            if self.previous.is_some() { self.initial.get().ok_or(Error::PlanStale)?.as_ref() } else { None };
        let first = states.split(|b| *b == b'\n').next().ok_or(Error::PlanStale)?;
        if prior.is_some_and(|hash| digest("actor-state-v1", [first]) != *hash)
            || scopes == 0 && prior.is_some() == states.is_empty()
        {
            return Err(invalid("actor state discontinuity"));
        }
        if states.is_empty() {
            states.extend(b"[]");
        }
        let id = ArtifactId(digest("actor-states-v1", [&states]));
        let bytes = states.len() as u64;
        store.upload("actors/states", &[(id.clone(), states.into())], false).await?;
        let checkpoint = Checkpoint { actor: self.actor.clone(), scopes, states: id, bytes };
        self.record.set(checkpoint).map_err(|_| invalid("repeated actor journal"))
    }

    pub fn bind<S>(&self, store: &Store<S>, coverage: Coverage) -> Result<Coverage> {
        let checkpoint = self.record.get().ok_or_else(|| invalid("missing actor journal"))?;
        if checkpoint.scopes != coverage.scopes {
            return Err(invalid("incomplete actor journal"));
        }
        let order = store.write(|tx, _| pages::save(tx, checkpoint))?;
        Ok(covered(coverage, order))
    }
}

pub(crate) fn covered(mut dense: Coverage, order: Hash) -> Coverage {
    dense.root = digest("actor-transitions-v1", [&dense.root, &order]);
    dense.order = order;
    dense
}

impl Checkpoint {
    pub fn verify(&self, tx: &dyn Transaction, scopes: u64) -> Result<()> {
        if self.actor.is_empty()
            || self.scopes != scopes
            || self.states.0.is_empty()
            || payload::location(tx, &self.states)?.len != self.bytes
            || crate::availability::missing(tx, &self.states.0)?
        {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub fn attach(tx: &dyn Transaction, actor: &ActorId, coverage: &Coverage, execution: &str) -> Result<()> {
        let saved: Self = pages::load(tx, &coverage.order)?;
        if saved.actor != *actor {
            return Err(Error::PlanStale);
        }
        saved.verify(tx, coverage.scopes)?;
        tx.attach(&crate::availability::port_id(execution, ""), &[&saved.states.0])
    }
}
