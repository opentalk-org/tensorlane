//! Actors that an upstream commit has called. A consumer that calls one again
//! continues from the state behind the upstream call, which a pull copies
//! next to the tables. Names address a state: equal actors are numbered in
//! the order of their calls, so their identities differ between projects.
use super::{Authority, Materialized, Origin, Transaction, dependencies};
use crate::{checkpoint, history::History, reads::Commit};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{ActorId, NodeId};
use tl_owner::Fence;
use tl_pack::{Location, ReadGrant};
use tl_storage::ObjectStore;
use tl_stream::Checkpoint;

/// What a call left behind. `S` locates the recorded states.
#[derive(Clone, Serialize, Deserialize)]
pub enum CallState<S> {
    /// A loop that never reached the actor.
    Empty,
    Saved(S),
    /// Encrypted for the secrets of the upstream project.
    Secret,
    /// Not stored there any more.
    Missing,
}

/// Read access to a state, for the project that copies it.
pub type GrantedState = CallState<(Checkpoint, ReadGrant)>;
pub type CopiedState = CallState<Checkpoint>;

/// Per table, or `table/column` for a computed one, the state of each actor
/// by its declaration.
pub type CallStates<S> = Map<String, Map<String, S>>;

/// The states of one upstream commit in this store.
pub enum CopiedStates {
    Copied(CallStates<CopiedState>),
    /// A pull of this commit brings them.
    Absent(Origin),
    /// Copies between hosted projects come without states.
    Unsupported,
}

/// The state behind one imported node, for the job that continues from it.
#[derive(Serialize, Deserialize)]
struct Bound {
    node: NodeId,
    state: Option<Checkpoint>,
}

fn copied(store: &str, commit: &str) -> String {
    format!("dependency/states/{store}/{commit}")
}

fn bound(execution: &str, actor: &str) -> String {
    format!("dependency/state/{}", digest("imported-actor-v1", [execution, actor]))
}

/// The state that an imported node stands for, if it is one.
pub(crate) fn imported(
    tx: &dyn Transaction,
    id: &NodeId,
    execution: &str,
    actor: &ActorId,
) -> Result<Option<Option<(Checkpoint, Location)>>> {
    let Some(saved) = tx.get::<Bound>(Authority, &bound(execution, actor))? else { return Ok(None) };
    if saved.node != *id {
        return Err(Error::PlanStale);
    }
    let Some(log) = saved.state else { return Ok(Some(None)) };
    let location = checkpoint::verify(&log, tx, log.scopes)?;
    Ok(Some(Some((log, location))))
}

/// A digest of the states behind one call, for the versions of later calls.
pub fn states_hash(states: &Map<String, CopiedState>) -> Hash {
    let last = |state: &CopiedState| match state {
        CallState::Saved(log) => log.last.clone().unwrap_or_else(|| log.states.0.clone()),
        _ => String::new(),
    };
    digest("imported-states-v1", states.iter().flat_map(|(name, state)| [name.clone(), last(state)]))
}

impl<S: ObjectStore> History<'_, S> {
    /// Read access to the state that each actor had after a call of `commit`.
    pub fn call_states(self, commit: &str, calls: &[(NodeId, ActorId)]) -> Result<Vec<GrantedState>> {
        let payloads = self.owner.payloads();
        self.owner.read(|tx, f| {
            let commit = Commit::load(tx, commit)?;
            let state = |(id, actor): &(NodeId, ActorId)| {
                let Some((log, location)) = (match current(tx, f, &commit, id, actor) {
                    // Rows can stay readable where the state is gone.
                    Err(Error::PlanStale | Error::VersionGone(_)) => return Ok(CallState::Missing),
                    state => state?,
                }) else {
                    return Ok(CallState::Empty);
                };
                let end = location.offset.checked_add(location.len).ok_or(Error::PlanStale)?;
                let grant = ReadGrant::extent(payloads.objects(), &location, location.offset..end)?;
                Ok(CallState::Saved((log, grant)))
            };
            calls.iter().map(state).collect()
        })
    }
}

impl<S: ObjectStore> History<'_, S> {
    /// Copy recorded states here. They stay unreferenced until
    /// `publish_states`, like any other upload.
    pub async fn receive_state(self, state: GrantedState) -> Result<CopiedState> {
        let (log, grant) = match state {
            CallState::Saved(saved) => saved,
            CallState::Empty => return Ok(CallState::Empty),
            CallState::Secret => return Ok(CallState::Secret),
            CallState::Missing => return Ok(CallState::Missing),
        };
        // The offsets of rows in the upstream tables are of no use here.
        let log = Checkpoint { offsets: None, ..log };
        if self.owner.read(|tx, _| Ok(checkpoint::verify(&log, tx, log.scopes).is_ok()))? {
            return Ok(CallState::Saved(log));
        }
        let states = grant.download().await?;
        if states.len() as u64 != log.bytes || digest("actor-states-v1", [&states]) != log.states.0 {
            return Err(invalid("invalid actor states from the upstream project"));
        }
        self.owner.upload("actors/states", &[(log.states.clone(), states)], false).await?;
        Ok(CallState::Saved(log))
    }
}

fn current(
    tx: &dyn Transaction,
    f: &Fence,
    commit: &Commit,
    id: &NodeId,
    actor: &ActorId,
) -> Result<Option<(Checkpoint, Location)>> {
    let entry = commit.entry(tx, id)?.ok_or(Error::PlanStale)?;
    let execution = entry.node.execution.ok_or(Error::PlanStale)?;
    crate::proofs::actor_checkpoint(tx, f, id, &execution, actor)
}

impl<S> History<'_, S> {
    /// Keep the states of a pulled commit for as long as its tables.
    pub fn publish_states(
        self,
        name: &str,
        commit: &str,
        tables: &Map<String, Hash>,
        states: &CallStates<CopiedState>,
    ) -> Result<()> {
        self.owner.write(|tx, _| {
            let origin = super::current(tx, name)?;
            if origin.commit != commit {
                return Err(Error::PlanStale);
            }
            for (place, states) in states {
                let table = place.split_once('/').map_or(place.as_str(), |(table, _)| table);
                let root = tables.get(place).or_else(|| tables.get(table)).ok_or(Error::PlanStale)?;
                for state in states.values() {
                    let CallState::Saved(log) = state else { continue };
                    checkpoint::verify(log, tx, log.scopes)?;
                    tx.attach(root, &[&log.states.0])?;
                }
            }
            tx.put(Authority, &copied(&origin.store.0, &origin.commit), states)
        })
    }

    pub fn copied_states(self, store: &tl_run::StoreId, commit: &str) -> Result<CopiedStates> {
        self.owner.read(|tx, _| {
            if let Some(states) = tx.get(Authority, &copied(&store.0, commit))? {
                return Ok(CopiedStates::Copied(states));
            }
            let id: Hash =
                tx.get(Authority, &format!("offline/full/{}/{commit}", store.0))?.ok_or(Error::PlanStale)?;
            let record: Materialized =
                tx.get(Authority, &format!("offline/commit/{id}"))?.ok_or(Error::PlanStale)?;
            Ok(if record.native { CopiedStates::Unsupported } else { CopiedStates::Absent(record.origin) })
        })
    }

    /// The name under which to pull `origin` again, unless its branch moved on.
    pub fn pull_name(self, origin: &Origin, remote: Option<&str>) -> Result<Option<String>> {
        self.owner.read(|tx, _| dependencies::pull_name(tx, origin, remote))
    }

    /// Let the calls after an imported node continue from `states`.
    pub fn bind_states(
        self,
        id: &NodeId,
        execution: &str,
        states: Map<ActorId, Option<Checkpoint>>,
    ) -> Result<()> {
        let keys = states.keys().map(|actor| bound(execution, actor)).collect::<Vec<_>>();
        let known = self.owner.read(|tx, _| {
            keys.iter()
                .try_fold(true, |known, key| Ok::<_, Error>(known && tx.lookup(Authority, key)?.is_some()))
        })?;
        if known {
            return Ok(());
        }
        self.owner.write(|tx, _| {
            for (key, (actor, state)) in keys.iter().zip(states) {
                // The declaration has the identity that it got in this project.
                let state = state.map(|log| Checkpoint { actor, ..log });
                tx.put(Authority, key, &Bound { node: id.clone(), state })?;
            }
            Ok(())
        })
    }
}
