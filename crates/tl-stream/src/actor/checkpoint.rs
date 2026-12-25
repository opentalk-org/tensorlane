//! One payload records an assignment's ordered states. The worker restores
//! the predecessor through a read grant and reports the sealed log.
use super::batch;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_graph::ActorId;
use tl_pack::{MIB, ReadGrant};
use tl_run::ArtifactId;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub actor: ActorId,
    pub scopes: u64,
    pub states: ArtifactId,
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offsets: Option<Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<Hash>,
}

impl Checkpoint {
    pub fn belongs_to(&self, actor: &ActorId) -> bool {
        &self.actor == actor && self.restorable()
    }

    pub fn restorable(&self) -> bool {
        self.bytes <= 64 * MIB as u64
    }

    /// Continue from exactly the prior state the assignment restored.
    pub fn prepare(actor: &ActorId, prior: Option<&Hash>, scopes: u64, states: &mut Vec<u8>) -> Result<Self> {
        let first = states.split(|b| *b == b'\n').next().ok_or(Error::PlanStale)?;
        if prior.is_some_and(|hash| batch::actor_state_hash(first) != *hash)
            || scopes == 0 && prior.is_some() == states.is_empty()
        {
            return Err(invalid("actor state discontinuity"));
        }
        if states.is_empty() {
            states.extend(b"[]");
        }
        Self::sealed(actor, scopes, states)
    }

    /// Rows inside a physical vector are empty. The initial and final states
    /// are always observed, so every resume point is a recorded state.
    fn sealed(actor: &ActorId, scopes: u64, states: &[u8]) -> Result<Self> {
        let first = states.split(|b| *b == b'\n').next().unwrap_or_default();
        let last = states.rsplit(|b| *b == b'\n').next().unwrap_or_default();
        if states.len() > 64 * MIB
            || first.is_empty()
            || last.is_empty()
            || states.iter().filter(|&&b| b == b'\n').count() as u64 != scopes
        {
            return Err(invalid("invalid actor journal coverage"));
        }
        Ok(Self {
            offsets: None,
            last: Some(batch::actor_state_hash(last)),
            actor: actor.clone(),
            scopes,
            states: ArtifactId(digest("actor-states-v1", [states])),
            bytes: states.len() as u64,
        })
    }
}

/// The final recorded state and its digest.
pub fn final_actor_state(states: &[u8]) -> Result<(Vec<u8>, Option<Hash>)> {
    let last = states.rsplit(|b| *b == b'\n').next().ok_or(Error::PlanStale)?;
    let state = if last == b"[]" { &[][..] } else { last };
    Ok((state.to_vec(), (!state.is_empty()).then(|| batch::actor_state_hash(state))))
}

#[derive(Serialize, Deserialize)]
pub struct ActorAssignment {
    actor: ActorId,
    pub predecessor: Option<Hash>,
    pub prior: Option<ReadGrant>,
    #[serde(skip)]
    initial: Option<Hash>,
}

#[derive(Serialize, Deserialize)]
pub struct ActorReceipt {
    pub predecessor: Option<Hash>,
    pub log: Checkpoint,
    pub checksum: [u8; 32],
}

impl ActorAssignment {
    pub fn new(actor: ActorId) -> Self {
        Self { actor, predecessor: None, prior: None, initial: None }
    }

    pub async fn restore(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(grant) = self.prior.take() else { return Ok(self.predecessor.as_ref().map(|_| Vec::new())) };
        let (state, initial) = final_actor_state(&grant.download().await?)?;
        self.initial = initial;
        Ok(Some(state))
    }

    pub fn stage(&self, scopes: u64, mut states: Vec<u8>) -> Result<(ActorReceipt, bytes::Bytes)> {
        let log = Checkpoint::prepare(&self.actor, self.initial.as_ref(), scopes, &mut states)?;
        let checksum = *blake3::hash(&states).as_bytes();
        Ok((ActorReceipt { log, checksum, predecessor: self.predecessor.clone() }, states.into()))
    }
}
