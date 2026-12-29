//! Calls of stateful actors. The ref of a lifetime names its state, and only the holder of the newest epoch
//! can advance it.
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_api::Permission;
use tl_core::{Error, Hash, Map, Result, invalid, raw_hash, runtime};
use tl_exec::Feed;
use tl_refs::RefKeys;
use tl_run::Caller;
use tl_storage::Storage;
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{ActorCheckpoint, CasToken, Extent};
use tokio::sync::Mutex as AsyncMutex;

use crate::access;
use crate::engine::{LocalEngine, now_ms};
use crate::seams::{ActorTurn, CheckpointKey};
use crate::{ActorInvoke, ActorReply};

const SCOPE: &str = "actors";
/// Calls that a journal keeps, and the bytes of their arguments. A longer one starts again from a newer state.
const JOURNAL_CALLS: usize = 64;
const JOURNAL_BYTES: usize = 64 << 20;
/// Lifetimes that this process holds, and the bytes of their states and journals. The others are read again.
const HELD: usize = 1024;
const HELD_BYTES: usize = 256 << 20;
const RETRY_MS: u64 = 100;

/// The newest state of an actor that this process advances.
struct Lifetime {
    checkpoint: ActorCheckpoint,
    token: CasToken,
    state: Bytes,
    journal: Journal,
}

/// The latest calls, in order. Repeating them from `base` gives the state of the checkpoint. An actor that reads
/// secrets leaves no arguments, so its journal only tells which calls led there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Journal {
    /// State before the first call, or `None` if that one created the actor.
    base: Option<Payload>,
    calls: Vec<Call>,
    /// Names the key of the states, for an actor that reads secrets. What another key made is given up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<Hash>,
}

/// One accepted call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Call {
    epoch: u64,
    seq: u64,
    method: String,
    payload: Payload,
}

/// Bytes that are cheap to clone, and that CBOR stores as such.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Payload(Bytes);

impl Serialize for Payload {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

impl<'de> Deserialize<'de> for Payload {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Vec::<u8>::deserialize(deserializer).map(|data| Self(data.into()))
    }
}

impl Journal {
    fn new(state: Option<&Bytes>, key: Option<Hash>) -> Self {
        Self { base: state.cloned().map(Payload), calls: Vec::new(), key }
    }

    fn bytes(&self) -> usize {
        self.base.as_ref().map_or(0, |base| base.0.len()) + self.arguments()
    }

    fn arguments(&self) -> usize {
        self.calls.iter().map(|call| call.method.len() + call.payload.0.len()).sum()
    }

    /// Add a call to `state`, and forget the oldest ones once there are too many.
    fn push(&mut self, call: Call, state: Option<&Bytes>) {
        let size = call.method.len() + call.payload.0.len();
        if self.calls.len() >= JOURNAL_CALLS || self.arguments() + size > JOURNAL_BYTES {
            *self = Self::new(state, self.key.take());
        }
        self.calls.push(call);
    }

    /// Whether it ends with the call that made a checkpoint, without a hole, or starts after that one.
    fn fits(&self, checkpoint: &ActorCheckpoint) -> bool {
        let last = match self.calls.last() {
            Some(call) => call.seq == checkpoint.seq,
            None => self.base.is_some(),
        };
        last && self.calls.windows(2).all(|pair| pair[0].seq + 1 == pair[1].seq)
    }
}

#[derive(Default)]
struct Slot {
    lifetime: AsyncMutex<Option<Lifetime>>,
    bytes: AtomicUsize,
    /// Number of the last call that used it.
    used: AtomicU64,
}

/// Lifetimes in memory. Forgetting one costs its next call a read and a new epoch.
#[derive(Default)]
pub(crate) struct Actors {
    slots: Mutex<Map<String, Arc<Slot>>>,
    clock: AtomicU64,
}

impl Actors {
    /// The slot of a lifetime, after making room for it. Fails while calls are in progress for all others.
    fn slot(&self, lifetime: &str) -> Result<Arc<Slot>> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.clock.fetch_add(1, Relaxed);
        if let Some(slot) = slots.get(lifetime) {
            slot.used.store(now, Relaxed);
            return Ok(slot.clone());
        }
        let mut bytes: usize = slots.values().map(|slot| slot.bytes.load(Relaxed)).sum();
        while slots.len() >= HELD || bytes > HELD_BYTES {
            // Nobody else has a slot with one reference, nor can anybody get it while the map is locked.
            let idle = slots.iter().filter(|(_, slot)| Arc::strong_count(slot) == 1);
            let oldest = idle.min_by_key(|(_, slot)| slot.used.load(Relaxed)).map(|(name, _)| name.clone());
            match oldest.and_then(|name| slots.remove(&name)) {
                Some(slot) => bytes -= slot.bytes.load(Relaxed),
                None if slots.len() >= HELD => return Err(Error::RateLimited(RETRY_MS)),
                None => break,
            }
        }
        let slot = Arc::new(Slot { used: AtomicU64::new(now), ..Slot::default() });
        slots.insert(lifetime.to_owned(), slot.clone());
        Ok(slot)
    }
}

/// What a call starts from.
struct Tip {
    checkpoint: ActorCheckpoint,
    token: Option<CasToken>,
    state: Option<Bytes>,
    journal: Journal,
}

impl LocalEngine {
    /// Call a method. The values of a feed are in no journal, so the next one starts from the state after them.
    pub(crate) async fn call_actor(
        &self,
        caller: &Caller,
        req: ActorInvoke,
        feed: Option<Feed>,
    ) -> Result<ActorReply> {
        access::enter(&self.config().store_id, caller, Permission::Call)?.call(&req.actor)?;
        if req.lifetime.is_empty()
            || req.lifetime.split('/').any(|part| part.is_empty() || part.starts_with('.'))
        {
            return Err(invalid(format!("{:?} cannot name an actor lifetime", req.lifetime)));
        }
        let slot = self.services().actors.slot(&req.lifetime)?;
        // Calls of one lifetime run one after another. Others do not wait for them.
        let mut held = slot.lifetime.lock().await;
        let Tip { checkpoint: mut next, token, mut state, mut journal } = match &*held {
            Some(held) => Tip {
                checkpoint: held.checkpoint.clone(),
                token: Some(held.token.clone()),
                state: Some(held.state.clone()),
                journal: held.journal.clone(),
            },
            None => self.claim(&req).await?,
        };
        if next.actor != req.actor {
            return Err(invalid(format!("lifetime {} belongs to another actor", req.lifetime)));
        }
        let key = req.checkpoint_key.as_ref().map(CheckpointKey::fingerprint);
        if journal.key != key && (next.seq > 0 || state.is_some()) {
            // A secret of the actor changed. No old state may bring back its earlier value, so this starts anew,
            // and an owner of the earlier epoch cannot go on either.
            if held.is_some() {
                next.epoch += 1;
            }
            state = None;
            journal = Journal::new(None, None);
        }
        journal.key = key;
        next.seq += 1;
        // Workers seal the states of an actor that reads secrets. Its arguments could quote the secrets as well.
        let confidential = journal.key.is_some() || !req.secrets.is_empty();
        let turn = ActorTurn {
            checkpoint: next.clone(),
            state: state.clone(),
            method: req.method.clone(),
            payload: req.payload.clone(),
            secrets: Arc::new(req.secrets),
        };
        let fed = feed.is_some();
        let executor = &self.services().executor;
        let outcome = match feed {
            None => executor.invoke_actor(turn).await?,
            Some(feed) => executor.feed_actor(turn, feed).await?,
        };
        let payload = Payload(if confidential { Bytes::new() } else { req.payload.into() });
        let call = Call { epoch: next.epoch, seq: next.seq, method: req.method, payload };
        let before = state;
        let state = Bytes::from(outcome.state);
        if fed {
            journal = Journal::new(Some(&state), journal.key);
        } else {
            journal.push(call, before.as_ref());
        }
        let calls = Bytes::from(encode_cbor(&journal)?);
        let mut pack = self.stores().storage().pack(SCOPE);
        next.state_extent = pack.push(state.clone(), raw_hash(&state))?;
        next.journal_extent = Some(pack.push(calls.clone(), raw_hash(&calls))?);
        next.updated_ms = now_ms();
        pack.finish().await?;
        let body = Bytes::from(encode_cbor(&next)?);
        // A call that failed so far changed nothing. From here on only the ref knows who holds the lifetime.
        *held = None;
        slot.bytes.store(0, Relaxed);
        let token = self.advance_actor(&RefKeys::actor(&req.lifetime), token.as_ref(), body).await?;
        slot.bytes.store(state.len() + journal.bytes(), Relaxed);
        *held = Some(Lifetime { checkpoint: next.clone(), token, state, journal });
        Ok(ActorReply { seq: next.seq, checkpoint: next, payload: outcome.reply })
    }

    /// Replace the tip of a lifetime. Returns the token of the new one.
    async fn advance_actor(&self, key: &str, token: Option<&CasToken>, body: Bytes) -> Result<CasToken> {
        let refs = self.stores().refs();
        let error = match refs.swap(key, token, Some(body.clone())).await {
            Ok(Some(token)) => return Ok(token),
            Ok(None) => return Err(Error::PlanStale),
            Err(error) => error,
        };
        // The answer to a write can get lost. Then the ref tells whether it arrived.
        match refs.get(key).await {
            Ok(now) if now.body.as_ref() == Some(&body) => now.token.ok_or(error),
            _ => Err(error),
        }
    }

    /// Read a lifetime that this process does not hold. The first call takes the new epoch.
    async fn claim(&self, req: &ActorInvoke) -> Result<Tip> {
        let current = self.stores().refs().get(&RefKeys::actor(&req.lifetime)).await?;
        let Some(body) = current.body else {
            let empty = Extent { origin: 0, key: String::new(), offset: 0, len: 0, hash: raw_hash(b"") };
            let checkpoint = ActorCheckpoint {
                actor: req.actor.clone(),
                lifetime: req.lifetime.clone(),
                epoch: 1,
                seq: 0,
                state_extent: empty,
                journal_extent: None,
                updated_ms: 0,
            };
            return Ok(Tip {
                checkpoint,
                token: current.token,
                state: None,
                journal: Journal::new(None, None),
            });
        };
        let mut checkpoint: ActorCheckpoint = decode_cbor(&body)?;
        let mut wanted = vec![checkpoint.state_extent.clone()];
        wanted.extend(checkpoint.journal_extent.clone());
        let mut found = self.stores().storage().read(&wanted).await?.into_iter();
        let state = found.next().ok_or_else(|| runtime("the actor state was not read"))?;
        let journal = match found.next() {
            Some(calls) => decode_cbor::<Journal>(&calls)?,
            None => Journal::new(Some(&state), None),
        };
        if checkpoint.journal_extent.is_some() && !journal.fits(&checkpoint) {
            return Err(runtime(format!("the journal of actor {} does not lead to its state", req.lifetime)));
        }
        checkpoint.epoch += 1;
        Ok(Tip { checkpoint, token: current.token, state: Some(state), journal })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(seq: u64, size: usize) -> Call {
        Call { epoch: 1, seq, method: String::new(), payload: Payload(vec![0; size].into()) }
    }

    #[test]
    fn a_journal_stays_bounded_and_starts_from_the_state_before_its_first_call() {
        let state = |seq: u64| Bytes::from(seq.to_string());
        let mut journal = Journal::new(None, Some("k".into()));
        for seq in 1..=JOURNAL_CALLS as u64 {
            journal.push(call(seq, 1), Some(&state(seq - 1)));
        }
        assert_eq!((journal.base.clone(), journal.calls.len()), (None, JOURNAL_CALLS));
        journal.push(call(65, 1), Some(&state(64)));
        assert_eq!((journal.base.clone(), journal.calls.len()), (Some(Payload(state(64))), 1));
        journal.push(call(66, JOURNAL_BYTES), Some(&state(65)));
        assert_eq!((journal.base.clone(), journal.calls[0].seq), (Some(Payload(state(65))), 66));
        assert_eq!(journal.key.as_deref(), Some("k"));
        let stored: Journal = decode_cbor(&encode_cbor(&journal).unwrap()).unwrap();
        assert_eq!(stored, journal);
    }

    #[test]
    fn idle_lifetimes_make_room_and_busy_ones_stay() {
        let actors = Actors::default();
        let busy = actors.slot("busy").unwrap();
        for i in 0..HELD * 2 {
            actors.slot(&i.to_string()).unwrap();
        }
        assert_eq!(actors.slots.lock().unwrap().len(), HELD);
        assert!(Arc::ptr_eq(&busy, &actors.slot("busy").unwrap()));
        actors.slot("large").unwrap().bytes.store(HELD_BYTES + 1, Relaxed);
        actors.slot("next").unwrap();
        assert!(!actors.slots.lock().unwrap().contains_key("large"));

        let actors = Actors::default();
        let all: Vec<_> = (0..HELD).map(|i| actors.slot(&i.to_string()).unwrap()).collect();
        assert!(matches!(actors.slot("one more"), Err(Error::RateLimited(_))));
        drop(all);
    }
}
