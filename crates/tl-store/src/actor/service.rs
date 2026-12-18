//! The actor log capability covers one declaration, lifetime and lease.
//! A successful seal persists one ordered batch before releasing its replies.
use crate::Store;
use tl_core::Result;

pub struct ActorCall {
    pub request: Vec<u8>,
    pub tag: u8,
    pub reply: Vec<u8>,
    pub state: Vec<u8>,
}

pub trait ActorJournal: Send + Sync + 'static {
    fn next(&self) -> u64;
    fn end_replay(&mut self);
    fn resume(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
    fn seal(
        &mut self,
        start: u64,
        initial: &[u8],
        calls: &[ActorCall],
    ) -> impl Future<Output = Result<()>> + Send;
    fn lookup(
        &mut self,
        seq: u64,
        request: &[u8],
    ) -> impl Future<Output = Result<Option<(u8, Vec<u8>)>>> + Send;
}

use super::batch;
use crate::{
    Head, Scoped,
    db::{Relation, Transaction},
    pages::{self, Tree},
    payload,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, atomic::AtomicBool};
use tl_core::{Error, Hash, Map, digest, invalid};
use tl_run::{ArtifactId, Caller, Preview};
use tl_storage::ObjectStore;

/// One owner-issued activation. The launcher can move the local assignment
/// and its log together. Only the store can issue another pairing.
///
/// ```compile_fail,E0616
/// use std::sync::Arc;
/// use tl_store::ActorActivation;
/// fn replace<S, T>(a: &mut ActorActivation<S, T>, replacement: Arc<T>) {
///     a.assignment = replacement;
/// }
/// ```
pub struct ActorActivation<S, T> {
    assignment: Arc<T>,
    log: ActorLog<S>,
}

impl<S, T> ActorActivation<S, T> {
    pub fn into_parts(self) -> (Arc<T>, ActorLog<S>) {
        (self.assignment, self.log)
    }
}

impl<S> Store<S> {
    /// Keep the grant check before Git capture. Bind the resulting immutable
    /// job afterwards without encoding it or exposing the store to the node.
    pub fn bind_actor<T>(&self, assignment: Arc<T>, log: ActorLog<S>) -> Result<ActorActivation<S, T>> {
        if !Arc::ptr_eq(&self.writers, &log.store.writers) {
            return Err(Error::PermissionDenied("actor grant belongs to another owner".into()));
        }
        Ok(ActorActivation { assignment, log })
    }
}

pub struct ActorLog<S> {
    store: Store<S>,
    key: Hash,
    head: Head,
    actor: String,
    run: tl_run::RunId,
    tip: Tip,
    replay: Option<(Segment, Bytes)>,
    watch: crate::db::HeadWatch,
    _reader: tokio::sync::OwnedRwLockReadGuard<()>,
}

#[derive(Serialize, Deserialize)]
struct Tip {
    binding: Hash,
    index: Tree,
    batches: u64,
    next: u64,
    state: Option<Hash>,
}

#[derive(Serialize, Deserialize)]
struct Segment {
    start: u64,
    count: u64,
    record: Record,
}

#[derive(Serialize, Deserialize)]
enum Record {
    Inline(Hash),
    Pack(ArtifactId),
}

impl<S> ActorLog<S> {
    /// This channel closes when the grant ends or the approved head changes.
    pub fn cancellation(&self) -> tokio::sync::watch::Receiver<bool> {
        self.watch.cancellation()
    }

    /// Each activation belongs to one freshly captured run. Only the durable
    /// log can cross runs, after another authorization and scope check.
    pub fn permits(
        &self,
        actor: &str,
        run: &str,
        store: &tl_run::StoreId,
        owner_term: u64,
        authorization: &str,
        epoch: u64,
    ) -> bool {
        self.run == run
            && self.actor == actor
            && self.store.store() == store
            && self.head.owner_term == owner_term
            && self.head.authorization == authorization
            && self.head.eviction_epoch == epoch
    }
}

impl<S> Drop for ActorLog<S> {
    fn drop(&mut self) {
        if let Ok(mut writers) = self.store.writers.lock() {
            writers.remove(&self.key);
        }
    }
}

impl<S> Store<S> {
    /// Grant a single active writer for one authorized actor handle.
    /// The logical lifetime survives a new owner term but not revocation,
    /// branch movement or changes to the immutable source or declaration.
    pub fn grant_actor(
        &self,
        caller: &Caller,
        head: &Head,
        actor: &str,
        lifetime: &str,
        source: &Preview,
        run: &str,
    ) -> Result<ActorLog<S>>
    where
        Self: Clone,
    {
        if caller.store != *self.store()
            || caller.principal.is_empty()
            || run.is_empty()
            || actor.is_empty()
            || lifetime.len() != 32
            || !lifetime.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(invalid("invalid actor scope"));
        }
        let reader = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale)?;
        let key = digest("actor-lifetime", [self.store().0.as_str(), lifetime]);
        let binding = digest(
            "actor-log-scope",
            [crate::db::encode(&(
                &key,
                &caller.principal,
                &head.authorization,
                &head.branch,
                &head.expected,
                head.generation,
                actor,
                source,
            ))?],
        );
        self.read(|tx, f| {
            crate::history::check(tx, f, head)?;
            let tip = match tx.get::<Tip>(Relation::Lease, &key)? {
                Some(tip) if tip.binding == binding => Ok(tip),
                Some(_) => Err(Error::PlanStale),
                None => Ok(Tip { binding, index: Tree::default(), batches: 0, next: 0, state: None }),
            }?;
            // Keep the database → writers lock order used by ordinary leases.
            let mut writers = self.writers.lock().map_err(|_| Error::PlanStale)?;
            if writers.contains_key(&key) {
                return Err(invalid("actor lifetime already active"));
            }
            writers.insert(key.clone(), Arc::new(AtomicBool::new(true)));
            Ok(ActorLog {
                store: self.clone(),
                key,
                head: head.clone(),
                actor: actor.to_owned(),
                run: run.to_owned(),
                tip,
                replay: None,
                watch: tx.watch_head(&head.branch),
                _reader: reader,
            })
        })
    }
}

impl Tip {
    fn segment(&self, tx: &dyn Transaction, seq: u64) -> Result<Segment> {
        // One directory entry per batch. A restart normally wants the tail.
        let mut left = 0;
        let mut right = self.batches;
        while left < right {
            let at = if seq + 1 == self.next { right - 1 } else { left + (right - left) / 2 };
            let segment: Segment = pages::load(tx, &self.index.at(tx, at)?)?;
            if seq < segment.start {
                right = at;
            } else if seq - segment.start >= segment.count {
                left = at + 1;
            } else {
                return Ok(segment);
            }
        }
        Err(Error::PlanStale)
    }
}

impl<S: ObjectStore> ActorLog<S> {
    async fn read(&mut self, seq: u64) -> Result<&(Segment, Bytes)> {
        // Resume needs the last state. Lost acknowledgments usually come
        // from the very same segment. Retain one segment only during replay.
        if self.replay.as_ref().is_some_and(|(s, _)| seq >= s.start && seq - s.start < s.count) {
            self.store.read(|tx, f| crate::history::check(tx, f, &self.head))?;
            return self.replay.as_ref().ok_or(Error::PlanStale);
        }
        self.replay = None;
        enum Source {
            Inline(Bytes),
            Pack(payload::Location),
        }
        let (segment, data) = self.store.read(|tx, f| {
            crate::history::check(tx, f, &self.head)?;
            let segment = self.tip.segment(tx, seq)?;
            let data = match &segment.record {
                Record::Inline(id) => Source::Inline(Bytes::from(pages::load_bytes(tx, id)?)),
                Record::Pack(id) => Source::Pack(payload::location(tx, id)?),
            };
            Ok((segment, data))
        })?;
        let data = match data {
            Source::Inline(bytes) => bytes,
            Source::Pack(loc) => {
                if loc.len > batch::LIMIT as u64 {
                    return Err(Error::PlanStale);
                }
                let bytes = self.store.ranges(&[loc]).await?.pop().ok_or(Error::PlanStale)?;
                let Record::Pack(id) = &segment.record else { return Err(Error::PlanStale) };
                if batch::artifact(&bytes) != *id {
                    return Err(Error::PlanStale);
                }
                self.store.read(|tx, f| crate::history::check(tx, f, &self.head))?;
                bytes
            }
        };
        Ok(self.replay.insert((segment, data)))
    }
}

impl<S: ObjectStore + 'static> ActorJournal for ActorLog<S> {
    fn next(&self) -> u64 {
        self.tip.next
    }

    fn end_replay(&mut self) {
        self.replay = None;
    }

    async fn resume(&mut self) -> Result<Option<Vec<u8>>> {
        self.store.check_grants()?;
        let Some(seq) = self.next().checked_sub(1) else { return Ok(None) };
        let expected = self.tip.state.clone();
        let (s, bytes) = self.read(seq).await?;
        let (_, _, _, state) = batch::extract(bytes, s.count, seq - s.start)?;
        if Some(batch::state(state)) != expected {
            return Err(Error::PlanStale);
        }
        Ok(Some(state.to_vec()))
    }

    async fn lookup(&mut self, seq: u64, request: &[u8]) -> Result<Option<(u8, Vec<u8>)>> {
        self.store.check_grants()?;
        if seq >= self.next() {
            return Ok(None);
        }
        let (s, bytes) = self.read(seq).await?;
        let (original, tag, reply, _) = batch::extract(bytes, s.count, seq - s.start)?;
        if original != request {
            return Err(invalid("different request for sealed actor call"));
        }
        Ok(Some((tag, reply.to_vec())))
    }

    async fn seal(&mut self, start: u64, initial: &[u8], calls: &[ActorCall]) -> Result<()> {
        self.store.check_grants()?;
        self.end_replay();
        if start != self.next() || self.tip.state.as_ref().is_some_and(|s| *s != batch::state(initial)) {
            return Err(invalid("actor sequence or state discontinuity"));
        }
        let bytes = batch::encode(initial, calls)?;
        let count = calls.len() as u64;
        let next = start.checked_add(count).ok_or(Error::PlanStale)?;
        let state = Some(batch::state(&calls.last().ok_or(Error::PlanStale)?.state));
        enum Pending {
            Inline(Bytes),
            Pack(ArtifactId),
        }
        let body = if bytes.len() <= pages::MAX_PAGE {
            Pending::Inline(bytes)
        } else {
            self.store.read(|tx, f| crate::history::check(tx, f, &self.head))?;
            let id = batch::artifact(&bytes);
            self.store.upload("actors/service", &[(id.clone(), bytes)], false).await?;
            Pending::Pack(id)
        };
        // No object I/O or in-memory cursor advance inside the transaction.
        let tip = &self.tip;
        self.tip = self.store.write(|tx, f| {
            crate::history::check(tx, f, &self.head)?;
            let record = match body {
                Pending::Inline(data) => Record::Inline(pages::save_bytes(tx, &data)?),
                Pending::Pack(id) => {
                    payload::location(tx, &id)?;
                    if crate::availability::missing(tx, &id.0)? {
                        return Err(Error::VersionGone(id.0));
                    }
                    Record::Pack(id)
                }
            };
            let segment = pages::save(tx, &Segment { start, count, record })?;
            let mut index = tip.index.clone();
            index.update(tx, Map::from([(pages::ordinal(tip.batches), segment)]))?;
            let updated = Tip { binding: tip.binding.clone(), index, batches: tip.batches + 1, next, state };
            tx.put(Relation::Lease, &self.key, &updated)?;
            Ok(updated)
        })?;
        Ok(())
    }
}
