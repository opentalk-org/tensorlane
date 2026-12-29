//! Commits of a contended branch meet at one peer, or wait in the store's inbox if it cannot be reached.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use serde::Deserialize;
use tl_core::{Error, Result, raw_hash, runtime};
use tl_objects::Objects;
use tl_refs::{RefKeys, Refs};
use tl_run::CommitId;
use tl_types::{Commit, InboxEntry, PeerId, decode_cbor, encode_cbor};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::members::now_ms;
use super::protocol::{Reply, Request};
use super::{Handlers, Node, PUBLISH, rendezvous};
use crate::wire::Broken;
use crate::{BatchCommitRequest, BatchCommitResult, PeerService};

const MAX_BATCH: usize = 256;
const MAX_WAITING: usize = 4096;
const RETRY_MS: u64 = 100;
const PAGE: usize = 1000;
/// Branches whose last inbox number is remembered. It is read from the store again after that.
const MAX_NUMBERED: usize = 1024;

type Waiting = ((PeerId, BatchCommitRequest), oneshot::Sender<Result<BatchCommitResult>>);
/// The last inbox number that this peer used for a branch, once it is known. Locked during a write, so that
/// entries appear in order: whoever folds entry 7 records that everything before 7 is done.
type LastSeq = Arc<tokio::sync::Mutex<Option<u64>>>;

pub(super) struct Commits {
    objects: Arc<dyn Objects>,
    refs: Arc<dyn Refs>,
    /// Branches with a publication in progress, and the commits that arrived since it started.
    branches: Mutex<HashMap<String, Vec<Waiting>>>,
    inbox: Mutex<HashMap<String, LastSeq>>,
}

/// The part of `refs/heads/<branch>` that is needed here.
#[derive(Deserialize)]
struct Head {
    head: Option<CommitId>,
}

impl Node {
    pub(super) async fn submit(&self, req: BatchCommitRequest) -> Result<BatchCommitResult> {
        let own = &self.config.peer_id;
        let (req, published) = match rendezvous(self.members.live().await?, &req.branch) {
            None => (req, None),
            Some(batcher) if batcher.peer_id == *own => (req.clone(), self.batch(own, req).await?),
            Some(batcher) => {
                let run_id = req.run_id.clone();
                let request = Request::Publish(Box::new(req));
                let reply = timeout(PUBLISH, self.call(&batcher, &run_id, &request)).await;
                let Request::Publish(req) = request else { return Err(runtime("the request changed")) };
                let published = match reply {
                    Ok(Ok(Reply::Published(result))) => Some(result),
                    Ok(Ok(Reply::Declined)) => None,
                    Ok(Ok(_)) => return Err(runtime("the batcher sent something else")),
                    Ok(Err(Broken::Failed(error))) => return Err(error),
                    // It may have accepted the commit before it failed. Whoever folds the inbox recognizes
                    // the run.
                    Ok(Err(_)) | Err(_) => None,
                };
                (*req, published)
            }
        };
        match published {
            Some(result) => Ok(result),
            None => self.commits.queue(own, req).await,
        }
    }

    /// Publish a commit of `from` for its branch, or return `None` if this peer cannot do that now.
    pub(super) async fn batch(
        &self,
        from: &str,
        req: BatchCommitRequest,
    ) -> Result<Option<BatchCommitResult>> {
        // Absent before `serve` and after `leave`.
        let Ok(Handlers { service, .. }) = self.handlers() else { return Ok(None) };
        match self.commits.batch(service, from, req).await {
            Err(Error::RateLimited(_)) => Ok(None),
            result => result.map(Some),
        }
    }
}

impl Commits {
    pub fn new(objects: Arc<dyn Objects>, refs: Arc<dyn Refs>) -> Self {
        Self { objects, refs, branches: Mutex::default(), inbox: Mutex::default() }
    }

    fn branches(&self) -> MutexGuard<'_, HashMap<String, Vec<Waiting>>> {
        self.branches.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Publish `req` together with everything that arrives for its branch while an earlier batch is on its
    /// way to the store. The first commit never waits for others.
    pub async fn batch(
        self: &Arc<Self>,
        service: Arc<dyn PeerService>,
        from: &str,
        req: BatchCommitRequest,
    ) -> Result<BatchCommitResult> {
        let (reply, result) = oneshot::channel();
        let branch = req.branch.clone();
        let req = (from.to_owned(), req);
        {
            let mut branches = self.branches();
            match branches.get_mut(&branch) {
                Some(waiting) if waiting.len() >= MAX_WAITING => return Err(Error::RateLimited(RETRY_MS)),
                Some(waiting) => waiting.push((req, reply)),
                None => {
                    branches.insert(branch.clone(), Vec::new());
                    // In a task of its own: a submitter that leaves must not stop the batch of others.
                    tokio::spawn(self.clone().publish_all(service, branch, vec![(req, reply)]));
                }
            }
        }
        result.await.map_err(|_| runtime("the batch of this commit was dropped"))?
    }

    async fn publish_all(
        self: Arc<Self>,
        service: Arc<dyn PeerService>,
        branch: String,
        first: Vec<Waiting>,
    ) {
        // Clears the branch even if the service panics, so that later commits are not stuck.
        let _done = Done(&self, &branch);
        let mut batch = first;
        while !batch.is_empty() {
            let (requests, replies): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
            let count = requests.len();
            let mut results = service.publish(&branch, requests).await;
            if results.len() != count {
                results = vec![Err(runtime("the batcher lost a commit")); count];
            }
            for (reply, result) in replies.into_iter().zip(results) {
                // The submitter may have given up.
                let _ = reply.send(result);
            }
            let mut branches = self.branches();
            let waiting = branches.get_mut(&branch).map(|waiting| {
                let rest = waiting.split_off(waiting.len().min(MAX_BATCH));
                std::mem::replace(waiting, rest)
            });
            batch = waiting.unwrap_or_default();
            if batch.is_empty() {
                // Under the same lock, so that no commit joins a branch that nobody serves.
                branches.remove(&branch);
            }
        }
    }

    /// Store the commit, then an inbox entry that points to it. The next writer of the branch folds it.
    pub async fn queue(&self, peer_id: &str, req: BatchCommitRequest) -> Result<BatchCommitResult> {
        let BatchCommitRequest { branch, run_id, commit, read_set } = req;
        let data = encode_cbor(&commit)?;
        let hash = raw_hash(&data).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        // `None` means that the same content is there already.
        self.objects.put_if_absent(&format!("commits/{hash}.cbor"), data.into()).await?;
        let last = self.last_seq(&branch);
        let mut last = last.lock().await;
        let mut used = match *last {
            Some(used) => used,
            None => self.stored_seq(&branch, peer_id).await?,
        };
        loop {
            // A number below one that was folded would look folded too. The clock alone does not prevent that:
            // it may have been set back since this peer last ran.
            let seq = now_ms().max(used + 1);
            (used, *last) = (seq, Some(seq));
            let entry_key = RefKeys::inbox_entry(&branch, peer_id, seq);
            let entry = InboxEntry {
                branch: branch.clone(),
                peer_id: peer_id.to_owned(),
                seq,
                run_id: run_id.clone(),
                commit: hash.clone(),
                read_set: read_set.clone(),
            };
            let body = Bytes::from(encode_cbor(&entry)?);
            let written = self.objects.put_if_absent(&entry_key, body.clone()).await?.is_some();
            // A lost reply makes our own write look like somebody else's.
            if written || self.objects.get(&entry_key).await?.is_some_and(|(found, _)| found == body) {
                return Ok(BatchCommitResult::InboxQueued { entry_key, seq });
            }
        }
    }

    /// Branches do not wait for each other.
    fn last_seq(&self, branch: &str) -> LastSeq {
        let mut inbox = self.inbox.lock().unwrap_or_else(PoisonError::into_inner);
        if inbox.len() >= MAX_NUMBERED {
            inbox.retain(|_, last| Arc::strong_count(last) > 1);
        }
        inbox.entry(branch.to_owned()).or_default().clone()
    }

    /// The last number that an earlier start of this peer used for `branch`, or 0.
    async fn stored_seq(&self, branch: &str, peer_id: &str) -> Result<u64> {
        let prefix = format!("{}{peer_id}-", RefKeys::inbox(branch));
        let (mut last, mut after) = (0, None::<String>);
        loop {
            let page = self.objects.list(&prefix, after.as_deref(), PAGE).await?;
            for entry in &page {
                // The prefix of peer `a` also matches peer `a-b`, whose keys do not continue with a number.
                let seq = entry.key[prefix.len()..].strip_suffix(".cbor").and_then(|seq| seq.parse().ok());
                last = last.max(seq.unwrap_or(0));
            }
            match page.last() {
                Some(entry) if page.len() == PAGE => after = Some(entry.key.clone()),
                _ => break,
            }
        }
        // Folded entries may have been collected. Reading the head after the list misses none of them.
        let key = RefKeys::head(branch);
        let Some(body) = self.refs.get(&key).await?.body else { return Ok(last) };
        let head: Head = decode_cbor(&body).map_err(|e| e.context(&key))?;
        let Some(id) = head.head else { return Ok(last) };
        let key = format!("commits/{id}.cbor");
        let (data, _) = self.objects.get(&key).await?.ok_or_else(|| Error::NotFound(key.clone()))?;
        let commit: Commit = decode_cbor(&data).map_err(|e| e.context(&key))?;
        let folded =
            commit.inbox_watermarks.iter().filter(|mark| mark.peer_id == peer_id).map(|mark| mark.seq);
        Ok(folded.fold(last, u64::max))
    }
}

struct Done<'a>(&'a Commits, &'a str);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.branches().remove(self.1);
        }
    }
}
