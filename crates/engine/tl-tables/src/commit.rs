//! Branch heads and commits.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, digest, invalid, raw_hash};
use tl_refs::{RefKeys, RefState};
use tl_run::CommitId;
use tl_storage::Storage;
use tl_types::{CasToken, Commit, OriginId, ReadSet, TableRoot};

use crate::CommitOutcome;
use crate::cbor::{decode_cbor, encode_cbor};
use crate::manifest::entry::hex;
use crate::store::TableStore;
use crate::walk::missing_commit;

/// Branches whose latest seen head is remembered.
const MAX_KNOWN_HEADS: usize = 4096;
const MAX_CACHED: usize = 64;
/// Larger commits are not cached, which bounds the cache to 64 MiB of encoded data.
const MAX_CACHED_BYTES: usize = 1 << 20;
const ETAG_CHECKS: usize = 64;

/// The immutable commits used last, and when.
#[derive(Default)]
pub(crate) struct CommitCache {
    commits: HashMap<(OriginId, CommitId), (u64, Arc<Commit>)>,
    clock: u64,
}

impl CommitCache {
    fn get(&mut self, origin: OriginId, id: &str) -> Option<Arc<Commit>> {
        self.clock += 1;
        let (used, commit) = self.commits.get_mut(&(origin, id.to_owned()))?;
        *used = self.clock;
        Some(commit.clone())
    }

    fn insert(&mut self, origin: OriginId, id: &str, commit: Arc<Commit>) {
        self.clock += 1;
        self.commits.insert((origin, id.to_owned()), (self.clock, commit));
        if self.commits.len() > MAX_CACHED
            && let Some(oldest) = self.commits.iter().min_by_key(|(_, (used, _))| *used)
        {
            let oldest = oldest.0.clone();
            self.commits.remove(&oldest);
        }
    }
}

/// Every critical section leaves the map valid, so a panic elsewhere cannot corrupt it.
fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Body of `refs/heads/<branch>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadRef {
    pub head: Option<CommitId>,
    #[serde(default)]
    pub protected: bool,
}

/// Body of `refs/tags/<tag>` and `refs/pins/<pin_id>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRef {
    pub commit: CommitId,
}

/// Version of a table in `ReadSet::inputs`. Equal roots have equal versions.
pub fn table_version(root: &TableRoot) -> Result<Hash> {
    Ok(digest("table-root-v1", [encode_cbor(root)?]))
}

pub(crate) fn head_ref(state: &RefState) -> Result<HeadRef> {
    state.body.as_ref().map_or_else(|| Ok(HeadRef::default()), |body| decode_cbor(body))
}

impl TableStore {
    pub(crate) async fn head(&self, branch: &str) -> Result<(HeadRef, RefState)> {
        let state = self.refs.get(&RefKeys::head(branch)).await?;
        let head = head_ref(&state)?;
        if let Some(token) = &state.token {
            let mut known = guard(&self.heads);
            if known.len() >= MAX_KNOWN_HEADS {
                known.clear();
            }
            known.insert(branch.to_owned(), (token.clone(), head.clone()));
        }
        Ok((head, state))
    }

    /// The head behind `expected`. A token names one immutable version, so a version seen before needs no
    /// request, and publishing on an outdated one fails when the ref is swapped.
    async fn head_at(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
    ) -> Result<(HeadRef, Option<CasToken>)> {
        let known = guard(&self.heads).get(branch).cloned();
        if let Some((token, head)) = known.filter(|(token, _)| Some(token) == expected) {
            return Ok((head, Some(token)));
        }
        let (head, state) = self.head(branch).await?;
        Ok((head, state.token))
    }

    /// A commit, from memory if it was used lately.
    pub(crate) async fn commit(&self, origin: OriginId, commit_id: &str) -> Result<Option<Arc<Commit>>> {
        if let Some(known) = guard(&self.commits).get(origin, commit_id) {
            return Ok(Some(known));
        }
        let Some(data) = self.storage.get_commit(origin, commit_id).await? else { return Ok(None) };
        let commit = Arc::new(decode_cbor(&data)?);
        self.remember(origin, commit_id, data.len(), &commit);
        Ok(Some(commit))
    }

    fn remember(&self, origin: OriginId, id: &str, bytes: usize, commit: &Arc<Commit>) {
        if bytes <= MAX_CACHED_BYTES {
            guard(&self.commits).insert(origin, id, commit.clone());
        }
    }

    /// Forget a commit of the local store that collection deletes.
    pub(crate) fn forget(&self, id: &str) {
        guard(&self.commits).commits.remove(&(0, id.to_owned()));
    }

    /// A commit as the store has it now, for callers that have to know whether it still exists.
    pub(crate) async fn stored_commit(&self, origin: OriginId, commit_id: &str) -> Result<Option<Commit>> {
        let data = self.storage.get_commit(origin, commit_id).await?;
        data.map(|data| decode_cbor(&data)).transpose()
    }

    /// Fail if an external object that the run read is not the current version anymore.
    async fn check_etags(&self, read_set: &ReadSet) -> Result<()> {
        let checks = read_set.external_etags.iter().map(|(key, token)| async move {
            let current = self.local().head(key).await?;
            if current.is_some_and(|meta| meta.token == *token) { Ok(()) } else { Err(Error::PlanStale) }
        });
        let checks = checks.collect::<Vec<_>>();
        stream::iter(checks).buffer_unordered(ETAG_CHECKS).try_collect().await
    }

    /// Publish `commit` if the branch and everything else is still what the run read. External objects that
    /// changed fail with `PlanStale`.
    pub(crate) async fn publish(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
    ) -> Result<CommitOutcome> {
        if read_set.branch != branch {
            return Err(invalid(format!("the read set is for branch {:?}, not {branch:?}", read_set.branch)));
        }
        let data = encode_cbor(commit)?;
        let id: CommitId = hex(&raw_hash(&data));
        let (current, token) = self.head_at(branch, expected).await?;
        // A retried request can find its own first attempt.
        let conflict = |current_head: Option<CommitId>| {
            Ok(match current_head {
                Some(head) if head == id => CommitOutcome::Published(head),
                current_head => CommitOutcome::Conflict { current_head },
            })
        };
        if token.as_ref() != expected || current.head != read_set.expected_head {
            return conflict(current.head);
        }
        if commit.parent != read_set.expected_head {
            return Err(invalid(format!(
                "the commit does not continue the head of branch {branch} it was read at"
            )));
        }
        self.check_etags(read_set).await?;
        if !read_set.inputs.is_empty() {
            let base = match &current.head {
                Some(head) => self.commit(0, head).await?.ok_or_else(|| missing_commit(head))?,
                None => Arc::default(),
            };
            for (target, version) in &read_set.inputs {
                if base.tables.get(target).map(table_version).transpose()?.as_ref() != Some(version) {
                    return conflict(current.head);
                }
            }
        }
        let size = data.len();
        self.storage.put_commit(&id, data.into()).await?;
        let body = encode_cbor(&HeadRef { head: Some(id.clone()), protected: current.protected })?;
        if self.refs.cas(&RefKeys::head(branch), expected, Some(body.into())).await? {
            // The version just replaced is of no use, and the ref store does not tell the new token.
            guard(&self.heads).remove(branch);
            self.remember(0, &id, size, &Arc::new(commit.clone()));
            return Ok(CommitOutcome::Published(id));
        }
        conflict(self.head(branch).await?.0.head)
    }
}
