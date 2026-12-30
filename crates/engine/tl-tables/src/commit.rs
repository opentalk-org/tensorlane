//! Branch heads and commits.
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash as Version, Result, digest, invalid, raw_hash};
use tl_refs::{RefKeys, RefState};
use tl_run::CommitId;
use tl_storage::Storage;
use tl_types::{CasToken, Commit, OriginId, ReadSet, TableRoot, decode_cbor, encode_cbor};

use crate::CommitOutcome;
use crate::manifest::entry::hex;
use crate::store::TableStore;
use crate::walk::missing_commit;

/// Branches whose latest seen head is remembered.
const MAX_KNOWN_HEADS: usize = 4096;
const MAX_CACHED: usize = 64;
/// Larger values are not cached, which bounds each cache to 64 MiB of encoded data.
const MAX_CACHED_BYTES: usize = 1 << 20;
const ETAG_CHECKS: usize = 64;

/// The immutable values used last, and when.
pub(crate) struct Recent<K, V> {
    entries: HashMap<K, (u64, Arc<V>)>,
    clock: u64,
}

/// Commits by store and ID.
pub(crate) type CommitCache = Recent<(OriginId, CommitId), Commit>;

impl<K, V> Default for Recent<K, V> {
    fn default() -> Self {
        Self { entries: HashMap::new(), clock: 0 }
    }
}

impl<K: Clone + Eq + Hash, V> Recent<K, V> {
    pub fn get(&mut self, key: &K) -> Option<Arc<V>> {
        self.clock += 1;
        let (used, value) = self.entries.get_mut(key)?;
        *used = self.clock;
        Some(value.clone())
    }

    /// The value without counting this as a use.
    pub fn peek(&self, key: &K) -> Option<Arc<V>> {
        self.entries.get(key).map(|(_, value)| value.clone())
    }

    /// Values above the limit in `bytes` are not kept.
    pub fn insert(&mut self, key: K, value: Arc<V>, bytes: usize) {
        if bytes > MAX_CACHED_BYTES {
            return;
        }
        self.clock += 1;
        self.entries.insert(key, (self.clock, value));
        if self.entries.len() > MAX_CACHED
            && let Some(oldest) = self.entries.iter().min_by_key(|(_, (used, _))| *used)
        {
            let oldest = oldest.0.clone();
            self.entries.remove(&oldest);
        }
    }
}

/// Every critical section leaves the map valid, so a panic elsewhere cannot corrupt it.
pub(crate) fn guard<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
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

/// Body of `refs/tags/<tag>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitRef {
    pub commit: CommitId,
}

/// What a pin protects. Collection keeps the whole commit in any case.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PinKind {
    #[default]
    Commit,
    Table,
    Column,
}

/// Body of `refs/pins/<pin_id>`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinRef {
    pub commit: CommitId,
    #[serde(default)]
    pub kind: PinKind,
    /// The pinned table or column by its name in the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// The same by the name of the table that stores it, which a view may only borrow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_path: Option<String>,
    /// Output of its operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    /// Position of the pinned column in the table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<usize>,
    /// What the pinned table was computed from. Sources and commits have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage_hash: Option<Version>,
    /// Version of what is pinned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_hash: Option<Version>,
    /// The run whose results the commit has.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub run_id: String,
}

/// Version of a table in `ReadSet::inputs`. Equal roots have equal versions.
pub fn table_version(root: &TableRoot) -> Result<Version> {
    Ok(digest("table-root-v1", [encode_cbor(root)?]))
}

/// Whether `base` still has the tables that were read to make `commit`. One that `base` does not have yet was
/// read as the empty table that `commit` starts it with.
pub fn unchanged(read_set: &ReadSet, commit: &Commit, base: &Commit) -> Result<bool> {
    for (target, version) in &read_set.inputs {
        let started = || commit.tables.get(target).filter(|table| table.rows == 0);
        let table = base.tables.get(target).or_else(started);
        if table.map(table_version).transpose()?.as_ref() != Some(version) {
            return Ok(false);
        }
    }
    Ok(true)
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
        if let Some(known) = guard(&self.commits).get(&(origin, commit_id.to_owned())) {
            return Ok(Some(known));
        }
        let Some(data) = self.storage.get_commit(origin, commit_id).await? else { return Ok(None) };
        let commit: Arc<Commit> = Arc::new(decode_cbor(&data)?);
        guard(&self.commits).insert((origin, commit_id.to_owned()), commit.clone(), data.len());
        Ok(Some(commit))
    }

    /// Forget a commit of the local store that collection deletes.
    pub(crate) fn forget(&self, id: &str) {
        guard(&self.commits).entries.remove(&(0, id.to_owned()));
    }

    /// A commit as the store has it now, for callers that have to know whether it still exists.
    pub(crate) async fn stored_commit(&self, origin: OriginId, commit_id: &str) -> Result<Option<Commit>> {
        let data = self.storage.get_commit(origin, commit_id).await?;
        data.map(|data| decode_cbor(&data)).transpose()
    }

    /// Fail if a file outside the store that the run read is not the current version anymore.
    async fn check_etags(&self, read_set: &ReadSet) -> Result<()> {
        let checks = read_set.external_etags.iter().map(|(uri, token)| async move {
            match self.inputs.version(uri).await {
                Ok(current) if current == *token => Ok(()),
                Ok(_) | Err(Error::NotFound(_)) => Err(Error::PlanStale),
                Err(error) => Err(error),
            }
        });
        let checks = checks.collect::<Vec<_>>();
        stream::iter(checks).buffer_unordered(ETAG_CHECKS).try_collect().await
    }

    /// Publish the first commit of a branch, which continues `seed`, a version of another one. What the branch had at
    /// `expected` goes.
    pub async fn start_branch(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
        seed: &CommitId,
    ) -> Result<CommitOutcome> {
        self.publish(branch, expected, read_set, commit, Some(seed)).await
    }

    /// Publish `commit` if the branch and everything else is still what the run read. Input files that
    /// changed fail with `PlanStale`.
    pub(crate) async fn publish(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
        seed: Option<&CommitId>,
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
        // A token names one state of the ref, so a start over needs no other proof of what it replaces.
        let differs = seed.is_none() && current.head != read_set.expected_head;
        if token.as_ref() != expected || differs {
            return conflict(current.head);
        }
        let base = seed.or(current.head.as_ref());
        if commit.parent.as_ref() != base {
            return Err(invalid(format!(
                "the commit does not continue the head of branch {branch} it was read at"
            )));
        }
        if !read_set.inputs.is_empty() {
            let base = match base {
                Some(head) => self.commit(0, head).await?.ok_or_else(|| missing_commit(head))?,
                None => Arc::default(),
            };
            if !unchanged(read_set, commit, &base)? {
                return conflict(current.head);
            }
        }
        let size = data.len();
        self.storage.put_commit(&id, data.into()).await?;
        let body = encode_cbor(&HeadRef { head: Some(id.clone()), protected: current.protected })?;
        // No store can compare its files and swap a ref of another store in one step, so a file that changes between
        // these two requests is not noticed. Asking last keeps that window to one round trip.
        self.check_etags(read_set).await?;
        let (key, body) = (RefKeys::head(branch), body.into());
        let moved = match seed {
            // Nothing else may need the version that the branch starts from.
            Some(seed) => {
                let before = (current != HeadRef::default()).then(|| encode_cbor(&current)).transpose()?;
                self.keep(&key, (expected, before.map(Into::into)), body, seed).await?
            }
            None => self.refs.cas(&key, expected, Some(body)).await?,
        };
        if moved {
            // The version just replaced is of no use, and the ref store does not tell the new token.
            guard(&self.heads).remove(branch);
            guard(&self.commits).insert((0, id.clone()), Arc::new(commit.clone()), size);
            return Ok(CommitOutcome::Published(id));
        }
        conflict(self.head(branch).await?.0.head)
    }
}
