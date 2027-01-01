//! What keeps objects alive.
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_objects::ObjectEntry;
use tl_refs::{RefKeys, RefListEntry, RefState};
use tl_run::{CommitId, Eviction, RunId};
use tl_types::{
    ActorCheckpoint, Commit, FailedRunRecord, InboxEntry, InboxWatermark, PackId, RunRecord, RunStatus,
    decode_cbor, encode_cbor,
};

use super::pages::Pages;
use super::recheck::ROOTS;
use super::{COMMITS, Run, unknown_ref};
use crate::commit::{CommitRef, HeadRef, PinRef};
use crate::manifest::entry::blob_extent;
use crate::pending::PendingBlob;
use crate::share::{ShareRef, share_prefix};
use crate::walk::{Reach, commit_id, commit_key, missing_commit};

/// Refs that are listed at once.
const PAGE: usize = 1000;
/// A run whose record was not written for this long has lost its owner.
const STALE_MS: u64 = 30_000;

/// Body of `refs/git/<run_id>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitRef {
    pub git_sha: String,
    pub pack_hashes: Vec<String>,
}

#[derive(Default)]
pub(super) struct Marks {
    /// Everything but the current state of branches that compaction may rewrite.
    pub pinned: Reach,
    pub tips: Reach,
    /// Branches that compaction may rewrite, and their commits.
    pub branches: Map<String, CommitId>,
    /// Inbox entries and commits kept without their data.
    pub objects: HashSet<String>,
    pub git_packs: Set<String>,
    /// Runs behind live commits.
    pub runs: Set<RunId>,
    /// The refs that may name commits, as they were when their commits were marked.
    pub seen: HashMap<String, RefState>,
    /// What the store has of runs that nothing alive came from, as far as the marks tell.
    pub unused: Vec<RefListEntry>,
    pub walked: HashSet<CommitId>,
    /// Revisions whose own history is marked, by protection.
    pub history: HashSet<(CommitId, bool)>,
    /// Commits whose history from there on goes by its price.
    pub expiring: Vec<Commit>,
    /// Commits whose history from there on is too old for the policy.
    pub expired: Vec<Commit>,
    /// Revisions that the policy gives up.
    pub evicted: HashSet<CommitId>,
    /// Their files and other objects, whether or not something else needs those.
    pub evicted_objects: HashSet<String>,
    /// When each commit was stored, by the clock of the store.
    pub stored: Map<CommitId, u64>,
    /// What the head of each branch took in from the inbox.
    folded: Map<String, Vec<InboxWatermark>>,
}

impl Marks {
    pub fn new(track_chunks: bool) -> Self {
        let reach = || Reach { chunks: track_chunks.then(Map::new), ..Reach::default() };
        Self { pinned: reach(), tips: reach(), ..Self::default() }
    }

    /// The tree pages that are marked, with all that is below them.
    pub fn pages(&self) -> HashMap<PackId, Map<u32, (u32, u64)>> {
        let mut found = self.pinned.pages.clone();
        for (file, pages) in &self.tips.pages {
            found.entry(*file).or_default().extend(pages);
        }
        found
    }

    /// Keep the sources of the runs that made a commit.
    pub fn credit(&mut self, commit: &Commit) {
        self.runs.insert(commit.git.run_id.clone());
        self.runs.extend(commit.inbox_watermarks.iter().flat_map(|mark| &mark.accepted_runs).cloned());
    }
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(entry: &RefListEntry) -> Result<T> {
    let body = entry.state.body.as_ref().ok_or_else(|| runtime(format!("{} is deleted", entry.key)))?;
    // Guessing what a damaged root meant could delete its data.
    decode_cbor(body).map_err(|e| e.context(&entry.key))
}

/// The run that a ref is about.
pub(super) fn run_of(entry: &RefListEntry) -> &str {
    entry.key.rsplit('/').next().unwrap_or_default()
}

impl Run<'_> {
    /// Mark from all current roots.
    pub(super) async fn mark(&mut self) -> Result<()> {
        let mut commits = Pages::new(COMMITS);
        while let Some(page) = commits.next(&**self.store.local()).await? {
            let known = page.iter().filter_map(|entry| Some((commit_id(&entry.key)?, entry.modified_ms)));
            self.marks.stored.extend(known.map(|(id, modified_ms)| (id.to_owned(), modified_ms)));
        }
        let (mut git, mut cache) = (Vec::new(), None);
        for entry in self.refs("refs/").await? {
            let name = entry.key.strip_prefix("refs/").ok_or_else(|| unknown_ref(&entry.key))?;
            if ROOTS.iter().any(|kind| entry.key.starts_with(kind())) {
                self.marks.seen.insert(entry.key.clone(), entry.state.clone());
            }
            match name.split_once('/') {
                _ if entry.key == RefKeys::migrated_to() => {
                    return Err(invalid("the refs of this store were migrated to another backend"));
                }
                None if entry.key == RefKeys::config() => {}
                Some(("peers" | "control", _)) => {}
                Some(("heads", branch)) => self.branch(branch, &entry).await?,
                Some(("tags", tag)) => {
                    let id = decode::<CommitRef>(&entry)?.commit;
                    let commit = self.root(&id).await?;
                    if self.policy.protect_tags.contains(tag) {
                        self.history(id, commit, true).await?;
                    }
                }
                Some(("pins", _)) => drop(self.root(&decode::<PinRef>(&entry)?.commit).await?),
                Some(("runs", _)) => self.active_run(&entry).await?,
                Some(("failed", _)) => self.failed_run(&entry).await?,
                Some(("shares", id)) => self.share(id, &entry).await?,
                Some(("actors", _)) => {
                    let actor: ActorCheckpoint = decode(&entry)?;
                    self.marks.pinned.add(actor.state_extent);
                    actor.journal_extent.into_iter().for_each(|extent| self.marks.pinned.add(extent));
                }
                Some(("pending-blob", _)) => {
                    let pending: PendingBlob = decode(&entry)?;
                    if !(self.old(pending.expires_ms) && self.delete_ref(&entry).await?) {
                        self.marks.pinned.add(blob_extent(&pending.key, &pending.blob, &[0])?);
                    }
                }
                Some(("cache", "units")) => cache = Some(entry),
                Some(("git", _)) => git.push(entry),
                _ => return Err(unknown_ref(&entry.key)),
            }
        }
        self.inbox().await?;
        self.price_history().await?;
        self.recent().await?;
        if let Some(cache) = cache {
            self.cache(&cache).await?;
        }
        self.note_expired().await;
        self.unused_runs(git)
    }

    pub(super) async fn refs(&self, prefix: &str) -> Result<Vec<RefListEntry>> {
        let mut entries: Vec<RefListEntry> = Vec::new();
        loop {
            let after = entries.last().map(|entry| entry.key.clone());
            let page = self.store.refs.list(prefix, after.as_deref(), PAGE).await?;
            let last = page.len() < PAGE;
            entries.extend(page);
            if last {
                return Ok(entries);
            }
        }
    }

    pub(super) async fn commit(&self, id: &CommitId) -> Result<Commit> {
        self.store.stored_commit(0, id).await?.ok_or_else(|| missing_commit(id))
    }

    /// Mark a commit that somebody names. It must exist.
    pub(super) async fn root(&mut self, id: &CommitId) -> Result<Commit> {
        let commit = self.commit(id).await?;
        self.pin(id, &commit).await?;
        Ok(commit)
    }

    pub(super) async fn pin(&mut self, id: &CommitId, commit: &Commit) -> Result<()> {
        if self.marks.walked.insert(id.clone()) {
            self.store.reach_commit(id, commit, &mut self.marks.pinned).await?;
            self.marks.credit(commit);
        }
        Ok(())
    }

    /// Mark a branch. One that is protected, or that moved within `keep_branch_tips`, is kept whole: its
    /// history does not expire and compaction leaves it alone.
    async fn branch(&mut self, branch: &str, entry: &RefListEntry) -> Result<()> {
        let head: HeadRef = decode(entry)?;
        self.marks.folded.insert(branch.to_owned(), Vec::new());
        let Some(id) = head.head else { return Ok(()) };
        let commit = self.commit(&id).await?;
        self.marks.folded.insert(branch.to_owned(), commit.inbox_watermarks.clone());
        let age_ms = self.now.saturating_sub(entry.modified_ms);
        let recent = self.policy.keep_branch_tips.is_some_and(|keep| age_ms <= keep.saturating_mul(1000));
        let whole = head.protected || recent || self.policy.protect_branches.contains(branch);
        if whole {
            self.pin(&id, &commit).await?;
        } else {
            self.marks.branches.insert(branch.to_owned(), id.clone());
            self.store.reach_commit(&id, &commit, &mut self.marks.tips).await?;
            self.marks.credit(&commit);
        }
        self.history(id, commit, whole).await
    }

    /// Mark the revisions before a marked one. History ends where an earlier collection dropped it.
    pub(super) async fn history(
        &mut self,
        mut id: CommitId,
        mut child: Commit,
        protected: bool,
    ) -> Result<()> {
        while let Some(parent) = child.parent.clone() {
            // A commit that is not listed yet is new.
            let replaced_ms = self.marks.stored.get(&id).copied().unwrap_or(self.now);
            if self.expired(replaced_ms, protected) {
                self.marks.expired.push(child);
                break;
            }
            if self.prices().is_some() && !protected && self.now.saturating_sub(replaced_ms) > self.keep_ms(0)
            {
                self.marks.expiring.push(child);
                break;
            }
            let Some(commit) = self.store.stored_commit(0, &parent).await? else { break };
            // How a revision is kept depends on the child, so this comes before the check for known history.
            if child.compacted_from.as_ref() == Some(&parent) {
                self.superseded(&parent, &commit, replaced_ms).await?;
            } else {
                self.pin(&parent, &commit).await?;
            }
            if !self.marks.history.insert((parent.clone(), protected)) {
                break;
            }
            (id, child) = (parent, commit);
        }
        Ok(())
    }

    /// Keep a revision that compaction replaced as a link to older ones, and its data for readers that may
    /// still use it.
    pub(super) async fn superseded(
        &mut self,
        id: &CommitId,
        commit: &Commit,
        replaced_ms: u64,
    ) -> Result<()> {
        self.marks.objects.insert(commit_key(id));
        self.marks.credit(commit);
        if self.old(replaced_ms) {
            return Ok(());
        }
        match self.store.reach_commit(id, commit, &mut self.marks.pinned).await {
            // A copy of this history from another store came without that data.
            Err(Error::NotFound(_)) => Ok(()),
            done => done,
        }
    }

    /// Whether the policy drops a revision that was replaced at this time.
    fn expired(&self, replaced_ms: u64, protected: bool) -> bool {
        let Eviction::Ttl { seconds } = self.policy.eviction else { return false };
        self.evict && !protected && self.now.saturating_sub(replaced_ms) > self.keep_ms(seconds)
    }

    /// A time in the policy, which never undercuts `keep_history` or the grace period.
    pub(super) fn keep_ms(&self, seconds: u64) -> u64 {
        seconds.max(self.policy.keep_history).saturating_mul(1000).max(self.grace_ms)
    }

    async fn active_run(&mut self, entry: &RefListEntry) -> Result<()> {
        let run: RunRecord = decode(entry)?;
        if let Some(partial) = &run.partial_commit {
            self.root(partial).await?;
        }
        if self.now.saturating_sub(entry.modified_ms) <= STALE_MS {
            self.marks.runs.insert(run.run_id);
            return Ok(());
        }
        let finished = matches!(run.status, RunStatus::Succeeded | RunStatus::Cancelled);
        if let Some(partial_commit) = run.partial_commit.filter(|_| !finished) {
            self.marks.runs.insert(run.run_id.clone());
            let salvaged = FailedRunRecord {
                run_id: run.run_id,
                branch: run.branch,
                partial_commit,
                auto_drops: run.auto_drops,
                failed_nodes: Vec::new(),
                failed_parents: Map::new(),
                failed_ms: self.now,
            };
            if !self.dry_run && !self.salvage(&salvaged).await? {
                return Ok(());
            }
        }
        self.delete_ref(entry).await.map(drop)
    }

    /// Record a lost run as failed unless it is already. `false` means that someone else is at it.
    async fn salvage(&self, failed: &FailedRunRecord) -> Result<bool> {
        let key = RefKeys::failed(&failed.run_id);
        let state = self.store.refs.get(&key).await?;
        let body = encode_cbor(failed)?;
        Ok(state.body.is_some() || self.store.refs.cas(&key, state.token.as_ref(), Some(body.into())).await?)
    }

    async fn failed_run(&mut self, entry: &RefListEntry) -> Result<()> {
        let failed: FailedRunRecord = decode(entry)?;
        let keep_ms = self.policy.keep_failed.map(|seconds| self.keep_ms(seconds));
        if keep_ms.is_some_and(|keep| self.now.saturating_sub(entry.modified_ms) > keep)
            && self.delete_ref(entry).await?
        {
            self.report.expired_failures += 1;
            return Ok(());
        }
        self.marks.runs.insert(failed.run_id);
        self.root(&failed.partial_commit).await.map(drop)
    }

    /// Mark what the head inside a share needs. A reservation holds nothing: what it wrote is young enough
    /// to stay until it expires, and then its writer cannot finish it anymore.
    async fn share(&mut self, id: &str, entry: &RefListEntry) -> Result<()> {
        if decode::<ShareRef>(entry)? == ShareRef::Staging {
            if !self.old(entry.modified_ms) || self.delete_ref(entry).await? {
                return Ok(());
            }
            // The share was finished or given up in the meantime.
            if self.store.refs.get(&entry.key).await?.body.is_none() {
                return Ok(());
            }
        }
        let share = self.store.share_store(id)?;
        let (commit_id, commit) = share.share_head().await?;
        let mut reach = Reach::default();
        share.reach_commit(&commit_id, &commit, &mut reach).await?;
        let own = ["store.toml".to_owned(), RefKeys::head(crate::share::BRANCH)];
        let prefix = share_prefix(id);
        let keys = reach.objects.into_iter().chain(own).map(|key| format!("{prefix}{key}"));
        self.marks.pinned.objects.extend(keys);
        Ok(())
    }

    /// Candidate commits wait here until a commit of their branch says that it took them in. Nobody will do
    /// that for a deleted branch.
    async fn inbox(&mut self) -> Result<()> {
        let mut pages = Pages::new(RefKeys::inboxes());
        while let Some(page) = pages.next(&**self.store.local()).await? {
            for ObjectEntry { key, modified_ms, .. } in page {
                let Some((body, _)) = self.store.local().get(&key).await? else { continue };
                let entry: InboxEntry = decode_cbor(&body).map_err(|e| e.context(&key))?;
                let waits = match self.marks.folded.get(&entry.branch) {
                    Some(marks) => !marks.iter().any(|m| m.peer_id == entry.peer_id && m.seq >= entry.seq),
                    None => !self.old(modified_ms),
                };
                if waits {
                    self.marks.objects.insert(key);
                    self.marks.runs.insert(entry.run_id);
                    self.root(&entry.commit).await?;
                }
            }
        }
        Ok(())
    }

    /// Keep the sources of runs that anything alive came from, and note the others.
    fn unused_runs(&mut self, refs: Vec<RefListEntry>) -> Result<()> {
        for entry in refs {
            if self.marks.runs.contains(run_of(&entry)) || !self.old(entry.modified_ms) {
                self.marks.git_packs.extend(decode::<GitRef>(&entry)?.pack_hashes);
            } else {
                self.marks.unused.push(entry);
            }
        }
        Ok(())
    }

    /// Delete a ref, or return `false` if it changed since it was listed. A dry run only says what it would.
    pub(super) async fn delete_ref(&self, entry: &RefListEntry) -> Result<bool> {
        Ok(self.dry_run || self.store.refs.cas(&entry.key, entry.state.token.as_ref(), None).await?)
    }
}
