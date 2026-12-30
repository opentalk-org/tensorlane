//! Branches and their histories, as a caller may see them.
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_api::{BranchHead, BranchSummary, HistoryEntry, Permission};
use tl_core::{Error, Map, Result, Set, digest, runtime};
use tl_refs::RefKeys;
use tl_run::{Caller, CommitId, RunId};
use tl_tables::{HeadRef, Tables, decode_cbor, table_version};
use tl_types::{Commit, TargetKey};

use super::{MAX_HISTORY, PARALLEL};
use crate::TableDiff;
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::{REMOTE, Resolved};
use crate::run::{COMPLETED_ROWS, LEASES};
use crate::sql::{JobRecord, JobRow, SystemRow, Work, decode, names_column};

/// Commits of one answer, and those that a comparison of branches reads of each.
const WALK: usize = 1000;

/// Tables of a commit that the caller sees, by name.
fn visible<'a>(
    access: &'a Access<'_>,
    commit: &'a Commit,
) -> impl Iterator<Item = (&'a String, &'a TargetKey)> {
    commit.names.iter().filter(move |(name, _)| !names_column(commit, name) && access.sees(name))
}

/// Whether a commit changed a table that the caller sees. A repacked one changed nothing.
fn touches(access: &Access<'_>, commit: &Commit, parent: Option<&Commit>) -> bool {
    let Some(parent) = parent else { return visible(access, commit).next().is_some() };
    if commit.compacted_from.is_some() {
        return false;
    }
    let root = |commit: &'_ Commit, name: &String| {
        commit.names.get(name).and_then(|target| commit.tables.get(target)).cloned()
    };
    let mut names = visible(access, commit).chain(visible(access, parent));
    names.any(|(name, _)| root(commit, name) != root(parent, name))
}

/// What the run behind a commit did. Edits and repacked versions carry on the ID of a run, but did none of its work.
fn work(commit: &Commit, job: &JobRecord) -> Result<Work> {
    if commit.compacted_from.is_some() || !commit.sys_tables.contains_key(JobRow::TABLE) {
        return Ok(Work::default());
    }
    let count = |name: &str| job.options.get(name).map_or(Ok(0), |count| count.parse()).map_err(runtime);
    Ok(Work { calls: count(LEASES)?, rows: count(COMPLETED_ROWS)? })
}

/// What a caller learns about a version. A run that it may not follow leaves no trace but the version.
fn entry(
    access: &Access<'_>,
    branch: &str,
    (id, commit): (CommitId, Commit),
    job: Option<&JobRecord>,
    keeps: Map<String, String>,
) -> Result<HistoryEntry> {
    let known = access.sees_all() || job.is_some_and(|job| access.follows(&job.name));
    let job = job.filter(|_| known);
    let work = job.map(|job| work(&commit, job)).transpose()?.unwrap_or_default();
    let targets: Set<&TargetKey> = job.iter().flat_map(|job| &job.targets).collect();
    let targets = visible(access, &commit).filter(|(_, target)| targets.contains(target));
    let targets = targets.map(|(name, _)| name.clone()).collect();
    let git = if known { commit.git } else { Default::default() };
    Ok(HistoryEntry {
        retry_of: job.and_then(|job| job.parent_job.clone()),
        commit: id,
        parent: commit.parent,
        branch: branch.to_owned(),
        run_id: git.run_id,
        git_sha: git.git_sha,
        run_message: git.run_message,
        status: job.map_or_else(|| "succeeded".into(), |job| job.status.clone()),
        created_at: commit.created_ms / 1000,
        targets,
        keeps,
        completed_rows: work.rows,
        leases: work.calls,
    })
}

impl LocalEngine {
    /// Every branch of this store that has a version and that the caller may name.
    async fn heads(&self, access: &Access<'_>) -> Result<Vec<(BranchHead, bool)>> {
        let heads = self.listed(RefKeys::heads()).try_filter_map(|entry| {
            let name = entry.key.strip_prefix(RefKeys::heads()).unwrap_or(&entry.key).to_owned();
            let ours = !name.starts_with(REMOTE);
            let head =
                if ours && access.enters(&name) { decode::<HeadRef>(&entry).map(Some) } else { Ok(None) };
            std::future::ready(head.map(|head| {
                let HeadRef { head, protected, .. } = head?;
                Some((BranchHead { name, commit: head?, updated_at: entry.modified_ms / 1000 }, protected))
            }))
        });
        heads.try_collect().await
    }

    pub(crate) async fn branches(&self, caller: &Caller) -> Result<Vec<BranchHead>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        Ok(self.heads(&access).await?.into_iter().map(|(head, _)| head).collect())
    }

    /// The newest `WALK` commits up to one of `known`, and whether these are all until then.
    async fn walk(&self, head: &CommitId, known: &Set<CommitId>) -> Result<(Vec<CommitId>, bool)> {
        let (mut found, mut next) = (Vec::new(), Some(head.clone()));
        while let Some(id) = next {
            if found.len() == WALK {
                return Ok((found, false));
            }
            next = match known.contains(&id) {
                true => None,
                false => self.stores().tables().read_commit(0, &id).await?.and_then(|commit| commit.parent),
            };
            found.push(id);
        }
        Ok((found, true))
    }

    pub(crate) async fn branch_heads(&self, caller: &Caller, selected: &str) -> Result<Vec<BranchSummary>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let ours = self.resolve_for(&access, selected).await?.id;
        let (ours, whole) = self.walk(&ours, &Set::new()).await?;
        let own: Set<CommitId> = ours.iter().cloned().collect();
        let compare = |(head, protected): (BranchHead, bool)| {
            let (access, ours, own) = (&access, &ours, &own);
            async move {
                let (theirs, all) = self.walk(&head.commit, own).await?;
                let common = theirs.last().filter(|last| own.contains(*last));
                let behind = common.and_then(|common| ours.iter().position(|commit| commit == common));
                let unrelated = whole && all && common.is_none();
                let count = |found: Option<usize>, all: usize| {
                    u32::try_from(found.or_else(|| unrelated.then_some(all))?).ok()
                };
                let tip = (head.commit.clone(), self.commit(&head.commit).await?);
                let entries = self.entries(access, &head.name, tip, 1, true).await?;
                Ok::<_, Error>(entries.into_iter().next().map(|entry| BranchSummary {
                    ahead: count(common.map(|_| theirs.len() - 1), theirs.len()),
                    behind: count(behind, ours.len()),
                    head: entry,
                    name: head.name,
                    unrelated,
                    protected,
                }))
            }
        };
        let heads: Vec<_> = self.heads(&access).await?.into_iter().map(compare).collect();
        let found = stream::iter(heads).buffered(PARALLEL);
        found.try_filter_map(|found| std::future::ready(Ok(found))).try_collect().await
    }

    pub(crate) async fn tables(&self, caller: &Caller, reference: &str) -> Result<Map<String, TargetKey>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let commit = self.resolve_for(&access, reference).await?.commit;
        let views = self.views(&commit).await?.into_iter().filter(|(name, _)| access.sees(name));
        Ok(views.map(|(name, view)| (name, view.row)).collect())
    }

    pub(crate) async fn log(
        &self,
        caller: &Caller,
        reference: &str,
        limit: usize,
    ) -> Result<Vec<HistoryEntry>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let Resolved { id, commit, .. } = match self.resolve_for(&access, reference).await {
            // A branch can have rules before its first version.
            Err(Error::NotFound(_)) if self.unborn(reference).await? => return Ok(Vec::new()),
            found => found?,
        };
        self.entries(&access, reference, (id, commit), limit.min(WALK), false).await
    }

    async fn unborn(&self, branch: &str) -> Result<bool> {
        let body = self.stores().refs().get(&RefKeys::head(branch)).await?.body;
        let head = body.map(|body| decode_cbor::<HeadRef>(&body)).transpose()?;
        Ok(head.is_some_and(|head| head.head.is_none()))
    }

    /// Versions from `tip` on. Without `every`, those that changed nothing the caller sees are left out.
    async fn entries(
        &self,
        access: &Access<'_>,
        branch: &str,
        tip: (CommitId, Commit),
        limit: usize,
        every: bool,
    ) -> Result<Vec<HistoryEntry>> {
        let every = every || access.sees_all();
        let mut history = self.history(Some(tip)).take(MAX_HISTORY).peekable();
        let (mut found, mut jobs) = (Vec::new(), Map::<RunId, JobRecord>::new());
        // A run whose own version comes later here, since edits keep the ID of the run before them.
        let mut open = None::<RunId>;
        while found.len() < limit || open.is_some() {
            let Some((id, commit)) = history.try_next().await? else { break };
            let shown = found.len() < limit
                && (every || {
                    let parent = std::pin::Pin::new(&mut history).peek().await;
                    let parent = parent.and_then(|parent| parent.as_ref().ok());
                    touches(access, &commit, parent.map(|(_, parent)| parent))
                });
            let run =
                Some(commit.git.run_id.clone()).filter(|run| !run.is_empty() && !jobs.contains_key(run));
            let wanted = run.filter(|run| shown || open.as_ref() == Some(run));
            open = None;
            if let Some(run) = wanted {
                match self.job_record(&commit).await? {
                    Some(job) => drop(jobs.insert(run, job)),
                    None => open = Some(run),
                }
            }
            if shown {
                let keeps = self.keeps(access, &commit).await?;
                found.push((id, commit, keeps));
            }
        }
        let entry = |(id, commit, keeps): (CommitId, Commit, Map<String, String>)| {
            let job = jobs.get(&commit.git.run_id);
            entry(access, branch, (id, commit), job, keeps)
        };
        found.into_iter().map(entry).collect()
    }

    /// Code whose results a KEEP took over from other code, with the hash of that. A limited caller only learns of the
    /// tables that it sees.
    async fn keeps(&self, access: &Access<'_>, commit: &Commit) -> Result<Map<String, String>> {
        if commit.keep_map.is_empty() || access.sees_all() {
            return Ok(commit.keep_map.clone());
        }
        let meta = self.meta(commit).await?;
        let kept = |(_, target): (&String, &TargetKey)| {
            let code = &meta.nodes.get(&target.node)?.op_hash;
            Some((code.clone(), commit.keep_map.get(code)?.clone()))
        };
        Ok(visible(access, commit).filter_map(kept).collect())
    }

    /// Versions of the tables that differ between two references, by the names that the caller sees.
    pub(crate) async fn diff(&self, caller: &Caller, before: &str, after: &str) -> Result<Vec<TableDiff>> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        let access = &access;
        let tables = |reference: &str| {
            let reference = reference.to_owned();
            async move {
                let commit = self.resolve_for(access, &reference).await?.commit;
                let mut tables = Map::<String, (TargetKey, String)>::new();
                for (name, view) in self.views(&commit).await? {
                    if let Some(root) = commit.tables.get(&view.row).filter(|_| access.sees(&name)) {
                        tables.insert(name, (view.row, table_version(root)?));
                    }
                }
                Ok::<_, Error>(tables)
            }
        };
        let (mut before, after) = tokio::try_join!(tables(before), tables(after))?;
        let mut changes = Vec::new();
        for (name, (target, version)) in after {
            let old = before.remove(&name).map(|(_, version)| version);
            if old.as_ref() != Some(&version) {
                changes.push(TableDiff { name, target, before: old, after: Some(version) });
            }
        }
        let gone = before.into_iter();
        changes.extend(gone.map(|(name, (target, version))| TableDiff {
            name,
            target,
            before: Some(version),
            after: None,
        }));
        changes.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(changes)
    }

    /// Changes whenever any branch, tag or pin does, with its protection, and whenever the retention policy of the store
    /// does. Fits into the integers of every JSON reader.
    pub(crate) async fn gc_stamp(&self, caller: &Caller) -> Result<u64> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.whole()?;
        let policy = self.stores().refs().get(RefKeys::config()).await?.body.unwrap_or_default();
        let mut state = digest("gc-stamp", [policy]);
        for prefix in [RefKeys::heads(), RefKeys::tags(), RefKeys::pins()] {
            let mut entries = self.listed(prefix);
            while let Some(entry) = entries.try_next().await? {
                // The number tells a ref that was changed twice from one that nobody touched.
                let generation = entry.state.generation.to_le_bytes();
                let body = entry.state.body.unwrap_or_default();
                state = digest("gc-stamp", [state.as_bytes(), entry.key.as_bytes(), &generation, &body]);
            }
        }
        u64::from_str_radix(&state[..13], 16).map_err(runtime)
    }
}
