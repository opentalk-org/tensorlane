//! Edits, shares and collection: changes to a store that no run makes.
use tl_api::Permission;
use tl_core::{Error, Result, invalid, raw_hash};
use tl_refs::RefKeys;
use tl_run::{Caller, CommitId, GcPolicy, Once};
use tl_tables::{CommitOutcome, EditOp, Tables, encode_cbor, table_version};
use tl_types::{Commit, GcMode, GcReport, ReadSet, ShareSpec, TableRoot, TargetKey};

use crate::engine::{LocalEngine, now_ms};
use crate::plan::{Recorded, Resolved, SCOPE, writable};
use crate::publish::Candidate;
use crate::refs::names as ref_names;
use crate::refs::once::{self, Done, Record};
use crate::rows::{TableWriter, hex};
use crate::sql::VIEWS;
use crate::{EditSource, ShareRequest, access};

const ATTEMPTS: usize = 16;

/// Names under which a commit lists a table.
fn names(commit: &Commit, target: &TargetKey) -> impl Iterator<Item = String> {
    commit.names.iter().filter(move |(_, known)| *known == target).map(|(name, _)| name.clone())
}

impl LocalEngine {
    pub(crate) async fn edit(
        &self,
        caller: &Caller,
        branch: &str,
        source: &EditSource,
        ops: &[EditOp],
    ) -> Result<CommitId> {
        let EditSource { name, target, schema: declared } = source;
        let access = access::enter(&self.config().store_id, caller, Permission::Edit)?;
        access.writes(branch)?;
        let refs = self.stores().refs();
        let known = caller.once.as_ref().map(|once| (once, once::edit_key(once)));
        // The table before and after this edit. Most conflicts are about others.
        let mut edited = None::<(Option<TableRoot>, TableRoot)>;
        for _ in 0..ATTEMPTS {
            // Before the record, so that a branch without its candidates cannot get one behind our back.
            let head = self.head(branch).await?;
            let known_root = head.commit.tables.get(target).cloned();
            // Only a table that is not there yet goes by the name in the code.
            let new_name = known_root.is_none().then(|| name.clone());
            access.target(names(&head.commit, target).chain(new_name))?;
            let record = match &known {
                Some((once, key)) => Some(once::load(&**refs, key, Some(&once.request)).await?),
                None => None,
            };
            if let Some((Some(record), _)) = &record {
                let done = record.done.as_ref().and_then(|done| done.commit.clone());
                let tip = head.id.as_ref().map(|id| (id, &head.commit));
                if let Some(id) = done.map_or(self.published(record, tip).await?, Some) {
                    return Ok(id);
                }
            }
            writable(branch, &head.commit)?;
            if head.meta.computed.contains(&target.node) {
                return Err(invalid(format!("{} is computed. Only sources can be edited", target.node)));
            }
            let new = match edited.take().filter(|(before, _)| *before == known_root) {
                Some((_, new)) => new,
                None => {
                    let tables = self.tables_of(&head.commit);
                    let schema = head.commit.schemas.get(target).unwrap_or(declared);
                    let root = match &known_root {
                        Some(root) => root.clone(),
                        None => TableWriter::new(&tables, SCOPE, schema, "").finish().await?.root,
                    };
                    let (ops, files) = self.locate_files(caller, (&head.commit, &tables), &root, ops).await?;
                    tables.edit_table_with(&root, schema, &ops, &files).await?
                }
            };
            edited = Some((known_root.clone(), new.clone()));
            let same = if known_root.as_ref() == Some(&new) { head.id.clone() } else { None };
            if let Some(id) = same {
                self.edited(&known, branch, &id).await?;
                return Ok(id);
            }
            let read = known_root.as_ref().map(|root| Ok((target.clone(), table_version(root)?)));
            let read = read.into_iter().collect::<Result<_>>()?;
            let read_set = ReadSet {
                branch: branch.to_owned(),
                expected_head: head.id.clone(),
                inputs: read,
                ..ReadSet::default()
            };
            let base = head.id.clone();
            // The commit keeps the ID of the run whose results it still has.
            let mut commit =
                Commit { parent: head.id, compacted_from: None, created_ms: now_ms(), ..head.commit };
            commit.sys_tables.retain(|name, _| name == VIEWS);
            commit.tables.insert(target.clone(), new);
            if known_root.is_none() {
                commit.schemas.insert(target.clone(), declared.clone());
                commit.names.insert(name.clone(), target.clone());
            }
            if commit.meta_extent.is_none() {
                // The first commit of a branch. A run has to find out from it that nothing is computed.
                self.describe(&mut commit, head.meta.clone(), None, Vec::new()).await?;
            }
            if let (Some((once, key)), Some((record, state))) = (&known, record) {
                let new = || Record {
                    request: once.request.clone(),
                    at_ms: now_ms(),
                    branch: branch.to_owned(),
                    base,
                    ..Record::default()
                };
                let mut record = record.unwrap_or_else(new);
                record.candidates.push(hex(&raw_hash(&encode_cbor(&commit)?)));
                if !once::store(&**refs, key, &state, &record).await? {
                    continue;
                }
            }
            let candidate = Candidate { branch: branch.to_owned(), commit, read_set, pulse: None };
            match self.swap(&candidate, head.state.token.as_ref()).await {
                Ok(CommitOutcome::Published(id)) => {
                    // The branch has the edit, whatever happens to its record and to commits that wait.
                    let _found_again = self.edited(&known, branch, &id).await;
                    if self.services().cluster.is_some() {
                        let _later = self.fold(branch).await;
                    }
                    return Ok(id);
                }
                // Somebody else moved the branch. This edit applies to the result.
                Ok(CommitOutcome::Conflict { .. }) | Err(Error::PlanStale) => {}
                Err(error) => return Err(error),
            }
        }
        Err(tl_core::runtime(format!("branch {branch} keeps changing")))
    }

    /// Note the answer to a repeatable edit.
    async fn edited(&self, known: &Option<(&Once, String)>, branch: &str, id: &CommitId) -> Result<()> {
        let Some((once, key)) = known else { return Ok(()) };
        let done = Done { commit: Some(id.clone()), name: String::new() };
        once::finish(&**self.stores().refs(), key, (&once.request, branch), &done).await
    }

    pub(crate) async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        // A share hands out the rows, so whoever makes one has to be allowed to read them.
        access::enter(&self.config().store_id, caller, Permission::Read)?.table(&req.table)?;
        ref_names::id("share", &req.share_id)?;
        let Resolved { id, commit, .. } = self.resolve_for(&access, &req.reference).await?;
        let gone = || Error::NotFound(format!("no table {}", req.table));
        let target = self.views(&commit).await?.remove(&req.table).ok_or_else(gone)?.row;
        let request = tl_tables::ShareRequest {
            share_id: req.share_id,
            source_commit: id,
            target,
            columns: req.columns,
            filter_sql: req.filter_sql,
        };
        self.stores().tables().materialize_share(request).await
    }

    /// Withdraw a share. Collection deletes its data later.
    pub(crate) async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.whole()?;
        ref_names::id("share", share_id)?;
        self.remove(&RefKeys::share(share_id)).await
    }

    pub(crate) async fn gc(
        &self,
        caller: &Caller,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
    ) -> Result<GcReport> {
        self.gc_with(caller, mode, dry_run, policy, None).await
    }

    /// Collect only if branches, tags, pins and the retention policy are still as they were at `stamp`, which
    /// `gc_stamp` told before.
    pub async fn gc_with(
        &self,
        caller: &Caller,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
        stamp: Option<u64>,
    ) -> Result<GcReport> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.whole()?;
        if let Some(stamp) = stamp
            && self.gc_stamp(caller).await? != stamp
        {
            return Err(Error::PlanStale);
        }
        let report = self.stores().tables().collect(mode, dry_run, policy, Some(&Recorded(self))).await?;
        if !dry_run {
            self.note_collection(&report).await?;
            self.forget_keys().await?;
        }
        Ok(report)
    }
}
