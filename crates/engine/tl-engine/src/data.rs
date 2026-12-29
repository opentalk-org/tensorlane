//! Edits, shares, pins and collection: changes to a store that no run makes.
use bytes::Bytes;
use tl_api::Permission;
use tl_core::{Error, Result, invalid};
use tl_refs::RefKeys;
use tl_run::{Caller, CommitId, GcPolicy};
use tl_tables::{EditOp, PinKind, PinRef, ShareRequest, Tables, encode_cbor, table_version};
use tl_types::{Commit, GcMode, GcReport, ReadSet, ShareSpec, TargetKey};
use uuid::Uuid;

use crate::access;
use crate::engine::{LocalEngine, now_ms};
use crate::plan::{Resolved, writable};
use crate::publish::{Candidate, Origin};
use crate::run::update_ref;
use crate::sql::VIEWS;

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
        target: &TargetKey,
        ops: &[EditOp],
    ) -> Result<CommitId> {
        let access = access::enter(&self.config().store_id, caller, Permission::Edit)?;
        access.branch(branch)?;
        for _ in 0..ATTEMPTS {
            let head = self.head(branch).await?;
            access.target(names(&head.commit, target))?;
            writable(branch, &head.commit)?;
            let (Some(root), Some(schema)) =
                (head.commit.tables.get(target), head.commit.schemas.get(target))
            else {
                let node = &target.node;
                return Err(Error::NotFound(format!("{branch} has no table {node} yet. Run it once first")));
            };
            if head.meta.computed.contains(&target.node) {
                return Err(invalid(format!("{} is computed. Only sources can be edited", target.node)));
            }
            let edited = self.tables_of(&head.commit).edit_table(root, schema, ops).await?;
            if edited == *root
                && let Some(id) = head.id
            {
                return Ok(id);
            }
            let read_set = ReadSet {
                branch: branch.to_owned(),
                expected_head: head.id.clone(),
                inputs: [(target.clone(), table_version(root)?)].into(),
                ..ReadSet::default()
            };
            // The commit keeps the ID of the run whose results it still has.
            let mut commit =
                Commit { parent: head.id, compacted_from: None, created_ms: now_ms(), ..head.commit };
            commit.sys_tables.retain(|name, _| name == VIEWS);
            commit.tables.insert(target.clone(), edited);
            let candidate = Candidate { branch: branch.to_owned(), commit, read_set, pulse: None };
            match self.publish(candidate, Origin::Edit, head.state.token).await {
                // Somebody else edited the same table. This edit applies to the result.
                Err(Error::PlanStale) => {}
                done => return done,
            }
        }
        Err(tl_core::runtime(format!("branch {branch} keeps changing")))
    }

    pub(crate) async fn share(&self, caller: &Caller, req: ShareRequest) -> Result<ShareSpec> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        let commit = self.commit(&req.source_commit).await?;
        // A commit belongs to no branch, so only callers without branch limits may name one.
        access.branch(&req.source_commit)?.target(names(&commit, &req.target))?;
        self.stores().tables().materialize_share(req).await
    }

    /// Withdraw a share. Collection deletes its data later.
    pub(crate) async fn revoke_share(&self, caller: &Caller, share_id: &str) -> Result<bool> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        access.everything()?;
        self.remove(&RefKeys::share(share_id)).await
    }

    pub(crate) async fn gc(
        &self,
        caller: &Caller,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
    ) -> Result<GcReport> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.everything()?;
        let report = self.stores().tables().gc(mode, dry_run, policy).await?;
        if let Some(archive) = self.services().archive.as_ref().filter(|_| !dry_run) {
            // The store has given up the source of these runs, so the repository can as well.
            for run in &report.released_git_runs {
                archive.release(run).await?;
            }
        }
        Ok(report)
    }

    /// Protect a branch, tag or commit from collection as it is now, for the sake of `table` if there is one:
    /// a table or a column of it, as the source names it. Returns the ID of the pin.
    pub async fn pin(&self, caller: &Caller, reference: &str, table: Option<&str>) -> Result<String> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        access.branch(reference)?;
        let Resolved { id: commit, commit: version, .. } = self.resolve(reference).await?;
        let mut pin = PinRef { run_id: version.git.run_id.clone(), commit, ..PinRef::default() };
        if let Some(name) = table {
            access.table(name)?;
            let (target, kind) = self.named(&version, name).await?;
            (pin.kind, pin.label) = (kind, Some(name.to_owned()));
            pin.snapshot_hash = Some(table_version(&version.tables[&target])?);
            let computed = self.meta(&version).await?.computed.contains(&target.node);
            pin.lineage_hash = computed.then_some(target.node.0);
        }
        let id = Uuid::now_v7().simple().to_string();
        let body = Bytes::from(encode_cbor(&pin)?);
        update_ref(&**self.stores().refs(), &RefKeys::pin(&id), |_| Ok(Some(body.clone()))).await?;
        Ok(id)
    }

    /// The table behind `file.tlane:table` or `file.tlane:table.column`.
    async fn named(&self, commit: &Commit, name: &str) -> Result<(TargetKey, PinKind)> {
        let views = self.views(commit).await?;
        let found = views.get(name).map(|view| (view.row.clone(), PinKind::Table)).or_else(|| {
            let (table, column) = name.rsplit_once('.')?;
            let columns = &views.get(table)?.columns;
            let (_, target, _) = columns.iter().find(|(field, ..)| field.name == column)?;
            Some((target.clone(), PinKind::Column))
        });
        found.ok_or_else(|| Error::NotFound(format!("no table or column {name} here")))
    }

    pub async fn unpin(&self, caller: &Caller, id: &str) -> Result<bool> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.everything()?;
        self.remove(&RefKeys::pin(id)).await
    }

    /// Remove a ref. Returns whether there was one.
    async fn remove(&self, key: &str) -> Result<bool> {
        let refs = &**self.stores().refs();
        if refs.get(key).await?.body.is_none() {
            return Ok(false);
        }
        update_ref(refs, key, |_| Ok(None)).await?;
        Ok(true)
    }
}
