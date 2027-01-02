//! `fetch`, `pull` and `push`: branches of other stores.
mod place;
mod slice;
mod sources;
mod subset;

use std::sync::Arc;

use bytes::Bytes;
use tempfile::TempDir;
use tl_api::Permission;
use tl_core::{Error, Result, invalid, runtime};
use tl_objects::{ObjectRouter, Tally};
use tl_refs::{RefKeys, Refs};
use tl_run::{Caller, CommitId, StoreId};
use tl_storage::{KernelStorage, SlabConfig, StorageConfig};
use tl_tables::{CommitOutcome, HeadRef, TableStore, Tables, decode_cbor, encode_cbor};
use tl_types::{Commit, OriginId, OriginStore, ReadSet};

use crate::access::{self, Demand};
use crate::engine::LocalEngine;
use crate::meter::Metered;
use crate::plan::{REMOTE, origin_of, self_contained, writable};
use crate::refs::{Relation, Side, clean, move_head, names, relation, rules};
use crate::run::{same_data, update_ref};
use crate::{TransferOutcome, TransferRequest};

/// A store that this engine opened next to its own.
struct Remote {
    origin: OriginId,
    store_id: Option<StoreId>,
    /// Its tables, seen as their own local store.
    tables: TableStore,
    refs: Arc<dyn Refs>,
    /// Working space of its storage.
    _scratch: TempDir,
}

impl Remote {
    fn side<'a>(&'a self, name: &'a str) -> Side<'a> {
        Side { origin: self.origin, tables: self.tables.clone(), refs: &*self.refs, name }
    }

    fn outcome(&self, (commit, objects_copied): (CommitId, u64)) -> TransferOutcome {
        TransferOutcome { origin: self.origin, commit, git: String::new(), objects_copied }
    }
}

/// Whether a transfer is about a part of a branch.
fn selects(req: &TransferRequest) -> bool {
    req.slice_sql.is_some() || !req.tables.is_empty()
}

/// The ref that says which store the name of a remote stands for. The name keeps that meaning for good, also without any
/// fetched branch.
fn claim_key(remote: &str) -> String {
    RefKeys::control(&format!("remote-{remote}"))
}

/// A self-contained commit of another store as this one refers to it.
fn imported(mut commit: Commit, origin: OriginId, url: &str) -> Commit {
    commit.origin_table = vec![origin; commit.origin_table.len().max(1)];
    commit.origins = [(origin, OriginStore { id: origin, url: url.to_owned(), region: None })].into();
    commit.inbox_watermarks.clear();
    commit
}

impl LocalEngine {
    async fn remote(&self, caller: &Caller, req: &TransferRequest) -> Result<Remote> {
        let access = access::enter(&self.config().store_id, caller, Permission::Branches)?;
        names::id("remote", &req.remote)?;
        access.writes(&req.branch)?.reads_all()?;
        if req.slice_sql.is_some() && !req.tables.is_empty() {
            return Err(invalid("cannot combine --slice with table targets"));
        }
        let opener = self.services().remotes.as_ref();
        let opener = opener.ok_or_else(|| invalid("this engine cannot open other stores"))?;
        let store = opener.open(&req.remote_url).await?;
        let origin = origin_of(&req.remote_url, store.store_id.as_ref());
        self.stores().register(origin, store.objects.clone())?;
        let router = ObjectRouter::new(Arc::new(Metered::new(store.objects, None)));
        // Only what a part of a branch adds goes through this kernel, so it needs no cache of its own.
        let scratch = tempfile::tempdir().map_err(runtime)?;
        let slab = SlabConfig {
            dir: scratch.path().to_owned(),
            store_id: StoreId(format!("{origin:016x}")),
            max_bytes: 0,
            ring_files: 1,
            segment_bytes: 4 << 20,
        };
        let storage = KernelStorage::open(router.clone(), StorageConfig { slab }, None)?;
        let tables = TableStore::new(storage, router, store.refs.clone());
        Ok(Remote { origin, store_id: store.store_id, tables, refs: store.refs, _scratch: scratch })
    }

    /// A part of a branch would replace that very branch, under whatever address the store has.
    fn apart(&self, remote: &Remote, req: &TransferRequest) -> Result<()> {
        match remote.store_id.as_ref() == Some(&self.config().store_id) {
            true if req.slice_sql.is_some() => Err(invalid("cannot use --slice within the same store")),
            true => Err(invalid("cannot select specific tables within the same store")),
            false => Ok(()),
        }
    }

    /// Make a branch of another store readable as `remote:<remote>/<branch>`, without copying anything.
    pub(crate) async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        if req.slice_sql.is_some() {
            return Err(invalid("fetch copies nothing, so it cannot take a slice"));
        }
        if !req.tables.is_empty() {
            return Err(invalid("fetch tracks whole branches"));
        }
        let branch = format!("{REMOTE}{}/{}", req.remote, req.branch);
        names::reference(&branch)?;
        let tables = self.stores().tables();
        let (head, state) = tables.resolve_head(&branch).await?;
        let (id, theirs) = upstream(&remote, &req).await?;
        let known = self.claim_name(&remote, &req, head.as_ref()).await?;
        let git = self.mirror_commit(&remote, &theirs).await?;
        let outcome = TransferOutcome { origin: remote.origin, commit: id, git, objects_copied: 0 };
        let commit = imported(theirs, remote.origin, &req.remote_url);
        if head.is_some() && known.is_some_and(|known| known.git == commit.git && same_data(&known, &commit))
        {
            return Ok(outcome);
        }
        let read_set = ReadSet { branch: branch.clone(), expected_head: head.clone(), ..ReadSet::default() };
        let commit = Commit { parent: head, compacted_from: None, ..commit };
        match tables.commit_cas(&branch, state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(_) => Ok(outcome),
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }

    /// Let the name of a remote stand for this store before any branch of it is published, unless it already is another
    /// one. Returns the version that `tracked` finds.
    async fn claim_name(
        &self,
        remote: &Remote,
        req: &TransferRequest,
        head: Option<&CommitId>,
    ) -> Result<Option<Commit>> {
        // Before the ID of a store counted there was only its address. Such a name is for the first store that comes.
        let same = [remote.origin, origin_of(&req.remote_url, None)];
        let ours = |origin: Option<OriginId>| match origin.is_some_and(|origin| same.contains(&origin)) {
            true => Ok(()),
            // An address comes last, since messages are cut there.
            false => Err(invalid(format!(
                "the remote {} already is another store, so this one needs an address or a bucket profile of its own, \
                 and not {}",
                req.remote, req.remote_url
            ))),
        };
        // A store from before there were claims only has its branches.
        let known = self.tracked(&req.remote, head).await?;
        known.as_ref().map_or(Ok(()), |known| ours(known.origin_table.first().copied()))?;
        let claim = Bytes::from(encode_cbor(&remote.origin)?);
        let keep = |found: Option<&Bytes>| {
            found.map_or(Ok(()), |found| ours(Some(decode_cbor(found)?)))?;
            Ok(Some(claim.clone()))
        };
        update_ref(&**self.stores().refs(), &claim_key(&req.remote), keep).await?;
        Ok(known)
    }

    /// The version at `head`, or without one any version that was fetched from the same remote. It tells which
    /// store the name of the remote stands for. That store is not opened, since it may be gone.
    async fn tracked(&self, remote: &str, head: Option<&CommitId>) -> Result<Option<Commit>> {
        let tables = self.stores().tables();
        let id = match head {
            Some(id) => Some(id.clone()),
            None => {
                let prefix = RefKeys::head(&format!("{REMOTE}{remote}/"));
                let found = self.stores().refs().list(&prefix, None, 1).await?;
                let found = found.first().and_then(|entry| entry.state.body.as_ref());
                found.map(|body| decode_cbor::<HeadRef>(body)).transpose()?.and_then(|found| found.head)
            }
        };
        let Some(id) = id else { return Ok(None) };
        let known = tables.read_commit(0, &id).await?;
        known.map(Some).ok_or_else(|| Error::VersionGone(format!("commit {id}")))
    }

    /// Copy a branch of another store, or a part of it.
    pub(crate) async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        let refs = self.stores().refs().clone();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &*refs, name: "this store" };
        let source = remote.side(&req.remote);
        let copied = if selects(&req) {
            self.apart(&remote, &req)?;
            let (id, theirs) = upstream(&remote, &req).await?;
            let theirs = imported(theirs, remote.origin, &req.remote_url);
            self.copy_part(caller, &req, (&source, &id, &theirs), &ours).await?
        } else {
            self.forward(caller, &source, &ours, &req.branch).await?
        };
        Ok(remote.outcome(copied))
    }

    /// Copy a branch, or a part of it, to another store.
    pub(crate) async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        if selects(&req) {
            self.apart(&remote, &req)?;
        }
        // A tag or a commit would become a branch over there.
        let id = self.stores().tables().resolve_head(&req.branch).await?.0;
        let id = id.ok_or_else(|| Error::NotFound(format!("this store has no branch {}", req.branch)))?;
        let commit = self.commit(&id).await?;
        writable(&req.branch, &commit)?;
        let refs = self.stores().refs().clone();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &*refs, name: "this store" };
        let sink = remote.side(&req.remote);
        let copied = if selects(&req) {
            self.copy_part(caller, &req, (&ours, &id, &commit), &sink).await?
        } else {
            self.forward(caller, &ours, &sink, &req.branch).await?
        };
        Ok(remote.outcome(copied))
    }

    /// Copy the rows or the tables that were asked for, with the code of the run behind them, into a commit of their
    /// own. Returns that and the number of new objects.
    async fn copy_part(
        &self,
        caller: &Caller,
        req: &TransferRequest,
        (source, id, commit): (&Side<'_>, &CommitId, &Commit),
        sink: &Side<'_>,
    ) -> Result<(CommitId, u64)> {
        let (tally, branch) = (Arc::new(Tally::default()), &req.branch);
        // Before anything is written there. Should the branch change from here on, it does not get the part.
        let to = self.destination(caller, sink, branch).await?;
        let (selection, copied) = if let Some(sql) = &req.slice_sql {
            (tally.count(self.slice(sql, (id, commit), (sink, &to))).await?, 0)
        } else {
            // Tables that are not rewritten still name further stores by their place in a list of this commit.
            if source.origin == 0 {
                self_contained(source.name, commit)?;
            }
            self.subset(&req.tables, (source, commit), (sink, &to), branch).await?
        };
        let copied = copied + self.copy_source(source, sink, &commit.git).await?;
        let made = tally.count(self.place(sink, branch, to, selection, &commit.git)).await?;
        Ok((made, copied + tally.puts()))
    }

    /// What a branch of `sink` demands.
    fn demands(&self, caller: &Caller, sink: &Side<'_>, branch: &str, head: &HeadRef) -> Demand {
        match sink.origin {
            0 => self.demand(Some(caller), branch, head),
            // The own branches of this server say nothing about those of another store.
            _ if head.protected => Demand::Known,
            _ => Demand::Nothing,
        }
    }

    /// Move a branch of `sink` forward to where it is in `source`.
    async fn forward(
        &self,
        caller: &Caller,
        source: &Side<'_>,
        sink: &Side<'_>,
        branch: &str,
    ) -> Result<(CommitId, u64)> {
        let missing = || Error::NotFound(format!("{} has no branch {branch}", source.name));
        let from = source.tables.resolve_head(branch).await?.0.ok_or_else(missing)?;
        let (to, state) = sink.tables.resolve_head(branch).await?;
        if let Some(to) = &to {
            match relation(source, &from, sink, to).await? {
                Relation::Same | Relation::Behind => return Ok((to.clone(), 0)),
                Relation::Ahead => {}
            }
        }
        let demand = self.demands(caller, sink, branch, &rules(&state)?);
        clean(source, &from, to.as_ref(), branch, demand).await?;
        // Of another store, this takes no commit that reads further ones, however old it is and whoever has it.
        let vet = |commit: &Commit| match sink.origin {
            0 => self_contained(source.name, commit),
            _ => Ok(()),
        };
        let copied = self.stores().tables().transfer_vetted(source.origin, sink.origin, &from, &vet).await?;
        let copied = copied + self.copy_sources(source, sink, &from, to.as_ref()).await?;
        if move_head(&sink.tables, branch, &state, &from).await? {
            return Ok((from, copied));
        }
        Err(Error::PlanStale)
    }
}

async fn upstream(remote: &Remote, req: &TransferRequest) -> Result<(CommitId, Commit)> {
    let id = remote.tables.resolve_head(&req.branch).await?.0;
    let id = id.ok_or_else(|| Error::NotFound(format!("{} has no branch {}", req.remote, req.branch)))?;
    let commit = remote.tables.read_commit(0, &id).await?;
    let commit = commit.ok_or_else(|| Error::VersionGone(format!("commit {id} of {}", req.remote)))?;
    self_contained(&req.remote, &commit)?;
    Ok((id, commit))
}
