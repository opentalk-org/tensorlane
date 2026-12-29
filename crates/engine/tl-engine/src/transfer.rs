//! `fetch`, `pull` and `push`: branches of other stores.
use std::sync::Arc;

use bytes::Bytes;
use futures_util::TryStreamExt;
use tempfile::TempDir;
use tl_api::{Permission, Query};
use tl_core::{Error, Result, Set, digest, invalid, raw_hash, runtime};
use tl_graph::{LineageId, Schema};
use tl_objects::{ObjectRouter, Tally};
use tl_refs::{RefKeys, RefState, Refs};
use tl_run::{Caller, CommitId, StoreId};
use tl_sql::PreparedQuery;
use tl_storage::{KernelStorage, SlabConfig, StorageConfig};
use tl_tables::{
    BlobRefs, CommitOutcome, GitRef, HeadRef, TableStore, Tables, decode_cbor, encode_cbor, git_pack_keys,
};
use tl_types::{Commit, OriginId, OriginStore, ReadSet, TableRoot, TargetKey};

use crate::engine::{LocalEngine, now_ms};
use crate::meter::Metered;
use crate::plan::{Resolved, SCOPE, writable};
use crate::rows::TableWriter;
use crate::run::{same_data, update_ref};
use crate::sql::VIEWS;
use crate::{TransferOutcome, TransferRequest, access};

/// Commits of a history that are searched for a common one.
const MAX_HISTORY: usize = 10_000;

/// A store that this engine opened next to its own.
struct Remote {
    origin: OriginId,
    /// Its tables, seen as their own local store.
    tables: TableStore,
    refs: Arc<dyn Refs>,
    /// Working space of its storage.
    _scratch: TempDir,
}

/// One side of a transfer.
struct Side<'a> {
    origin: OriginId,
    tables: TableStore,
    refs: &'a dyn Refs,
    /// What messages call it.
    name: &'a str,
}

/// How the head of the source relates to that of the destination.
enum Relation {
    Same,
    Ahead,
    Behind,
}

/// The ID of a store is the hash of its address, and never that of the local one.
fn origin_of(url: &str) -> OriginId {
    let hash = raw_hash(url.as_bytes());
    OriginId::from_le_bytes(hash.first_chunk().copied().unwrap_or_default()).max(1)
}

/// A commit of another store as this one refers to it.
fn imported(mut commit: Commit, origin: OriginId, url: &str) -> Commit {
    if commit.origin_table.is_empty() {
        commit.origin_table.push(0);
    }
    for known in commit.origin_table.iter_mut().filter(|known| **known == 0) {
        *known = origin;
    }
    commit.origins.insert(origin, OriginStore { id: origin, url: url.to_owned(), region: None });
    commit.inbox_watermarks.clear();
    commit
}

impl LocalEngine {
    async fn remote(&self, caller: &Caller, req: &TransferRequest) -> Result<Remote> {
        let access = access::enter(&self.config().store_id, caller, Permission::Branches)?;
        access.branch(&req.branch)?.reads_all()?;
        if req.remote.is_empty() || req.remote.contains([':', '/']) {
            return Err(invalid(format!("{:?} cannot name a remote", req.remote)));
        }
        let opener = self.services().remotes.as_ref();
        let opener = opener.ok_or_else(|| invalid("this engine cannot open other stores"))?;
        let store = opener.open(&req.remote_url).await?;
        let origin = origin_of(&req.remote_url);
        self.stores().register(origin, store.objects.clone())?;
        let router = ObjectRouter::new(Arc::new(Metered::new(store.objects, None)));
        let store_id = StoreId(format!("{origin:016x}"));
        // Only what a slice writes goes through this kernel, so it needs no cache of its own.
        let scratch = tempfile::tempdir().map_err(runtime)?;
        let slab = SlabConfig {
            dir: scratch.path().to_owned(),
            store_id,
            max_bytes: 0,
            ring_files: 1,
            segment_bytes: 4 << 20,
        };
        let storage = KernelStorage::open(router.clone(), StorageConfig { slab }, None)?;
        let tables = TableStore::new(storage, router, store.refs.clone());
        Ok(Remote { origin, tables, refs: store.refs, _scratch: scratch })
    }

    /// Make a branch of another store readable as `remote:<remote>/<branch>`, without copying anything.
    pub(crate) async fn fetch(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        if req.slice_sql.is_some() {
            return Err(invalid("fetch copies nothing, so it cannot take a slice"));
        }
        let (_, theirs) = upstream(&remote, &req).await?;
        let commit = imported(theirs, remote.origin, &req.remote_url);
        let branch = format!("{}/{}", req.remote, req.branch);
        let tables = self.stores().tables();
        let (head, state) = tables.resolve_head(&branch).await?;
        if let Some(id) = &head {
            let known = self.commit(id).await?;
            if known.origin_table.first() != Some(&remote.origin) {
                return Err(invalid(format!("{branch} is a branch of this store already")));
            }
            if known.git == commit.git && same_data(&known, &commit) {
                return Ok(TransferOutcome { origin: remote.origin, commit: id.clone(), objects_copied: 0 });
            }
        }
        let read_set = ReadSet { branch: branch.clone(), expected_head: head.clone(), ..ReadSet::default() };
        let commit = Commit { parent: head, compacted_from: None, ..commit };
        match tables.commit_cas(&branch, state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(commit) => {
                Ok(TransferOutcome { origin: remote.origin, commit, objects_copied: 0 })
            }
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }

    /// Copy a branch of another store, or the rows that a query selects from it.
    pub(crate) async fn pull(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        let refs = self.stores().refs().clone();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &*refs, name: "this store" };
        if let Some(sql) = &req.slice_sql {
            let (id, theirs) = upstream(&remote, &req).await?;
            let theirs = imported(theirs, remote.origin, &req.remote_url);
            let tally = Arc::new(Tally::default());
            let commit = tally.count(self.slice(sql, (id, theirs), &ours, &req.branch)).await?;
            let objects_copied = tally.puts();
            return Ok(TransferOutcome { origin: remote.origin, commit, objects_copied });
        }
        let source = Side {
            origin: remote.origin,
            tables: remote.tables.clone(),
            refs: &*remote.refs,
            name: &req.remote,
        };
        let (commit, objects_copied) = self.forward(&source, &ours, &req.branch).await?;
        Ok(TransferOutcome { origin: remote.origin, commit, objects_copied })
    }

    /// Copy a branch, or the rows that a query selects from it, to another store.
    pub(crate) async fn push(&self, caller: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let remote = self.remote(caller, &req).await?;
        let sink = Side {
            origin: remote.origin,
            tables: remote.tables.clone(),
            refs: &*remote.refs,
            name: &req.remote,
        };
        if let Some(sql) = &req.slice_sql {
            let Resolved { id, commit, .. } = self.resolve(&req.branch).await?;
            let tally = Arc::new(Tally::default());
            let commit = tally.count(self.slice(sql, (id, commit), &sink, &req.branch)).await?;
            let objects_copied = tally.puts();
            return Ok(TransferOutcome { origin: remote.origin, commit, objects_copied });
        }
        let refs = self.stores().refs().clone();
        let ours = Side { origin: 0, tables: self.stores().tables(), refs: &*refs, name: "this store" };
        writable(&req.branch, &self.resolve(&req.branch).await?.commit)?;
        let (commit, objects_copied) = self.forward(&ours, &sink, &req.branch).await?;
        Ok(TransferOutcome { origin: remote.origin, commit, objects_copied })
    }

    /// Move a branch of `sink` forward to where it is in `source`.
    async fn forward(&self, source: &Side<'_>, sink: &Side<'_>, branch: &str) -> Result<(CommitId, u64)> {
        let missing = || Error::NotFound(format!("{} has no branch {branch}", source.name));
        let from = source.tables.resolve_head(branch).await?.0.ok_or_else(missing)?;
        let (to, state) = sink.tables.resolve_head(branch).await?;
        if let Some(to) = &to {
            match relation(source, &from, sink, to).await? {
                Relation::Same | Relation::Behind => return Ok((to.clone(), 0)),
                Relation::Ahead => {}
            }
        }
        let rules = state.body.as_ref().map(|body| decode_cbor::<HeadRef>(body)).transpose()?;
        if let Some(rules) = rules.filter(|rules| rules.protected) {
            clean(source, &from, to.as_ref(), branch, &rules).await?;
        }
        let copied = self.stores().tables().transfer_objects(source.origin, sink.origin, &from).await?;
        let copied = copied + self.copy_sources(source, sink, &from, to.as_ref()).await?;
        if move_head(sink.refs, branch, &state, &from).await? {
            return Ok((from, copied));
        }
        Err(Error::PlanStale)
    }

    /// Copy the Git packs of the runs behind the commits that `sink` gets. Returns the number of new objects.
    async fn copy_sources(
        &self,
        source: &Side<'_>,
        sink: &Side<'_>,
        from: &CommitId,
        to: Option<&CommitId>,
    ) -> Result<u64> {
        let (mut next, mut seen, mut copied) = (Some(from.clone()), Set::new(), 0);
        let (ours, theirs) = (source.tables.local(), sink.tables.local());
        while let Some(id) = next.filter(|id| Some(id) != to) {
            let Some(commit) = source.tables.read_commit(0, &id).await? else { break };
            next = commit.parent;
            let run = commit.git.run_id;
            if run.is_empty() || !seen.insert(run.clone()) {
                continue;
            }
            let key = RefKeys::git(&run);
            let Some(body) = source.refs.get(&key).await?.body else { continue };
            for pack in decode_cbor::<GitRef>(&body)?.pack_hashes.iter().flat_map(|hash| git_pack_keys(hash))
            {
                if theirs.head(&pack).await?.is_none() {
                    let (data, _) =
                        ours.get(&pack).await?.ok_or_else(|| runtime(format!("{pack} is missing")))?;
                    copied += u64::from(theirs.put_if_absent(&pack, data).await?.is_some());
                }
            }
            update_ref(sink.refs, &key, |_| Ok(Some(body.clone()))).await?;
        }
        Ok(copied)
    }

    /// Store the result of a query over `source` as a commit of `sink`.
    async fn slice(
        &self,
        sql: &str,
        (id, source): (CommitId, Commit),
        sink: &Side<'_>,
        branch: &str,
    ) -> Result<CommitId> {
        let query = Query { statement: sql.to_owned(), parameters: Default::default() };
        let query = PreparedQuery::parse(&query)?;
        let name = query.tables().map(|(_, name)| name).find(|name| source.names.contains_key(*name));
        let name = name.map(str::to_owned);
        let name = name.ok_or_else(|| invalid("a slice has to read a table of the branch"))?;
        let known = source.names[&name].clone();
        let places = self.blob_columns(&query, &source).await?;
        let (fields, mut rows) = self.rows_of(query, (id.clone(), source.clone())).await?;
        // The slice of a source stays a source. Anything else is a table that no operation computes.
        let same = |schema: &Schema| schema == &fields;
        let target = match source.schemas.get(&known).filter(|schema| same(schema)) {
            Some(_) => known,
            None => TargetKey { node: LineageId(digest("slice-v1", [sql, &id])), port: None },
        };
        let computed = self.meta(&source).await?.computed.contains(&target.node);
        let mut writer = TableWriter::new(&sink.tables, SCOPE, &fields, &target.node.0);
        let blobs: Vec<_> = (0..fields.len()).filter(|&i| fields[i].ty.contains_blob()).collect();
        let (tables, mut copied) = (self.tables_of(&source), BlobRefs::new());
        while let Some(page) = rows.try_next().await? {
            for column in blobs.iter().map(|&i| page.column(i)) {
                let mut found = BlobRefs::new();
                for (table, place) in &places {
                    found.extend(tables.find_blobs(table, *place, column).await?);
                }
                found.retain(|key, _| !copied.contains_key(key));
                let new = tables.copy_blobs(&sink.tables, SCOPE, found).await?;
                writer.locate(&new);
                copied.extend(new);
            }
            writer.push(page).await?;
        }
        let root = writer.finish().await?.root;
        self.place(sink, branch, (name, target, fields, root), computed).await
    }

    /// Every stored column with blobs that a query can take them from.
    async fn blob_columns(&self, query: &PreparedQuery, source: &Commit) -> Result<Vec<(TableRoot, usize)>> {
        let views = self.views(source).await?;
        let columns = query.tables().filter_map(|(_, name)| views.get(name)).flat_map(|view| &view.columns);
        let blobs = columns.filter(|(field, ..)| field.ty.contains_blob());
        Ok(blobs.filter_map(|(_, target, i)| Some((source.tables.get(target)?.clone(), *i))).collect())
    }

    /// Add a table to a branch of `sink`.
    async fn place(
        &self,
        sink: &Side<'_>,
        branch: &str,
        (name, target, schema, root): (String, TargetKey, Schema, TableRoot),
        computed: bool,
    ) -> Result<CommitId> {
        let (head, state) = sink.tables.resolve_head(branch).await?;
        let base = match &head {
            Some(id) => {
                let known = sink.tables.read_commit(0, id).await?;
                known.ok_or_else(|| Error::VersionGone(format!("commit {id}")))?
            }
            None => Commit::default(),
        };
        writable(branch, &base)?;
        let rules = state.body.as_ref().map(|body| decode_cbor::<HeadRef>(body)).transpose()?;
        if rules.is_some_and(|rules| rules.protected) {
            let refused = format!("branch {branch} is protected and takes no selected rows");
            return Err(Error::PermissionDenied(refused));
        }
        // What an operation computed stays so, and what nobody computed can be edited.
        let known = sink.tables.commit_meta(&base).await?;
        let mut meta = known.as_deref().cloned().unwrap_or_default();
        if computed {
            meta.computed.insert(target.node.clone());
        } else {
            meta.computed.remove(&target.node);
        }
        let mut commit = Commit { parent: head.clone(), compacted_from: None, created_ms: now_ms(), ..base };
        commit.sys_tables.retain(|table, _| table == VIEWS);
        commit.names.insert(name, target.clone());
        commit.schemas.insert(target.clone(), schema);
        commit.tables.insert(target, root);
        if known.as_deref() != Some(&meta) {
            commit.meta_extent = Some(sink.tables.write_meta(SCOPE, meta, Vec::new()).await?.1);
        }
        let read_set = ReadSet { branch: branch.to_owned(), expected_head: head, ..ReadSet::default() };
        match sink.tables.commit_cas(branch, state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(id) => Ok(id),
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }
}

async fn upstream(remote: &Remote, req: &TransferRequest) -> Result<(CommitId, Commit)> {
    let id = remote.tables.resolve_head(&req.branch).await?.0;
    let id = id.ok_or_else(|| Error::NotFound(format!("{} has no branch {}", req.remote, req.branch)))?;
    let commit = remote.tables.read_commit(0, &id).await?;
    let commit = commit.ok_or_else(|| Error::VersionGone(format!("commit {id} of {}", req.remote)))?;
    Ok((id, commit))
}

/// Whether `id` belongs to the history of `head`.
async fn descends(side: &Side<'_>, head: &CommitId, id: &CommitId) -> Result<bool> {
    let mut next = Some(head.clone());
    for _ in 0..MAX_HISTORY {
        let Some(current) = next else { return Ok(false) };
        if current == *id {
            return Ok(true);
        }
        next = side.tables.read_commit(0, &current).await?.and_then(|commit| commit.parent);
    }
    Err(invalid(format!("the histories have nothing in common within {MAX_HISTORY} commits")))
}

async fn relation(source: &Side<'_>, from: &CommitId, sink: &Side<'_>, to: &CommitId) -> Result<Relation> {
    if from == to {
        return Ok(Relation::Same);
    }
    if descends(source, from, to).await? {
        return Ok(Relation::Ahead);
    }
    if descends(sink, to, from).await? {
        return Ok(Relation::Behind);
    }
    Err(invalid(format!(
        "the branch has diverged: {} and {} both have commits of their own",
        source.name, sink.name
    )))
}

/// Check every commit that a protected branch would get.
async fn clean(
    source: &Side<'_>,
    from: &CommitId,
    to: Option<&CommitId>,
    branch: &str,
    rules: &HeadRef,
) -> Result<()> {
    let mut next = Some(from.clone());
    for _ in 0..MAX_HISTORY {
        let Some(id) = next.filter(|id| Some(id) != to) else { return Ok(()) };
        // Collection may have removed what came long before.
        let Some(commit) = source.tables.read_commit(0, &id).await? else { return Ok(()) };
        access::provenance(branch, rules, &commit.git)?;
        next = commit.parent;
    }
    Err(invalid(format!("{branch} is more than {MAX_HISTORY} commits behind")))
}

/// Point a branch at a commit that is there already.
async fn move_head(refs: &dyn Refs, branch: &str, state: &RefState, id: &CommitId) -> Result<bool> {
    let known = state.body.as_ref().map(|body| decode_cbor::<HeadRef>(body)).transpose()?;
    let head = HeadRef { head: Some(id.clone()), ..known.unwrap_or_default() };
    let body = Bytes::from(encode_cbor(&head)?);
    refs.cas(&RefKeys::head(branch), state.token.as_ref(), Some(body)).await
}
