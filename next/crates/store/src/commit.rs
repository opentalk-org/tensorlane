//! commit.rs: Lance side of the group commit (coordinator only, spec 5.33-5.35, 6.13a).
//! Every `CommitBatch` is exactly one Lance transaction, so one version.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZero;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, AsArray, BooleanArray};
use arrow_schema::{Field, SchemaRef};
use bytes::Bytes;
use fg_core::{Error, Result};
use fg_protocol::{CallRecord, Covered, FileRef, FragmentRef, Retry, WireDataFile};
use lance::Dataset;
use lance::dataset::CommitBuilder;
use lance::dataset::transaction::{Operation, Transaction};
use lance::index::DatasetIndexExt;
use lance_core::datatypes::Schema as LanceSchema;
use lance_table::format::{DataFile, Fragment, IndexMetadata};
use object_store::PutMode;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;

use crate::catalog::db::VersionKind;
use crate::layout::Store;
use crate::tables::columns::{internal_key_column, internal_recipe_column};
use crate::tables::write::{FragmentDeletes, TakenPart, parse_job_file, write_deletions};
use crate::tables::{Head, Tables};
use crate::{lance_err, new_uuid};

pub use crate::session::HeadsHandler;

/// Property values past this go to the records sidecar (spec 5.49).
const SIDECAR_BYTES: usize = 16 << 10;

/// Everything one cycle commits to one table (spec 5.33): `maintenance` set → that
/// transaction alone; else `new_fields` non-empty → one `Merge` of the whole cycle; else one
/// `Update` (a groups-only `Compact` cycle included, spec 5.23).
/// `kind`: `fg.kind` (spec 5.49), the `table_versions.kind`; `jobs`: jobs whose parts the
/// cycle took, in take order (`fg.jobs`; [] for other kinds); `tags`: jobs whose output tag
/// rides this manifest (spec 5.44); `appends`: new fragments, all their files; `op_files`: op
/// files of fragments, resolved to Lance ids at build; `rewrites` ride an `Update` only, never
/// a `Merge`; `deletes` are merged after the appends (a `drop_after` may name them);
/// `updates`: editable updates, re-appends, upserts, 1→N refresh; `new_fields`: fields the
/// head lacks (first cells of a new column, a struct's new child); `properties`: set by the
/// caller (`fg.ranges`, `fg.codes`, `fg.pending_from`, spec 5.49); `records`: the one copy of
/// this commit's call records and coverage rows (spec 5.50).
pub struct CommitBatch {
    pub table: String,
    pub kind: VersionKind,
    pub jobs: Vec<String>,
    pub tags: Vec<String>,
    pub appends: Vec<FileRef>,
    pub op_files: Vec<FileRef>,
    pub rewrites: Vec<RewriteGroup>,
    pub deletes: Vec<FragmentDeletes>,
    pub updates: Vec<UpdatePart>,
    pub new_fields: Vec<Field>,
    pub maintenance: Option<Maintenance>,
    pub properties: BTreeMap<String, String>,
    pub records: Records,
    /// Optional Arrow schemas for files written in this process, keyed by file path
    /// (relative to `data/`), so `to_data_file` can map struct field IDs without an S3 GET.
    pub file_schemas: HashMap<String, SchemaRef>,
    /// When set on a pure-append batch for a brand-new table, creates v1 directly with
    /// `appends` in one `Operation::Overwrite` manifest PUT instead of empty `declare` + `Update`.
    pub create_schema: Option<SchemaRef>,
}

impl CommitBatch {
    /// An empty batch of `table` with this kind and these jobs.
    pub fn new(table: &str, kind: VersionKind, jobs: Vec<String>) -> CommitBatch {
        let (tags, appends, op_files, rewrites, deletes, updates, new_fields) = Default::default();
        let (properties, records, file_schemas) = Default::default();
        CommitBatch {
            table: table.to_string(),
            kind,
            jobs,
            tags,
            appends,
            op_files,
            rewrites,
            deletes,
            updates,
            new_fields,
            maintenance: None,
            properties,
            records,
            file_schemas,
            create_schema: None,
        }
    }

    /// A batch holding only `m`, `jobs` empty, its kind from `m` (spec §5 `VersionKind`).
    pub fn maintenance(table: &str, m: Maintenance) -> CommitBatch {
        let kind = match &m {
            Maintenance::AddColumns(_) => VersionKind::Declare,
            Maintenance::Widen(_) => VersionKind::Widen,
            Maintenance::Records => VersionKind::Records,
            Maintenance::CreateIndex(_) | Maintenance::DropIndex(_) => VersionKind::Index,
            Maintenance::DropColumns(_) => VersionKind::Gc,
            Maintenance::RenameColumn { .. } => VersionKind::Edit,
            Maintenance::Overwrite(_) => VersionKind::Drop,
            Maintenance::Restore(_) => VersionKind::Restore,
            Maintenance::Move(_) => VersionKind::Move,
        };
        CommitBatch {
            maintenance: Some(m),
            ..CommitBatch::new(table, kind, Vec::new())
        }
    }

    /// True when the commit has a data step besides the manifest: deletion files, update
    /// rows, a widening's files or a records sidecar (spec 5.33: a commit with no data file
    /// is one request).
    pub fn has_data(&self) -> bool {
        !self.deletes.is_empty()
            || !self.updates.is_empty()
            || matches!(
                self.maintenance,
                Some(Maintenance::Widen(_)) | Some(Maintenance::Restore(_))
            )
            || records_json(&self.records).is_ok_and(|j| j.len() > SIDECAR_BYTES)
    }
}

pub struct UpdatePart {
    pub deletes: Vec<FragmentDeletes>,
    pub appends: Vec<FileRef>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Records {
    pub calls: Vec<CallRecord>,
    pub covered: Vec<Covered>,
}

/// Coordinator-made commits (spec §5); all go through the same per-table queue.
pub enum Maintenance {
    /// a `Merge` with no files: `declare` of typed columns
    AddColumns(Vec<Field>),
    /// one column to a wider type (spec 5.14): one `Merge`
    Widen(Widen),
    /// `calls_recent`: an `Append` of no fragments; the records are `batch.records.calls`
    Records,
    /// __fg_id_idx, hash_idx, btree, zone, cache deltas (spec 5.28, 5.31)
    CreateIndex(IndexDelta),
    /// a column left out of `index=` (spec 5.28)
    DropIndex(String),
    /// `del t[col]` once unused (gc, UD049) or input column drop
    DropColumns(Vec<String>),
    /// `t.rename(old, new)`: metadata-only Lance column rename (preserves field IDs).
    RenameColumn { old: String, new: String },
    /// `p.drop(table)`: empty latest version (spec 5.56)
    Overwrite(SchemaRef),
    /// spec 6.41: one Lance `Overwrite` naming version v's data files; a v fragment with a
    /// deletion file is first rewritten without its deleted rows (`compact::rewrite`).
    Restore(u64),
    /// spec 5.66: `store=` move as a queue item; no Lance transaction is committed.
    Move(Arc<Store>),
}

pub struct RewriteGroup {
    pub old: Vec<ReadFragment>,
    pub new: Vec<FileRef>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ReadFragment {
    pub id: u64,
    pub deletion_file: Option<u64>,
    pub files: Vec<String>,
}

pub struct Widen {
    pub column: String,
    pub to: arrow_schema::Field,
    pub files: Vec<(u64 /* fragment */, WireDataFile)>,
}

/// plan gap: `meta` is the full metadata Lance's `CreateIndex` needs (filled by the builder in
/// `tables/indexes.rs` and `cache/store.rs`), `removed` the segment uuids a full build or tier
/// merge replaces; the four planned fields do not rebuild them.
pub struct IndexDelta {
    pub index: String,
    pub segment: String,
    pub files: Vec<String>,
    pub fragments: Vec<u64>,
    pub meta: IndexMetadata,
    pub removed: Vec<String>,
}

/// `keep`: cluster only, deletion files and job-ref manifest copies are kept (spec 5.2).
pub struct Committer {
    tables: Arc<Tables>,
    keep: bool,
}

/// What a failed `commit_once` was (spec 6.13a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailKind {
    Conflict,
    Transient,
    Fatal,
}

struct Built {
    new: Vec<Fragment>,
    updated: Vec<Fragment>,
    removed: Vec<u64>,
    fields_modified: Vec<u32>,
}

/// Where a part's fragment ref points at build: a head fragment or a new one of this cycle.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Target {
    Old(u64),
    New(usize),
}

type Failed = (FailKind, Error);

impl Committer {
    pub fn new(tables: Arc<Tables>) -> Self {
        Committer {
            tables,
            keep: false,
        }
    }

    /// Cluster coordinator: deletion files and manifest copies are kept on disk, and
    /// `HeadsHandler` tracks every table's latest manifest in memory so commits skip LIST.
    pub fn keeping(self) -> Self {
        let store = self.tables.store();
        store.lance.trust_heads(store.cache.clone());
        Committer { keep: true, ..self }
    }

    /// Builds the transaction(s) of `batch` on the head and commits them (spec 5.11, 5.33).
    /// `writes` (the inline parts' PUTs) are armed on the `HeadsHandler`, which awaits them
    /// before the manifest PUT. When a batch both adds new fields AND removes whole fragments
    /// (or carries rewrites), schema addition commits as a `Merge` first so Lance 13's
    /// `merge_fragments_valid` never rejects the removed fragments, followed by the `Update`.
    /// Output tags are always PUT *after* the manifest commit succeeds using its real
    /// committed `manifest_size`; a tag PUT failure is logged without falsely failing the
    /// committed manifest. Conflict → re-validates rewrites and deletes against the fresh
    /// head once; transient → retried under `STORE`. Returns the committed version.
    pub async fn commit(
        &self,
        mut batch: CommitBatch,
        writes: Vec<JoinHandle<Result<()>>>,
    ) -> Result<u64> {
        let table = batch.table.clone();
        if let Some(Maintenance::Move(dest)) = &batch.maintenance {
            self.copy_table_blobs(&table, dest).await?;
            self.tables.copy_to(&table, dest).await?;
            let head = Tables::new(dest.clone()).head(&table).await?;
            self.tables.forget_head(&table);
            return Ok(head.version);
        }
        let store = self
            .tables
            .store_of(&table)?
            .unwrap_or_else(|| self.tables.store().clone());
        if self.keep {
            store.lance.trust_heads(store.cache.clone());
        }
        let base = table_rel(&store, &self.tables.uri(&table)?);
        let (mut writes, mut rebuilt) = (Some(writes), false);
        if let Some(create_schema) = batch.create_schema.take()
            && batch.maintenance.is_none()
            && batch.deletes.is_empty()
            && batch.updates.is_empty()
            && batch.op_files.is_empty()
            && batch.rewrites.is_empty()
        {
            let lance_schema = LanceSchema::try_from(create_schema.as_ref()).map_err(lance_err)?;
            let mut frags = Some(Vec::with_capacity(batch.appends.len()));
            for (i, f) in batch.appends.iter().enumerate() {
                let mut files = Vec::with_capacity(f.files.len());
                for w in &f.files {
                    match to_data_file_local(w, &lance_schema, &batch.file_schemas) {
                        Some(Ok(df)) => files.push(df),
                        Some(Err(e)) => return Err(self.fail(&table, &batch, e).await),
                        None => {
                            frags = None;
                            break;
                        }
                    }
                }
                let Some(out) = frags.as_mut() else {
                    break;
                };
                let mut frag = Fragment::new(i as u64);
                frag.files = files;
                frag.physical_rows = Some(f.rows as usize);
                out.push(frag);
            }
            if let Some(fragments) = frags {
                let sc = match sidecar(&store, &base, 1, &batch.records).await {
                    Ok(s) => s,
                    Err(e) => return Err(self.fail(&table, &batch, e).await),
                };
                let mut props: HashMap<String, String> =
                    batch.properties.clone().into_iter().collect();
                match fg_properties(batch.kind, &batch.jobs, &batch.records, sc.as_deref()) {
                    Ok(fg) => props.extend(fg),
                    Err(e) => return Err(self.fail(&table, &batch, e).await),
                }
                match (writes.take(), store.lance.heads()) {
                    (Some(w), Some(h)) => h.arm(store.path(&base).as_ref().trim_matches('/'), w),
                    (Some(w), None) => {
                        for j in w {
                            if let Err(e) = j
                                .await
                                .map_err(|e| Error::Storage(format!("armed write: {e}")))
                                .and_then(|r| r)
                            {
                                return Err(self.fail(&table, &batch, e).await);
                            }
                        }
                    }
                    (None, _) => {}
                }
                let keep = self.keep && !batch.jobs.is_empty();
                let started = Instant::now();
                let mut attempt = 0u32;
                let tag_fut = async {
                    futures::future::join_all(batch.tags.iter().map(|t| {
                        let table = &table;
                        async move { (t, self.tables.tag_put(table, t, 1, 0).await) }
                    }))
                    .await
                };
                let create_fut = async {
                    loop {
                        attempt += 1;
                        let res = match self
                            .tables
                            .create_dataset_raw(
                                &store,
                                &table,
                                lance_schema.clone(),
                                fragments.clone(),
                                Some(props.clone()),
                            )
                            .await
                        {
                            Ok(r) => r,
                            Err(e) => break Err((FailKind::Fatal, e)),
                        };
                        match res {
                            Ok(ds) => {
                                store.lance.hold(&ds).await;
                                match crate::tables::head_of(&store, ds).await {
                                    Ok(new) => {
                                        let path = new.dataset.manifest_location().path.clone();
                                        if keep
                                            && let Err(e) =
                                                store.cache.keep(path.as_ref(), &new.manifest)
                                        {
                                            tracing::warn!("keeping the manifest copy {path}: {e}");
                                        }
                                        break Ok(new);
                                    }
                                    Err(e) => break Err((FailKind::Fatal, e)),
                                }
                            }
                            Err(e) if crate::tables::is_create_conflict(&e) => {
                                break Err((FailKind::Conflict, lance_err(e)));
                            }
                            Err(e) if fail_kind(&e) == FailKind::Transient => {
                                let wait = Retry::STORE.delay(attempt);
                                if started.elapsed() + wait
                                    > Retry::STORE.deadline.unwrap_or(std::time::Duration::MAX)
                                {
                                    break Err((FailKind::Fatal, lance_err(e)));
                                }
                                tracing::warn!(attempt, "create manifest PUT failed, retrying: {e}");
                                tokio::time::sleep(wait).await;
                            }
                            Err(e) => break Err((FailKind::Fatal, lance_err(e))),
                        }
                    }
                };
                let (created, tag_results) = tokio::join!(create_fut, tag_fut);
                match created {
                    Ok(new) => {
                        let version = new.version;
                        self.tables.set_head(&table, new);
                        for (t, r) in tag_results {
                            if let Err(e) = r {
                                tracing::warn!(
                                    table,
                                    tag = %t,
                                    version,
                                    "output tag PUT failed beside manifest commit: {e}"
                                );
                            }
                        }
                        if version != 1 {
                            for t in &batch.tags {
                                let _ = self.tables.tag_move(&table, t, version).await;
                            }
                        }
                        return Ok(version);
                    }
                    Err((FailKind::Conflict, _)) => {
                        futures::future::join_all(
                            batch
                                .tags
                                .iter()
                                .map(|t| self.tables.tag_delete(&table, t)),
                        )
                        .await;
                        self.tables.forget_head(&table);
                    }
                    Err((_, e)) => {
                        futures::future::join_all(
                            batch
                                .tags
                                .iter()
                                .map(|t| self.tables.tag_delete(&table, t)),
                        )
                        .await;
                        return Err(self.fail(&table, &batch, e).await);
                    }
                }
            } else {
                let kind = self
                    .tables
                    .kind(&table)
                    .unwrap_or(crate::tables::TableKind::Output);
                let _ = self.tables.ensure(&table, kind, || create_schema).await?;
            }
        }
        let transient_started = Instant::now();
        let transient_deadline = Retry::STORE.deadline.unwrap_or(std::time::Duration::MAX);
        let mut transient_attempt = 0u32;
        loop {
            let mut head = match self.tables.head(&table).await {
                Ok(h) => h,
                Err(e) if matches!(e, Error::Transient { .. }) => {
                    transient_attempt += 1;
                    let wait = Retry::STORE.delay(transient_attempt);
                    if transient_started.elapsed() + wait > transient_deadline {
                        return Err(self.fail(&table, &batch, e).await);
                    }
                    tracing::warn!(table, attempt = transient_attempt, "commit head read failed, retrying: {e}");
                    self.tables.forget_head(&table);
                    tokio::time::sleep(wait).await;
                    continue;
                }
                Err(e) => return Err(self.fail(&table, &batch, e).await),
            };
            if rebuilt {
                // On conflict retry: drop rewrites whose inputs changed.
                batch
                    .rewrites
                    .retain(|g| Committer::group_still_valid(&head, g));
            }
            // Drop/clamp deletes targeting fragments already removed from `head` (e.g. an earlier
            // cycle removed a fragment that an async id_task probe had referenced).
            reconcile_deletes(&head, &mut batch);
            let (pre_merge, txn) = match self.build(&store, &head, &batch, &base).await {
                Ok(t) => t,
                Err(e) if matches!(e, Error::Transient { .. }) => {
                    transient_attempt += 1;
                    let wait = Retry::STORE.delay(transient_attempt);
                    if transient_started.elapsed() + wait > transient_deadline {
                        return Err(self.fail(&table, &batch, e).await);
                    }
                    tracing::warn!(table, attempt = transient_attempt, "commit build transient error, retrying: {e}");
                    self.tables.forget_head(&table);
                    tokio::time::sleep(wait).await;
                    continue;
                }
                Err(e) => return Err(self.fail(&table, &batch, e).await),
            };
            // If both new_fields AND removed fragments/rewrites are present, commit the
            // schema-only Merge first so Lance 13 never fails `merge_fragments_valid`.
            if let Some(schema_txn) = pre_merge {
                match self.commit_retrying(&store, &head, schema_txn, false).await {
                    Ok(mid) => {
                        self.tables.set_head(&table, mid.clone());
                        head = mid;
                    }
                    Err((FailKind::Conflict, _)) if !rebuilt => {
                        rebuilt = true;
                        self.tables.forget_head(&table);
                        continue;
                    }
                    Err((FailKind::Conflict, _)) => {
                        let e =
                            Error::Storage(format!("table {table} is written outside fieldgraph"));
                        return Err(self.fail(&table, &batch, e).await);
                    }
                    Err((_, e)) => return Err(self.fail(&table, &batch, e).await),
                }
            }
            let mut txn = txn;
            txn.read_version = head.version;
            match (writes.take(), store.lance.heads()) {
                (Some(w), Some(h)) => h.arm(store.path(&base).as_ref().trim_matches('/'), w),
                // No handler (an outside process): the writes land first.
                (Some(w), None) => {
                    for j in w {
                        if let Err(e) = j
                            .await
                            .map_err(|e| Error::Storage(format!("armed write: {e}")))
                            .and_then(|r| r)
                        {
                            return Err(self.fail(&table, &batch, e).await);
                        }
                    }
                }
                (None, _) => {}
            }
            let keep = self.keep && !batch.jobs.is_empty();
            let target_version = head.version + 1;
            let (commit_res, tag_results) = tokio::join!(
                self.commit_retrying(&store, &head, txn, keep),
                futures::future::join_all(batch.tags.iter().map(|t| {
                    let table = &table;
                    async move { (t, self.tables.tag_put(table, t, target_version, 0).await) }
                }))
            );
            match commit_res {
                Ok(new) => {
                    let version = new.version;
                    self.tables.set_head(&table, new);
                    for (t, r) in tag_results {
                        if let Err(e) = r {
                            tracing::warn!(
                                table,
                                tag = %t,
                                version,
                                "output tag PUT failed beside manifest commit: {e}"
                            );
                        }
                    }
                    if version != target_version {
                        for t in &batch.tags {
                            let _ = self.tables.tag_move(&table, t, version).await;
                        }
                    }
                    return Ok(version);
                }
                Err((FailKind::Conflict, _)) if !rebuilt => {
                    futures::future::join_all(
                        batch
                            .tags
                            .iter()
                            .map(|t| self.tables.tag_delete(&table, t)),
                    )
                    .await;
                    rebuilt = true;
                    self.tables.forget_head(&table);
                }
                Err((FailKind::Conflict, _)) => {
                    futures::future::join_all(
                        batch
                            .tags
                            .iter()
                            .map(|t| self.tables.tag_delete(&table, t)),
                    )
                    .await;
                    let e = Error::Storage(format!("table {table} is written outside fieldgraph"));
                    return Err(self.fail(&table, &batch, e).await);
                }
                Err((_, e)) => {
                    futures::future::join_all(
                        batch
                            .tags
                            .iter()
                            .map(|t| self.tables.tag_delete(&table, t)),
                    )
                    .await;
                    return Err(self.fail(&table, &batch, e).await);
                }
            }
        }
    }

    /// Copies all blobs referenced by `table`'s latest and tagged versions into `dest` and
    /// commits their `blobs.lance` rows into `dest`'s `blobs.lance` (spec 5.66).
    async fn copy_table_blobs(&self, table: &str, dest: &Arc<Store>) -> Result<()> {
        let head = match self.tables.head(table).await {
            Ok(h) => h,
            Err(Error::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let from_store = self
            .tables
            .store_of(table)?
            .unwrap_or_else(|| self.tables.store().clone());
        let mut keyset = crate::cache::keyset::KeySet::new(crate::cache::keyset::KEYSET_CAP);
        crate::blobs::blobs_of_dataset(&head.dataset, &mut keyset).await?;
        // Also collect blobs referenced by tagged versions of `table`.
        let rel = self.tables.rel(table);
        if let Ok(tags) = from_store
            .list(&from_store.path(&format!("{rel}/_refs/tags")))
            .await
        {
            let mut tagged_versions: BTreeSet<u64> = BTreeSet::new();
            for t in tags {
                if let Some(name) = t.location.filename().and_then(|n| n.strip_suffix(".json"))
                    && let Ok(Some(v)) = self.tables.tag_version(table, name).await
                    && v != head.version
                {
                    tagged_versions.insert(v);
                }
            }
            for v in tagged_versions {
                if let Ok(ds) = self.tables.at(table, v, 0).await {
                    crate::blobs::blobs_of_dataset(&ds, &mut keyset).await?;
                }
            }
        }
        let mut sorted = keyset.into_sorted()?;
        let mut hashes = Vec::new();
        while let Some(k) = sorted.next_key()? {
            hashes.push(k);
        }
        if hashes.is_empty() {
            return Ok(());
        }
        let from_tables = Tables::new(from_store.clone());
        let to_tables = Arc::new(Tables::new(dest.clone()));
        let from_blobs = crate::blobs::Blobs::new(from_store.clone(), None);
        if let Ok(bh) = from_tables.head("blobs.lance").await {
            let unindexed =
                crate::tables::read::unindexed_fragments(&bh.dataset, "hash_idx").await?;
            let ch = fg_protocol::CacheHead {
                version: bh.version,
                manifest_size: bh.manifest.len() as u64,
                unindexed,
                tail: Vec::new(),
                manifest: None,
            };
            from_blobs.set_head(&ch, &fg_protocol::Body::empty())?;
        }
        let to_blobs = crate::blobs::Blobs::new(dest.clone(), None);
        let to_hashes = if let Ok(bh) = to_tables.head("blobs.lance").await {
            let unindexed =
                crate::tables::read::unindexed_fragments(&bh.dataset, "hash_idx").await?;
            let ch = fg_protocol::CacheHead {
                version: bh.version,
                manifest_size: bh.manifest.len() as u64,
                unindexed,
                tail: Vec::new(),
                manifest: None,
            };
            to_blobs.set_head(&ch, &fg_protocol::Body::empty())?;
            let known = to_blobs.known(&hashes).await?;
            hashes
                .into_iter()
                .zip(known)
                .filter_map(|(h, k)| (!k).then_some(h))
                .collect::<Vec<_>>()
        } else {
            hashes
        };
        if let Some(batch) = from_blobs.copy_into(&to_blobs, &to_hashes).await? {
            let schema = crate::blobs::blobs_schema();
            let _ = to_tables
                .declare("blobs.lance", schema.clone(), crate::tables::TableKind::Blobs)
                .await?;
            let (file, _) = crate::tables::write::write_fragment(
                dest,
                "blobs.lance",
                &schema,
                FragmentRef::Id(0),
                batch,
            )
            .await?;
            let mut cb = CommitBatch::new("blobs.lance", VersionKind::Move, Vec::new());
            cb.appends.push(file);
            Box::pin(Committer::new(to_tables).commit(cb, Vec::new())).await?;
        }
        Ok(())
    }

    /// (generation, n) → Lance id from the head's base-file names (spec 6.8).
    pub fn job_refs(head: &Head) -> HashMap<(u64, u32), u64> {
        let frags = head.dataset.manifest().fragments.iter();
        frags
            .filter_map(|f| Some((parse_job_file(&f.files.first()?.path)?, f.id)))
            .collect()
    }

    /// True when every old fragment of `g` is in `head` exactly as read (spec 5.24).
    pub fn group_still_valid(head: &Head, g: &RewriteGroup) -> bool {
        let manifest = head.dataset.manifest();
        g.old.iter().all(|r| {
            manifest
                .fragments
                .iter()
                .find(|f| f.id == r.id)
                .is_some_and(|f| {
                    f.deletion_file.as_ref().map(|d| d.id) == r.deletion_file
                        && f.files
                            .iter()
                            .map(|d| d.path.as_str())
                            .eq(r.files.iter().map(String::as_str))
                })
        })
    }

    /// A failed cycle: the in-memory head goes; output tags of this cycle are deleted
    /// (spec 6.13a; none were written yet in this order, the deletes are idempotent). Returns `e`.
    async fn fail(&self, table: &str, batch: &CommitBatch, e: Error) -> Error {
        self.tables.forget_head(table);
        for t in &batch.tags {
            if let Err(e) = self.tables.tag_delete(table, t).await {
                tracing::warn!(table, tag = %t, "deleting the tag of a failed cycle: {e}");
            }
        }
        e
    }

    /// The transaction(s) of `batch` on `head`, with its data step (deletion files, sidecar).
    /// Returns `(Some(schema_merge_txn), update_txn)` only when a data batch both adds
    /// `new_fields` AND removes whole fragments (or carries `rewrites`), since Lance 13
    /// forbids `Operation::Merge` from removing existing fragments.
    async fn build(
        &self,
        store: &Store,
        head: &Head,
        batch: &CommitBatch,
        base: &str,
    ) -> Result<(Option<Transaction>, Transaction)> {
        let mut pre_merge = None;
        let (operation, sidecar) = match &batch.maintenance {
            Some(m) => {
                // Lance 13 `validate_merge` checks `DataFile.fields.contains(&parent_id)` when
                // remapping an existing field name to a new field id, but v2.2 `DataFile.fields`
                // stores leaf field ids only. When widening into a nested type (Struct/List/Map),
                // drop the old column via a metadata-only `Project` first so the `Merge` adds the
                // nested field cleanly without remapping an existing path.
                let nested_widen_drop = match m {
                    Maintenance::Widen(w) => {
                        let lance_schema = head.dataset.schema();
                        let is_nested = lance_core::datatypes::Field::try_from(&w.to)
                            .map(|f| !f.children.is_empty())
                            .unwrap_or(false);
                        if is_nested && lance_schema.field(&w.column).is_some() {
                            let keep: Vec<&str> = lance_schema
                                .fields
                                .iter()
                                .map(|f| f.name.as_str())
                                .filter(|n| *n != w.column)
                                .collect();
                            let projected = lance_schema.project(&keep).map_err(lance_err)?;
                            let mut p = HashMap::new();
                            p.insert(
                                "fg.kind".to_string(),
                                VersionKind::Widen.as_str().to_string(),
                            );
                            p.insert("fg.jobs".to_string(), "[]".to_string());
                            Some(Transaction {
                                read_version: head.version,
                                uuid: new_uuid(),
                                operation: Operation::Project {
                                    schema: projected,
                                    preserves_nullability: true,
                                },
                                tag: None,
                                transaction_properties: Some(Arc::new(p)),
                            })
                        } else {
                            None
                        }
                    }
                    _ => None,
                };
                let version = head.version + if nested_widen_drop.is_some() { 2 } else { 1 };
                pre_merge = nested_widen_drop;
                tokio::try_join!(
                    self.maintenance_txn(store, head, m, &batch.table),
                    sidecar(store, base, version, &batch.records)
                )?
            }
            None => {
                let schema = with_new_fields(
                    head.dataset.schema(),
                    head.dataset.manifest().max_field_id(),
                    &batch.new_fields,
                )?;
                let built = self.post_images(store, head, batch, &schema).await?;
                let split_merge = !batch.new_fields.is_empty()
                    && (!built.removed.is_empty() || !batch.rewrites.is_empty());
                let final_version = head.version + if split_merge { 2 } else { 1 };
                let sc = sidecar(store, base, final_version, &batch.records).await?;
                if split_merge {
                    let mut p = HashMap::new();
                    p.insert("fg.kind".to_string(), VersionKind::Declare.as_str().to_string());
                    p.insert("fg.jobs".to_string(), "[]".to_string());
                    pre_merge = Some(Transaction {
                        read_version: head.version,
                        uuid: new_uuid(),
                        operation: Operation::Merge {
                            fragments: head.dataset.manifest().fragments.as_ref().clone(),
                            schema: schema.clone(),
                            preserves_nullability: true,
                        },
                        tag: None,
                        transaction_properties: Some(Arc::new(p)),
                    });
                    (update_op(built), sc)
                } else {
                    (transaction(head, batch, built, schema), sc)
                }
            }
        };
        let mut props: HashMap<String, String> = batch.properties.clone().into_iter().collect();
        props.extend(fg_properties(
            batch.kind,
            &batch.jobs,
            &batch.records,
            sidecar.as_deref(),
        )?);
        let transaction_properties = Some(Arc::new(props));
        let txn = Transaction {
            read_version: head.version,
            uuid: new_uuid(),
            operation,
            tag: None,
            transaction_properties,
        };
        Ok((pre_merge, txn))
    }

    /// One post-image per touched fragment (spec 5.34): new fragments get ids from
    /// max(`max_fragment_id`) + 1 in take order; op files added, replaced fields tombstoned
    /// (−2); deletion files the union of the old vector and the new offsets.
    /// plan gap: async (it PUTs the deletion files) and takes the cycle's schema.
    async fn post_images(
        &self,
        store: &Store,
        head: &Head,
        batch: &CommitBatch,
        schema: &LanceSchema,
    ) -> Result<Built> {
        let manifest = head.dataset.manifest();
        let old: HashMap<u64, &Fragment> = manifest.fragments.iter().map(|f| (f.id, f)).collect();
        // New fragments: appends first (a later part may name them), then update rows,
        // then the rewrite groups' new fragments.
        let mut adds: Vec<&FileRef> = batch.appends.iter().collect();
        adds.extend(batch.updates.iter().flat_map(|u| u.appends.iter()));
        adds.extend(batch.rewrites.iter().flat_map(|g| g.new.iter()));
        let first = next_fragment_id(head);
        let mut new = Vec::with_capacity(adds.len());
        for (i, f) in adds.iter().enumerate() {
            new.push(new_fragment(&head.dataset, f, first + i as u64, schema, &batch.file_schemas).await?);
        }
        let job_new: HashMap<(u64, u32), usize> = adds
            .iter()
            .enumerate()
            .filter_map(|(i, f)| match f.fragment {
                FragmentRef::Job { generation, n } => Some(((generation, n), i)),
                _ => Some((parse_job_file(&f.files.first()?.path)?, i)),
            })
            .collect();
        let refs = Committer::job_refs(head);
        let table = &batch.table;
        let resolve = |r: &FragmentRef| -> Result<Target> {
            match r {
                FragmentRef::Id(id) if old.contains_key(id) => Ok(Target::Old(*id)),
                FragmentRef::Id(id) => Err(Error::Storage(format!(
                    "fragment {id} of {table} is not in the head"
                ))),
                FragmentRef::Job { generation: g, n } => match job_new.get(&(*g, *n)) {
                    Some(i) => Ok(Target::New(*i)),
                    None => refs
                        .get(&(*g, *n))
                        .map(|id| Target::Old(*id))
                        .ok_or_else(|| {
                            Error::Storage(format!("fragment g{g}-n{n} of {table} is unknown"))
                        }),
                },
            }
        };
        let mut touched: BTreeMap<u64, Fragment> = BTreeMap::new();
        let mut fields_modified: BTreeSet<u32> = BTreeSet::new();
        // Op files: one (fragment, op) file each; the fields it holds leave older files.
        for f in &batch.op_files {
            let t = resolve(&f.fragment)?;
            for w in &f.files {
                let df = to_data_file(&head.dataset, w, schema, &batch.file_schemas).await?;
                let ids: HashSet<i32> = df.fields.iter().copied().filter(|i| *i >= 0).collect();
                fields_modified.extend(ids.iter().map(|i| *i as u32));
                let frag = target(t, &mut touched, &old, &mut new);
                tombstone(frag, &ids);
                frag.files.push(df);
            }
        }
        // Deletes, in receive order: the batch's, then each update's.
        let mut dels: HashMap<Target, Vec<u32>> = HashMap::new();
        for d in batch
            .deletes
            .iter()
            .chain(batch.updates.iter().flat_map(|u| u.deletes.iter()))
        {
            dels.entry(resolve(&d.fragment)?)
                .or_default()
                .extend(&d.offsets);
        }
        let mut removed: Vec<u64> = batch
            .rewrites
            .iter()
            .flat_map(|g| g.old.iter().map(|r| r.id))
            .collect();
        let jobs = dels.into_iter().map(|(t, offsets)| {
            let frag = match t {
                Target::Old(id) => touched
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| old[&id].clone()),
                Target::New(i) => new[i].clone(),
            };
            async move {
                Ok::<_, Error>((
                    t,
                    write_deletions(store, table, &frag, &offsets, self.keep).await?,
                ))
            }
        });
        let written = futures::future::try_join_all(jobs).await?;
        let mut gone_new: HashSet<usize> = HashSet::new();
        for (t, df) in written {
            let frag = target(t, &mut touched, &old, &mut new);
            let all = frag
                .physical_rows
                .is_some_and(|n| df.num_deleted_rows.is_some_and(|d| d >= n));
            frag.deletion_file = Some(df);
            match t {
                Target::Old(id) if all => {
                    touched.remove(&id);
                    removed.push(id);
                }
                Target::New(i) if all => {
                    gone_new.insert(i);
                }
                _ => {}
            }
        }
        let new = new
            .into_iter()
            .enumerate()
            .filter(|(i, _)| !gone_new.contains(i))
            .map(|(_, f)| f)
            .collect();
        removed.sort_unstable();
        removed.dedup();
        let updated = touched
            .into_values()
            .filter(|f| !removed.contains(&f.id))
            .collect();
        Ok(Built {
            new,
            updated,
            removed,
            fields_modified: fields_modified.into_iter().collect(),
        })
    }

    /// The transaction of a maintenance item (spec 5.33, 6.41). `Restore` reads v's
    /// manifest and rewrites v's fragments that have a deletion file first.
    async fn maintenance_txn(
        &self,
        store: &Store,
        head: &Head,
        m: &Maintenance,
        table: &str,
    ) -> Result<Operation> {
        let manifest = head.dataset.manifest();
        let lance_schema = head.dataset.schema();
        Ok(match m {
            Maintenance::AddColumns(fields) => Operation::Merge {
                fragments: manifest.fragments.as_ref().clone(),
                schema: with_new_fields(lance_schema, manifest.max_field_id(), fields)?,
                preserves_nullability: true,
            },
            Maintenance::Widen(w) => {
                let mut schema = lance_schema.clone();
                let missing =
                    || Error::Storage(format!("widen: {table} has no column {}", w.column));
                let at = schema
                    .fields
                    .iter()
                    .position(|f| f.name == w.column)
                    .ok_or_else(missing)?;
                let mut old_ids = Vec::new();
                field_ids(&schema.fields[at], &mut old_ids);
                let mut field = lance_core::datatypes::Field::try_from(&w.to).map_err(lance_err)?;
                let mut seed = schema
                    .max_field_id()
                    .unwrap_or(-1)
                    .max(manifest.max_field_id())
                    + 1;
                field.set_id(-1, &mut seed);
                schema.fields[at] = field;
                let gone: HashSet<i32> = old_ids.into_iter().collect();
                let mut fragments = Vec::with_capacity(manifest.fragments.len());
                let no_schemas = HashMap::new();
                for f in manifest.fragments.iter() {
                    let mut f = f.clone();
                    tombstone(&mut f, &gone);
                    for (_, wire) in w.files.iter().filter(|(id, _)| *id == f.id) {
                        f.files
                            .push(to_data_file(&head.dataset, wire, &schema, &no_schemas).await?);
                    }
                    fragments.push(f);
                }
                Operation::Merge {
                    fragments,
                    schema,
                    preserves_nullability: false,
                }
            }
            Maintenance::Records => Operation::Append {
                fragments: Vec::new(),
            },
            Maintenance::CreateIndex(d) => {
                let have = head.dataset.load_indices().await.map_err(lance_err)?;
                let removed_indices = have
                    .iter()
                    .filter(|i| d.removed.contains(&i.uuid.to_string()))
                    .cloned()
                    .collect();
                Operation::CreateIndex {
                    new_indices: vec![d.meta.clone()],
                    removed_indices,
                }
            }
            Maintenance::DropIndex(name) => {
                let have = head.dataset.load_indices().await.map_err(lance_err)?;
                let removed: Vec<IndexMetadata> =
                    have.iter().filter(|i| &i.name == name).cloned().collect();
                if removed.is_empty() {
                    return Err(Error::NotFound(format!("index {name} of {table}")));
                }
                Operation::CreateIndex {
                    new_indices: Vec::new(),
                    removed_indices: removed,
                }
            }
            Maintenance::DropColumns(cols) => {
                let keep: Vec<&str> = lance_schema
                    .fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .filter(|n| !cols.iter().any(|c| c == n))
                    .collect();
                Operation::Project {
                    schema: lance_schema.project(&keep).map_err(lance_err)?,
                    preserves_nullability: true,
                }
            }
            Maintenance::RenameColumn { old, new } => {
                let mut schema = lance_schema.clone();
                let old_key = internal_key_column(old);
                let new_key = internal_key_column(new);
                let old_rec = internal_recipe_column(old);
                let new_rec = internal_recipe_column(new);
                for f in &mut schema.fields {
                    if f.name == *old {
                        f.name = new.clone();
                    } else if f.name == old_key {
                        f.name = new_key.clone();
                    } else if f.name == old_rec {
                        f.name = new_rec.clone();
                    }
                }
                Operation::Project {
                    schema,
                    preserves_nullability: true,
                }
            }
            Maintenance::Overwrite(schema) => {
                let schema = LanceSchema::try_from(schema.as_ref()).map_err(lance_err)?;
                Operation::Overwrite {
                    fragments: Vec::new(),
                    schema,
                    config_upsert_values: None,
                    initial_bases: None,
                }
            }
            Maintenance::Restore(v) => {
                let found = self
                    .tables
                    .versions(table)
                    .await?
                    .into_iter()
                    .find(|i| i.version == *v);
                let size = found
                    .map(|i| i.manifest_size)
                    .ok_or_else(|| Error::VersionGone(format!("version {v} of {table}")))?;
                let vds = self.tables.at(table, *v, size).await?;
                let mut next = next_fragment_id(head);
                let mut fragments = Vec::new();
                for f in vds.manifest().fragments.iter() {
                    if f.deletion_file.is_none() {
                        fragments.push(Fragment {
                            id: next,
                            ..f.clone()
                        });
                        next += 1;
                        continue;
                    }
                    let out_rows = vec![f.num_rows().unwrap_or(0) as u64];
                    let p = crate::tables::compact::Planned {
                        ds: vds.clone(),
                        old: vec![f.clone()],
                        out_rows,
                        op_files_only: false,
                    };
                    let no_schemas = HashMap::new();
                    for file in &crate::tables::compact::rewrite(store, table, p).await?.new {
                        fragments.push(new_fragment(&vds, file, next, vds.schema(), &no_schemas).await?);
                        next += 1;
                    }
                }
                Operation::Overwrite {
                    fragments,
                    schema: vds.schema().clone(),
                    config_upsert_values: None,
                    initial_bases: None,
                }
            }
            Maintenance::Move(_) => {
                return Err(Error::Storage("a move commits no Lance transaction".into()));
            }
        })
    }

    /// `commit_once`, again with the same transaction while the error is transient, within
    /// the `STORE` deadline (spec 6.13a).
    async fn commit_retrying(
        &self,
        store: &Store,
        head: &Head,
        txn: Transaction,
        keep: bool,
    ) -> std::result::Result<Head, Failed> {
        let started = Instant::now();
        for attempt in 1u32.. {
            match self.commit_once(store, head, txn.clone(), keep).await {
                Err((FailKind::Transient, e)) => {
                    let wait = Retry::STORE.delay(attempt);
                    if started.elapsed() + wait
                        > Retry::STORE.deadline.unwrap_or(std::time::Duration::MAX)
                    {
                        return Err((FailKind::Fatal, e));
                    }
                    tracing::warn!(attempt, "manifest PUT failed, retrying: {e}");
                    tokio::time::sleep(wait).await;
                }
                r => return r,
            }
        }
        unreachable!("the attempt counter does not run out")
    }

    /// `CommitBuilder` on the head dataset with auto cleanup off; the head from the manifest
    /// Lance returned (spec 5.35). With `keep`, the manifest is kept as the job-ref copy.
    /// plan gap: returns the failure kind beside the error, so `commit` can sort it.
    async fn commit_once(
        &self,
        store: &Store,
        head: &Head,
        txn: Transaction,
        keep: bool,
    ) -> std::result::Result<Head, Failed> {
        let schema_changed = matches!(
            txn.operation,
            Operation::Merge { .. } | Operation::Overwrite { .. } | Operation::Project { .. }
        );
        let builder = CommitBuilder::new(Arc::new(head.dataset.clone()))
            .with_skip_auto_cleanup(true)
            .with_max_retries(0);
        let ds = builder
            .execute(txn)
            .await
            .map_err(|e| (fail_kind(&e), lance_err(e)))?;
        // The manifest is already committed on object storage; retry transient reads of the new
        // head here so we never fail or double-execute an already-committed transaction.
        let started = Instant::now();
        let deadline = Retry::STORE.deadline.unwrap_or(std::time::Duration::MAX);
        let mut attempt = 0u32;
        let new = loop {
            attempt += 1;
            match new_head(store, ds.clone(), head, schema_changed).await {
                Ok(h) => break h,
                Err(e) if matches!(e, Error::Transient { .. }) => {
                    let wait = Retry::STORE.delay(attempt);
                    if started.elapsed() + wait > deadline {
                        return Err((FailKind::Fatal, e));
                    }
                    tracing::warn!(attempt, "committed manifest read failed, retrying: {e}");
                    tokio::time::sleep(wait).await;
                }
                Err(e) => return Err((FailKind::Fatal, e)),
            }
        };
        let path = new.dataset.manifest_location().path.clone();
        if keep && let Err(e) = store.cache.keep(path.as_ref(), &new.manifest) {
            tracing::warn!("keeping the manifest copy {path}: {e}");
        }
        Ok(new)
    }
}

/// The fragment a target names, a head fragment copied into `touched` on first change.
fn target<'a>(
    t: Target,
    touched: &'a mut BTreeMap<u64, Fragment>,
    old: &HashMap<u64, &Fragment>,
    new: &'a mut [Fragment],
) -> &'a mut Fragment {
    match t {
        Target::Old(id) => touched.entry(id).or_insert_with(|| old[&id].clone()),
        Target::New(i) => &mut new[i],
    }
}

/// spec 5.59: at take, a `blobs.lance` cycle keeps the first row of each hash and drops later
/// rows repeating it (across the cycle's parts, by the `hash` column).
/// plan gap: `pub` (the signature is private), so the coordinator's take can call it.
pub fn dedup_blob_rows(parts: &mut [TakenPart]) -> Result<()> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    for p in parts.iter_mut() {
        let Some(b) = &p.inline else { continue };
        let Some(col) = b.column_by_name("hash") else {
            continue;
        };
        let hashes = col.as_fixed_size_binary();
        let keep: BooleanArray = (0..b.num_rows())
            .map(|i| Some(hashes.is_null(i) || seen.insert(hashes.value(i).to_vec())))
            .collect();
        if keep.true_count() < b.num_rows() {
            p.inline = Some(arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)?);
        }
    }
    Ok(())
}

/// On conflict retry: drops deletes referencing fragments no longer present in `head` and
/// clamps offsets to each fragment's physical row count.
fn reconcile_deletes(head: &Head, batch: &mut CommitBatch) {
    let live: HashMap<u64, u32> = head
        .dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| (f.id, f.physical_rows.unwrap_or(0) as u32))
        .collect();
    let fix = |dels: &mut Vec<FragmentDeletes>| {
        dels.retain_mut(|d| match d.fragment {
            FragmentRef::Id(id) => match live.get(&id) {
                Some(&n) => {
                    d.offsets.retain(|&o| o < n);
                    !d.offsets.is_empty()
                }
                None => false,
            },
            FragmentRef::Job { .. } => true,
        });
    };
    fix(&mut batch.deletes);
    for u in &mut batch.updates {
        fix(&mut u.deletes);
    }
}

fn has_struct_descendant(f: &lance_core::datatypes::Field) -> bool {
    if f.name == "_cursor" || f.metadata.contains_key("fg.blob") {
        return false;
    }
    match f.data_type() {
        arrow_schema::DataType::Struct(_) => true,
        // Arrow Map wraps a fixed `{key, value}` entry struct that never has partial children.
        arrow_schema::DataType::Map(_, _) => f
            .children
            .iter()
            .flat_map(|entries| entries.children.iter())
            .any(has_struct_descendant),
        _ => f.children.iter().any(has_struct_descendant),
    }
}

/// Reads an unattached node-written data file using its own schema and rewrites it aligned to
/// `target` (used when a node-written cache file is narrower than the live head schema).
pub async fn recast_file(
    store: &Store,
    table: &str,
    head: &Head,
    file_ref: &FileRef,
    target: &arrow_schema::Schema,
) -> Result<FileRef> {
    use futures::{StreamExt, TryStreamExt};
    let Some(file) = file_ref.files.first() else {
        return Ok(file_ref.clone());
    };
    let ds = &head.dataset;
    let version = lance_file::version::ConcreteFileVersion::from_data_file_numbers(
        file.file_major_version,
        file.file_minor_version,
    )
    .unwrap_or(lance_file::version::ConcreteFileVersion::V2_2);
    let name = file.path.strip_prefix("data/").unwrap_or(&file.path);
    let full_path = ds.data_dir().clone().join(name);
    let mut file_schema =
        crate::tables::schema::read_file_schema(ds, &full_path, file.file_size_bytes).await?;
    file_schema.set_field_id(None);
    let (fields, column_indices) = lance_file::versions::data_file_columns(version, &file_schema);
    let mut frag = Fragment::new(u32::MAX as u64);
    frag.files = vec![DataFile::new(
        name.to_string(),
        fields,
        column_indices,
        version,
        NonZero::new(file.file_size_bytes),
        file.base_id,
    )];
    frag.physical_rows = Some(file_ref.rows as usize);
    let ff = lance::dataset::fragment::FileFragment::new(Arc::new(ds.clone()), frag);
    // Open with `file_schema` directly: `read_physical_slice` scans through `ds.manifest.schema`,
    // whose field IDs diverge from `file_schema.set_field_id(None)` after any column widen/drop.
    let reader = ff
        .open(
            &file_schema,
            lance::dataset::fragment::FragReadConfig::default(),
        )
        .await
        .map_err(lance_err)?;
    let parts: Vec<arrow::array::RecordBatch> = reader
        .read_all(16384)
        .await
        .map_err(lance_err)?
        .buffered(1)
        .try_collect()
        .await
        .map_err(lance_err)?;
    let arrow_schema = Arc::new(arrow_schema::Schema::from(&file_schema));
    let batch =
        arrow::compute::concat_batches(&arrow_schema, &parts).map_err(Error::storage)?;
    let (recast, _) =
        crate::tables::write::write_fragment(store, table, target, file_ref.fragment, batch)
            .await?;
    Ok(recast)
}

/// Maps a file's own `lance_core::datatypes::Field` tree onto the table schema's field IDs
/// recursively by name, keeping only children actually present in the file in file order.
fn map_field_ids(
    file_field: &lance_core::datatypes::Field,
    table_field: &lance_core::datatypes::Field,
) -> Result<lance_core::datatypes::Field> {
    let mut out = table_field.clone();
    if matches!(file_field.data_type(), arrow_schema::DataType::Struct(_)) {
        out.children = file_field
            .children
            .iter()
            .map(|fc| {
                let tc = table_field
                    .children
                    .iter()
                    .find(|c| c.name == fc.name)
                    .ok_or_else(|| {
                        Error::Storage(format!(
                            "struct field {}.{} is absent from table schema",
                            table_field.name, fc.name
                        ))
                    })?;
                map_field_ids(fc, tc)
            })
            .collect::<Result<Vec<_>>>()?;
    } else if !file_field.children.is_empty() && file_field.children.len() == table_field.children.len()
    {
        out.children = file_field
            .children
            .iter()
            .zip(&table_field.children)
            .map(|(fc, tc)| map_field_ids(fc, tc))
            .collect::<Result<Vec<_>>>()?;
    }
    Ok(out)
}

/// Pure in-memory `WireDataFile` → `DataFile` when no S3 schema read is needed; `None` if a
/// struct column is missing from `file_schemas` and needs `read_file_schema`.
fn to_data_file_local(
    f: &WireDataFile,
    schema: &LanceSchema,
    file_schemas: &HashMap<String, SchemaRef>,
) -> Option<Result<DataFile>> {
    let version = match lance_file::version::ConcreteFileVersion::from_data_file_numbers(
        f.file_major_version,
        f.file_minor_version,
    ) {
        Ok(v) => v,
        Err(e) => return Some(Err(lance_err(e))),
    };
    let path = f.path.strip_prefix("data/").unwrap_or(&f.path);
    if !f.fields.is_empty() && !f.column_indices.is_empty() {
        return Some(Ok(DataFile::new(
            path,
            f.fields.clone(),
            f.column_indices.clone(),
            version,
            NonZero::new(f.file_size_bytes),
            f.base_id,
        )));
    }
    let table_fields: Vec<lance_core::datatypes::Field> = match f
        .columns
        .iter()
        .map(|c| {
            schema.field(c).cloned().ok_or_else(|| {
                Error::Storage(format!(
                    "file {} names column {c}, which the table lacks",
                    f.path
                ))
            })
        })
        .collect::<Result<_>>()
    {
        Ok(tf) => tf,
        Err(e) => return Some(Err(e)),
    };
    let mapped_fields = if table_fields.iter().any(has_struct_descendant) {
        let known = file_schemas.get(path)?;
        if f.columns.is_empty() {
            return None;
        }
        let actual = LanceSchema::try_from(known.as_ref()).ok()?;
        if !f.columns.iter().all(|c| actual.field(c).is_some()) {
            return None;
        }
        match f
            .columns
            .iter()
            .map(|c| {
                let ff = actual.field(c).expect("checked");
                let tf = schema.field(c).ok_or_else(|| {
                    Error::Storage(format!(
                        "file {} holds column {c}, which the table lacks",
                        f.path
                    ))
                })?;
                map_field_ids(ff, tf)
            })
            .collect::<Result<Vec<_>>>()
        {
            Ok(mf) => mf,
            Err(e) => return Some(Err(e)),
        }
    } else {
        table_fields
    };
    let file_schema = LanceSchema {
        fields: mapped_fields,
        metadata: Default::default(),
    };
    let (ids, columns) = lance_file::versions::data_file_columns(version, &file_schema);
    Some(Ok(DataFile::new(
        path,
        ids,
        columns,
        version,
        NonZero::new(f.file_size_bytes),
        f.base_id,
    )))
}

/// A node file → Lance `DataFile` with ids by path (spec 5.11):
/// - If `f.fields` is already populated (e.g. reused committed base file in Rule 2), uses it verbatim.
/// - If no column in `f.columns` contains a struct, maps directly from `schema` with zero I/O.
/// - If any column has struct children, inspects the file's own schema so only children
///   actually present in the file (in file order) get mapped to `schema` field IDs.
async fn to_data_file(
    ds: &Dataset,
    f: &WireDataFile,
    schema: &LanceSchema,
    file_schemas: &HashMap<String, SchemaRef>,
) -> Result<DataFile> {
    if let Some(res) = to_data_file_local(f, schema, file_schemas) {
        return res;
    }
    let version = lance_file::version::ConcreteFileVersion::from_data_file_numbers(
        f.file_major_version,
        f.file_minor_version,
    )
    .map_err(lance_err)?;
    // Lance names data files relative to `data/`.
    let path = f.path.strip_prefix("data/").unwrap_or(&f.path);
    let table_fields: Vec<lance_core::datatypes::Field> = f
        .columns
        .iter()
        .map(|c| {
            schema.field(c).cloned().ok_or_else(|| {
                Error::Storage(format!(
                    "file {} names column {c}, which the table lacks",
                    f.path
                ))
            })
        })
        .collect::<Result<_>>()?;
    let full_path = ds.data_dir().clone().join(path);
    let mapped_fields =
        match crate::tables::schema::read_file_schema(ds, &full_path, f.file_size_bytes).await {
            Ok(actual) => actual
                .fields
                .iter()
                .filter(|ff| f.columns.is_empty() || f.columns.contains(&ff.name))
                .map(|ff| {
                    let tf = schema.field(&ff.name).ok_or_else(|| {
                        Error::Storage(format!(
                            "file {} holds column {}, which the table lacks",
                            f.path, ff.name
                        ))
                    })?;
                    map_field_ids(ff, tf)
                })
                .collect::<Result<Vec<_>>>()?,
            Err(_) => table_fields,
        };
    let file_schema = LanceSchema {
        fields: mapped_fields,
        metadata: Default::default(),
    };
    let (ids, columns) = lance_file::versions::data_file_columns(version, &file_schema);
    Ok(DataFile::new(
        path,
        ids,
        columns,
        version,
        NonZero::new(f.file_size_bytes),
        f.base_id,
    ))
}

/// A new fragment `id` of `f`'s files.
async fn new_fragment(
    ds: &Dataset,
    f: &FileRef,
    id: u64,
    schema: &LanceSchema,
    file_schemas: &HashMap<String, SchemaRef>,
) -> Result<Fragment> {
    let mut frag = Fragment::new(id);
    let mut files = Vec::with_capacity(f.files.len());
    for w in &f.files {
        files.push(to_data_file(ds, w, schema, file_schemas).await?);
    }
    frag.files = files;
    frag.physical_rows = Some(f.rows as usize);
    Ok(frag)
}

fn next_fragment_id(head: &Head) -> u64 {
    let m = head.dataset.manifest();
    let by_frags = m.fragments.iter().map(|f| f.id + 1).max().unwrap_or(0);
    m.max_fragment_id
        .map(|x| x as u64 + 1)
        .unwrap_or(0)
        .max(by_frags)
}

/// The one transaction of a data cycle (spec 5.33): `Merge` when it adds fields (and removes
/// no existing fragments), else `Update`.
fn transaction(head: &Head, batch: &CommitBatch, frags: Built, schema: LanceSchema) -> Operation {
    if !batch.new_fields.is_empty() && frags.removed.is_empty() {
        let updated: HashMap<u64, Fragment> =
            frags.updated.into_iter().map(|f| (f.id, f)).collect();
        let mut fragments: Vec<Fragment> = head
            .dataset
            .manifest()
            .fragments
            .iter()
            .map(|f| updated.get(&f.id).cloned().unwrap_or_else(|| f.clone()))
            .collect();
        fragments.extend(frags.new);
        return Operation::Merge {
            fragments,
            schema,
            preserves_nullability: true,
        };
    }
    update_op(frags)
}

fn update_op(frags: Built) -> Operation {
    Operation::Update {
        removed_fragment_ids: frags.removed,
        updated_fragments: frags.updated,
        new_fragments: frags.new,
        fields_modified: frags.fields_modified,
        compacted_sstables: Vec::new(),
        fields_for_preserving_frag_bitmap: Vec::new(),
        update_mode: None,
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    }
}

/// The head schema with `fields` added: new top-level columns and new struct children get
/// ids after `max(schema.max_field_id(), manifest.max_field_id())` so dropped field IDs
/// are never reused (spec 5.11, 5.13).
fn with_new_fields(
    schema: &LanceSchema,
    manifest_max_field_id: i32,
    fields: &[Field],
) -> Result<LanceSchema> {
    if fields.is_empty() {
        return Ok(schema.clone());
    }
    let mut merged = schema
        .merge(&arrow_schema::Schema::new(fields.to_vec()))
        .map_err(lance_err)?;
    let seed = schema.max_field_id().unwrap_or(-1).max(manifest_max_field_id);
    merged.set_field_id((seed >= 0).then_some(seed));
    Ok(merged)
}

fn field_ids(f: &lance_core::datatypes::Field, out: &mut Vec<i32>) {
    out.push(f.id);
    f.children.iter().for_each(|c| field_ids(c, out));
}

/// Tombstones (−2) the fields `ids` in every file of `f` (spec 5.6, 5.14).
fn tombstone(f: &mut Fragment, ids: &HashSet<i32>) {
    for d in f
        .files
        .iter_mut()
        .filter(|d| d.fields.iter().any(|i| ids.contains(i)))
    {
        d.fields = d
            .fields
            .iter()
            .map(|i| if ids.contains(i) { -2 } else { *i })
            .collect();
    }
}

/// The new head from the dataset Lance returned (spec 5.35), through `tables::head_of`;
/// `schema_version` moves only when the schema changed.
/// plan gap: `Head.manifest` is read back through `Store::get_range` (a block-cache hit when
/// the manifest PUT was kept, else 1 GET).
async fn new_head(store: &Store, ds: Dataset, prev: &Head, schema_changed: bool) -> Result<Head> {
    let mut h = crate::tables::head_of(store, ds).await?;
    if !schema_changed {
        h.schema_version = prev.schema_version;
    }
    Ok(h)
}

/// The table directory relative to its store root (`tables/<t>.lance`, ...).
fn table_rel(store: &Store, uri: &str) -> String {
    uri.strip_prefix(store.root.as_str())
        .unwrap_or(uri)
        .trim_matches('/')
        .to_string()
}

fn json<T: Serialize + ?Sized>(v: &T) -> Result<String> {
    serde_json::to_string(v).map_err(Error::storage)
}

fn records_json(r: &Records) -> Result<String> {
    json(r)
}

/// Records past 16 KB → `_fg/records/<v>.json` (in the data step); returns the property
/// value, the sidecar's path under the table directory.
async fn sidecar(store: &Store, base: &str, version: u64, r: &Records) -> Result<Option<String>> {
    if r.calls.is_empty() && r.covered.is_empty() {
        return Ok(None);
    }
    let json = records_json(r)?;
    if json.len() <= SIDECAR_BYTES {
        return Ok(None);
    }
    let rel = format!("_fg/records/{version}.json");
    store
        .put(
            &store.path(&format!("{base}/{rel}")),
            Bytes::from(json),
            PutMode::Overwrite,
        )
        .await?;
    Ok(Some(rel))
}

/// `fg.kind`, `fg.jobs` (JSON array), `fg.calls`/`fg.covered` or `fg.records` (spec 5.49).
fn fg_properties(
    kind: VersionKind,
    jobs: &[String],
    r: &Records,
    sidecar: Option<&str>,
) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::from([
        ("fg.kind".to_string(), kind.as_str().to_string()),
        ("fg.jobs".to_string(), json(&jobs)?),
    ]);
    match sidecar {
        Some(path) => {
            out.insert("fg.records".to_string(), path.to_string());
        }
        None => {
            if !r.calls.is_empty() {
                out.insert("fg.calls".to_string(), json(&r.calls)?);
            }
            if !r.covered.is_empty() {
                out.insert("fg.covered".to_string(), json(&r.covered)?);
            }
        }
    }
    Ok(out)
}

/// The kind of a `commit_once` error (spec 6.13a): Lance's conflict variants; an I/O error
/// whose source chain holds a connection error or HTTP 429/503; else fatal (an armed write's
/// error is fatal: its pipe already retried it).
fn fail_kind(e: &lance::Error) -> FailKind {
    use lance::Error as L;
    match e {
        L::CommitConflict { .. }
        | L::RetryableCommitConflict { .. }
        | L::IncompatibleTransaction { .. }
        | L::TooMuchWriteContention { .. } => FailKind::Conflict,
        L::InvalidInput { .. } if e.to_string().contains("Fragment ids must be unique") => {
            FailKind::Conflict
        }
        L::Timeout { .. } => FailKind::Transient,
        L::IO { .. } | L::Wrapped { .. } if crate::layout::transient(e).is_some() => {
            FailKind::Transient
        }
        _ => FailKind::Fatal,
    }
}
