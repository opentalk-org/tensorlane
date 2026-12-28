//! Shares: chosen rows and columns written to `shared/<share_id>/` as a store of their own, so that its
//! readers need no access to anything else.
mod prefixed;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_select::filter::{filter, prep_null_mask_filter};
use futures_core::Stream;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_columns::{has_blob_descriptors, visible_bytes};
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::Schema;
use tl_objects::{ObjectRouter, Payload};
use tl_refs::{ObjectRefs, RefKeys};
use tl_run::{CommitId, StoreId};
use tl_storage::{KernelStorage, SlabConfig, SlabTier, Storage, StorageConfig};
use tl_types::{
    BlobExtent, BlobKey, BlobLocation, Commit, ReadSet, ShareSpec, TableRoot, TargetKey, VisibilityMask,
};
use uuid::Uuid;

use self::prefixed::Prefixed;
use crate::blobs::BlobRefs;
use crate::blocks::{Chunk, Uploads, pack_bytes, pack_chunks, split};
use crate::cbor::{decode_cbor, encode_cbor};
use crate::filter::Predicate;
use crate::manifest::entry::{Header, blob_extent, hex};
use crate::manifest::{Edits, Index, Manifest, put};
use crate::scan::{Unit, grouped};
use crate::store::TableStore;
use crate::walk::missing_commit;
use crate::write::{Append, WriteContext, add_block};
use crate::{CommitOutcome, ShareRequest};

const SCOPE: &str = "share";
pub(crate) const BRANCH: &str = "share";
const STORE_FILE: &str = "store.toml";
/// Source bytes held at a time.
const GROUP_BYTES: u64 = 64 << 20;
const GROUP_BLOCKS: usize = 256;
const BLOB_COPIES: usize = 4;

/// The chosen part of a table.
struct Choice<'a> {
    /// The producer's store, reading the source commit.
    source: TableStore,
    table: &'a TableRoot,
    schema: Schema,
    /// Shared columns, followed by those only the filter reads.
    columns: Vec<usize>,
    shared: usize,
    filter: Option<Predicate>,
}

pub(crate) fn share_prefix(share_id: &str) -> String {
    format!("shared/{share_id}/")
}

/// Body of `refs/shares/<share_id>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ShareRef {
    /// Reserves the ID while the share is being written.
    Staging,
    Active(ShareSpec),
}

fn taken(share_id: &str) -> tl_core::Error {
    invalid(format!("share {share_id} already exists or was revoked"))
}

impl TableStore {
    /// Write a share. Its ID is reserved first and never used twice, so that nothing of another share can
    /// end up below the same prefix.
    pub(crate) async fn share(&self, req: ShareRequest) -> Result<ShareSpec> {
        let share_id = &req.share_id;
        let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
        if share_id.is_empty() || !share_id.bytes().all(plain) {
            return Err(invalid(format!("invalid share ID {share_id:?}")));
        }
        let key = RefKeys::share(share_id);
        let state = self.refs.get(&key).await?;
        if let Some(ShareRef::Active(known)) = state.body.as_ref().map(|b| decode_cbor(b)).transpose()? {
            // A repeated request after a lost reply gets the share it made.
            let same = (&known.source_commit, &known.target, &known.columns, &known.filter_sql)
                == (&req.source_commit, &req.target, &req.columns, &req.filter_sql);
            return if same { Ok(known) } else { Err(taken(share_id)) };
        }
        let share = self.share_store(share_id)?;
        if state.token.is_some() || share.local().head(STORE_FILE).await?.is_some() {
            return Err(taken(share_id));
        }
        // A request that makes no sense fails before it takes the ID.
        let source = &req.source_commit;
        let commit = self.commit(0, source).await?.ok_or_else(|| missing_commit(source))?;
        let choice = self.choose(&req, &commit).await?;

        let staging = encode_cbor(&ShareRef::Staging)?;
        if !self.refs.cas(&key, None, Some(staging.clone().into())).await? {
            return Err(taken(share_id));
        }
        let reserved = self.refs.get(&key).await?;
        if reserved.body.as_deref() != Some(&staging[..]) {
            return Err(taken(share_id));
        }
        let written = async {
            let spec = choice.write(&share, &req, &commit).await?;
            let active = encode_cbor(&ShareRef::Active(spec.clone()))?;
            if self.refs.cas(&key, reserved.token.as_ref(), Some(active.into())).await? {
                Ok(spec)
            } else {
                Err(runtime(format!("share {share_id} was changed by someone else")))
            }
        };
        let written = written.await;
        if written.is_err() {
            // Give up the ID, so that collection takes what was written. If this fails too, the
            // reservation expires.
            let _ = self.refs.cas(&key, reserved.token.as_ref(), None).await;
        }
        written
    }

    /// Find the requested columns by the names they have in the source commit.
    async fn choose<'a>(&self, req: &ShareRequest, commit: &'a Commit) -> Result<Choice<'a>> {
        let table = commit.tables.get(&req.target);
        let table =
            table.ok_or_else(|| invalid(format!("commit {} does not have this table", req.source_commit)))?;
        let source = self.scoped(0, commit);
        let schema = source.table_schema(commit, &req.target, table).await?;
        let find = |name: &String| {
            let found = schema.iter().position(|field| field.name == *name);
            found.ok_or_else(|| invalid(format!("shared column {name} is not in the table")))
        };
        let mut columns: Vec<_> = if req.columns.is_empty() {
            (0..schema.len()).collect()
        } else {
            req.columns.iter().map(find).collect::<Result<_>>()?
        };
        let shared = columns.len();
        let filter = req.filter_sql.as_ref().map(|sql| Predicate::parse(sql, &schema)).transpose()?;
        let extra = filter.iter().flat_map(Predicate::columns).filter(|i| !columns.contains(i));
        let extra: Vec<_> = extra.collect();
        columns.extend(extra);
        Ok(Choice { source, table, schema, columns, shared, filter })
    }

    /// Declared columns of a table: those that its commit recorded, or for an older commit the ones given
    /// to this store, if the table can have them.
    async fn table_schema(&self, commit: &Commit, target: &TargetKey, table: &TableRoot) -> Result<Schema> {
        let recorded = commit.schemas.get(target);
        let schema = recorded.or_else(|| self.schemas.get(target));
        let schema = schema.ok_or_else(|| invalid("a share needs the declared columns of its table"))?;
        let columns: Vec<_> = (0..schema.len()).collect();
        if *table != TableRoot::default() && Manifest::open(table)?.columns() != columns {
            return Err(invalid("the declared columns are not those of the table"));
        }
        if recorded.is_none() {
            let units = self.units(table, &columns, 0..1, SlabTier::Bypass).await?;
            let first: Vec<_> = units.try_collect().await?;
            for (_, arrays) in self.load(first, SlabTier::Bypass).await? {
                for (field, array) in schema.iter().zip(&arrays) {
                    tl_columns::validate_values(&field.ty, array)?;
                }
            }
        }
        Ok(schema.clone())
    }

    /// The commit that a share shows, read through its own store.
    pub(crate) async fn share_head(&self) -> Result<(CommitId, Commit)> {
        let id = self.head(BRANCH).await?.0.head.ok_or_else(|| runtime("a share has no commit"))?;
        let commit = self.stored_commit(0, &id).await?.ok_or_else(|| missing_commit(&id))?;
        Ok((id, commit))
    }

    /// The store inside a share. It is written once and never read through the slab.
    pub(crate) fn share_store(&self, share_id: &str) -> Result<Self> {
        let objects = Arc::new(Prefixed { store: self.local().clone(), prefix: share_prefix(share_id) });
        let slab = SlabConfig {
            dir: std::env::temp_dir(),
            store_id: StoreId(share_id.to_owned()),
            max_bytes: 0,
            ring_files: 1,
            segment_bytes: 4 << 20,
        };
        let router = ObjectRouter::new(objects.clone());
        let storage = KernelStorage::open(router.clone(), StorageConfig { slab }, None)?;
        Ok(Self::new(storage, router, Arc::new(ObjectRefs::new(objects))))
    }
}

impl Choice<'_> {
    /// Fill the store of a share and publish its only commit.
    async fn write(&self, share: &TableStore, req: &ShareRequest, commit: &Commit) -> Result<ShareSpec> {
        let toml = format!("store_id = \"{}\"\nversion = 2\nblock_rows = 65536\n", Uuid::now_v7());
        if share.local().put_if_absent(STORE_FILE, toml.into()).await?.is_none() {
            return Err(taken(&req.share_id));
        }
        let root =
            if self.copyable().await? { self.copy(share).await? } else { self.materialize(share).await? };
        let created_ms = share.local().server_time_ms().await?;
        // Nothing of the source commit but the table goes along.
        let target = &req.target;
        let names = commit.names.iter().filter(|(_, named)| *named == target);
        let shared_commit = Commit {
            names: names.map(|(name, target)| (name.clone(), target.clone())).collect(),
            tables: [(target.clone(), root)].into(),
            schemas: [(target.clone(), self.shared_schema())].into(),
            created_ms,
            ..Commit::default()
        };
        let read_set = ReadSet { branch: BRANCH.into(), ..ReadSet::default() };
        match share.publish(BRANCH, None, &read_set, &shared_commit).await? {
            CommitOutcome::Published(share_commit) => Ok(ShareSpec {
                share_id: req.share_id.clone(),
                source_commit: req.source_commit.clone(),
                target: target.clone(),
                filter_sql: req.filter_sql.clone(),
                columns: req.columns.clone(),
                share_commit,
                created_ms,
            }),
            CommitOutcome::Conflict { .. } => Err(taken(&req.share_id)),
        }
    }

    fn shared_schema(&self) -> Schema {
        self.columns[..self.shared].iter().map(|&i| self.schema[i].clone()).collect()
    }

    async fn units(&self) -> Result<impl Stream<Item = Result<Unit>> + Send + 'static> {
        self.source.units(self.table, &self.columns, 0..u64::MAX, SlabTier::Bypass).await
    }

    /// Whether every chunk can be handed out as it is: local, whole and without references.
    async fn copyable(&self) -> Result<bool> {
        let manifest = Manifest::open(self.table)?;
        if self.filter.is_some() || self.columns.iter().any(|&i| manifest.contains(Index::Blobs(i))) {
            return Ok(false);
        }
        let mut units = std::pin::pin!(self.units().await?);
        while let Some(unit) = units.try_next().await? {
            let whole = unit.row.visibility == VisibilityMask::Dense && unit.row.overlays.is_empty();
            if !whole || unit.columns.iter().any(|chunk| chunk.origin_idx != 0) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn empty(&self) -> Edits {
        let columns = (0..self.shared).map(Index::Column);
        columns.chain([Index::Rows]).map(|index| (index, Vec::new())).collect()
    }

    /// Repack encoded chunks without decoding them.
    async fn copy(&self, share: &TableStore) -> Result<TableRoot> {
        let mut edits = self.empty();
        let mut header = Header { scope_id: SCOPE.into(), ..Header::default() };
        let mut groups = std::pin::pin!(grouped(self.units().await?, GROUP_BYTES, GROUP_BLOCKS));
        while let Some(units) = groups.try_next().await? {
            let chunks: Vec<_> = units.iter().flat_map(|unit| &unit.columns).collect();
            let extents: Vec<_> =
                chunks.iter().map(|c| c.extent(&self.source.origins)).collect::<Result<_>>()?;
            let bodies = self.source.storage.read_with_tier(&extents, SlabTier::Bypass).await?;
            let chunks = chunks.into_iter().zip(bodies).map(|(entry, data)| {
                ((), Chunk { data, hash: entry.blake3, col_id: entry.col_id, stats: entry.stats.clone() })
            });
            let mut uploads = Uploads::default();
            let placed = pack_chunks(share, SCOPE, chunks.collect(), &mut uploads)?;
            let mut placed = placed.into_iter().map(|((), entry)| entry);
            for unit in &units {
                let columns: Vec<_> = placed.by_ref().take(self.shared).collect();
                // Which code made the rows is not part of the share.
                add_block(&mut header, unit.row.rows, "", &columns, &mut edits)?;
            }
            uploads.finish().await?;
        }
        self.finish(share, header, edits).await
    }

    /// Write the visible rows that pass the filter, and their blobs.
    async fn materialize(&self, share: &TableStore) -> Result<TableRoot> {
        let mut edits = self.empty();
        let mut header = Header { scope_id: SCOPE.into(), ..Header::default() };
        let source = Manifest::open(self.table)?;
        let mut blobs: Map<usize, BlobRefs> = Map::new();
        let (mut ready, mut bytes) = (Vec::new(), 0);
        let mut groups = std::pin::pin!(grouped(self.units().await?, GROUP_BYTES, GROUP_BLOCKS));
        loop {
            let units = groups.try_next().await?;
            let ended = units.is_none();
            let units = units.into_iter().flatten().filter(|unit| {
                let stats = |i| self.columns.iter().position(|&c| c == i).map(|at| &unit.columns[at].stats);
                self.filter.as_ref().is_none_or(|filter| filter.may_match(&stats))
            });
            for (_, arrays) in self.source.load(units.collect(), SlabTier::Bypass).await? {
                let batch = self.pick(arrays)?;
                bytes += visible_bytes(&batch);
                ready.push(batch);
            }
            if bytes < GROUP_BYTES as usize && !ended {
                continue;
            }
            for (i, &column) in self.columns[..self.shared].iter().enumerate() {
                for batch in &ready {
                    if !has_blob_descriptors(batch.column(i).data_type()) {
                        continue;
                    }
                    let found =
                        self.source.lookup(&source, column, &BlobRefs::new(), batch.column(i)).await?;
                    let known = blobs.entry(i).or_default();
                    let new = found.into_iter().filter(|(key, _)| !known.contains_key(key)).collect();
                    known.extend(self.copy_blobs(share, new).await?);
                }
            }
            let blocks = split(std::mem::take(&mut ready))?;
            bytes = 0;
            let context = WriteContext { blobs: blobs.clone(), ..WriteContext::default() };
            let append = Append { schema: &self.shared_schema(), blocks, context: &context };
            let empty = Manifest::open(&TableRoot::default())?;
            let mut uploads = Uploads::default();
            share.append(&empty, &mut header, append, &mut edits, &mut uploads).await?;
            uploads.finish().await?;
            if ended {
                return self.finish(share, header, edits).await;
            }
        }
    }

    /// Keep the matching rows and drop the columns that only the filter needed.
    fn pick(&self, mut arrays: Vec<ArrayRef>) -> Result<RecordBatch> {
        if let Some(predicate) = &self.filter {
            let array = |column| {
                let at = self.columns.iter().position(|&i| i == column);
                at.map(|at| arrays[at].clone()).ok_or_else(|| runtime("a filter column was not read"))
            };
            let keep = predicate.evaluate(&array)?;
            // A comparison with null does not pass.
            let keep = if keep.null_count() > 0 { prep_null_mask_filter(&keep) } else { keep };
            arrays = arrays
                .iter()
                .map(|a| filter(a, &keep))
                .collect::<std::result::Result<_, _>>()
                .map_err(runtime)?;
        }
        let names = self.columns[..self.shared].iter().map(|&i| self.schema[i].name.as_str());
        RecordBatch::try_from_iter_with_nullable(names.zip(arrays).map(|(name, a)| (name, a, true)))
            .map_err(runtime)
    }

    async fn copy_blobs(&self, share: &TableStore, blobs: BlobRefs) -> Result<BlobRefs> {
        let origins = &self.source.origins;
        let packed = |blob: &BlobExtent| matches!(blob.location, BlobLocation::Packed { .. });
        let (medium, large): (Vec<_>, Vec<_>) = blobs.into_iter().partition(|(_, blob)| packed(blob));
        let mut copied = BlobRefs::new();
        // Up to 4 MiB each, so a group stays below 64 MiB.
        for group in medium.chunks(16) {
            let extents: Vec<_> =
                group.iter().map(|(key, blob)| blob_extent(key, blob, origins)).collect::<Result<_>>()?;
            let bodies = self.source.storage.read_with_tier(&extents, SlabTier::Bypass).await?;
            let bodies = bodies.into_iter().zip(group).map(|(data, (key, _))| (data, key.blake3)).collect();
            for ((key, _), (pack_id, place)) in group.iter().zip(pack_bytes(share, SCOPE, bodies).await?) {
                let location = BlobLocation::Packed { pack_id, offset: place.offset, len: place.len };
                copied.insert(*key, stored(location));
            }
        }
        let uploads: Vec<_> = large.into_iter().map(|(key, blob)| self.copy_blob(share, key, blob)).collect();
        copied.extend(stream::iter(uploads).buffer_unordered(BLOB_COPIES).try_collect::<Vec<_>>().await?);
        Ok(copied)
    }

    async fn copy_blob(
        &self,
        share: &TableStore,
        key: BlobKey,
        blob: BlobExtent,
    ) -> Result<(BlobKey, BlobExtent)> {
        let extent = blob_extent(&key, &blob, &self.source.origins)?;
        let object = format!("blobs/{SCOPE}/{}-{}.blob", hex(&key.blake3), key.gen_or_0);
        // The stream checks the content, and its error discards the upload.
        let stream = self.source.storage.read_stream(&extent, None).await?;
        share.local().put(&object, Payload::Stream { len: extent.len, stream }).await?;
        Ok((key, stored(BlobLocation::Standalone { key: object, len: extent.len })))
    }

    async fn finish(&self, share: &TableStore, header: Header, mut edits: Edits) -> Result<TableRoot> {
        edits.entry(Index::Rows).or_default().push(put(Vec::new(), &header)?);
        let rows = header.next_row_id;
        Manifest::open(&TableRoot::default())?.edit(share, edits).await?.seal(share, rows).await
    }
}

fn stored(location: BlobLocation) -> BlobExtent {
    BlobExtent { origin_idx: 0, scope_id: SCOPE.into(), location }
}
