//! Minimal `Storage` and `Tables` harness wiring kernel/mesh stubs for Step 2 walkthrough tests.
mod engine;
mod kernel;

use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use kernel::{MemMesh, MemObjects, MemRefs, StubPack};
use tl_core::{Error, Map, Result, digest, raw_hash};
use tl_graph::Field;
use tl_objects::{ByteStream, ObjectRouter, Objects, Payload};
use tl_refs::{RefKeys, RefState, Refs};
use tl_run::{Caller, CommitId, GcPolicy, StoreId};
use tl_storage::{PackWriter, PeerFetcher, Storage, TreeDiffStream, TreeEdit, TreeStream};
use tl_tables::{
    BatchStream, CommitOutcome, EditOp, OverlayRequest, ReuseHit, ReuseQuery, ScanRequest, ShareRequest,
    TableDiffSummary, Tables, WriteRequest,
};
use tl_types::{
    BlobGen, CasToken, Commit, Extent, GcMode, GcReport, OriginId, PackId, PagePtr, ReadSet, ShareSpec,
    TableRoot,
};

pub struct Harness {
    pub local_objects: Arc<MemObjects>,
    pub router: Mutex<ObjectRouter>,
    pub refs: Arc<MemRefs>,
    pub mesh: Arc<MemMesh>,
    pub(super) commits: Mutex<Map<CommitId, Commit>>,
    shares: Mutex<Map<String, ShareSpec>>,
    next_pack: Mutex<PackId>,
}

impl Harness {
    pub fn new(clock_ms: u64) -> Self {
        let local = MemObjects::with_clock(clock_ms);
        Self {
            router: Mutex::new(ObjectRouter::new(local.clone())),
            local_objects: local,
            refs: Arc::new(MemRefs::default()),
            mesh: MemMesh::new("peer-a"),
            commits: Mutex::new(Map::new()),
            shares: Mutex::new(Map::new()),
            next_pack: Mutex::new(1),
        }
    }

    pub fn caller() -> Caller {
        Caller::unlimited("tester", StoreId("store-1".into()))
    }
}

#[async_trait]
impl Storage for Harness {
    async fn read(&self, extents: &[Extent]) -> Result<Vec<Bytes>> {
        let peer_hits = self.mesh.fetch(extents).await?;
        let mut out = Vec::with_capacity(extents.len());
        for (ext, hit) in extents.iter().zip(peer_hits) {
            if let Some(b) = hit {
                out.push(b);
                continue;
            }
            let obj = self.router.lock().unwrap().get(ext.origin)?.clone();
            let range = ext.offset..ext.offset + ext.len;
            let mut got = obj.get_ranges(&ext.key, std::slice::from_ref(&range), None).await?;
            out.push(got.remove(0));
        }
        Ok(out)
    }
    async fn read_stream(&self, _: &Extent, _: Option<Range<u64>>) -> Result<ByteStream> {
        Err(Error::Runtime("unused".into()))
    }
    fn pack(&self, scope: &str) -> Box<dyn PackWriter> {
        let mut n = self.next_pack.lock().unwrap();
        let id = *n;
        *n += 1;
        Box::new(StubPack {
            id,
            scope: scope.into(),
            objects: self.local_objects.clone(),
            buf: Vec::new(),
            extents: Vec::new(),
        })
    }
    async fn put_blob(&self, scope: &str, generation: BlobGen, data: Payload) -> Result<Extent> {
        let bytes = match data {
            Payload::Bytes(b) => b,
            Payload::Stream { .. } => Bytes::new(),
        };
        let hash = raw_hash(&bytes);
        let key = format!("blobs/{scope}/{:02x}-{generation}.blob", hash[0]);
        let len = bytes.len() as u64;
        self.local_objects.put(&key, Payload::Bytes(bytes)).await?;
        Ok(Extent { origin: 0, key, offset: 0, len, hash })
    }
    async fn put_commit(&self, commit_hash: &str, cbor: Bytes) -> Result<CasToken> {
        self.local_objects.put(&format!("commits/{commit_hash}.cbor"), Payload::Bytes(cbor)).await
    }
    async fn get_commit(&self, origin: OriginId, commit_hash: &str) -> Result<Option<Bytes>> {
        let obj = self.router.lock().unwrap().get(origin)?.clone();
        let key = format!("commits/{commit_hash}.cbor");
        let Some(meta) = obj.head(&key).await? else { return Ok(None) };
        let range = 0..meta.len;
        Ok(obj.get_ranges(&key, std::slice::from_ref(&range), None).await?.into_iter().next())
    }
    async fn tree_get(&self, _: &PagePtr, _: &[u8]) -> Result<Option<Bytes>> {
        Ok(None)
    }
    fn tree_scan(&self, _: &PagePtr, _: Range<Vec<u8>>) -> TreeStream {
        unreachable!("unused in boundary walkthrough")
    }
    fn tree_diff(&self, _: Option<&PagePtr>, _: Option<&PagePtr>) -> TreeDiffStream {
        unreachable!("unused in boundary walkthrough")
    }
    async fn tree_update(&self, root: Option<&PagePtr>, _: &[TreeEdit]) -> Result<PagePtr> {
        Ok(PagePtr {
            origin_idx: 0,
            mpk_id: root.map_or(1, |p| p.mpk_id + 1),
            offset: 0,
            len: 64,
            page_hash: 42,
        })
    }
}

#[async_trait]
impl Tables for Harness {
    async fn resolve_head(&self, branch: &str) -> Result<(Option<CommitId>, RefState)> {
        let state = self.refs.get(&RefKeys::head(branch)).await?;
        let head = state.body.as_ref().map(|b| String::from_utf8_lossy(b).into_owned());
        Ok((head, state))
    }
    async fn read_commit(&self, _origin: OriginId, commit_id: &str) -> Result<Option<Commit>> {
        Ok(self.commits.lock().unwrap().get(commit_id).cloned())
    }
    async fn commit_cas(
        &self,
        branch: &str,
        expected: Option<&CasToken>,
        read_set: &ReadSet,
        commit: &Commit,
    ) -> Result<CommitOutcome> {
        let (head, _) = self.resolve_head(branch).await?;
        if read_set.expected_head != head {
            return Ok(CommitOutcome::Conflict { current_head: head });
        }
        let id = digest(
            "commit",
            [
                branch,
                commit.parent.as_deref().unwrap_or(""),
                commit.git.run_id.as_str(),
                &commit.created_ms.to_string(),
                &commit.tables.len().to_string(),
                &commit.keep_map.len().to_string(),
            ],
        );
        self.commits.lock().unwrap().insert(id.clone(), commit.clone());
        let ok = self.refs.cas(&RefKeys::head(branch), expected, Some(Bytes::from(id.clone()))).await?;
        Ok(if ok { CommitOutcome::Published(id) } else { CommitOutcome::Conflict { current_head: head } })
    }
    async fn scan(&self, _: ScanRequest) -> Result<BatchStream> {
        Err(Error::Runtime("unused".into()))
    }
    async fn write_table(&self, req: WriteRequest) -> Result<TableRoot> {
        let mut writer = self.pack(&req.scope);
        let bytes = Bytes::from_static(b"lance-v2.1-chunk");
        writer.push(bytes.clone(), raw_hash(&bytes))?;
        let out = writer.finish().await?;
        let ptr = self.tree_update(None, &[]).await?;
        Ok(TableRoot {
            row_tree_root: Some(ptr),
            col_tree_roots: Map::from([(0, ptr)]),
            rows: out.extents.len() as u64,
            ..TableRoot::default()
        })
    }
    async fn edit_table(&self, base: &TableRoot, _: &[Field], ops: &[EditOp]) -> Result<TableRoot> {
        let ptr = self.tree_update(base.row_tree_root.as_ref(), &[]).await?;
        Ok(TableRoot { row_tree_root: Some(ptr), rows: base.rows + ops.len() as u64, ..base.clone() })
    }
    async fn project(&self, table: &TableRoot, columns: &[usize]) -> Result<TableRoot> {
        let mut projected = table.clone();
        projected.col_tree_roots.retain(|idx, _| columns.contains(idx));
        Ok(projected)
    }
    async fn apply_overlay(&self, req: OverlayRequest) -> Result<TableRoot> {
        let ptr = self.tree_update(req.base.row_tree_root.as_ref(), &[]).await?;
        Ok(TableRoot {
            row_tree_root: Some(ptr),
            refresh_base_root: if req.keep_refresh_base { req.base.row_tree_root } else { None },
            ..req.base
        })
    }
    fn rollback_overlay(&self, table: &TableRoot) -> Result<TableRoot> {
        Ok(TableRoot { row_tree_root: table.refresh_base_root, refresh_base_root: None, ..table.clone() })
    }
    async fn diff_tables(&self, a: &TableRoot, b: &TableRoot) -> Result<TableDiffSummary> {
        Ok(TableDiffSummary {
            added_blocks: u64::from(a.row_tree_root != b.row_tree_root),
            ..Default::default()
        })
    }
    async fn probe_reuse(&self, query: &ReuseQuery) -> Result<Vec<Option<ReuseHit>>> {
        Ok(vec![None; query.input_hashes.len()])
    }
    async fn materialize_share(&self, req: ShareRequest) -> Result<ShareSpec> {
        let share_commit = digest("share", [req.share_id.as_str(), req.source_commit.as_str()]);
        self.local_objects
            .put(
                &format!("shared/{}/refs/heads/share", req.share_id),
                Payload::Bytes(Bytes::from(share_commit.clone())),
            )
            .await?;
        let spec = ShareSpec {
            share_id: req.share_id.clone(),
            source_commit: req.source_commit,
            target: req.target,
            filter_sql: req.filter_sql,
            columns: req.columns,
            share_commit,
            created_ms: self.local_objects.server_time_ms().await?,
        };
        self.shares.lock().unwrap().insert(req.share_id.clone(), spec.clone());
        self.refs
            .cas(&RefKeys::share(&req.share_id), None, Some(Bytes::from(spec.share_commit.clone())))
            .await?;
        Ok(spec)
    }
    async fn transfer_objects(&self, src: OriginId, dst: OriginId, _: &str) -> Result<u64> {
        let src_obj = self.router.lock().unwrap().get(src)?.clone();
        let dst_obj = self.router.lock().unwrap().get(dst)?.clone();
        let entries = src_obj.list("packs/", None, 1000).await?;
        let mut copied = 0;
        for e in entries {
            if dst_obj.head(&e.key).await?.is_none() {
                let range = 0..e.len;
                let data = src_obj.get_ranges(&e.key, std::slice::from_ref(&range), None).await?.remove(0);
                dst_obj.put(&e.key, Payload::Bytes(data)).await?;
                copied += 1;
            }
        }
        Ok(copied)
    }
    async fn gc(&self, mode: GcMode, dry_run: bool, _: &GcPolicy) -> Result<GcReport> {
        let now = self.local_objects.server_time_ms().await?;
        let live_shares = self.refs.list("refs/shares/", None, 1000).await?;
        let share_prefixes: Vec<String> = live_shares
            .iter()
            .map(|e| format!("shared/{}/", e.key.trim_start_matches("refs/shares/")))
            .collect();
        let dead: Vec<String> = self
            .local_objects
            .list("shared/", None, 1000)
            .await?
            .into_iter()
            .filter(|o| now.saturating_sub(o.modified_ms) >= 3_600_000)
            .filter(|o| !share_prefixes.iter().any(|p| o.key.starts_with(p)))
            .map(|o| o.key)
            .collect();
        let deleted = if dry_run { 0 } else { self.local_objects.delete_batch(&dead).await? };
        Ok(GcReport {
            mode,
            dry_run,
            epoch: 1,
            server_time_ms: now,
            deleted_objects: deleted,
            deleted_bytes: deleted * 64,
            compacted_packs: u64::from(matches!(mode, GcMode::Compact | GcMode::Full)),
            released_git_runs: Vec::new(),
            reaped_tombstones: 0,
        })
    }
}
