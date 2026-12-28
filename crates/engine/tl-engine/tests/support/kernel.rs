//! Minimal in-memory `Objects`, `Refs`, `Mesh`, `RunOwner`, and `PackWriter` stubs for walkthrough tests.
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Error, Map, Result, digest};
use tl_mesh::{
    BatchCommitRequest, BatchCommitResult, FrameStream, Mesh, OwnerEventStream, RunOwner, StreamFrame,
};
use tl_objects::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload};
use tl_refs::{RefListEntry, RefState, Refs};
use tl_storage::{PackOutput, PackWriter, PeerFetcher};
use tl_types::{
    CasToken, Completion, Extent, FailedRunRecord, PackId, PackReceipt, ParentOffset, PeerId, PeerInfo,
    PortCompletion, RawHash, RunRecord, TableRoot, UnitKey, WorkUnit,
};

#[derive(Default)]
pub struct MemObjects {
    inner: Mutex<Map<String, (Bytes, u64, u64)>>,
    pub gets: Mutex<u64>,
    pub puts: Mutex<u64>,
    pub clock_ms: Mutex<u64>,
}

impl MemObjects {
    pub fn with_clock(ms: u64) -> Arc<Self> {
        Arc::new(Self { clock_ms: Mutex::new(ms), ..Self::default() })
    }
}

#[async_trait]
impl Objects for MemObjects {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        Ok(self.inner.lock().unwrap().get(key).map(|(b, ver, _)| ObjectMeta {
            len: b.len() as u64,
            token: CasToken { etag: format!("v{ver}"), provider_gen: Some(ver.to_string()) },
        }))
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        *self.gets.lock().unwrap() += 1;
        let map = self.inner.lock().unwrap();
        let token = |ver: &u64| CasToken { etag: format!("v{ver}"), provider_gen: Some(ver.to_string()) };
        Ok(map.get(key).map(|(data, ver, _)| (data.clone(), token(ver))))
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        *self.gets.lock().unwrap() += 1;
        let map = self.inner.lock().unwrap();
        let (data, ver, _) = map.get(key).ok_or_else(|| Error::NotFound(key.into()))?;
        if let Some(tok) = if_match
            && tok.etag != format!("v{ver}")
        {
            return Err(Error::PlanStale);
        }
        Ok(ranges.iter().map(|r| data.slice(r.start as usize..r.end as usize)).collect())
    }

    async fn get_stream(
        &self,
        _key: &str,
        _range: Option<Range<u64>>,
        _if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        Err(Error::Runtime("unused in boundary walkthrough".into()))
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        *self.puts.lock().unwrap() += 1;
        let bytes = match data {
            Payload::Bytes(b) => b,
            Payload::Stream { .. } => Bytes::new(),
        };
        let now = *self.clock_ms.lock().unwrap();
        let mut map = self.inner.lock().unwrap();
        let ver = map.get(key).map_or(1, |(_, v, _)| v + 1);
        map.insert(key.into(), (bytes, ver, now));
        Ok(CasToken { etag: format!("v{ver}"), provider_gen: Some(ver.to_string()) })
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        let mut map = self.inner.lock().unwrap();
        if map.contains_key(key) {
            return Ok(None);
        }
        *self.puts.lock().unwrap() += 1;
        let now = *self.clock_ms.lock().unwrap();
        map.insert(key.into(), (data, 1, now));
        Ok(Some(CasToken { etag: "v1".into(), provider_gen: Some("1".into()) }))
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        let mut map = self.inner.lock().unwrap();
        let Some((_, cur, _)) = map.get(key) else {
            return Ok(None);
        };
        if expected.etag != format!("v{cur}") {
            return Ok(None);
        }
        *self.puts.lock().unwrap() += 1;
        let next = cur + 1;
        let now = *self.clock_ms.lock().unwrap();
        map.insert(key.into(), (data, next, now));
        Ok(Some(CasToken { etag: format!("v{next}"), provider_gen: Some(next.to_string()) }))
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        let mut map = self.inner.lock().unwrap();
        Ok(keys.iter().filter(|k| map.remove(*k).is_some()).count() as u64)
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        let map = self.inner.lock().unwrap();
        Ok(map
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a))
            .take(limit)
            .map(|(k, (b, _, ts))| ObjectEntry { key: k.clone(), len: b.len() as u64, modified_ms: *ts })
            .collect())
    }

    async fn server_time_ms(&self) -> Result<u64> {
        Ok(*self.clock_ms.lock().unwrap())
    }
}

#[derive(Default)]
pub struct MemRefs {
    refs: Mutex<Map<String, RefState>>,
    kv: Mutex<Map<String, Bytes>>,
}

#[async_trait]
impl Refs for MemRefs {
    async fn get(&self, key: &str) -> Result<RefState> {
        Ok(self.refs.lock().unwrap().get(key).cloned().unwrap_or_default())
    }

    async fn cas(&self, key: &str, expected: Option<&CasToken>, value: Option<Bytes>) -> Result<bool> {
        let mut map = self.refs.lock().unwrap();
        let cur = map.get(key).cloned().unwrap_or_default();
        if cur.token.as_ref() != expected {
            return Ok(false);
        }
        let next_gen = cur.generation + 1;
        map.insert(
            key.into(),
            RefState {
                body: value,
                generation: next_gen,
                token: Some(CasToken { etag: format!("g{next_gen}"), provider_gen: None }),
            },
        );
        Ok(true)
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        let map = self.refs.lock().unwrap();
        Ok(map
            .iter()
            .filter(|(k, s)| {
                s.body.is_some() && k.starts_with(prefix) && after.is_none_or(|a| k.as_str() > a)
            })
            .take(limit)
            .map(|(k, s)| RefListEntry { key: k.clone(), state: s.clone(), modified_ms: 0 })
            .collect())
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        let kv = self.kv.lock().unwrap();
        Ok(keys.iter().map(|k| kv.get(*k).cloned()).collect())
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        let mut kv = self.kv.lock().unwrap();
        for (k, v) in entries {
            kv.insert((*k).into(), v.clone());
        }
        Ok(())
    }
}

pub struct MemMesh {
    id: PeerId,
    in_flight: Mutex<Map<PeerId, Vec<WorkUnit>>>,
    receipts: Mutex<Vec<PackReceipt>>,
}

impl MemMesh {
    pub fn new(id: &str) -> Arc<Self> {
        Arc::new(Self { id: id.into(), in_flight: Mutex::new(Map::new()), receipts: Mutex::new(Vec::new()) })
    }
}

#[async_trait]
impl PeerFetcher for MemMesh {
    async fn fetch(&self, extents: &[Extent]) -> Result<Vec<Option<Bytes>>> {
        Ok(vec![None; extents.len()])
    }
}

#[async_trait]
impl Mesh for MemMesh {
    fn peer_id(&self) -> &str {
        &self.id
    }
    async fn peers(&self) -> Result<Vec<PeerInfo>> {
        Ok(vec![PeerInfo { peer_id: self.id.clone(), ..PeerInfo::default() }])
    }
    async fn peer_for_branch(&self, _branch: &str) -> Result<Option<PeerInfo>> {
        Ok(Some(PeerInfo { peer_id: self.id.clone(), ..PeerInfo::default() }))
    }
    async fn heartbeat(&self, _info: &PeerInfo) -> Result<()> {
        Ok(())
    }
    async fn dispatch(&self, peer: &str, unit: WorkUnit) -> Result<()> {
        self.in_flight.lock().unwrap().entry(peer.into()).or_default().push(unit);
        Ok(())
    }
    async fn cancel_remote(&self, _owner_addr: &str, _run_id: &str) -> Result<bool> {
        Ok(true)
    }
    async fn open_shuffle(&self, _: &str, _: &str, _: u32) -> Result<FrameStream> {
        Err(Error::Runtime("unused".into()))
    }
    async fn push_shuffle(&self, _: &str, _: StreamFrame) -> Result<()> {
        Ok(())
    }
    async fn submit_branch_commit(&self, req: BatchCommitRequest) -> Result<BatchCommitResult> {
        Ok(BatchCommitResult::Accepted(digest("commit", [req.run_id.as_str()])))
    }
    async fn advertise_pack(&self, _: PackId) -> Result<()> {
        Ok(())
    }
    async fn locate_pack(&self, _: PackId) -> Result<Vec<PeerId>> {
        Ok(vec![self.id.clone()])
    }
}

#[async_trait]
impl RunOwner for MemMesh {
    async fn start_run(&self, _: RunRecord, _: Vec<WorkUnit>) -> Result<OwnerEventStream> {
        Err(Error::Runtime("unused".into()))
    }
    async fn on_receipt(&self, receipt: PackReceipt) -> Result<()> {
        self.receipts.lock().unwrap().push(receipt);
        Ok(())
    }
    async fn on_peer_lost(&self, peer_id: &str) -> Result<Vec<WorkUnit>> {
        let lost = self.in_flight.lock().unwrap().remove(peer_id).unwrap_or_default();
        Ok(lost
            .into_iter()
            .map(|mut u| {
                u.attempt += 1;
                u
            })
            .collect())
    }
    async fn fold_receipts(&self, run_id: &str, stage: &str) -> Result<Vec<Completion>> {
        let all = self.receipts.lock().unwrap();
        let mut by_part: Map<u32, PackReceipt> = Map::new();
        for r in all.iter().filter(|r| r.run_id == run_id && r.stage == stage) {
            by_part
                .entry(r.partition)
                .and_modify(|e| {
                    if r.attempt > e.attempt {
                        *e = r.clone();
                    }
                })
                .or_insert_with(|| r.clone());
        }
        let offsets: Vec<ParentOffset> = by_part.values().flat_map(|r| r.parent_offsets.clone()).collect();
        let scopes = offsets.len().max(1) as u64;
        let completed =
            if offsets.is_empty() { 1 } else { offsets.iter().filter(|p| p.completed).count() as u64 };
        let rows: u64 = by_part.values().map(|r| r.rows).sum();
        Ok(vec![Completion {
            unit_key: UnitKey(stage.into()),
            ports: vec![PortCompletion {
                port: "value".into(),
                table: TableRoot { rows, ..TableRoot::default() },
                rows,
            }],
            scopes,
            completed,
            parent_offsets: offsets,
            union_routes: Map::new(),
            observations: Map::new(),
        }])
    }
    async fn checkpoint_run(&self, _: &RunRecord) -> Result<()> {
        Ok(())
    }
    async fn salvage_failed(&self, _: &FailedRunRecord) -> Result<()> {
        Ok(())
    }
    async fn cancel(&self, _: &str) -> Result<bool> {
        Ok(true)
    }
}

pub struct StubPack {
    pub id: PackId,
    pub scope: String,
    pub objects: Arc<MemObjects>,
    pub buf: Vec<u8>,
    pub extents: Vec<Extent>,
}

#[async_trait]
impl PackWriter for StubPack {
    fn pack_id(&self) -> PackId {
        self.id
    }
    fn push(&mut self, bytes: Bytes, hash: RawHash) -> Result<Extent> {
        let offset = self.buf.len() as u64;
        let len = bytes.len() as u64;
        self.buf.extend_from_slice(&bytes);
        let ext =
            Extent { origin: 0, key: format!("packs/{}/{:032x}.pk", self.scope, self.id), offset, len, hash };
        self.extents.push(ext.clone());
        Ok(ext)
    }
    async fn finish(self: Box<Self>) -> Result<PackOutput> {
        let key = format!("packs/{}/{:032x}.pk", self.scope, self.id);
        let total_bytes = self.buf.len() as u64;
        self.objects.put(&key, Payload::Bytes(Bytes::from(self.buf))).await?;
        Ok(PackOutput { pack_id: self.id, scope: self.scope, key, extents: self.extents, total_bytes })
    }
}
