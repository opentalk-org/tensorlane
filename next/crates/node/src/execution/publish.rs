//! The lease's one publisher (spec 7.13-7.16, 3.27, 5.8-5.10): pending parts per table, seqs,
//! fragment numbers, triggers, publish caps, the disk spill, the ordered send and the acks.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::util::display::array_value_to_string;
use fg_core::{Error, Key, Result};
use fg_protocol::transport::{Lane, Peer};
use fg_protocol::{
    Body, CallRecord, ControlPlane, Covered, DependsOn, Env, FileRef, FirstError, FragmentRef,
    Frame, Ids, Message, Part, PartKind, Pipe, PipeSend, PosRange, ProducerRange, Publish,
    PublishAck, ShrunkUnits, WireError, YieldPoint,
};
use fg_store::Tables;
use fg_store::disk::{BlockCache, Reserved};
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::sync::{Notify, oneshot, watch};

use crate::execution::util::{SpillFile, positions, take_rows};

// plan gap: `spilled` stays None: spilled bodies are read back when their publish closes.
#[derive(Clone)]
pub struct PublishReq {
    pub publish: Publish,
    pub inline: Arc<Vec<Option<RecordBatch>>>,
    pub body: Arc<Body>,
    pub spilled: Option<(
        Arc<Mutex<SpillFile>>,
        u64, /* offset */
        u64, /* len */
    )>,
}

/// The `PipeSend` of publishes (spec links table).
// plan gap: `Peer` routes replies by request seq only, so `Published{pipe, key, ack}` reaches
// host.rs's incoming queue; CoordLink must call `published` for frames whose pipe is `pipe_id()`.
pub struct PublishLink {
    peer: Arc<Peer>,
    pipe: u64,
    waiting: Mutex<BTreeMap<u64, oneshot::Sender<Result<PublishAck>>>>,
    acked: Mutex<(u64, std::collections::BTreeSet<u64>)>,
}

impl PublishLink {
    pub fn new(peer: Arc<Peer>) -> Self {
        let pipe = u64::from_str_radix(&fg_core::new_store_id()[..16], 16).unwrap_or(1);
        Self::with_pipe(peer, pipe)
    }

    pub fn with_pipe(peer: Arc<Peer>, pipe: u64) -> Self {
        PublishLink {
            peer,
            pipe,
            waiting: Mutex::new(BTreeMap::new()),
            acked: Mutex::new((0, std::collections::BTreeSet::new())),
        }
    }

    pub fn pipe_id(&self) -> u64 {
        self.pipe
    }

    fn mark_acked(&self, key: u64) {
        let mut a = self.acked.lock();
        let (through, set) = &mut *a;
        if key > *through {
            set.insert(key);
            while set.remove(&(*through + 1)) {
                *through += 1;
            }
        }
    }

    /// The coordinator's answer to publish `key`: its `Published` ack, or its `Error` (`Fenced`).
    pub fn published(&self, key: u64, ack: Result<PublishAck>) {
        if matches!(&ack, Ok(_) | Err(Error::Fenced)) {
            self.mark_acked(key);
        }
        if let Some(w) = self.waiting.lock().remove(&key) {
            let _ = w.send(ack);
        }
    }
}

impl PipeSend for PublishLink {
    type Req = PublishReq;
    type Resp = PublishAck;

    fn bytes(&self, req: &PublishReq) -> u64 {
        let inline: usize = req
            .inline
            .iter()
            .flatten()
            .map(crate::execution::util::batch_bytes)
            .sum();
        (inline + crate::execution::util::batch_bytes(&(*req.body).clone().into_batch())) as u64
    }

    /// Encodes the inline batches as body rows (the one place, spec 3.32) and frames `Publish`.
    fn send<'a>(&'a self, key: u64, req: &'a PublishReq) -> BoxFuture<'a, Result<PublishAck>> {
        async move {
            let mut b = Body::builder();
            let old = (*req.body).clone().into_batch();
            let col = old.column(0).as_binary::<i64>();
            (0..col.len()).for_each(|i| { b.push(bytes::Bytes::copy_from_slice(col.value(i))); });
            let mut publish = req.publish.clone();
            for (part, rows) in publish.parts.iter_mut().zip(req.inline.iter()) {
                part.inline = rows.as_ref().map(|r| fg_protocol::ipc_bytes(r).map(|x| b.push(x))).transpose()?.or(part.inline);
            }
            let body = b.finish().into_batch();
            let (tx, mut rx) = oneshot::channel();
            let from = {
                let from = (self.acked.lock().0 + 1).min(key);
                self.waiting.lock().insert(key, tx);
                from
            };
            struct WaitGuard<'a>(&'a PublishLink, u64);
            impl Drop for WaitGuard<'_> {
                fn drop(&mut self) {
                    self.0.waiting.lock().remove(&self.1);
                }
            }
            let _guard = WaitGuard(self, key);
            // Keep `env` fixed across resends on this peer so chunked frames stay byte-identical.
            let env = Env { pipe: self.pipe, key, from };
            let lane = if crate::execution::util::batch_bytes(&body) > 256 << 10 { Lane::Bulk } else { Lane::Path };
            let out = loop {
                let mut drops = self.peer.socket_drops();
                let frame = Frame {
                    message: Message::Publish { env, publish: publish.clone() },
                    body: Some(body.clone()),
                };
                if let Err(e) = self.peer.send(frame, lane, Some(env)).await {
                    if e.is_transient() && !self.peer.is_closed() {
                        tokio::select! {
                            biased;
                            r = &mut rx => break r.unwrap_or_else(|_| Err(Error::transient(None, "publish link closed"))),
                            _ = self.peer.wait_closed() => break Err(Error::transient(None, "coordinator connection closed")),
                            _ = tokio::time::sleep(Duration::from_millis(50)) => continue,
                        }
                    }
                    break Err(e);
                }
                tokio::select! {
                    biased;
                    r = &mut rx => break r.unwrap_or_else(|_| Err(Error::transient(None, "publish link closed"))),
                    _ = self.peer.wait_closed() => break Err(Error::transient(None, "coordinator connection closed")),
                    r = drops.changed() => {
                        if r.is_err() {
                            break Err(Error::transient(None, "coordinator connection closed"));
                        }
                        tracing::warn!(
                            pipe = self.pipe,
                            key,
                            "peer socket dropped while publish in flight; resending"
                        );
                    }
                }
            };
            drop(_guard);
            if matches!(&out, Ok(_) | Err(Error::Fenced)) {
                self.mark_acked(key);
            }
            out
        }
        .boxed()
    }
}

/// What sends pending parts (spec 7.13-7.14, 6.31 rule 3; `BlobPack` goes at once, alone).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    FragmentClosed,
    Interval,
    Cancelled,
    ReaderWaits,
    Idle,
    SlowRow,
    BlobPack,
    Shrunk,
}

/// The body rows of one part; `yielded` is `(call, point)` of its last yield, for `last_pending`.
pub struct PartBody {
    pub inline: Option<RecordBatch>,
    pub ids: Option<RecordBatch>,
    pub schema: Option<arrow::datatypes::SchemaRef>,
    pub known: Vec<Key>,
    pub yielded: Option<(String, YieldPoint)>,
}

#[derive(Clone)]
pub struct NodePublisher {
    inner: Arc<Inner>,
}

pub enum PublishTo {
    Pipe(Arc<Pipe<PublishLink>>),
    Control(Arc<dyn ControlPlane>),
}

const MAX_INLINE_PARTS: usize = 64;
const MAX_BODY: u64 = 4 << 20;
// plan gap: "2 × part size" (spec 7.15) has no number: taken as 2 × the publish body cap.
const MEMORY_CAP: u64 = 2 * MAX_BODY;
/// Coalesced `cache:*` batches at or above this size are written as Lance fragment files
/// directly from the node to object storage instead of sent inline through the coordinator.
const CACHE_INLINE_MAX: u64 = 64 << 10;
const CACHE_FRAGMENT_ROWS: usize = 100_000;

struct Inner {
    job: String,
    generation: u64,
    node: String,
    to: Mutex<Option<PublishTo>>,
    commit_interval: Duration,
    schema_versions: Mutex<BTreeMap<String, u64>>,
    state: Mutex<State>,
    /// Wakes the sender; `acked` wakes `wait_room`, `flush` and `end`.
    wake: Notify,
    acked: Notify,
    spill: Mutex<SpillFile>,
    disk: Arc<BlockCache>,
    /// Where `Ids::File` files go (spec 3.27).
    tables: Arc<Tables>,
    fenced: watch::Sender<bool>,
    failed: watch::Sender<Option<WireError>>,
    stopped: AtomicBool,
    uid: AtomicU64,
}

/// `Flush` gets the count of publishes closed once it is handled.
enum Want {
    Fire(Trigger),
    Flush(oneshot::Sender<u64>),
    End(bool, Option<WireError>),
}

#[derive(Default)]
struct State {
    pending: BTreeMap<String, VecDeque<PendingPart>>,
    next_seq: HashMap<String, u64>,
    next_n: HashMap<String, u32>,
    ranges: Vec<ProducerRange>,
    calls: Vec<CallRecord>,
    covered: Vec<Covered>,
    records: BTreeMap<String, Vec<RecordBatch>>,
    calls_open: HashMap<String, CallState>,
    closed: VecDeque<Outgoing>,
    /// Pushed and not acked: the part seqs each ack releases.
    sent: VecDeque<Vec<(String, u64)>>,
    budget_full: bool,
    error: Option<WireError>,
    acked: u64,
    shrunk: Option<ShrunkUnits>,
    done_closed: bool,
    wants: VecDeque<Want>,
    closed_total: u64,
    last_ack: Option<PublishAck>,
    /// Bytes of inline rows held in memory.
    memory: u64,
    /// Blob hash → this lease's pack holding it.
    packs: HashMap<Key, String>,
    /// Per-op first failed row captured on record/add so spilled `fg.errors` parts still report it (spec 6.40).
    first_errors: Vec<FirstError>,
    seen_error_ops: HashSet<String>,
}

struct PendingPart {
    part: Part,
    inline: Option<RecordBatch>,
    ids: Option<RecordBatch>,
    schema: Option<arrow::datatypes::SchemaRef>,
    known: Vec<Key>,
    /// The inline rows moved to the spill: (offset, len, disk reservation).
    spilled: Option<(u64, u64, Reserved)>,
    /// Coalesced `cache:*` batch to be PUT directly as a Lance fragment before sending.
    cache_file: Option<(FragmentRef, RecordBatch)>,
    /// Background `cache:*` fragment PUT started eagerly once `CACHE_FRAGMENT_ROWS` accumulated.
    cache_upload: Option<tokio::task::JoinHandle<Result<(FileRef, arrow::datatypes::SchemaRef)>>>,
    bytes: u64,
    /// Bytes still held in memory (reduced when `inline` is spilled).
    mem_bytes: u64,
    at: Instant,
    uid: u64,
}

/// `range_end`: end of the call's producer range, 0 until `open_call`.
struct CallState {
    table: String,
    unacked: VecDeque<(u64, YieldPoint, RecordBatch)>,
    range_end: u64,
}

struct Outgoing {
    req: PublishReq,
    seqs: Vec<(String, u64)>,
    /// `Part.ids` over `MAX_BODY` on its own (spec 3.27): (table, `_fg/ids/<uuid>.arrow`,
    /// bytes), PUT under the table before the publish is sent.
    ids_files: Vec<IdsFile>,
    /// Large coalesced `cache:*` batches PUT directly as Lance fragments before sending.
    cache_files: Vec<CacheFile>,
}

type IdsFile = (String, String, Vec<u8>);
enum CacheFile {
    Pending(usize, String, FragmentRef, RecordBatch),
    Uploading(
        usize,
        tokio::task::JoinHandle<Result<(FileRef, arrow::datatypes::SchemaRef)>>,
    ),
}

impl NodePublisher {
    pub fn new(
        job: &str,
        generation: u64,
        node: &str,
        to: PublishTo,
        commit_interval: Duration,
        schema_versions: BTreeMap<String, u64>,
        disk: Arc<BlockCache>,
        tables: Arc<Tables>,
    ) -> Result<NodePublisher> {
        let inner = Arc::new(Inner {
            job: job.to_string(),
            generation,
            node: node.to_string(),
            to: Mutex::new(Some(to)),
            commit_interval,
            schema_versions: Mutex::new(schema_versions),
            state: Mutex::new(State::default()),
            wake: Notify::new(),
            acked: Notify::new(),
            spill: Mutex::new(SpillFile::new(&disk.dir("spill"), &disk)?),
            disk,
            tables,
            fenced: watch::channel(false).0,
            failed: watch::channel(None).0,
            stopped: AtomicBool::new(false),
            uid: AtomicU64::new(1),
        });
        tokio::spawn(inner.clone().sender());
        Ok(NodePublisher { inner })
    }

    /// `LeaseEnd::Moved` (spec 7.1): drops the pipe, every pending part and the spill; no last publish.
    pub fn drop_all(&self) {
        let i = &self.inner;
        i.stopped.store(true, Ordering::Release);
        i.to.lock().take();
        i.clear();
        i.state.lock().sent.clear();
    }

    pub fn add(&self, part: Part, inline: Option<RecordBatch>, ids: Option<RecordBatch>) {
        if let Err(e) = self.add_with(
            part,
            PartBody {
                inline,
                ids,
                schema: None,
                known: Vec::new(),
                yielded: None,
            },
        ) {
            self.inner.fail(&e);
        }
    }

    /// Publishes `cache:<op>` entries with all blob hashes referenced by `entries` in `known`
    /// so `add_with` attaches `DependsOn::BlobPack` for every pack written by this lease and
    /// prevents cache rows from ever committing ahead of (or after a failed) `blobs.lance` commit.
    pub fn add_cache_entries(&self, op: &str, entries: RecordBatch) {
        let mut known = Vec::new();
        fg_store::refs::batch_blobs(&entries, &mut known);
        let part = part_of(&format!("cache:{op}"), PartKind::Append, None);
        if let Err(e) = self.add_with(
            part,
            PartBody {
                inline: Some(entries),
                ids: None,
                schema: None,
                known,
                yielded: None,
            },
        ) {
            self.inner.fail(&e);
        }
    }

    /// Spec 7.13: dedups `_id`s, sets seq and schema version, `DependsOn::BlobPack` for own packs.
    pub fn add_with(&self, mut part: Part, body: PartBody) -> Result<()> {
        let i = &self.inner;
        let PartBody {
            mut inline,
            mut ids,
            schema,
            known,
            yielded,
        } = body;
        if let Some(d) = ids.take() {
            let had = inline.is_some();
            let rows = inline.take().unwrap_or_else(|| d.clone());
            let (r, d) = Inner::dedup_ids(&part.table, rows, d)?;
            inline = had.then_some(r);
            ids = Some(d);
        }
        part.schema_version = i
            .schema_versions
            .lock()
            .get(&part.table)
            .copied()
            .unwrap_or(0);
        let mut st = i.state.lock();
        let (own, known_out): (Vec<Key>, Vec<Key>) =
            known.into_iter().partition(|k| st.packs.contains_key(k));
        for pack in own.iter().map(|k| st.packs[k].clone()) {
            if !part
                .depends_on
                .iter()
                .any(|d| matches!(d, DependsOn::BlobPack { pack: p } if *p == pack))
            {
                part.depends_on.push(DependsOn::BlobPack { pack });
            }
        }
        part.seq = st.take_seq(&part.table);
        if let Some((_, point)) = &yielded {
            let cs = st.call(&point.call, &part.table);
            if let Some(row) = inline.as_ref().and_then(|r| row_at(r, point.pos)) {
                cs.unacked.push_back((part.seq, point.clone(), row));
            }
        }
        if part.table == "blobs.lance" && part.pack.is_some() {
            st.wants.push_back(Want::Fire(Trigger::BlobPack));
        }
        if part.table == "fg.errors"
            && let Some(rows) = &inline
        {
            st.collect_first_errors(rows);
        }
        let table_name = part.table.clone();
        let schema_version = part.schema_version;
        let p = i.pending(part, inline, ids, schema, known_out);
        st.push(p);
        if table_name.starts_with("cache:") {
            st.maybe_start_cache_upload(
                &table_name,
                i.generation,
                &i.tables,
                schema_version,
                &i.uid,
            );
        }
        drop(st);
        i.wake.notify_waiters();
        Ok(())
    }

    /// `blobs.lance` rows (hash, pack) as one Append part with its pack, sent at once alone.
    pub fn add_blobs(&self, rows: RecordBatch, pack: String) {
        if let Some(h) = rows.column_by_name("hash") {
            let h = h.as_fixed_size_binary();
            let mut st = self.inner.state.lock();
            for k in (0..h.len()).filter_map(|i| <[u8; 32]>::try_from(h.value(i)).ok()) {
                st.packs.insert(Key(k), pack.clone());
            }
        }
        self.add(
            part_of("blobs.lance", PartKind::Append, Some(pack)),
            Some(rows),
            None,
        );
    }

    /// Small blobs (`<= INLINE_BLOB`, spec 5.37) sent inline as `(hash, bytes)` for coordinator
    /// packing, sliced to `<= MAX_BODY` so no single inline publish exceeds the frame cap.
    pub fn add_inline_blobs(&self, rows: RecordBatch) {
        let n = rows.num_rows();
        if n == 0 {
            return;
        }
        let Some(col) = rows
            .column_by_name("bytes")
            .and_then(|c| c.as_binary_opt::<i64>())
        else {
            self.add(
                part_of("blobs.lance", PartKind::Append, None),
                Some(rows),
                None,
            );
            return;
        };
        let offsets = col.value_offsets();
        let total = (offsets[n] - offsets[0]) as u64 + n as u64 * 64;
        if total <= MAX_BODY {
            self.add(
                part_of("blobs.lance", PartKind::Append, None),
                Some(rows),
                None,
            );
            return;
        }
        let mut start = 0usize;
        while start < n {
            let mut end = start + 1;
            let mut chunk = (offsets[end] - offsets[start]) as u64 + 64;
            while end < n {
                let next = (offsets[end + 1] - offsets[end]) as u64 + 64;
                if chunk + next > MAX_BODY {
                    break;
                }
                chunk += next;
                end += 1;
            }
            self.add(
                part_of("blobs.lance", PartKind::Append, None),
                Some(rows.slice(start, end - start)),
                None,
            );
            start = end;
        }
    }

    pub fn ranges(&self, r: ProducerRange) {
        self.inner.state.lock().ranges.push(r);
    }

    pub fn call_end(&self, c: CallRecord) {
        self.inner.state.lock().calls.push(c);
    }

    pub fn covered(&self, c: Vec<Covered>) {
        self.inner.state.lock().covered.extend(c);
    }

    /// System-table rows, joined per table into one inline Append part at the next trigger.
    pub fn record(&self, table: &str, rows: RecordBatch) {
        let mut st = self.inner.state.lock();
        if table == "fg.errors" {
            st.collect_first_errors(&rows);
        }
        st.records.entry(table.to_string()).or_default().push(rows);
    }

    /// Sends what is pending; never waits for the ack (spec 7.14).
    pub fn trigger(&self, why: Trigger) {
        self.inner.want(Want::Fire(why));
    }

    /// Eagerly starts background S3 PUTs for all pending `cache:*` parts at or above
    /// `CACHE_INLINE_MAX` so cache fragment uploads overlap with `CellWriters::due` op-file PUTs.
    pub fn start_cache_uploads(&self) {
        let i = &self.inner;
        let mut st = i.state.lock();
        let tables: Vec<String> = st
            .pending
            .keys()
            .filter(|t| t.starts_with("cache:"))
            .cloned()
            .collect();
        if tables.is_empty() {
            return;
        }
        let svs = i.schema_versions.lock().clone();
        for table in tables {
            let sv = svs.get(&table).copied().unwrap_or(0);
            st.start_cache_upload(&table, i.generation, &i.tables, sv, &i.uid, 1);
        }
    }

    /// Sends what is pending with `now` and returns that publish's ack (US057).
    pub async fn flush(&self) -> Result<PublishAck> {
        let (tx, rx) = oneshot::channel();
        self.inner.want(Want::Flush(tx));
        let target = rx.await.map_err(|_| Error::Cancelled)?;
        self.inner
            .wait(|st| (st.acked >= target).then(|| Ok(st.last_ack.clone().expect("acked"))))
            .await
    }

    /// The last yield of `call` not yet acked, with its row (R5).
    pub fn last_pending(&self, call: &str) -> Option<(YieldPoint, RecordBatch)> {
        let st = self.inner.state.lock();
        let (_, p, rows) = st.calls_open.get(call)?.unacked.back()?;
        Some((p.clone(), rows.clone()))
    }

    // plan gap: the publisher does not know a call's producer range; `resume` tells it.
    pub fn open_call(&self, call: &str, table: &str, _producer: &str, range_end: u64) {
        self.inner.state.lock().call(call, table).range_end = range_end;
    }

    // plan gap: `resume::rewind` needs the value of an earlier yield, not only the last.
    pub fn pending_at(&self, call: &str, pos: u64) -> Option<RecordBatch> {
        let st = self.inner.state.lock();
        st.calls_open
            .get(call)?
            .unacked
            .iter()
            .rev()
            .find(|(_, p, _)| p.pos == pos)
            .map(|(_, _, r)| r.clone())
    }

    /// Spec 7.16: drops unsent rows after `pos`; queues and returns a Delete if rows may have left.
    pub fn drop_after(&self, call: &str, pos: u64) -> Option<Part> {
        self.drop_from(call, pos.saturating_add(1))
    }

    /// Drops unsent rows of `call` at or after `from_pos` (including 0 for full restart).
    pub fn drop_from(&self, call: &str, from_pos: u64) -> Option<Part> {
        let i = &self.inner;
        let mut st = i.state.lock();
        let cs = st.calls_open.get_mut(call)?;
        cs.unacked.retain(|(_, p, _)| p.pos < from_pos);
        let (table, end) = (cs.table.clone(), cs.range_end);
        let st = &mut *st;
        let parts = st.pending.entry(table.clone()).or_default();
        let front = parts
            .front()
            .map_or(st.next_seq.get(&table).copied().unwrap_or(1), |p| {
                p.part.seq
            });
        // A part that left pending, a cross-job rewind (end == i64::MAX), or one not
        // filterable here, may hold rows of the call.
        let handed =
            (end == i64::MAX as u64) | (front > 1) | drop_rows_from(parts, call, from_pos, &mut st.memory);
        st.next_seq
            .insert(table.clone(), front + parts.len() as u64);
        if !handed {
            return None;
        }
        let mut part = part_of(&table, PartKind::Delete, None);
        let hi = if end > 0 { end as i64 } else { i64::MAX };
        part.deletes = vec![PosRange {
            lo: vec![from_pos as i64],
            hi: vec![hi],
            call: Some(call.to_string()),
        }];
        part.seq = st.take_seq(&table);
        part.schema_version = i.schema_versions.lock().get(&table).copied().unwrap_or(0);
        let p = i.pending(part.clone(), None, None, None, Vec::new());
        st.push(p);
        Some(part)
    }

    pub fn new_fragment(&self, table: &str) -> FragmentRef {
        let mut st = self.inner.state.lock();
        let n = st.next_n.entry(table.to_string()).or_insert(1);
        *n += 1;
        FragmentRef::Job {
            generation: self.inner.generation,
            n: *n - 1,
        }
    }

    pub fn budget_full(&self) -> bool {
        self.inner.state.lock().budget_full
    }

    // plan gap: "raised by `Committed.schema`" names no caller; the runtime calls this.
    pub fn schema_changed(&self, table: &str, version: u64) {
        let mut v = self.inner.schema_versions.lock();
        let e = v.entry(table.to_string()).or_insert(0);
        *e = (*e).max(version);
    }

    /// Waits while the disk cache is full of pins or memory passes twice its cap (spec 7.15).
    // plan gap: the stage's "publish buffer full" wait reason has no setter here.
    pub async fn wait_room(&self, bytes: u64) -> Result<()> {
        let i = &self.inner;
        while i.disk.full_of_pins() || i.state.lock().memory + bytes > 2 * MEMORY_CAP {
            if i.stopped.load(Ordering::Acquire) || *i.fenced.borrow() {
                return Err(Error::Cancelled);
            }
            let notified = i.acked.notified();
            i.wake.notify_waiters();
            let _ = tokio::time::timeout(Duration::from_secs(1), notified).await;
        }
        Ok(())
    }

    pub fn fenced(&self) -> watch::Receiver<bool> {
        self.inner.fenced.subscribe()
    }

    pub fn failed(&self) -> watch::Receiver<Option<WireError>> {
        self.inner.failed.subscribe()
    }

    /// The last publish (spec 7.1, 6.20): waits for every ack; a fence is Ok (the lease ends `Moved`).
    pub async fn end(&self, lease_done: bool, error: Option<WireError>) -> Result<()> {
        let i = &self.inner;
        i.want(Want::End(lease_done, error));
        // Always let `Want::End` be closed, sent, and acked even if `st.error` was already set.
        let out = loop {
            let notified = i.acked.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let r = {
                let st = i.state.lock();
                if *i.fenced.borrow() {
                    Some(Ok(()))
                } else if st.done_closed && st.closed.is_empty() && st.acked >= st.closed_total {
                    Some(match &st.error {
                        Some(e) => Err(e.to_error()),
                        None => Ok(()),
                    })
                } else if i.stopped.load(Ordering::Acquire) {
                    Some(Ok(()))
                } else {
                    None
                }
            };
            match r {
                Some(r) => break r,
                None => notified.await,
            }
        };
        i.stopped.store(true, Ordering::Release);
        i.wake.notify_waiters();
        if matches!(out, Err(Error::Fenced) | Err(Error::Cancelled)) {
            Ok(())
        } else {
            out
        }
    }

    /// Spec 6.31 rule 3: the answer rides the next publish, at once; dropped once `lease_done` closed.
    pub fn shrunk(&self, units: ShrunkUnits) {
        let mut st = self.inner.state.lock();
        if !st.done_closed {
            st.shrunk = Some(units);
            st.wants.push_back(Want::Fire(Trigger::Shrunk));
            self.inner.wake.notify_waiters();
        }
    }
}

impl State {
    fn take_seq(&mut self, table: &str) -> u64 {
        let s = self.next_seq.entry(table.to_string()).or_insert(1);
        *s += 1;
        *s - 1
    }

    fn call(&mut self, call: &str, table: &str) -> &mut CallState {
        let new = || CallState {
            table: table.to_string(),
            unacked: VecDeque::new(),
            range_end: 0,
        };
        self.calls_open.entry(call.to_string()).or_insert_with(new)
    }

    fn push(&mut self, p: PendingPart) {
        self.memory += p.mem_bytes;
        self.pending
            .entry(p.part.table.clone())
            .or_default()
            .push_back(p);
    }

    /// Eagerly coalesces and starts uploading a `cache:*` fragment in the background as soon as
    /// `CACHE_FRAGMENT_ROWS` (and `>= CACHE_INLINE_MAX` bytes) accumulate, overlapping its S3 PUT
    /// with the stage's op-file PUT in `CellWriters::due`.
    fn maybe_start_cache_upload(
        &mut self,
        table: &str,
        generation: u64,
        tables: &Arc<Tables>,
        schema_version: u64,
        uid_gen: &AtomicU64,
    ) {
        self.start_cache_upload(
            table,
            generation,
            tables,
            schema_version,
            uid_gen,
            CACHE_FRAGMENT_ROWS,
        );
    }

    fn start_cache_upload(
        &mut self,
        table: &str,
        generation: u64,
        tables: &Arc<Tables>,
        schema_version: u64,
        uid_gen: &AtomicU64,
        min_rows: usize,
    ) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let Some(parts) = self.pending.get_mut(table) else {
            return;
        };
        let is_mergeable_mem = |p: &PendingPart| {
            p.part.kind == PartKind::Append
                && p.part.files.is_empty()
                && p.part.ids.is_none()
                && p.part.deletes.is_empty()
                && p.ids.is_none()
                && p.inline.is_some()
                && p.spilled.is_none()
                && p.cache_upload.is_none()
        };
        let mut run_start = parts.len();
        let mut run_rows = 0usize;
        let mut run_bytes = 0u64;
        while run_start > 0 && is_mergeable_mem(&parts[run_start - 1]) {
            run_start -= 1;
            let p = &parts[run_start];
            if let Some(b) = &p.inline {
                run_rows += b.num_rows();
                run_bytes += crate::execution::util::batch_bytes(b) as u64;
            }
        }
        if run_rows < min_rows || run_bytes < CACHE_INLINE_MAX {
            return;
        }
        let raw: Vec<PendingPart> = parts.drain(run_start..).collect();
        let first_seq = raw[0].part.seq;
        let mut batches = Vec::with_capacity(raw.len());
        let mut deps = Vec::new();
        let mut known = Vec::new();
        for mut p in raw {
            self.memory = self.memory.saturating_sub(p.mem_bytes);
            if let Some(b) = p.inline.take() {
                batches.push(b);
            }
            deps.extend(p.part.depends_on);
            known.extend(p.known);
        }
        let n = self.next_n.entry(table.to_string()).or_insert(1);
        let frag_n = *n;
        *n += 1;
        let fragment = FragmentRef::Job {
            generation,
            n: frag_n,
        };
        let tables = Arc::clone(tables);
        let table_name = table.to_string();
        let handle = tokio::spawn(async move {
            let pieces = crate::execution::util::unify(&batches)?;
            let combined = arrow::compute::concat_batches(&pieces[0].schema(), &pieces)
                .map_err(Error::storage)?;
            let store = tables
                .store_of(&table_name)?
                .unwrap_or_else(|| tables.store().clone());
            let schema = combined.schema();
            let (file_ref, _) = fg_store::tables::write::write_fragment(
                &store,
                &table_name,
                schema.as_ref(),
                fragment,
                combined,
            )
            .await?;
            Ok((file_ref, schema))
        });
        let mut part = part_of(table, PartKind::Append, None);
        part.seq = first_seq;
        part.schema_version = schema_version;
        part.depends_on = deps;
        parts.push_back(PendingPart {
            part,
            inline: None,
            ids: None,
            schema: None,
            known,
            spilled: None,
            cache_file: None,
            cache_upload: Some(handle),
            bytes: 0,
            mem_bytes: 0,
            at: Instant::now(),
            uid: uid_gen.fetch_add(1, Ordering::Relaxed),
        });
        self.next_seq.insert(table.to_string(), first_seq + 1);
    }

    /// Captures each op's first failed row (message ≤ 1 KiB, spec 6.40) before any spill.
    fn collect_first_errors(&mut self, rows: &RecordBatch) {
        let (Some(ops), Some(types), Some(msgs)) = (
            rows.column_by_name("op")
                .and_then(|c| c.as_string_opt::<i32>()),
            rows.column_by_name("error_type")
                .and_then(|c| c.as_string_opt::<i32>()),
            rows.column_by_name("message")
                .and_then(|c| c.as_string_opt::<i32>()),
        ) else {
            return;
        };
        for i in 0..rows.num_rows() {
            if ops.is_null(i) {
                continue;
            }
            let op = ops.value(i);
            if op.is_empty() || !self.seen_error_ops.insert(op.to_string()) {
                continue;
            }
            self.first_errors.push(FirstError {
                op: op.to_string(),
                error_type: if types.is_null(i) {
                    String::new()
                } else {
                    types.value(i).to_string()
                },
                message: if msgs.is_null(i) {
                    String::new()
                } else {
                    truncate_kb(msgs.value(i))
                },
            });
        }
    }
}

fn truncate_kb(s: &str) -> String {
    if s.len() <= 1024 {
        return s.to_string();
    }
    let mut end = 1024;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

impl Inner {
    fn pending(
        &self,
        part: Part,
        inline: Option<RecordBatch>,
        ids: Option<RecordBatch>,
        schema: Option<arrow::datatypes::SchemaRef>,
        known: Vec<Key>,
    ) -> PendingPart {
        let bytes = [&inline, &ids]
            .iter()
            .filter_map(|b| b.as_ref())
            .map(|b| crate::execution::util::batch_bytes(b) as u64)
            .sum::<u64>()
            + 32 * known.len() as u64;
        let uid = self.uid.fetch_add(1, Ordering::Relaxed);
        PendingPart {
            part,
            inline,
            ids,
            schema,
            known,
            spilled: None,
            cache_file: None,
            cache_upload: None,
            bytes,
            mem_bytes: bytes,
            at: Instant::now(),
            uid,
        }
    }

    fn want(&self, w: Want) {
        self.state.lock().wants.push_back(w);
        self.wake.notify_waiters();
    }

    fn fail(&self, e: &Error) {
        let we = WireError::from(e);
        let first = {
            let mut st = self.state.lock();
            st.error.get_or_insert_with(|| we.clone()).clone()
        };
        self.failed.send_replace(Some(first));
        self.acked.notify_waiters();
    }

    /// Waits until `done` answers; the lease's error or a fence ends the wait first.
    async fn wait<T>(&self, done: impl Fn(&State) -> Option<Result<T>>) -> Result<T> {
        loop {
            let notified = self.acked.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let r = {
                let st = self.state.lock();
                if *self.fenced.borrow() {
                    Some(Err(Error::Fenced))
                } else if let Some(e) = &st.error {
                    Some(Err(e.to_error()))
                } else {
                    done(&st).or_else(|| {
                        self.stopped
                            .load(Ordering::Acquire)
                            .then_some(Err(Error::Cancelled))
                    })
                }
            };
            match r {
                Some(r) => return r,
                None => notified.await,
            }
        }
    }

    fn clear(&self) {
        let mut st = self.state.lock();
        let mut spill = self.spill.lock();
        for p in std::mem::take(&mut st.pending).into_values().flatten() {
            if let Some((at, len, _)) = p.spilled {
                spill.free(at, len);
            }
            if let Some(h) = p.cache_upload {
                h.abort();
            }
        }
        for o in st.closed.drain(..) {
            for cf in o.cache_files {
                if let CacheFile::Uploading(_, h) = cf {
                    h.abort();
                }
            }
        }
        st.first_errors.clear();
        st.seen_error_ops.clear();
        st.memory = 0;
        drop(st);
        self.acked.notify_waiters();
    }

    /// Pending parts into publishes (spec 3.27): cache parts only on Interval/SlowRow/end, blob packs alone.
    fn close(&self, why: Want) -> Result<()> {
        let blob_only = matches!(why, Want::Fire(Trigger::BlobPack));
        let (now, all, end, flush) = match why {
            Want::Fire(t) => (
                matches!(
                    t,
                    Trigger::Idle | Trigger::Cancelled | Trigger::ReaderWaits | Trigger::SlowRow
                ),
                matches!(t, Trigger::Interval | Trigger::SlowRow | Trigger::Cancelled),
                None,
                None,
            ),
            Want::Flush(tx) => (true, true, None, Some(tx)),
            Want::End(done, e) => (!done || e.is_some(), true, Some((done, e)), None),
        };
        let mut st_guard = self.state.lock();
        if st_guard.done_closed {
            return Ok(());
        }
        let st = &mut *st_guard;
        let mut spill = self.spill.lock();
        if !blob_only {
            for (table, batches) in std::mem::take(&mut st.records) {
                let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches)
                    .map_err(Error::storage)?;
                let mut part = part_of(&table, PartKind::Append, None);
                part.seq = st.take_seq(&table);
                let p = self.pending(part, Some(rows), None, None, Vec::new());
                st.push(p);
            }
        }
        let mut blob_groups: Vec<Vec<PendingPart>> = Vec::new();
        let mut inline_blobs: Vec<PendingPart> = Vec::new();
        let mut inline_blob_bytes: u64 = 0;
        let mut groups: Vec<Vec<PendingPart>> = Vec::new();
        let (mut cur, mut n_inline, mut body) = (Vec::new(), 0, 0);
        let flush_inline_blobs =
            |inline_blobs: &mut Vec<PendingPart>,
             inline_blob_bytes: &mut u64,
             blob_groups: &mut Vec<Vec<PendingPart>>|
             -> Result<()> {
                if inline_blobs.is_empty() {
                    return Ok(());
                }
                let mut merged = inline_blobs.remove(0);
                if !inline_blobs.is_empty() {
                    let mut batches = Vec::with_capacity(inline_blobs.len() + 1);
                    if let Some(b) = merged.inline.take() {
                        batches.push(b);
                    }
                    for mut extra in inline_blobs.drain(..) {
                        if let Some(b) = extra.inline.take() {
                            batches.push(b);
                        }
                        merged.bytes += extra.bytes;
                        merged.mem_bytes += extra.mem_bytes;
                    }
                    if !batches.is_empty() {
                        merged.inline = Some(
                            arrow::compute::concat_batches(&batches[0].schema(), &batches)
                                .map_err(Error::storage)?,
                        );
                    }
                }
                *inline_blob_bytes = 0;
                blob_groups.push(vec![merged]);
                Ok(())
            };
        let push_regular = |p: PendingPart,
                            groups: &mut Vec<Vec<PendingPart>>,
                            cur: &mut Vec<PendingPart>,
                            n_inline: &mut usize,
                            body: &mut u64| {
            let inline = (p.inline.is_some() || p.spilled.is_some()) as usize;
            if !cur.is_empty()
                && (*n_inline + inline > MAX_INLINE_PARTS || *body + p.bytes > MAX_BODY)
            {
                groups.push(std::mem::take(cur));
                (*n_inline, *body) = (0, 0);
            }
            *n_inline += inline;
            *body += p.bytes;
            cur.push(p);
        };
        if blob_only {
            if let Some(parts) = st.pending.get_mut("blobs.lance") {
                while let Some(p) = parts.pop_front() {
                    if p.part.pack.is_none() && p.inline.is_some() {
                        if !inline_blobs.is_empty() && inline_blob_bytes + p.bytes > MAX_BODY {
                            flush_inline_blobs(
                                &mut inline_blobs,
                                &mut inline_blob_bytes,
                                &mut blob_groups,
                            )?;
                        }
                        inline_blob_bytes += p.bytes;
                        inline_blobs.push(p);
                    } else {
                        flush_inline_blobs(
                            &mut inline_blobs,
                            &mut inline_blob_bytes,
                            &mut blob_groups,
                        )?;
                        blob_groups.push(vec![p]);
                    }
                }
            }
            flush_inline_blobs(
                &mut inline_blobs,
                &mut inline_blob_bytes,
                &mut blob_groups,
            )?;
            let n = blob_groups.len();
            for mut g in blob_groups {
                st.memory = st.memory.saturating_sub(g.iter().map(|p| p.mem_bytes).sum());
                let (parts, inline, b, ids_files, cache_files) = Inner::body(&mut g, &mut spill)?;
                let seqs = parts.iter().map(|p| (p.table.clone(), p.seq)).collect();
                let publish = Publish {
                    job: self.job.clone(),
                    generation: self.generation,
                    node: self.node.clone(),
                    parts,
                    ranges: Vec::new(),
                    calls: Vec::new(),
                    covered: Vec::new(),
                    lease_done: false,
                    now: false,
                    error: None,
                    first_errors: Vec::new(),
                    shrunk: None,
                };
                let req = PublishReq {
                    publish,
                    inline: Arc::new(inline),
                    body: Arc::new(b),
                    spilled: None,
                };
                st.closed.push_back(Outgoing {
                    req,
                    seqs,
                    ids_files,
                    cache_files,
                });
            }
            st.closed_total += n as u64;
            return Ok(());
        }
        for (table, parts) in st.pending.iter_mut() {
            if table.starts_with("cache:") {
                if !all || parts.is_empty() {
                    continue;
                }
                let raw: Vec<PendingPart> = parts.drain(..).collect();
                let first_seq = raw[0].part.seq;
                let mut next_seq = first_seq;
                let schema_version = self
                    .schema_versions
                    .lock()
                    .get(table)
                    .copied()
                    .unwrap_or(0);
                let mut run_batches: Vec<RecordBatch> = Vec::new();
                let mut run_rows: usize = 0;
                let mut run_deps: Vec<DependsOn> = Vec::new();
                let mut run_known: Vec<Key> = Vec::new();
                let flush_cache_run = |run_batches: &mut Vec<RecordBatch>,
                                       run_rows: &mut usize,
                                       run_deps: &mut Vec<DependsOn>,
                                       run_known: &mut Vec<Key>,
                                       next_seq: &mut u64,
                                       next_n: &mut HashMap<String, u32>,
                                       groups: &mut Vec<Vec<PendingPart>>,
                                       cur: &mut Vec<PendingPart>,
                                       n_inline: &mut usize,
                                       body: &mut u64|
                 -> Result<()> {
                    if run_batches.is_empty() {
                        return Ok(());
                    }
                    let pieces = crate::execution::util::unify(run_batches)?;
                    let combined = arrow::compute::concat_batches(&pieces[0].schema(), &pieces)
                        .map_err(Error::storage)?;
                    run_batches.clear();
                    *run_rows = 0;
                    let bytes = crate::execution::util::batch_bytes(&combined) as u64;
                    let mut part = part_of(table, PartKind::Append, None);
                    part.seq = *next_seq;
                    *next_seq += 1;
                    part.schema_version = schema_version;
                    part.depends_on = std::mem::take(run_deps);
                    let known = std::mem::take(run_known);
                    let uid = self.uid.fetch_add(1, Ordering::Relaxed);
                    let merged = if bytes >= CACHE_INLINE_MAX {
                        let n = next_n.entry(table.clone()).or_insert(1);
                        let frag_n = *n;
                        *n += 1;
                        let fragment = FragmentRef::Job {
                            generation: self.generation,
                            n: frag_n,
                        };
                        PendingPart {
                            part,
                            inline: None,
                            ids: None,
                            schema: None,
                            known,
                            spilled: None,
                            cache_file: Some((fragment, combined)),
                            cache_upload: None,
                            bytes: 0,
                            mem_bytes: 0,
                            at: Instant::now(),
                            uid,
                        }
                    } else {
                        PendingPart {
                            part,
                            inline: Some(combined),
                            ids: None,
                            schema: None,
                            known,
                            spilled: None,
                            cache_file: None,
                            cache_upload: None,
                            bytes,
                            mem_bytes: 0,
                            at: Instant::now(),
                            uid,
                        }
                    };
                    push_regular(merged, groups, cur, n_inline, body);
                    Ok(())
                };
                for mut p in raw {
                    st.memory = st.memory.saturating_sub(p.mem_bytes);
                    p.mem_bytes = 0;
                    let mergeable = p.part.kind == PartKind::Append
                        && p.part.files.is_empty()
                        && p.part.ids.is_none()
                        && p.part.deletes.is_empty()
                        && p.ids.is_none()
                        && (p.inline.is_some() || p.spilled.is_some());
                    if !mergeable {
                        flush_cache_run(
                            &mut run_batches,
                            &mut run_rows,
                            &mut run_deps,
                            &mut run_known,
                            &mut next_seq,
                            &mut st.next_n,
                            &mut groups,
                            &mut cur,
                            &mut n_inline,
                            &mut body,
                        )?;
                        p.part.seq = next_seq;
                        next_seq += 1;
                        push_regular(p, &mut groups, &mut cur, &mut n_inline, &mut body);
                        continue;
                    }
                    let batch = if let Some(b) = p.inline.take() {
                        b
                    } else if let Some((at, len, _)) = p.spilled.take() {
                        let b = spill.read(at, len)?.1;
                        spill.free(at, len);
                        b
                    } else {
                        continue;
                    };
                    if run_rows > 0 && run_rows + batch.num_rows() > CACHE_FRAGMENT_ROWS {
                        flush_cache_run(
                            &mut run_batches,
                            &mut run_rows,
                            &mut run_deps,
                            &mut run_known,
                            &mut next_seq,
                            &mut st.next_n,
                            &mut groups,
                            &mut cur,
                            &mut n_inline,
                            &mut body,
                        )?;
                    }
                    run_rows += batch.num_rows();
                    run_batches.push(batch);
                    for d in p.part.depends_on {
                        let dup_pack = matches!(
                            &d,
                            DependsOn::BlobPack { pack }
                                if run_deps.iter().any(|x| matches!(x, DependsOn::BlobPack { pack: p } if p == pack))
                        );
                        if !dup_pack {
                            run_deps.push(d);
                        }
                    }
                    run_known.extend(p.known);
                }
                flush_cache_run(
                    &mut run_batches,
                    &mut run_rows,
                    &mut run_deps,
                    &mut run_known,
                    &mut next_seq,
                    &mut st.next_n,
                    &mut groups,
                    &mut cur,
                    &mut n_inline,
                    &mut body,
                )?;
                st.next_seq.insert(table.clone(), next_seq);
                continue;
            }
            while let Some(p) = parts.pop_front() {
                if table == "blobs.lance" {
                    if p.part.pack.is_none() && p.inline.is_some() {
                        if !inline_blobs.is_empty() && inline_blob_bytes + p.bytes > MAX_BODY {
                            flush_inline_blobs(
                                &mut inline_blobs,
                                &mut inline_blob_bytes,
                                &mut blob_groups,
                            )?;
                        }
                        inline_blob_bytes += p.bytes;
                        inline_blobs.push(p);
                    } else {
                        flush_inline_blobs(
                            &mut inline_blobs,
                            &mut inline_blob_bytes,
                            &mut blob_groups,
                        )?;
                        blob_groups.push(vec![p]);
                    }
                    continue;
                }
                push_regular(p, &mut groups, &mut cur, &mut n_inline, &mut body);
            }
        }
        flush_inline_blobs(
            &mut inline_blobs,
            &mut inline_blob_bytes,
            &mut blob_groups,
        )?;
        if !blob_groups.is_empty() {
            blob_groups.append(&mut groups);
            groups = blob_groups;
        }
        let extras = !st.ranges.is_empty()
            || !st.calls.is_empty()
            || !st.covered.is_empty()
            || !st.first_errors.is_empty()
            || st.shrunk.is_some();
        if !cur.is_empty() || (groups.is_empty() && (extras || now || end.is_some())) {
            groups.push(cur);
        }
        let n = groups.len();
        for (k, mut g) in groups.into_iter().enumerate() {
            let last = k + 1 == n;
            st.memory = st.memory.saturating_sub(g.iter().map(|p| p.mem_bytes).sum());
            let (parts, inline, b, ids_files, cache_files) = Inner::body(&mut g, &mut spill)?;
            let seqs = parts.iter().map(|p| (p.table.clone(), p.seq)).collect();
            let (ranges, calls, covered) = if last {
                (
                    std::mem::take(&mut st.ranges),
                    std::mem::take(&mut st.calls),
                    std::mem::take(&mut st.covered),
                )
            } else {
                Default::default()
            };
            let publish = Publish {
                job: self.job.clone(),
                generation: self.generation,
                node: self.node.clone(),
                parts,
                ranges,
                calls,
                covered,
                lease_done: last && end.as_ref().is_some_and(|e| e.0),
                now,
                error: end.as_ref().filter(|_| last).and_then(|e| e.1.clone()),
                first_errors: if k == 0 {
                    std::mem::take(&mut st.first_errors)
                } else {
                    Vec::new()
                },
                shrunk: if k == 0 { st.shrunk.take() } else { None },
            };
            let req = PublishReq {
                publish,
                inline: Arc::new(inline),
                body: Arc::new(b),
                spilled: None,
            };
            st.closed.push_back(Outgoing {
                req,
                seqs,
                ids_files,
                cache_files,
            });
        }
        st.closed_total += n as u64;
        st.done_closed = end.is_some();
        if let Some(tx) = flush {
            let _ = tx.send(st.closed_total);
        }
        Ok(())
    }

    /// The one task: ticks, wants, spill, publishes in order, acks in push order (test mode: awaited).
    async fn sender(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.commit_interval.max(Duration::from_millis(1)));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        let mut control_inflight: VecDeque<(
            Vec<(String, u64)>,
            tokio::task::JoinHandle<Result<PublishAck>>,
        )> = VecDeque::new();
        loop {
            let notified = self.wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.stopped.load(Ordering::Acquire) || *self.fenced.borrow() {
                for (_, h) in control_inflight.drain(..) {
                    h.abort();
                }
                return;
            }
            while control_inflight
                .front()
                .is_some_and(|(_, h)| h.is_finished())
            {
                let (seqs, h) = control_inflight.pop_front().expect("checked");
                let ack = h.await.unwrap_or(Err(Error::Cancelled));
                self.apply(seqs, ack);
                if self.stopped.load(Ordering::Acquire) || *self.fenced.borrow() {
                    return;
                }
            }
            let want = self.state.lock().wants.pop_front();
            if let Some(w) = want {
                if let Err(e) = self.close(w) {
                    self.fail(&e);
                }
                continue;
            }
            let mut next = if control_inflight.len() < 16 {
                self.state.lock().closed.pop_front()
            } else {
                None
            };
            if next.is_none() {
                self.spill_excess().await;
            }
            if let Some(o) = next.as_mut() {
                if !o.ids_files.is_empty()
                    && let Err(e) = self.put_ids_files(std::mem::take(&mut o.ids_files)).await
                {
                    return self.fail(&e);
                }
                if !o.cache_files.is_empty()
                    && let Err(e) = self.put_cache_files(o).await
                {
                    return self.fail(&e);
                }
            }
            let to = match &*self.to.lock() {
                Some(PublishTo::Pipe(p)) => Ok(p.clone()),
                Some(PublishTo::Control(c)) => Err(c.clone()),
                None => return,
            };
            match (next, to) {
                (Some(o), Ok(pipe)) => {
                    let Outgoing { req, seqs, .. } = o;
                    let push = pipe.push(req);
                    tokio::pin!(push);
                    loop {
                        let waiting = !self.state.lock().sent.is_empty();
                        let ack = async {
                            if waiting {
                                pipe.next().await
                            } else {
                                std::future::pending().await
                            }
                        };
                        tokio::select! {
                            r = &mut push => match r {
                                Ok(_) => {
                                    self.state.lock().sent.push_back(seqs);
                                    break;
                                }
                                Err(e) => return self.fail(&e),
                            },
                            Some(r) = ack => {
                                let s = self.state.lock().sent.pop_front().unwrap_or_default();
                                self.apply(s, r);
                                if self.stopped.load(Ordering::Acquire) || *self.fenced.borrow() {
                                    return;
                                }
                            }
                        }
                    }
                }
                (Some(o), Err(control)) => {
                    if o.req.publish.lease_done {
                        while let Some((seqs, h)) = control_inflight.pop_front() {
                            let ack = h.await.unwrap_or(Err(Error::Cancelled));
                            self.apply(seqs, ack);
                            if self.stopped.load(Ordering::Acquire) || *self.fenced.borrow() {
                                return;
                            }
                        }
                    }
                    let PublishReq {
                        publish,
                        inline,
                        body,
                        ..
                    } = o.req;
                    let h = tokio::spawn(async move {
                        control
                            .publish(publish, (*inline).clone(), (*body).clone())
                            .await
                    });
                    control_inflight.push_back((o.seqs, h));
                }
                (None, to) => {
                    let waiting = !self.state.lock().sent.is_empty();
                    let has_ctrl = !control_inflight.is_empty();
                    let ack = async {
                        match &to {
                            Ok(pipe) if waiting => pipe.next().await,
                            _ => std::future::pending().await,
                        }
                    };
                    let ctrl = async {
                        if let Some((_, h)) = control_inflight.front_mut() {
                            h.await.unwrap_or(Err(Error::Cancelled))
                        } else {
                            std::future::pending().await
                        }
                    };
                    tokio::select! {
                        _ = notified => {}
                        _ = tick.tick() => self.state.lock().wants.push_back(Want::Fire(Trigger::Interval)),
                        Some(r) = ack => {
                            let seqs = self.state.lock().sent.pop_front().unwrap_or_default();
                            self.apply(seqs, r);
                        }
                        r = ctrl, if has_ctrl => {
                            let (seqs, _) = control_inflight.pop_front().expect("checked");
                            self.apply(seqs, r);
                        }
                    }
                }
            }
        }
    }

    /// One ack: releases yields, sets `budget_full`; a fenced generation drops everything pending.
    fn apply(&self, seqs: Vec<(String, u64)>, ack: Result<PublishAck>) {
        let mut st = self.state.lock();
        st.acked += 1;
        let (fenced, error) = match ack {
            Err(Error::Fenced) => (true, None),
            Err(e) => (false, Some(WireError::from(&e))),
            Ok(ack) => {
                st.budget_full = ack.budget_full;
                for (table, seq) in &seqs {
                    for cs in st.calls_open.values_mut().filter(|c| &c.table == table) {
                        cs.unacked.retain(|(s, _, _)| s > seq);
                    }
                }
                let err = ack.errors.iter().flatten().next().cloned();
                let out = (
                    st.error.is_none()
                        && err.is_none()
                        && ack.versions.iter().any(Option::is_none),
                    err,
                );
                st.last_ack = Some(ack);
                out
            }
        };
        let first_err = error.map(|e| st.error.get_or_insert(e).clone());
        drop(st);
        if let Some(e) = first_err {
            self.failed.send_replace(Some(e));
        }
        if fenced {
            self.fenced.send_replace(true);
            self.clear();
        }
        self.acked.notify_waiters();
        self.wake.notify_waiters();
    }

    /// Spills the newest in-memory inline rows while memory passes `MEMORY_CAP` (spec 7.15).
    async fn spill_excess(&self) {
        loop {
            if self.disk.full_of_pins() {
                return;
            }
            let pick = {
                let st = self.state.lock();
                if st.memory <= MEMORY_CAP || !st.wants.is_empty() || !st.closed.is_empty() {
                    return;
                }
                let parts = st.pending.values().flatten().filter(|p| p.inline.is_some());
                parts
                    .max_by_key(|p| p.at)
                    .map(|p| (p.uid, p.inline.clone().expect("filtered")))
            };
            let Some((uid, rows)) = pick else { return };
            let bytes = crate::execution::util::batch_bytes(&rows) as u64;
            // Never block `sender()` forever on disk reserve: `sender()` is the only task freeing spill guards.
            let reserved = match tokio::time::timeout(
                Duration::from_millis(50),
                self.disk.reserve(bytes),
            )
            .await
            {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    tracing::warn!("publish spill: {e}");
                    return;
                }
                Err(_) => return,
            };
            let held = self
                .spill
                .lock()
                .append(&serde_json::json!({ "job": self.job }), &rows)
                .map(|(at, len)| (at, len, reserved));
            let Ok((at, len, reserved)) =
                held.inspect_err(|e| tracing::warn!("publish spill: {e}"))
            else {
                return;
            };
            let mut st = self.state.lock();
            match st.pending.values_mut().flatten().find(|p| p.uid == uid) {
                Some(p) => {
                    (p.inline, p.spilled) = (None, Some((at, len, reserved)));
                    let drop_mem = bytes.min(p.mem_bytes);
                    p.mem_bytes = p.mem_bytes.saturating_sub(drop_mem);
                    st.memory = st.memory.saturating_sub(drop_mem);
                }
                None => self.spill.lock().free(at, len),
            }
        }
    }

    /// Kept rule: one row per `_id`, the later wins; another `_pos` or parent is `DuplicateId` (≤ 10).
    fn dedup_ids(
        table: &str,
        rows: RecordBatch,
        ids: RecordBatch,
    ) -> Result<(RecordBatch, RecordBatch)> {
        let Some(col) = ids.column_by_name("_id") else {
            return Ok((rows, ids));
        };
        let id = col.as_string::<i32>();
        let cell = |name: &str, i: usize| {
            ids.column_by_name(name)
                .filter(|c| !c.is_null(i))
                .map(|c| array_value_to_string(c, i).unwrap_or_default())
        };
        let mut last: HashMap<&str, usize> = HashMap::new();
        let mut dups: Vec<String> = Vec::new();
        for i in (0..id.len()).filter(|&i| !id.is_null(i)) {
            if let Some(prev) = last.insert(id.value(i), i) {
                let (pa, pb) = (cell("_parent", prev), cell("_parent", i));
                let clash = cell("_pos", prev) != cell("_pos", i)
                    || (pa.is_some() && pb.is_some() && pa != pb);
                if clash && dups.len() < 10 && !dups.iter().any(|d| d == id.value(i)) {
                    dups.push(id.value(i).to_string());
                }
            }
        }
        if !dups.is_empty() {
            return Err(Error::DuplicateId {
                table: table.to_string(),
                ids: dups,
            });
        }
        if last.len() == id.len() - id.null_count() {
            return Ok((rows, ids));
        }
        let keep: Vec<u32> = (0..id.len())
            .filter(|&i| id.is_null(i) || last[id.value(i)] == i)
            .map(|i| i as u32)
            .collect();
        let rows = if rows.num_rows() == ids.num_rows() {
            take_rows(&rows, &keep)?
        } else {
            rows
        };
        Ok((rows, take_rows(&ids, &keep)?))
    }

    /// `Part.known`: the named hashes, sorted, 32 B each, zstd.
    // plan gap: fg-node's Cargo.toml lacks `zstd` (the workspace has it).
    fn known(hashes: &mut Vec<Key>) -> Option<Vec<u8>> {
        hashes.sort();
        hashes.dedup();
        let raw: Vec<u8> = hashes.iter().flat_map(|h| h.0).collect();
        (!raw.is_empty())
            .then(|| zstd::encode_all(&raw[..], 3).ok())
            .flatten()
    }

    /// One body batch from the bodies of a publish (each `BodyIdx` a row); spilled rows read back.
    /// `Part.ids` over `MAX_BODY` on its own leave the body as `Ids::File` (spec 3.27).
    #[allow(clippy::type_complexity)]
    fn body(
        parts: &mut [PendingPart],
        spill: &mut SpillFile,
    ) -> Result<(
        Vec<Part>,
        Vec<Option<RecordBatch>>,
        Body,
        Vec<IdsFile>,
        Vec<CacheFile>,
    )> {
        let mut b = Body::builder();
        let (mut out, mut inline_out, mut files, mut cache_files) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (idx, p) in parts.iter_mut().enumerate() {
            let mut part = p.part.clone();
            let mut inline = p.inline.take();
            if let Some((at, len, _)) = p.spilled.take() {
                inline = Some(spill.read(at, len)?.1);
                spill.free(at, len);
            }
            if let Some((fragment, batch)) = p.cache_file.take() {
                cache_files.push(CacheFile::Pending(idx, part.table.clone(), fragment, batch));
            } else if let Some(handle) = p.cache_upload.take() {
                cache_files.push(CacheFile::Uploading(idx, handle));
            }
            if let Some(ids) = &p.ids {
                let bytes = fg_protocol::ipc_bytes(ids)?;
                if bytes.len() as u64 > MAX_BODY {
                    let rel = format!("_fg/ids/{}.arrow", uuid());
                    files.push((part.table.clone(), rel.clone(), bytes));
                    part.ids = Some(Ids::File(rel));
                } else {
                    part.ids = Some(Ids::Inline(b.push(bytes)));
                }
            }
            if let Some(s) = &p.schema {
                part.schema =
                    Some(b.push(fg_protocol::ipc_bytes(&RecordBatch::new_empty(s.clone()))?));
            }
            part.known = Inner::known(&mut p.known).map(|k| b.push(k));
            out.push(part);
            inline_out.push(inline);
        }
        Ok((out, inline_out, b.finish(), files, cache_files))
    }

    /// PUTs the publish's ids files under their tables (`server::inline_ids` reads them).
    async fn put_ids_files(&self, files: Vec<IdsFile>) -> Result<()> {
        futures::future::try_join_all(files.into_iter().map(|(table, rel, bytes)| async move {
            let store = self
                .tables
                .store_of(&table)?
                .unwrap_or_else(|| self.tables.store().clone());
            let path = store.path(&format!("{}/{rel}", self.tables.uri(&table)?));
            fg_store::disk::put_object(&store, path, bytes.into()).await
        }))
        .await?;
        Ok(())
    }

    /// PUTs coalesced large `cache:*` batches directly to object storage as Lance fragments
    /// in parallel (or awaits eagerly spawned background uploads) and attaches their `FileRef`
    /// and schema to `o.req`.
    async fn put_cache_files(&self, o: &mut Outgoing) -> Result<()> {
        let files = std::mem::take(&mut o.cache_files);
        let uploaded = futures::future::try_join_all(files.into_iter().map(|cf| async move {
            match cf {
                CacheFile::Pending(idx, table, fragment, batch) => {
                    let store = self
                        .tables
                        .store_of(&table)?
                        .unwrap_or_else(|| self.tables.store().clone());
                    let schema = batch.schema();
                    let (file_ref, _) = fg_store::tables::write::write_fragment(
                        &store,
                        &table,
                        schema.as_ref(),
                        fragment,
                        batch,
                    )
                    .await?;
                    Ok::<_, Error>((idx, file_ref, schema))
                }
                CacheFile::Uploading(idx, handle) => {
                    let (file_ref, schema) = handle
                        .await
                        .map_err(|e| Error::Storage(format!("cache upload task: {e}")))??;
                    Ok::<_, Error>((idx, file_ref, schema))
                }
            }
        }))
        .await?;
        let mut b = Body::builder();
        let old = (*o.req.body).clone().into_batch();
        let col = old.column(0).as_binary::<i64>();
        for i in 0..col.len() {
            b.push(bytes::Bytes::copy_from_slice(col.value(i)));
        }
        for (idx, file_ref, schema) in uploaded {
            let schema_bytes = fg_protocol::ipc_bytes(&RecordBatch::new_empty(schema))?;
            let schema_idx = b.push(schema_bytes);
            o.req.publish.parts[idx].files = vec![file_ref];
            o.req.publish.parts[idx].schema = Some(schema_idx);
        }
        o.req.body = Arc::new(b.finish());
        Ok(())
    }
}

/// A uuid-shaped unique name.
fn uuid() -> String {
    let h = fg_core::new_store_id();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn part_of(table: &str, kind: PartKind, pack: Option<String>) -> Part {
    let (files, deletes, depends_on) = Default::default();
    Part {
        table: table.to_string(),
        seq: 0,
        kind,
        files,
        inline: None,
        pack,
        deletes,
        ids: None,
        schema: None,
        schema_version: 0,
        depends_on,
        known: None,
    }
}

/// The last row of `b` whose yield index (`_pos` tail) equals `pos` (works for single and multi-writer).
fn row_at(b: &RecordBatch, pos: u64) -> Option<RecordBatch> {
    let i = positions(b)
        .iter()
        .rposition(|p| p.last() == Some(&(pos as i64)))?;
    take_rows(b, &[i as u32]).ok()
}

/// Drops inline rows of `call` at or after `from_pos` and renumbers (spec 6.6); true if a file/spilled part may hold some.
fn drop_rows_from(
    parts: &mut VecDeque<PendingPart>,
    call: &str,
    from_pos: u64,
    memory: &mut u64,
) -> bool {
    let Some(front) = parts.front().map(|p| p.part.seq) else {
        return false;
    };
    let mut handed = false;
    let mut kept = VecDeque::with_capacity(parts.len());
    for mut p in parts.drain(..) {
        let Some(rows) = p
            .inline
            .clone()
            .filter(|_| p.part.files.is_empty() && p.part.kind != PartKind::Delete)
        else {
            handed |= !p.part.files.is_empty() || p.spilled.is_some();
            kept.push_back(p);
            continue;
        };
        let calls = rows
            .column_by_name("_call")
            .map(|c| c.as_string::<i32>().clone());
        let pos_list = positions(&rows);
        let mine = |i: usize| {
            calls
                .as_ref()
                .is_some_and(|c| !c.is_null(i) && c.value(i) == call)
        };
        let keep: Vec<u32> = (0..rows.num_rows())
            .filter(|&i| !(mine(i) && pos_list[i].last().is_some_and(|f| *f >= from_pos as i64)))
            .map(|i| i as u32)
            .collect();
        if keep.is_empty() {
            *memory = memory.saturating_sub(p.mem_bytes);
            continue;
        }
        if keep.len() < rows.num_rows() {
            p.ids = p
                .ids
                .as_ref()
                .filter(|d| d.num_rows() == rows.num_rows())
                .and_then(|d| take_rows(d, &keep).ok())
                .or(p.ids.take());
            p.inline = take_rows(&rows, &keep).ok();
        }
        kept.push_back(p);
    }
    for (k, p) in kept.iter_mut().enumerate() {
        p.part.seq = front + k as u64;
    }
    *parts = kept;
    handed
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Builder, ListBuilder, StringArray, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};

    fn pos_col(ps: &[i64]) -> ArrayRef {
        let mut b = ListBuilder::new(Int64Builder::new());
        for p in ps {
            b.values().append_value(*p);
            b.append(true);
        }
        Arc::new(b.finish())
    }

    fn ids(id: &[&str], pos: &[u64]) -> RecordBatch {
        let s = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, true),
            Field::new("_pos", DataType::UInt64, true),
        ]));
        RecordBatch::try_new(
            s,
            vec![
                Arc::new(StringArray::from(id.to_vec())),
                Arc::new(UInt64Array::from(pos.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn a_retry_at_the_same_pos_keeps_the_later_row() {
        let d = ids(&["a", "b", "a"], &[1, 2, 1]);
        let (r, d) = Inner::dedup_ids("t", d.clone(), d).unwrap();
        assert_eq!(r.num_rows(), 2);
        let id = d.column_by_name("_id").unwrap().as_string::<i32>();
        assert_eq!((id.value(0), id.value(1)), ("b", "a"));
    }

    #[test]
    fn the_same_id_at_another_pos_is_a_duplicate() {
        let d = ids(&["a", "a"], &[1, 2]);
        match Inner::dedup_ids("t", d.clone(), d) {
            Err(Error::DuplicateId { table, ids }) => {
                assert_eq!((table.as_str(), ids), ("t", vec!["a".to_string()]))
            }
            _ => panic!("expected DuplicateId"),
        }
    }

    #[test]
    fn known_hashes_are_sorted_and_unique() {
        let mut h = vec![Key([2; 32]), Key([1; 32]), Key([2; 32])];
        let raw = zstd::decode_all(&Inner::known(&mut h).unwrap()[..]).unwrap();
        assert_eq!((raw.len(), raw[0], raw[32]), (64, 1, 2));
        assert!(Inner::known(&mut Vec::new()).is_none());
    }

    fn pending(seq: u64, call: &str, pos: &[i64]) -> PendingPart {
        let s = Arc::new(Schema::new(vec![
            Field::new(
                "_pos",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            Field::new("_call", DataType::Utf8, true),
        ]));
        let calls: Vec<&str> = pos.iter().map(|_| call).collect();
        let rows = RecordBatch::try_new(s, vec![pos_col(pos), Arc::new(StringArray::from(calls))])
            .unwrap();
        let mut part = part_of("t", PartKind::Append, None);
        part.seq = seq;
        let inline = Some(rows);
        PendingPart {
            part,
            inline,
            ids: None,
            schema: None,
            known: Vec::new(),
            spilled: None,
            cache_file: None,
            cache_upload: None,
            bytes: 10,
            mem_bytes: 10,
            at: Instant::now(),
            uid: seq,
        }
    }

    #[test]
    fn dropped_unsent_parts_leave_no_seq_gap() {
        let mut parts: VecDeque<PendingPart> = vec![
            pending(3, "c", &[1, 2]),
            pending(4, "c", &[5, 6]),
            pending(5, "d", &[7]),
        ]
        .into();
        let mut memory = 30;
        assert!(!drop_rows_from(&mut parts, "c", 3, &mut memory));
        let seqs: Vec<u64> = parts.iter().map(|p| p.part.seq).collect();
        assert_eq!(seqs, vec![3, 4]);
        assert_eq!(parts[0].inline.as_ref().unwrap().num_rows(), 2);
        assert_eq!(parts[1].inline.as_ref().unwrap().num_rows(), 1);
        assert_eq!(memory, 20);
    }

    #[test]
    fn collect_first_errors_keeps_one_per_op_and_caps_at_one_kib() {
        let long = "é".repeat(600); // 1200 bytes UTF-8
        let s = Arc::new(Schema::new(vec![
            Field::new("op", DataType::Utf8, true),
            Field::new("error_type", DataType::Utf8, true),
            Field::new("message", DataType::Utf8, true),
        ]));
        let rows = RecordBatch::try_new(
            s,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "", "b"])),
                Arc::new(StringArray::from(vec!["ValueError", "RuntimeError", "E", "TypeError"])),
                Arc::new(StringArray::from(vec![long.as_str(), "second", "ignored", "boom"])),
            ],
        )
        .unwrap();
        let mut st = State::default();
        st.collect_first_errors(&rows);
        assert_eq!(st.first_errors.len(), 2);
        assert_eq!(st.first_errors[0].op, "a");
        assert_eq!(st.first_errors[0].error_type, "ValueError");
        assert!(st.first_errors[0].message.len() <= 1024);
        assert_eq!(st.first_errors[1].op, "b");
        assert_eq!(st.first_errors[1].message, "boom");
    }

    #[tokio::test]
    async fn add_cache_entries_attaches_blob_pack_dep_and_failed_watch_notifies() {
        use arrow::array::{FixedSizeBinaryArray, Int64Array, UInt64Array};
        use fg_protocol::{DependsOn, PublishAck, WireError};

        let dir = tempfile::tempdir().unwrap();
        let disk = BlockCache::open(&dir.path().join("cache"), 64 << 20).unwrap();
        let store = Arc::new(
            fg_store::layout::Store::open(
                dir.path().join("store").to_str().unwrap(),
                None,
                disk.clone(),
            )
            .await
            .unwrap(),
        );
        let tables = Arc::new(Tables::new(store));
        let p = NodePublisher {
            inner: Arc::new(Inner {
                job: "job-1".into(),
                generation: 1,
                node: "node-1".into(),
                to: Mutex::new(None),
                commit_interval: Duration::from_secs(60),
                schema_versions: Mutex::new(BTreeMap::new()),
                state: Mutex::new(State::default()),
                wake: Notify::new(),
                acked: Notify::new(),
                spill: Mutex::new(SpillFile::new(&disk.dir("spill"), &disk).unwrap()),
                disk,
                tables,
                fenced: watch::channel(false).0,
                failed: watch::channel(None).0,
                stopped: AtomicBool::new(false),
                uid: AtomicU64::new(1),
            }),
        };

        let hash = Key::of(b"audio-bytes");
        let pack = "blobs/0/pack-1.pack".to_string();
        let blobs_batch = RecordBatch::try_new(
            fg_store::blobs::blobs_schema(),
            vec![
                Arc::new(FixedSizeBinaryArray::try_from_iter([hash.0].iter()).unwrap()),
                Arc::new(StringArray::from(vec![pack.as_str()])),
                Arc::new(UInt64Array::from(vec![0u64])),
                Arc::new(UInt64Array::from(vec![11u64])),
                Arc::new(Int64Array::from(vec![1i64])),
            ],
        )
        .unwrap();
        p.add_blobs(blobs_batch, pack.clone());

        let blob_field = Field::new("audio", DataType::Utf8, false)
            .with_metadata(HashMap::from([("fg.blob".to_string(), "1".to_string())]));
        let entries = RecordBatch::try_new(
            Arc::new(Schema::new(vec![blob_field])),
            vec![Arc::new(StringArray::from(vec![hash.to_hex()]))],
        )
        .unwrap();
        p.add_cache_entries("fetch_r2", entries);

        {
            let st = p.inner.state.lock();
            let cache_parts = st.pending.get("cache:fetch_r2").expect("cache part queued");
            assert_eq!(cache_parts.len(), 1);
            assert!(
                cache_parts[0]
                    .part
                    .depends_on
                    .iter()
                    .any(|d| matches!(d, DependsOn::BlobPack { pack: pk } if pk == &pack)),
                "cache:* part must depend on its lease's blob pack"
            );
        }

        let mut failed_rx = p.failed();
        assert!(failed_rx.borrow().is_none());
        p.inner.apply(
            vec![("blobs.lance".into(), 1)],
            Ok(PublishAck {
                versions: vec![None],
                budget_full: false,
                errors: vec![Some(WireError::from(&Error::Storage(
                    "commit of blobs.lance failed".into(),
                )))],
            }),
        );
        assert!(failed_rx.changed().await.is_ok());
        assert_eq!(
            failed_rx.borrow().as_ref().unwrap().message,
            "commit of blobs.lance failed"
        );
    }

    #[tokio::test]
    async fn publish_link_resends_after_secondary_socket_drop_and_completes() {
        use fg_protocol::transport::{Conn, Peer, TransportKind};
        use fg_protocol::{Body, Message, PipeSend, Publish, PublishAck};

        let hello = Message::Hello {
            process: "test".into(),
            role: "node".into(),
            project: String::new(),
            worker: None,
            ops: vec![],
            language: "rust".into(),
            resources: fg_protocol::Resources::default(),
            transports: vec![],
            host: String::new(),
            labels: vec![],
            listen: None,
            token: None,
            code: Default::default(),
            graphs: vec![],
            protocol: fg_protocol::PROTOCOL,
            process_start: 1,
            leases: vec![],
            session: None,
            bulk: false,
        };
        let (c1, s1) = tokio::io::duplex(256 << 10);
        let (c2, s2) = tokio::io::duplex(256 << 10);
        let (client_peer, mut client_in) = Peer::start(
            vec![
                Conn::over_stream(c1, TransportKind::Tcp),
                Conn::over_stream(c2, TransportKind::Tcp),
            ],
            hello.clone(),
        );
        let (server_peer, mut server_in) = Peer::start(
            vec![Conn::over_stream(s1, TransportKind::Tcp)],
            hello,
        );
        let link = Arc::new(PublishLink::with_pipe(client_peer.clone(), 99));
        let link_rx = link.clone();
        let client_router = tokio::spawn(async move {
            while let Some(frame) = client_in.recv().await {
                if let Message::Published { pipe, key, ack } = frame.message
                    && pipe == link_rx.pipe_id()
                {
                    link_rx.published(key, Ok(ack));
                }
            }
        });
        // Multi-chunk path payload (> CHUNK_PAYLOAD=14 KiB, <= PATH_MAX=256 KiB) striped across
        // both client path sockets: the chunk routed to `c2` is lost because `s2` never reads it.
        let mut b = Body::builder();
        b.push(bytes::Bytes::from(vec![7u8; 32 << 10]));
        let req = PublishReq {
            publish: Publish {
                job: "job-1".into(),
                generation: 1,
                node: "node-1".into(),
                parts: vec![],
                ranges: vec![],
                calls: vec![],
                covered: vec![],
                lease_done: false,
                now: true,
                error: None,
                first_errors: vec![],
                shrunk: None,
            },
            inline: Arc::new(vec![]),
            body: Arc::new(b.finish()),
            spilled: None,
        };
        let send_task = {
            let link = link.clone();
            tokio::spawn(async move { link.send(1, &req).await })
        };
        // Give the initial chunked send time to stripe across c1 + c2, then drop s2 so the
        // chunk on c2 is lost and client_peer notifies socket_drops.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(s2);
        // Server must now receive the resent complete Publish on the surviving socket s1.
        let got = tokio::time::timeout(Duration::from_secs(3), server_in.recv())
            .await
            .expect("server must receive resent Publish after secondary socket drop")
            .expect("server incoming open");
        let Message::Publish { env, .. } = got.message else {
            panic!("expected Publish");
        };
        assert_eq!((env.pipe, env.key), (99, 1));
        assert!(!client_peer.is_closed(), "peer stays open on surviving socket");
        server_peer
            .send_message(Message::Published {
                pipe: env.pipe,
                key: env.key,
                ack: PublishAck {
                    versions: vec![Some(42)],
                    budget_full: false,
                    errors: vec![None],
                },
            })
            .await
            .unwrap();
        let ack = tokio::time::timeout(Duration::from_secs(3), send_task)
            .await
            .expect("PublishLink::send must complete after resend")
            .unwrap()
            .unwrap();
        assert_eq!(ack.versions, vec![Some(42)]);
        client_router.abort();
    }
}
