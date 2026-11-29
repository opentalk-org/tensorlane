//! The commit path and the fence (spec 6.1, 6.5-6.27). One lock, no I/O under it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io::Cursor;
use std::ops::Range;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use arrow_array::{
    Array, FixedSizeBinaryArray, Int64Array, LargeBinaryArray, ListArray, RecordBatch, StringArray,
    UInt16Array, UInt64Array,
};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use fg_core::{Error, Key, Result};
use fg_protocol::{
    Added, Body, CallRecord, Committed, Covered, DependsOn, FileRef, FirstError, FragmentRef, Ids,
    IndexKind, IndexSpec, LeasedRange, Notice, Part, PartKind, ProducerRange, Publish, PublishAck,
    WireError,
};
use fg_store::commit::{
    CommitBatch, Committer, Maintenance, ReadFragment, Records, RewriteGroup, UpdatePart,
};
use fg_store::tables::write::{
    DeleteRows, Edit, FragmentDeletes, TakenPart, resolve_deletes, resolve_pos_deletes,
    write_fragment,
};
use fg_store::{CatalogTx, Head, VersionFiles, VersionKind, VersionRow};
use futures::{StreamExt, TryStreamExt};
use lance::index::DatasetIndexExt;
use tokio::sync::{Notify, broadcast, oneshot};
use tokio::task::JoinHandle;
use tracing::{info, warn};

const BLOBS: &str = "blobs.lance";
const CALLS_RECENT: &str = "calls_recent";
const CALLS_RECENT_MOVE_FRAGS: usize = 32;
const RECORDS_COALESCE_MAX: Duration = Duration::from_millis(50);

pub struct Publisher {
    committer: Arc<Committer>,
    notify: broadcast::Sender<Notice>,
    deps: PublishDeps,
    state: Mutex<State>,
    me: Weak<Publisher>,
}

pub struct PublishDeps {
    pub project: String,
    pub store: Arc<fg_store::layout::Store>,
    pub tables: Arc<fg_store::tables::Tables>,
    pub catalog: Arc<fg_store::Catalog>, // plan gap: Catalog is not Clone; Arc
    pub coverage: Arc<Mutex<fg_store::coverage::Coverage>>,
    pub blobs: Arc<fg_store::blobs::Blobs>,
    pub id_pages: Option<Arc<fg_store::disk::IdPages>>,
    pub config: fg_core::Config,
    pub link_bytes_per_s: u64,
    pub test_mode: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FenceWhy {
    Relet,
    Handoff,
    Cancel,
}

pub struct Recovered {
    pub prefixes: Vec<(String, String, String, u64)>,
    pub outputs: Vec<(String, String, u64)>,
    pub calls: Vec<CallRecord>,
    pub covered: Vec<Covered>,
    pub failed: BTreeMap<String, u64>,
    pub id_tails: BTreeMap<String, u64>,
}

pub struct JobTotals {
    pub failed: BTreeMap<String, u64>,
    pub versions: BTreeMap<String, u64>,
    pub error: Option<WireError>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum GenState {
    Running,
    Done,
    Fenced(FenceWhy),
}

struct State {
    tables: HashMap<String, TableState>,
    jobs: HashMap<String, JobPub>,
    acks: HashMap<u64, PendingAck>,
    next_ack: u64,
    deleted: HashSet<Key>, // changed: HashSet, a KeySet cannot answer membership
    inline_bytes: u64,
    budget: u64,
    blobs_indexing: bool,
    blobs_index_dirty: bool,
    blobs_indexed_once: bool,
    blobs_unindexed_rows: u64,
    blobs_unindexed_frags: usize,
    blobs_index_done: Arc<Notify>,
    calls_moving: bool,
    calls_move_dirty: bool,
    calls_moved_pending: usize,
    test_mode: bool,
}

/// Summary of a part currently committing in `run_cycle`, so `drain()` never treats an
/// in-flight dependency as lost.
struct FlightPart {
    job: String,
    table: String,
    kind: PartKind,
    files: Vec<FileRef>,
    pack: Option<String>,
    max_pos: Option<u64>,
    ack: u64,
}

// changed (private): edits, batches, groups and records share one `extras` queue; waits live on each part.
#[derive(Default)]
struct TableState {
    queues: BTreeMap<u64, LeaseQueue>,
    extras: VecDeque<Extra>,
    in_flight: bool,
    timer_at: Option<Instant>,
    waiting: bool,
    first_at: Option<Instant>,
    probe: Option<(Instant, Duration)>,
    tail: HashMap<String, TailRow>,
    schemas: BTreeMap<u64, SchemaRef>,
    refs: JobRefs,
    pending_covered: Vec<Covered>,
    pending: Vec<(CallRecord, i64)>,
    pending_from: Option<u64>,
    flight: Vec<Key>,
    flight_parts: Vec<FlightPart>,
    next_seq: u64,
    declare_lock: Arc<tokio::sync::Mutex<()>>,
    compacting: bool,
    compact_dirty: bool,
    upkeeping: bool,
    upkeep_dirty: bool,
    cache_indexing: bool,
    cache_index_dirty: bool,
    cache_indexed_once: bool,
    cache_unindexed_rows: u64,
    cache_unindexed_frags: usize,
    index_specs: Option<Vec<IndexSpec>>,
}

#[derive(Default)]
struct LeaseQueue {
    parts: VecDeque<QueuedPart>,
    committed_seq: u64,
    acks: BTreeMap<u64, u64>,
    done: BTreeMap<u64, (Option<u64>, Option<WireError>)>,
    failed: bool,
}

struct QueuedPart {
    ack: u64,
    index: usize,
    job: String,
    generation: u64,
    part: Part,
    inline: Option<RecordBatch>,
    ids: Option<RecordBatch>,
    schema: Option<SchemaRef>,
    known: Vec<Key>,
    put: Option<JoinHandle<Result<(FileRef, Option<SchemaRef>)>>>,
    upserts: Vec<RowPlace>,
    noop: Vec<FragmentDeletes>,
    waits: Vec<WaitKey>,
    checking: bool,
    forced: bool,
    taken: bool,
    now: bool,
    lease_done: bool,
    bytes: u64,
    max_pos: Option<u64>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum WaitKey {
    BlobPack {
        pack: String,
    },
    Rows {
        job: String,
        table: String,
        producer: String,
        pos: u64,
    },
    Call {
        call: String,
    },
    Cells {
        table: String,
        column: String,
        fragment: FragmentRef,
    },
    Append {
        table: String,
        generation: u64,
        n: u32,
    },
    BasePos {
        job: String,
        table: String,
        pos: u64,
    },
}

#[derive(Default)]
struct PendingAck {
    job: String,
    versions: Vec<Option<u64>>,
    errors: Vec<Option<WireError>>,
    left: usize,
    unclaimed: usize,
    claimed_records: bool,
    dropped: bool,
    failed: bool,
    calls: Vec<CallRecord>,
    covered: Vec<Covered>,
    ranges: Vec<ProducerRange>,
    tx: Option<oneshot::Sender<Result<PublishAck>>>,
    done: Option<oneshot::Sender<Result<u64>>>,
}

#[derive(Default)]
struct JobPub {
    leases: BTreeMap<u64, (GenState, BTreeSet<String>)>,
    lease_fragments: BTreeMap<u64, BTreeMap<String, Vec<u64>>>,
    column_writers: Vec<(String, String, Option<Key>)>,
    of_bases: HashMap<String, String>,
    codes: BTreeMap<String, Vec<(String, String)>>,
    limited: bool,
    table_max_pos: HashMap<String, u64>,
    prefixes: BTreeMap<(String, String), Prefix>,
    calls_done: HashSet<String>,
    cells_done: HashSet<(String, String, FragmentRef)>,
    packs_done: HashSet<String>,
    versions: BTreeMap<String, u64>,
    tagged: BTreeSet<String>,
    pending_tags: Vec<(String, JoinHandle<Result<()>>)>,
    failed: BTreeMap<String, u64>,
    first_errors: BTreeMap<String, FirstError>,
    open: usize,
    catalog_open: usize,
    pending_records: Vec<oneshot::Receiver<Result<u64>>>,
    settled: Arc<Notify>,
    error: Option<WireError>,
}

/// prefix: the first leased position not committed (u64::MAX: all); Rows{pos} is met when prefix > pos.
#[derive(Default)]
struct Prefix {
    leased: Vec<Range<u64>>,
    committed: Vec<Range<u64>>,
    prefix: u64,
    holders: BTreeSet<u64>,
}

struct TailRow {
    pos: Vec<i64>,
    job: String,
    parent: Option<String>,
    place: RowPlace,
}

#[derive(Clone, Copy, Debug)]
enum RowPlace {
    Uncommitted { fragment: FragmentRef, offset: u32 },
    Committed { address: u64 },
}

#[derive(Default)]
struct JobRefs {
    ids: HashMap<(u64, u32), u64>,
    committed: HashMap<u64, Vec<(u32, u32)>>,
}

enum Extra {
    Edit(Edit, Range<u64>, Reply),
    Batch(CommitBatch, Reply),
    Rewrites(Vec<RewriteGroup>, Instant, Reply),
    Records(Records, Instant, Reply),
}

enum Reply {
    Version(oneshot::Sender<Result<u64>>),
    Groups(oneshot::Sender<Option<u64>>),
    Nobody,
}

#[derive(Default)]
struct Cycle {
    table: String,
    kind: Option<VersionKind>,
    jobs: Vec<String>,
    last_of: Vec<String>,
    parts: Vec<QueuedPart>,
    failed: Vec<(QueuedPart, Error)>,
    extras: Vec<Extra>,
    batch: Option<CommitBatch>,
    replies: Vec<Reply>,
    carry: Vec<RewriteGroup>,
    records: Records,
    hit_calls: Vec<CallRecord>,
    whole: Vec<u64>,
    ranges: Vec<ProducerRange>,
    old: Option<Head>,
    files: VersionFiles,
    new_fragments: Vec<u64>,
    moves: bool,
}

struct Built {
    schema: SchemaRef,
    earlier: Vec<TakenPart>,
    keys: Vec<[u8; 32]>,
    bytes: Vec<Vec<u8>>,
    seen: HashSet<Key>,
    blob_batches: Vec<RecordBatch>,
    partial_cells: HashMap<(u64, Vec<String>), RecordBatch>,
}

type Rest = Vec<(String, Vec<i64>, Option<String>, FragmentRef, u32)>;
type Decoded = (Option<RecordBatch>, Option<SchemaRef>, Vec<Key>);

impl Reply {
    fn send(self, r: &Result<u64>) {
        match self {
            Reply::Version(tx) => drop(tx.send(r.as_ref().map(|v| *v).map_err(again))),
            Reply::Groups(tx) => drop(tx.send(r.as_ref().ok().copied())),
            Reply::Nobody => {}
        }
    }
}

impl Publisher {
    pub fn new(
        committer: Arc<Committer>,
        notify: broadcast::Sender<Notice>,
        deps: PublishDeps,
    ) -> Arc<Self> {
        let budget = deps.link_bytes_per_s / 5;
        let st = State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: deps.test_mode,
        };
        Arc::new_cyclic(|me| Publisher {
            committer,
            notify,
            deps,
            state: Mutex::new(st),
            me: me.clone(),
        })
    }

    pub fn check_generation(&self, job: &str, generation: u64) -> Result<()> {
        gen_check(&self.state.lock().unwrap(), job, generation)
    }

    pub fn submit(
        &self,
        mut p: Publish,
        inline: Vec<Option<RecordBatch>>,
        body: Body,
    ) -> oneshot::Receiver<Result<PublishAck>> {
        for part in &mut p.parts {
            if part.table == "fg.calls" && part.kind == PartKind::Append {
                part.table = CALLS_RECENT.to_string();
            }
        }
        let (tx, rx) = oneshot::channel();
        let mut st = self.state.lock().unwrap();
        // 6.6 before 6.5: a resend is answered from its pending ack or done map even past the fence.
        match resend(&st, &p) {
            Some(Ok(ack)) => {
                if let Some(pa) = st.acks.get_mut(&ack) {
                    pa.tx = Some(tx)
                }
                return rx;
            }
            Some(Err(done)) => {
                if p.lease_done
                    && let Some(me) = self.me.upgrade()
                    && let Some((s, w)) = st
                        .jobs
                        .get_mut(&p.job)
                        .and_then(|j| j.leases.get_mut(&p.generation))
                    && *s == GenState::Running
                {
                    *s = GenState::Done;
                    let wakes: Vec<String> = w.iter().cloned().collect();
                    for t in &wakes {
                        me.maybe_start(&mut st, t);
                    }
                }
                let _ = tx.send(Ok(done));
                return rx;
            }
            None => {}
        }
        let decoded = gen_check(&st, &p.job, p.generation).and_then(|_| {
            p.parts
                .iter()
                .map(|x| decode_part(x, &body))
                .collect::<Result<Vec<_>>>()
        });
        let (decoded, me) = match (decoded, self.me.upgrade()) {
            (Ok(d), Some(me)) => (d, me),
            (r, _) => {
                let _ = tx.send(Err(r.err().unwrap_or(Error::Cancelled)));
                return rx;
            }
        };
        let n = p.parts.len();
        let mut versions = vec![None; n];
        let mut errors = vec![None; n];
        let mut skip = vec![false; n];
        let mut new_count = 0usize;
        for (i, part) in p.parts.iter().enumerate() {
            if let Some(lq) = st
                .tables
                .get(&part.table)
                .and_then(|t| t.queues.get(&p.generation))
            {
                if let Some((ver, err)) = lq.done.get(&part.seq) {
                    versions[i] = *ver;
                    errors[i] = err.clone();
                    skip[i] = true;
                    continue;
                }
                if part.seq <= lq.committed_seq {
                    versions[i] = st
                        .jobs
                        .get(&p.job)
                        .and_then(|j| j.versions.get(&part.table).copied());
                    skip[i] = true;
                    continue;
                }
                if lq.acks.contains_key(&part.seq) {
                    skip[i] = true;
                    continue;
                }
            }
            new_count += 1;
        }
        let pa = PendingAck {
            job: p.job.clone(),
            versions,
            errors,
            left: new_count,
            unclaimed: new_count,
            calls: p.calls,
            covered: p.covered,
            ranges: p.ranges,
            tx: Some(tx),
            ..Default::default()
        };
        let ack = new_ack(&mut st, pa);
        if let Some(jp) = st.jobs.get_mut(&p.job) {
            p.first_errors
                .into_iter()
                .for_each(|fe| drop(jp.first_errors.entry(fe.op.clone()).or_insert(fe)));
            for (part, batch) in p.parts.iter().zip(inline.iter()) {
                if part.table != "fg.errors" {
                    continue;
                }
                let Some(b) = batch.as_ref() else { continue };
                let (Some(ops), Some(types), Some(msgs)) = (
                    string_col(b, "op"),
                    string_col(b, "error_type"),
                    string_col(b, "message"),
                ) else {
                    continue;
                };
                for i in 0..b.num_rows() {
                    if ops.is_null(i) {
                        continue;
                    }
                    let op = ops.value(i);
                    if op.is_empty() || jp.first_errors.contains_key(op) {
                        continue;
                    }
                    jp.first_errors.insert(
                        op.to_string(),
                        FirstError {
                            op: op.to_string(),
                            error_type: if types.is_null(i) {
                                String::new()
                            } else {
                                types.value(i).to_string()
                            },
                            message: if msgs.is_null(i) {
                                String::new()
                            } else {
                                msgs.value(i).to_string()
                            },
                        },
                    );
                }
            }
            jp.error = jp.error.take().or(p.error);
        }
        let mut tables: BTreeSet<String> = p.parts.iter().map(|x| x.table.clone()).collect();
        let rows = inline.into_iter().chain(std::iter::repeat(None));
        let mut any_new_waits = false;
        for (index, ((part, rows), dec)) in p.parts.into_iter().zip(rows).zip(decoded).enumerate() {
            if skip[index] {
                continue;
            }
            any_new_waits |= me.enqueue(
                &mut st,
                (ack, index),
                &p.job,
                p.generation,
                part,
                rows,
                dec,
                (p.now, p.lease_done),
            );
        }
        let mut finished_writes = BTreeSet::new();
        if p.lease_done
            && let Some((s, w)) = st
                .jobs
                .get_mut(&p.job)
                .and_then(|j| j.leases.get_mut(&p.generation))
            && *s == GenState::Running
        {
            *s = GenState::Done;
            finished_writes.extend(w.iter().cloned());
        }
        if p.lease_done || p.now {
            for (t, ts) in st.tables.iter_mut() {
                if let Some(q) = ts.queues.get_mut(&p.generation)
                    && !q.parts.is_empty()
                {
                    for qp in &mut q.parts {
                        qp.now |= p.now;
                        qp.lease_done |= p.lease_done;
                    }
                    tables.insert(t.clone());
                }
            }
        }
        tables.extend(finished_writes);
        if new_count == 0 {
            // No new part: its ranges apply now, its records ride the next calls_recent cycle.
            apply_ranges(&mut st, ack);
            let pa = st.acks.get_mut(&ack).expect("inserted above");
            let r = Records {
                calls: std::mem::take(&mut pa.calls),
                covered: std::mem::take(&mut pa.covered),
            };
            if !r.calls.is_empty() || !r.covered.is_empty() {
                let (rtx, rrx) = oneshot::channel();
                table_mut(&mut st, CALLS_RECENT)
                    .extras
                    .push_back(Extra::Records(r, Instant::now(), Reply::Version(rtx)));
                if let Some(jp) = st.jobs.get_mut(&p.job) {
                    jp.pending_records.push(rrx);
                }
                tables.insert(CALLS_RECENT.to_string());
            }
        }
        if p.lease_done {
            me.maybe_spawn_final_tags(&mut st, std::slice::from_ref(&p.job));
        }
        ack_due(&mut st, ack);
        let woken = if new_count == 0 || p.lease_done || any_new_waits {
            mark_ready(&mut st, std::slice::from_ref(&p.job))
        } else {
            Vec::new()
        };
        tables
            .iter()
            .chain(&woken)
            .for_each(|t| me.maybe_start(&mut st, t));
        rx
    }

    pub fn submit_batch(&self, batch: CommitBatch) -> oneshot::Receiver<Result<u64>> {
        self.push_extra(&batch.table.clone(), |tx| {
            Extra::Batch(batch, Reply::Version(tx))
        })
    }

    pub fn submit_rewrites(
        &self,
        table: &str,
        groups: Vec<RewriteGroup>,
    ) -> oneshot::Receiver<Option<u64>> {
        self.push_extra(table, |tx| {
            Extra::Rewrites(groups, Instant::now(), Reply::Groups(tx))
        })
    }

    /// 6.17: edits serialize through the per-table cycle queue so concurrent edits see each
    /// other's `_id`s and same-cycle append+delete resolves against the appended batch.
    pub fn submit_edit(
        &self,
        table: &str,
        edit: Edit,
        positions: Range<u64>,
    ) -> oneshot::Receiver<Result<u64>> {
        self.push_extra(table, |tx| Extra::Edit(edit, positions, Reply::Version(tx)))
    }

    pub fn submit_parts(
        &self,
        table: &str,
        job: Option<&str>,
        parts: Vec<(Part, Option<RecordBatch>)>,
    ) -> oneshot::Receiver<Result<u64>> {
        let with_schemas = parts.into_iter().map(|(p, r)| (p, r, None)).collect();
        self.submit_parts_with_schemas(table, job, with_schemas)
    }

    pub(crate) fn submit_parts_with_schemas(
        &self,
        table: &str,
        job: Option<&str>,
        parts: Vec<(Part, Option<RecordBatch>, Option<SchemaRef>)>,
    ) -> oneshot::Receiver<Result<u64>> {
        let (tx, rx) = oneshot::channel();
        let Some(me) = self.me.upgrade() else {
            return rx;
        };
        let (job, n) = (job.unwrap_or("").to_string(), parts.len());
        let mut st = self.state.lock().unwrap();
        let ack = new_ack(
            &mut st,
            PendingAck {
                job: job.clone(),
                versions: vec![None; n],
                errors: vec![None; n],
                left: n,
                unclaimed: n,
                done: Some(tx),
                ..Default::default()
            },
        );
        for (index, (mut part, rows, schema)) in parts.into_iter().enumerate() {
            let ts = table_mut(&mut st, table);
            ts.next_seq += 1;
            (part.seq, part.table) = (ts.next_seq, table.to_string());
            let _ = me.enqueue(
                &mut st,
                (ack, index),
                &job,
                0,
                part,
                rows,
                (None, schema, Vec::new()),
                (true, false),
            );
        }
        ack_due(&mut st, ack);
        me.maybe_start(&mut st, table);
        rx
    }

    pub fn submit_records(&self, records: Vec<CallRecord>) -> oneshot::Receiver<Result<u64>> {
        self.push_extra(CALLS_RECENT, |tx| {
            Extra::Records(
                Records {
                    calls: records,
                    covered: Vec::new(),
                },
                Instant::now(),
                Reply::Version(tx),
            )
        })
    }

    /// 6.21, 5.44: then the output tags no last cycle carried.
    pub async fn settle(self: &Arc<Self>, job: &str) -> Result<()> {
        {
            let mut st = self.state.lock().unwrap();
            let woken = mark_ready(&mut st, &[job.to_string()]);
            let mut tables: BTreeSet<String> = st
                .tables
                .iter()
                .filter(|(_, ts)| {
                    ts.queues
                        .values()
                        .any(|q| q.parts.iter().any(|p| p.job == job))
                })
                .map(|(t, _)| t.clone())
                .collect();
            tables.extend(woken);
            for t in tables {
                if let Some(ts) = st.tables.get_mut(&t) {
                    ts.waiting = true;
                }
                self.maybe_start(&mut st, &t);
            }
        }
        self.wait_for(job, |_, j| j.open > 0 || j.catalog_open > 0)
            .await;
        let record_rxs: Vec<oneshot::Receiver<Result<u64>>> = {
            let mut st = self.state.lock().unwrap();
            let rxs = st
                .jobs
                .get_mut(job)
                .map(|jp| std::mem::take(&mut jp.pending_records))
                .unwrap_or_default();
            if !rxs.is_empty() {
                table_mut(&mut st, CALLS_RECENT).waiting = true;
                self.maybe_start(&mut st, CALLS_RECENT);
            }
            rxs
        };
        for rx in record_rxs {
            let _ = rx.await;
        }
        let (pending_tags, todo): (Vec<(String, JoinHandle<Result<()>>)>, Vec<(String, u64)>) = {
            let mut st = self.state.lock().unwrap();
            let Some(jp) = st.jobs.get_mut(job) else {
                return Ok(());
            };
            let pending_tags = std::mem::take(&mut jp.pending_tags);
            let written: BTreeSet<String> = jp
                .leases
                .values()
                .flat_map(|(_, w)| w.iter().cloned())
                .collect();
            let todo = written
                .into_iter()
                .filter(|t| !jp.tagged.contains(t))
                .filter_map(|t| Some((t.clone(), *jp.versions.get(&t)?)))
                .collect();
            (pending_tags, todo)
        };
        let pending_fut =
            futures::future::try_join_all(pending_tags.into_iter().map(|(_, h)| async move {
                h.await
                    .map_err(|e| Error::Storage(format!("output tag task: {e}")))?
            }));
        let todo_fut =
            futures::future::try_join_all(todo.iter().map(|(t, v)| self.tag_alone(t, job, *v)));
        tokio::try_join!(pending_fut, todo_fut)?;
        if let Some(jp) = self.state.lock().unwrap().jobs.get_mut(job) {
            jp.tagged.extend(todo.into_iter().map(|(t, _)| t))
        }
        loop {
            let n = {
                let st = self.state.lock().unwrap();
                if !st.blobs_indexing {
                    break;
                }
                st.blobs_index_done.clone()
            };
            let _ = tokio::time::timeout(Duration::from_millis(50), n.notified()).await;
        }
        Ok(())
    }

    pub async fn recover(
        &self,
        tables: &[String],
        since: &BTreeMap<String, u64>,
    ) -> Result<Recovered> {
        let tbl = &self.deps.tables;
        let read = futures::future::try_join_all(tables.iter().map(|t| async move {
            Ok::<_, Error>((
                t.clone(),
                tbl.versions_since(t, since.get(t).copied().unwrap_or(0))
                    .await?,
            ))
        }))
        .await?;
        // Build (table, generation, n) -> fragment_id from live manifests so any unresolved
        // FragmentRef::Job coverage rows in sidecars can be resolved on recovery.
        let mut job_refs: HashMap<(String, u64, u32), u64> = HashMap::new();
        for t in tables {
            if let Ok(head) = tbl.head(t).await {
                for f in head.dataset.manifest().fragments.iter() {
                    if let Some((g, n)) = f
                        .files
                        .first()
                        .and_then(|d| fg_store::tables::write::parse_job_file(&d.path))
                    {
                        job_refs.insert((t.clone(), g, n), f.id);
                    }
                }
            }
        }
        let (mut rows, mut recs, mut prefixes, mut outputs) =
            (Vec::new(), Records::default(), Vec::new(), BTreeMap::new());
        let mut recovered_codes: BTreeMap<String, Vec<(String, String, String)>> = BTreeMap::new();
        let mut recovered_limited: BTreeSet<String> = BTreeSet::new();
        for (table, versions) in read {
            let mut ranges = None;
            for (row, r, props) in versions {
                row.jobs
                    .iter()
                    .for_each(|j| drop(outputs.insert((j.clone(), table.clone()), row.version)));
                ranges = props.get("fg.ranges").cloned().or(ranges);
                if let Some(raw) = props.get("fg.codes")
                    && let Ok(entries) =
                        serde_json::from_str::<Vec<(String, String, String, bool)>>(raw)
                {
                    for (j, part, code, lim) in entries {
                        recovered_codes.entry(j.clone()).or_default().push((
                            table.clone(),
                            part,
                            code,
                        ));
                        if lim {
                            recovered_limited.insert(j);
                        }
                    }
                }
                let from = props
                    .get("fg.pending_from")
                    .and_then(|v| v.parse::<u64>().ok());
                if let Some(r) = r {
                    if table == CALLS_RECENT && from.is_some_and(|f| row.version >= f) {
                        let mut st = self.state.lock().unwrap();
                        let ts = table_mut(&mut st, CALLS_RECENT);
                        ts.pending
                            .extend(r.calls.iter().cloned().map(|c| (c, row.time)));
                        ts.pending_from = from;
                    }
                    recs.calls.extend(r.calls);
                    for mut cv in r.covered {
                        if let FragmentRef::Job { generation, n } = cv.fragment
                            && let Some(&id) = job_refs.get(&(cv.table.clone(), generation, n))
                        {
                            cv.fragment = FragmentRef::Id(id);
                        }
                        if matches!(cv.fragment, FragmentRef::Id(_)) {
                            recs.covered.push(cv);
                        }
                    }
                }
                rows.push(row);
            }
            let list: Vec<(String, String, u64, u64)> = ranges
                .map(|j| serde_json::from_str(&j))
                .transpose()
                .map_err(Error::storage)?
                .unwrap_or_default();
            // Group ranges by (job, producer), merge them, and compute true contiguous prefix from 0.
            let mut by_jp: BTreeMap<(String, String), Vec<Range<u64>>> = BTreeMap::new();
            for (job, producer, lo, hi) in list {
                merge_range(by_jp.entry((job, producer)).or_default(), lo..hi);
            }
            for ((job, producer), merged) in by_jp {
                let hi = merged.first().filter(|r| r.start == 0).map_or(0, |r| r.end);
                prefixes.push((job, table.clone(), producer, hi));
            }
        }
        self.write_catalog(self.deps.catalog.begin().await?, &rows, &recs)
            .await?;
        if !recovered_codes.is_empty() || !recovered_limited.is_empty() {
            let mut tx = self.deps.catalog.begin().await?;
            for (j, entries) in &recovered_codes {
                tx.record_codes(&self.deps.project, j, entries).await?;
            }
            for j in &recovered_limited {
                tx.mark_limited(&self.deps.project, j).await?;
            }
            tx.commit().await?;
        }
        self.deps.coverage.lock().unwrap().record(&recs.covered);
        let outputs: Vec<(String, String, u64)> =
            outputs.into_iter().map(|((j, t), v)| (j, t, v)).collect();
        if !outputs.is_empty() {
            let mut by_job: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
            for (j, t, v) in &outputs {
                let entry = by_job.entry(j.clone()).or_default();
                entry
                    .entry(t.clone())
                    .and_modify(|cur| *cur = (*cur).max(*v))
                    .or_insert(*v);
            }
            let mut updates: Vec<(String, String)> = Vec::new();
            for (j, mut map) in by_job {
                if let Ok(Some(jr)) = self.deps.catalog.job(&self.deps.project, &j).await {
                    if let Ok(existing) = serde_json::from_str::<BTreeMap<String, u64>>(&jr.outputs)
                    {
                        for (t, v) in existing {
                            map.entry(t)
                                .and_modify(|cur| *cur = (*cur).max(v))
                                .or_insert(v);
                        }
                    }
                    let json = serde_json::to_string(&map).map_err(Error::storage)?;
                    updates.push((j, json));
                }
            }
            if !updates.is_empty() {
                let mut tx = self.deps.catalog.begin().await?;
                for (j, json) in &updates {
                    tx.set_job_outputs(&self.deps.project, j, json).await?;
                }
                tx.commit().await?;
            }
        }
        // Restore recovered outputs and prefixes into publisher memory for recovered jobs.
        {
            let mut st = self.state.lock().unwrap();
            for ((t, g, n), id) in job_refs {
                table_mut(&mut st, &t).refs.ids.insert((g, n), id);
            }
            for (job, table, version) in &outputs {
                st.jobs
                    .entry(job.clone())
                    .or_default()
                    .versions
                    .insert(table.clone(), *version);
            }
            for (job, table, producer, hi) in &prefixes {
                if *hi > 0 {
                    let jp = st.jobs.entry(job.clone()).or_default();
                    let p = jp
                        .prefixes
                        .entry((table.clone(), producer.clone()))
                        .or_default();
                    merge_range(&mut p.committed, 0..*hi);
                    p.prefix = prefix_of(&p.leased, &p.committed);
                }
            }
        }
        Ok(Recovered {
            prefixes,
            outputs,
            calls: recs.calls,
            covered: recs.covered,
            failed: BTreeMap::new(),
            id_tails: BTreeMap::new(),
        })
    }

    pub(crate) fn set_job_column_writers(
        &self,
        job: &str,
        writers: Vec<(String, String, Option<Key>)>,
    ) {
        let mut st = self.state.lock().unwrap();
        st.jobs.entry(job.to_string()).or_default().column_writers = writers;
    }

    pub(crate) fn set_job_of_bases(&self, job: &str, of_bases: HashMap<String, String>) {
        let mut st = self.state.lock().unwrap();
        st.jobs.entry(job.to_string()).or_default().of_bases = of_bases;
    }

    pub(crate) fn set_job_codes(
        &self,
        job: &str,
        codes: Vec<(String, String, String)>,
        limited: bool,
    ) {
        let mut st = self.state.lock().unwrap();
        let jp = st.jobs.entry(job.to_string()).or_default();
        jp.limited = limited;
        for (table, part, code) in codes {
            jp.codes.entry(table).or_default().push((part, code));
        }
    }

    pub fn has_lease(&self, job: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .jobs
            .get(job)
            .is_some_and(|j| !j.leases.is_empty())
    }

    pub(crate) fn set_index_specs(&self, table: &str, specs: Vec<IndexSpec>) {
        let mut st = self.state.lock().unwrap();
        table_mut(&mut st, table).index_specs = Some(specs);
    }

    pub(crate) fn has_index_specs(&self, table: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .tables
            .get(table)
            .is_some_and(|ts| ts.index_specs.is_some())
    }

    pub(crate) fn index_specs_for(&self, table: &str) -> Option<Vec<IndexSpec>> {
        self.state
            .lock()
            .unwrap()
            .tables
            .get(table)
            .and_then(|ts| ts.index_specs.clone())
    }

    fn open_fragments_for(&self, table: &str, head: &Head) -> BTreeSet<u64> {
        let all_frags: Vec<u64> = head
            .dataset
            .manifest()
            .fragments
            .iter()
            .map(|f| f.id)
            .collect();
        let refs = Committer::job_refs(head);
        let st = self.state.lock().unwrap();
        let cov = self.deps.coverage.lock().unwrap();
        open_fragments_in(&st, &cov, table, head.version, &all_frags, &refs)
    }

    pub(crate) fn maybe_compact(self: &Arc<Self>, table: &str) {
        if table.starts_with("fg.") || table == CALLS_RECENT || table.starts_with("cache:") {
            return;
        }
        {
            let mut st = self.state.lock().unwrap();
            let ts = table_mut(&mut st, table);
            ts.compact_dirty = true;
            if ts.compacting {
                return;
            }
            ts.compacting = true;
        }
        let me = Arc::clone(self);
        let table = table.to_string();
        tokio::spawn(async move {
            let mut retries = 0u32;
            loop {
                {
                    let mut st = me.state.lock().unwrap();
                    let ts = table_mut(&mut st, &table);
                    if !ts.compact_dirty {
                        ts.compacting = false;
                        return;
                    }
                    ts.compact_dirty = false;
                }
                let Ok(head) = me.deps.tables.head(&table).await else {
                    continue;
                };
                if table == BLOBS && head.dataset.manifest().fragments.len() < 32 {
                    continue;
                }
                let open = me.open_fragments_for(&table, &head);
                match fg_store::tables::compact::compact(&me.deps.tables, &table, &open).await {
                    Ok(groups) if !groups.is_empty() => {
                        match me.submit_rewrites(&table, groups).await {
                            Ok(Some(_)) => {
                                retries = 0;
                            }
                            Ok(None) if retries < 3 => {
                                retries += 1;
                                table_mut(&mut me.state.lock().unwrap(), &table).compact_dirty =
                                    true;
                            }
                            Ok(None) | Err(_) => {}
                        }
                    }
                    Ok(_) => {}
                    Err(e) => warn!(table = %table, "compaction: {e}"),
                }
            }
        });
    }

    fn maybe_upkeep(self: &Arc<Self>, table: &str, force: bool) {
        if table.starts_with("fg.")
            || table == CALLS_RECENT
            || table == BLOBS
            || table.starts_with("cache:")
        {
            return;
        }
        {
            let mut st = self.state.lock().unwrap();
            let ts = table_mut(&mut st, table);
            let has_specs = ts.index_specs.as_ref().is_some_and(|s| !s.is_empty());
            let large = self
                .deps
                .tables
                .held(table)
                .is_some_and(|h| h.rows >= fg_store::tables::indexes::ZONE_ROWS);
            if !force && !has_specs && !large {
                return;
            }
            ts.upkeep_dirty = true;
            if ts.upkeeping {
                return;
            }
            ts.upkeeping = true;
        }
        let me = Arc::clone(self);
        let table = table.to_string();
        tokio::spawn(async move {
            loop {
                let specs_opt = {
                    let mut st = me.state.lock().unwrap();
                    let ts = table_mut(&mut st, &table);
                    if !ts.upkeep_dirty {
                        ts.upkeeping = false;
                        return;
                    }
                    ts.upkeep_dirty = false;
                    ts.index_specs.clone()
                };
                let specs = match specs_opt {
                    Some(s) => s,
                    None => {
                        let Ok(head) = me.deps.tables.head(&table).await else {
                            continue;
                        };
                        let Ok(idxs) = head.dataset.load_indices().await else {
                            continue;
                        };
                        let mut cols: BTreeSet<String> = BTreeSet::new();
                        for i in idxs.iter() {
                            if let Some(c) = i.name.strip_prefix("__fg_btree_") {
                                cols.insert(c.to_string());
                            }
                        }
                        if cols.is_empty() && head.rows < fg_store::tables::indexes::ZONE_ROWS {
                            continue;
                        }
                        cols.into_iter()
                            .map(|column| IndexSpec {
                                column,
                                kind: IndexKind::BTree,
                            })
                            .collect()
                    }
                };
                match fg_store::tables::indexes::upkeep(&me.deps.tables, &table, &specs).await {
                    Ok(batches) => {
                        for b in batches {
                            let _ = me.submit_batch(b).await;
                        }
                    }
                    Err(e) => warn!(table = %table, "index upkeep: {e}"),
                }
            }
        });
    }

    fn spawn_blobs_index(self: &Arc<Self>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                {
                    let mut st = me.state.lock().unwrap();
                    if !st.blobs_index_dirty {
                        st.blobs_indexing = false;
                        st.blobs_index_done.notify_waiters();
                        return;
                    }
                    st.blobs_index_dirty = false;
                }
                match fg_store::tables::indexes::index_blobs(&me.deps.tables).await {
                    Ok(Some(batch)) => {
                        if matches!(me.submit_batch(batch).await, Ok(Ok(_))) {
                            // Re-check once so a delta that pushed segments past MAX_SEGMENTS
                            // triggers a size-tiered merge without waiting for another 65k rows.
                            let mut st = me.state.lock().unwrap();
                            st.blobs_indexed_once = true;
                            st.blobs_unindexed_rows = 0;
                            st.blobs_unindexed_frags = 0;
                            st.blobs_index_dirty = true;
                        }
                    }
                    Ok(None) => {
                        let mut st = me.state.lock().unwrap();
                        st.blobs_indexed_once = true;
                        st.blobs_unindexed_rows = 0;
                        st.blobs_unindexed_frags = 0;
                    }
                    Err(e) => warn!("blobs hash_idx: {e}"),
                }
            }
        });
    }

    fn spawn_cache_index(self: &Arc<Self>, table: String) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                {
                    let mut st = me.state.lock().unwrap();
                    let ts = table_mut(&mut st, &table);
                    if !ts.cache_index_dirty {
                        ts.cache_indexing = false;
                        return;
                    }
                    ts.cache_index_dirty = false;
                }
                match fg_store::tables::indexes::index_cache(&me.deps.tables, &table).await {
                    Ok(Some(batch)) => {
                        if matches!(me.submit_batch(batch).await, Ok(Ok(_))) {
                            // Re-check once so multi-segment initial catchup (<= MAX_MERGE_ROWS
                            // per build) or post-delta tier merge finishes automatically.
                            let mut st = me.state.lock().unwrap();
                            let ts = table_mut(&mut st, &table);
                            ts.cache_indexed_once = true;
                            ts.cache_unindexed_rows = 0;
                            ts.cache_unindexed_frags = 0;
                            ts.cache_index_dirty = true;
                        }
                    }
                    Ok(None) => {
                        let mut st = me.state.lock().unwrap();
                        let ts = table_mut(&mut st, &table);
                        ts.cache_indexed_once = true;
                        ts.cache_unindexed_rows = 0;
                        ts.cache_unindexed_frags = 0;
                    }
                    Err(e) => warn!(table = %table, "cache __fg_key_idx: {e}"),
                }
            }
        });
    }

    /// Spec 5.50: once `calls_recent` passes 32 fragments, move them (and any pending records)
    /// into `fg.calls` with one Append there and one Delete of exactly those fragments here.
    fn maybe_move_calls(self: &Arc<Self>) {
        {
            let mut st = self.state.lock().unwrap();
            st.calls_move_dirty = true;
            if st.calls_moving {
                return;
            }
            st.calls_moving = true;
        }
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                {
                    let mut st = me.state.lock().unwrap();
                    if !st.calls_move_dirty {
                        st.calls_moving = false;
                        return;
                    }
                    st.calls_move_dirty = false;
                }
                if let Err(e) = me.move_calls_once().await {
                    warn!("calls_recent move: {e}");
                }
            }
        });
    }

    async fn move_calls_once(&self) -> Result<()> {
        let (pending_len, pending_batch) = {
            let st = self.state.lock().unwrap();
            match st.tables.get(CALLS_RECENT) {
                Some(ts) if !ts.pending.is_empty() => {
                    (ts.pending.len(), pending_events_batch(&ts.pending))
                }
                _ => (0, None),
            }
        };
        let recent_head = match self.deps.tables.head(CALLS_RECENT).await {
            Ok(h) => h,
            Err(Error::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let frags = recent_head.dataset.manifest().fragments.as_ref().clone();
        if frags.len() <= CALLS_RECENT_MOVE_FRAGS {
            return Ok(());
        }
        let mut scan = recent_head.dataset.scan();
        scan.with_fragments(frags.clone());
        let raw_batches: Vec<RecordBatch> = scan
            .try_into_stream()
            .await
            .map_err(|e| Error::Storage(e.to_string()))?
            .try_collect()
            .await
            .map_err(|e| Error::Storage(e.to_string()))?;
        let calls_head = self.ensure_head("fg.calls", None).await?;
        let target_schema = calls_head.schema.clone();
        let mut batches: Vec<RecordBatch> = Vec::with_capacity(raw_batches.len() + 1);
        for b in raw_batches {
            if b.num_rows() > 0 {
                batches.push(fg_store::tables::schema::align_to_schema(
                    &b,
                    &target_schema,
                )?);
            }
        }
        if let Some(pb) = pending_batch
            && pb.num_rows() > 0
        {
            batches.push(fg_store::tables::schema::align_to_schema(
                &pb,
                &target_schema,
            )?);
        }
        if !batches.is_empty() {
            let combined = datafusion::arrow::compute::concat_batches(&target_schema, &batches)
                .map_err(Error::storage)?;
            let store = self.store_for("fg.calls")?;
            let (file, _) = write_fragment(
                &store,
                "fg.calls",
                &target_schema,
                FragmentRef::Id(0),
                combined,
            )
            .await?;
            let mut append = CommitBatch::new("fg.calls", VersionKind::Move, Vec::new());
            append.appends.push(file);
            self.submit_batch(append)
                .await
                .map_err(|_| Error::Cancelled)??;
        }
        let rewrites: Vec<RewriteGroup> = frags
            .into_iter()
            .map(|f| RewriteGroup {
                old: vec![ReadFragment {
                    id: f.id,
                    deletion_file: f.deletion_file.as_ref().map(|d| d.id),
                    files: f.files.iter().map(|d| d.path.clone()).collect(),
                }],
                new: Vec::new(),
            })
            .collect();
        let mut del = CommitBatch::new(CALLS_RECENT, VersionKind::Move, Vec::new());
        del.rewrites = rewrites;
        self.state.lock().unwrap().calls_moved_pending = pending_len;
        let res = self.submit_batch(del).await.map_err(|_| Error::Cancelled)?;
        if res.is_err() {
            self.state.lock().unwrap().calls_moved_pending = 0;
        }
        res?;
        Ok(())
    }

    pub(crate) fn set_lease_fragments(
        &self,
        job: &str,
        generation: u64,
        fragments: BTreeMap<String, Vec<u64>>,
    ) {
        let mut st = self.state.lock().unwrap();
        if let Some(jp) = st.jobs.get_mut(job) {
            jp.lease_fragments.insert(generation, fragments);
        }
    }

    pub(crate) async fn open_fragments(&self) -> HashMap<String, BTreeSet<u64>> {
        let (mut out, candidates) = {
            let st = self.state.lock().unwrap();
            let mut out: HashMap<String, BTreeSet<u64>> = HashMap::new();
            let mut candidates: BTreeSet<String> = BTreeSet::new();
            for jp in st.jobs.values() {
                for (t, _, _) in &jp.column_writers {
                    candidates.insert(t.clone());
                }
                for (g, (state, writers)) in &jp.leases {
                    if *state == GenState::Running {
                        for t in writers {
                            candidates.insert(t.clone());
                        }
                        if let Some(frags) = jp.lease_fragments.get(g) {
                            for (t, ids) in frags {
                                candidates.insert(t.clone());
                                out.entry(t.clone())
                                    .or_default()
                                    .extend(ids.iter().copied());
                            }
                        }
                    }
                }
            }
            for (t, ts) in &st.tables {
                if ts.queues.values().any(|q| !q.parts.is_empty()) {
                    candidates.insert(t.clone());
                }
            }
            (out, candidates)
        };
        for table in candidates {
            if let Ok(head) = self.deps.tables.head(&table).await {
                let frags = self.open_fragments_for(&table, &head);
                if !frags.is_empty() {
                    out.entry(table).or_default().extend(frags);
                }
            }
        }
        out.retain(|_, ids| !ids.is_empty());
        out
    }

    pub(crate) fn rename_table(&self, old: &str, new: &str) {
        let mut st = self.state.lock().unwrap();
        st.tables.remove(new);
        if let Some(ts) = st.tables.remove(old) {
            st.tables.insert(new.to_string(), ts);
        }
    }

    pub(crate) fn is_idle(&self) -> bool {
        let st = self.state.lock().unwrap();
        let any_running_lease = st
            .jobs
            .values()
            .any(|jp| jp.leases.values().any(|(s, _)| *s == GenState::Running));
        let any_inflight = st.tables.values().any(|ts| {
            ts.in_flight || !ts.extras.is_empty() || ts.queues.values().any(|q| !q.parts.is_empty())
        });
        !any_running_lease && !any_inflight
    }

    pub fn live_files(&self) -> fg_store::cache::keyset::KeySet {
        let mut out = fg_store::cache::keyset::KeySet::new(fg_store::cache::keyset::KEYSET_CAP);
        for ts in self.state.lock().unwrap().tables.values() {
            let queued = ts
                .queues
                .values()
                .flat_map(|q| &q.parts)
                .flat_map(|p| &p.part.files)
                .flat_map(|f| &f.files);
            let _ = out.extend(
                queued
                    .map(|w| fg_store::gc::file_key(&w.path))
                    .chain(ts.flight.iter().copied()),
            );
        }
        out
    }

    pub fn lease(
        &self,
        job: &str,
        generation: u64,
        writes: &BTreeSet<String>,
        positions: &BTreeMap<String, Vec<LeasedRange>>,
    ) {
        let first_lease = {
            let mut st = self.state.lock().unwrap();
            let jp = st.jobs.entry(job.to_string()).or_default();
            let first = jp.leases.is_empty();
            jp.leases
                .insert(generation, (GenState::Running, writes.clone()));
            for (table, r) in positions
                .iter()
                .flat_map(|(t, rs)| rs.iter().map(move |r| (t, r)))
            {
                let p = jp
                    .prefixes
                    .entry((table.clone(), r.producer.clone()))
                    .or_default();
                merge_range(&mut p.leased, r.range.clone());
                merge_range(
                    &mut p.committed,
                    r.range.start..r.committed.min(r.range.end),
                );
                p.holders.insert(generation);
                p.prefix = prefix_of(&p.leased, &p.committed);
            }
            first
        };
        if first_lease && !self.deps.test_mode {
            let (me, catalog, project, job) = (
                self.me.clone(),
                self.deps.catalog.clone(),
                self.deps.project.clone(),
                job.to_string(),
            );
            tokio::spawn(async move {
                let alive = me
                    .upgrade()
                    .is_some_and(|p| p.state.lock().unwrap().jobs.contains_key(&job));
                if !alive {
                    return;
                }
                if let Ok(Some(row)) = catalog.job(&project, &job).await
                    && row.status == "queued"
                    && let Ok(mut tx) = catalog.begin().await
                {
                    let still_alive = me
                        .upgrade()
                        .is_some_and(|p| p.state.lock().unwrap().jobs.contains_key(&job));
                    if still_alive
                        && tx
                            .set_job_status(&project, &job, "running", None)
                            .await
                            .is_ok()
                    {
                        let _ = tx.commit().await;
                    }
                }
            });
        }
    }

    pub fn ranges(&self, job: &str) -> BTreeMap<String, Vec<LeasedRange>> {
        let st = self.state.lock().unwrap();
        let mut out: BTreeMap<String, Vec<LeasedRange>> = BTreeMap::new();
        for ((table, producer), p) in st.jobs.get(job).map(|j| &j.prefixes).into_iter().flatten() {
            for r in &p.leased {
                let committed = prefix_of(std::slice::from_ref(r), &p.committed).min(r.end);
                out.entry(table.clone()).or_default().push(LeasedRange {
                    producer: producer.clone(),
                    range: r.clone(),
                    committed,
                });
            }
        }
        out
    }

    pub fn fence(&self, job: &str, generations: &[u64], why: FenceWhy) {
        let mut st = self.state.lock().unwrap();
        let Some(jp) = st.jobs.get_mut(job) else {
            return;
        };
        for g in generations {
            if let Some((s, _)) = jp.leases.get_mut(g) {
                *s = GenState::Fenced(why);
            }
            jp.lease_fragments.remove(g);
        }
        info!(job, ?generations, ?why, "generations fenced");
        drain(&mut st, job);
        let tables: Vec<String> = st
            .tables
            .iter()
            .filter(|(_, ts)| {
                ts.queues
                    .values()
                    .any(|q| q.parts.iter().any(|p| p.job == job))
            })
            .map(|(t, _)| t.clone())
            .collect();
        let Some(me) = self.me.upgrade() else { return };
        tables
            .iter()
            .for_each(|t| table_mut(&mut st, t).waiting = true);
        tables.iter().for_each(|t| me.maybe_start(&mut st, t));
    }

    pub async fn settled(&self, job: &str) {
        self.wait_for(job, fenced_queued).await
    }

    pub fn job_version(&self, job: &str, table: &str) -> Option<u64> {
        self.state
            .lock()
            .unwrap()
            .jobs
            .get(job)
            .and_then(|j| j.versions.get(table).copied())
    }

    pub fn first_errors(&self, job: &str) -> Vec<FirstError> {
        self.state
            .lock()
            .unwrap()
            .jobs
            .get(job)
            .map(|j| j.first_errors.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn end_job(&self, job: &str) -> JobTotals {
        let mut st = self.state.lock().unwrap();
        let jp = st.jobs.remove(job).unwrap_or_default();
        let gens: BTreeSet<u64> = jp.leases.keys().copied().collect();
        for ts in st.tables.values_mut() {
            ts.refs.ids.retain(|(g, _), _| !gens.contains(g));
            ts.refs.committed.retain(|g, _| !gens.contains(g));
            ts.pending_covered.retain(|cv| match cv.fragment {
                FragmentRef::Job { generation, .. } => !gens.contains(&generation),
                FragmentRef::Id(_) => true,
            });
            ts.queues
                .retain(|g, q| !gens.contains(g) || !q.parts.is_empty() || !q.acks.is_empty());
        }
        JobTotals {
            failed: jp.failed,
            versions: jp.versions,
            error: jp.error,
        }
    }

    pub fn deleting(&self, hashes: &[Key]) {
        self.state
            .lock()
            .unwrap()
            .deleted
            .extend(hashes.iter().copied())
    }

    pub fn pending_records(&self) -> Option<Bytes> {
        let pending: Vec<(CallRecord, i64)> = self
            .state
            .lock()
            .unwrap()
            .tables
            .get(CALLS_RECENT)
            .filter(|t| !t.pending.is_empty())
            .map(|t| t.pending.clone())?;
        let batch = pending_events_batch(&pending)?;
        fg_protocol::ipc_bytes(&batch).ok().map(Bytes::from)
    }

    fn store_for(&self, table: &str) -> Result<Arc<fg_store::layout::Store>> {
        Ok(self
            .deps
            .tables
            .store_of(table)?
            .unwrap_or_else(|| self.deps.store.clone()))
    }

    /// The one enqueue of edits, batches, rewrite groups and records.
    fn push_extra<T>(
        &self,
        table: &str,
        extra: impl FnOnce(oneshot::Sender<T>) -> Extra,
    ) -> oneshot::Receiver<T> {
        let ((tx, rx), mut st) = (oneshot::channel(), self.state.lock().unwrap());
        table_mut(&mut st, table).extras.push_back(extra(tx));
        if let Some(me) = self.me.upgrade() {
            me.maybe_start(&mut st, table)
        }
        rx
    }

    async fn wait_for(&self, job: &str, busy: fn(&State, &JobPub) -> bool) {
        loop {
            let n = {
                let st = self.state.lock().unwrap();
                match st.jobs.get(job).filter(|j| busy(&st, j)) {
                    Some(j) => j.settled.clone(),
                    None => return,
                }
            };
            let _ = tokio::time::timeout(Duration::from_millis(50), n.notified()).await;
        }
    }

    async fn write_catalog(
        &self,
        mut tx: CatalogTx<'_>,
        rows: &[VersionRow],
        recs: &Records,
    ) -> Result<()> {
        let p = &self.deps.project;
        tx.record_versions(p, rows).await?;
        let calls: Vec<CallRecord> = recs
            .calls
            .iter()
            .filter(|c| c.call_key != Key([0; 32]))
            .cloned()
            .collect();
        tx.record_calls(p, &calls).await?;
        tx.record_coverage(p, &recs.covered).await?;
        tx.commit().await
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue(
        self: &Arc<Self>,
        st: &mut State,
        (ack, index): (u64, usize),
        job: &str,
        generation: u64,
        part: Part,
        rows: Option<RecordBatch>,
        (ids, schema, known): Decoded,
        (now, lease_done): (bool, bool),
    ) -> bool {
        let table = part.table.clone();
        let ts = table_mut(st, &table);
        let declare_lock = ts.declare_lock.clone();
        let failed = ts.queues.entry(generation).or_default().failed;
        // 6.9: a cursor-bearing part is PUT once its Rows dependency is met; inline blobs join
        // the cycle's pack; partial `_pos`-bearing OpFiles merge against the live head in `build_part`.
        let deferred = (rows
            .as_ref()
            .is_some_and(|b| b.schema().field_with_name("_cursor").is_ok())
            && part
                .depends_on
                .iter()
                .any(|d| matches!(d, DependsOn::Rows { .. })))
            || (part.kind == PartKind::OpFiles
                && rows
                    .as_ref()
                    .is_some_and(|b| b.column_by_name("_pos").is_some()));
        let put = rows
            .clone()
            .filter(|_| !failed && !deferred && table != BLOBS)
            .map(|b| self.inline_put(&table, declare_lock, generation, &part, b));
        let max_pos = part_max_pos(&part, rows.as_ref());
        let (waits, bytes) = (
            waits_of(st, &table, job, generation, &part, max_pos),
            rows.as_ref()
                .map_or(0, |b| b.get_array_memory_size() as u64),
        );
        let has_waits = !waits.is_empty();
        let mut q = QueuedPart {
            ack,
            index,
            job: job.to_string(),
            generation,
            part,
            inline: rows,
            ids,
            schema,
            known,
            put,
            upserts: Vec::new(),
            noop: Vec::new(),
            waits,
            checking: false,
            forced: false,
            taken: false,
            now,
            lease_done,
            bytes,
            max_pos,
        };
        st.inline_bytes += bytes;
        if let Some(jp) = st.jobs.get_mut(job) {
            jp.open += 1
        }
        if failed {
            drop_parts(st, vec![q]);
            return false;
        }
        if let Some(ids) = &q.ids {
            let frags: Vec<FragmentRef> = if q.part.files.is_empty() && q.inline.is_some() {
                vec![inline_fragment(generation, q.part.seq)]
            } else {
                q.part.files.iter().map(|f| f.fragment).collect()
            };
            match tail_check(st, &table, job, &frags, ids) {
                Ok((u, n, rest)) => {
                    (q.upserts, q.noop, q.checking) = (u, n, !rest.is_empty());
                    if q.checking {
                        tokio::spawn(self.clone().id_task(
                            table.clone(),
                            job.to_string(),
                            generation,
                            q.part.seq,
                            rest,
                        ));
                    }
                }
                Err(e) => {
                    fail_part(st, q, &e);
                    return false;
                }
            }
        }
        for t in q.waits.iter().filter_map(wait_table) {
            table_mut(st, &t).waiting = true
        } // 6.10 (a)
        let ts = table_mut(st, &table);
        ts.first_at.get_or_insert_with(Instant::now);
        let lq = ts.queues.entry(generation).or_default();
        lq.acks.insert(q.part.seq, ack);
        if lq.parts.back().is_none_or(|b| b.part.seq <= q.part.seq) {
            lq.parts.push_back(q);
        } else {
            let pos = lq
                .parts
                .iter()
                .position(|x| x.part.seq > q.part.seq)
                .unwrap_or(lq.parts.len());
            lq.parts.insert(pos, q);
        }
        has_waits
    }

    async fn id_task(
        self: Arc<Self>,
        table: String,
        job: String,
        generation: u64,
        seq: u64,
        rest: Rest,
    ) {
        let started = Instant::now();
        let r = self
            .check_ids(
                &table,
                &rest.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            )
            .await;
        let mut st = self.state.lock().unwrap();
        table_mut(&mut st, &table).probe = Some((Instant::now(), started.elapsed()));
        let r = r.and_then(|hits| {
            let (mut ups, mut noop, mut dups) = (Vec::new(), Vec::new(), Vec::new());
            for (id, pos, parent, fragment, offset) in &rest {
                match hits.get(id) {
                    None => {}
                    Some((_, _, _, existing_parent))
                        if other_parent(existing_parent.as_deref(), parent.as_deref()) =>
                    {
                        dups.push(id.clone())
                    }
                    Some((address, j, _, _)) if !same_job(&job, j.as_deref().unwrap_or("")) => {
                        ups.push(RowPlace::Committed { address: *address })
                    }
                    Some((_, _, p, _)) if p == pos => noop.push(FragmentDeletes {
                        fragment: *fragment,
                        offsets: vec![*offset],
                    }),
                    Some(_) => dups.push(id.clone()),
                }
            }
            dups.truncate(10);
            if dups.is_empty() {
                Ok((ups, noop))
            } else {
                Err(Error::DuplicateId {
                    table: table.clone(),
                    ids: dups,
                })
            }
        });
        let need_mark_ready = match r {
            Ok((u, n)) => {
                if let Some(q) = find_part(&mut st, &table, generation, seq) {
                    q.upserts.extend(u);
                    q.noop.extend(n);
                    q.checking = false;
                    !q.waits.is_empty()
                } else {
                    false
                }
            }
            Err(e) => {
                let lq = table_mut(&mut st, &table)
                    .queues
                    .entry(generation)
                    .or_default();
                if let Some(q) = lq
                    .parts
                    .iter()
                    .position(|p| p.part.seq == seq)
                    .and_then(|i| lq.parts.remove(i))
                {
                    fail_part(&mut st, q, &e)
                }
                true
            }
        };
        let woken = if need_mark_ready {
            mark_ready(&mut st, std::slice::from_ref(&job))
        } else {
            Vec::new()
        };
        std::iter::once(&table)
            .chain(&woken)
            .for_each(|t| self.maybe_start(&mut st, t));
    }

    fn declare_lock(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        table_mut(&mut self.state.lock().unwrap(), table)
            .declare_lock
            .clone()
    }

    /// Ensures a Lance dataset exists for `table`, declaring it lazily if absent.
    async fn ensure_head(&self, table: &str, hint: Option<&SchemaRef>) -> Result<Head> {
        let lock = self.declare_lock(table);
        ensure_table_head_locked(&self.deps.tables, &lock, table, hint).await
    }

    /// Live hits as (row address, `_job`, `_pos`, `_parent`): `IdPages` filter first, then `existing_rows`.
    #[allow(clippy::type_complexity)]
    async fn check_ids(
        &self,
        table: &str,
        ids: &[&str],
    ) -> Result<HashMap<String, (u64, Option<String>, Vec<i64>, Option<String>)>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let head = match self.deps.tables.head(table).await {
            Ok(h) => h,
            Err(Error::NotFound(_)) => return Ok(HashMap::new()),
            Err(e) => return Err(e),
        };
        let asked: Vec<&str> = match &self.deps.id_pages {
            Some(pages) => ids
                .iter()
                .zip(fg_store::tables::indexes::probe_ids(pages, &head, ids).await?)
                .filter(|(_, h)| h.is_some())
                .map(|(i, _)| *i)
                .collect(),
            _ => ids.to_vec(),
        };
        if asked.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = fg_store::tables::read::existing_rows(&head.dataset, &asked).await?;
        Ok(rows
            .into_iter()
            .map(|(id, (a, o))| (id, (a, o.job, o.pos, o.parent)))
            .collect())
    }

    /// 6.9: writes inline rows using `files[0]`'s fragment ref or a unique `FragmentRef::Job` for job parts.
    fn inline_put(
        &self,
        table: &str,
        declare_lock: Arc<tokio::sync::Mutex<()>>,
        generation: u64,
        part: &Part,
        rows: RecordBatch,
    ) -> JoinHandle<Result<(FileRef, Option<SchemaRef>)>> {
        let (tables, store, table, kind) = (
            self.deps.tables.clone(),
            self.deps.store.clone(),
            table.to_string(),
            part.kind,
        );
        let fragment = part
            .files
            .first()
            .map(|f| f.fragment)
            .unwrap_or_else(|| inline_fragment(generation, part.seq));
        let row_schema = rows.schema();
        tokio::spawn(async move {
            let hint = (kind != PartKind::OpFiles).then_some(&row_schema);
            let head = ensure_table_head_locked(&tables, &declare_lock, &table, hint).await?;
            let store = tables.store_of(&table)?.unwrap_or(store);
            match kind {
                PartKind::OpFiles => {
                    fg_store::tables::write::write_cells(
                        &store,
                        &table,
                        &head.schema,
                        fragment,
                        "",
                        rows,
                    )
                    .await
                }
                _ => write_fragment(&store, &table, &head.schema, fragment, rows).await,
            }
        })
    }

    /// 6.10: now on (a)-(e), else `commit_interval` after the first part; never before the last probe's duration.
    fn maybe_start(self: &Arc<Self>, st: &mut State, table: &str) {
        let (interval, now) = (self.deps.config.commit_interval, Instant::now());
        let Some(ts) = st.tables.get(table).filter(|t| !t.in_flight) else {
            return;
        };
        let (mut ready, mut at_once) = (
            false,
            ts.extras
                .iter()
                .any(|e| matches!(e, Extra::Edit(..) | Extra::Batch(..))),
        );
        for p in ts
            .queues
            .values()
            .filter_map(|q| q.parts.front())
            .filter(|p| front_ready(p))
        {
            ready = true;
            at_once |= p.now
                || p.forced
                || ts.waiting
                || (table == BLOBS && p.part.pack.is_none())
                || (p.lease_done && !other_running(st, &p.job, p.generation, table));
        }
        let records_delay = interval.min(RECORDS_COALESCE_MAX);
        let groups = ts
            .extras
            .iter()
            .filter_map(|e| match e {
                Extra::Rewrites(_, r, _) => Some(*r + interval),
                Extra::Records(_, r, _) => Some(*r + records_delay),
                _ => None,
            })
            .min();
        let mut at = match (at_once, ready, groups) {
            (true, _, _) => now,
            (_, true, g) => ts
                .first_at
                .map_or(now, |t| t + interval)
                .min(g.unwrap_or(now + interval)),
            (_, _, Some(g)) => g,
            _ => return,
        };
        if !at_once && let Some((t, d)) = ts.probe {
            at = at.max(t + d)
        }
        if at <= now {
            if let Some(c) = take(st, table) {
                let ts = table_mut(st, table);
                (ts.in_flight, ts.waiting, ts.timer_at) = (true, false, None);
                tokio::spawn(self.clone().run_cycle(c));
            }
        } else if table_mut(st, table).timer_at.is_none_or(|prev| at < prev) {
            table_mut(st, table).timer_at = Some(at);
            let (me, table) = (self.clone(), table.to_string());
            tokio::spawn(async move {
                tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
                let mut st = me.state.lock().unwrap();
                let ts = table_mut(&mut st, &table);
                if ts.timer_at == Some(at) {
                    ts.timer_at = None;
                }
                me.maybe_start(&mut st, &table);
            });
        }
    }

    async fn run_cycle(self: Arc<Self>, mut c: Cycle) {
        let built = self.build(&mut c).await;
        let b = match built {
            Ok(Some(b)) => b,
            Ok(None) => {
                let version = c.old.as_ref().map_or(0, |h| h.version);
                return self.after_noop(c, version).await;
            }
            Err(e) => {
                let (table, mut st) = (c.table.clone(), self.state.lock().unwrap());
                warn!(table = %table, "commit build failed: {e}");
                fail_cycle(&mut st, c, &e);
                let ts = table_mut(&mut st, &table);
                (ts.in_flight, ts.flight, ts.flight_parts) = (false, Vec::new(), Vec::new());
                let woken = mark_ready(&mut st, &[]);
                std::iter::once(&table)
                    .chain(&woken)
                    .for_each(|t| self.maybe_start(&mut st, t));
                return;
            }
        };
        if !c.carry.is_empty() {
            self.deps.coverage.lock().unwrap().carry(&c.table, &c.carry);
        }
        let e = match self.committer.commit(b, Vec::new()).await {
            Ok(v) => return self.after_commit(c, v).await,
            Err(e) => e,
        };
        if !c.carry.is_empty() {
            self.deps
                .coverage
                .lock()
                .unwrap()
                .abort_carry(&c.table, &c.carry);
        }
        let (table, mut st) = (c.table.clone(), self.state.lock().unwrap());
        warn!(table = %table, "commit failed: {e}");
        fail_cycle(&mut st, c, &e);
        let ts = table_mut(&mut st, &table);
        (ts.in_flight, ts.flight, ts.flight_parts) = (false, Vec::new(), Vec::new());
        let woken = mark_ready(&mut st, &[]);
        std::iter::once(&table)
            .chain(&woken)
            .for_each(|t| self.maybe_start(&mut st, t));
    }

    /// Clean completion when a cycle has no mutations (empty edit, empty delete, empty records,
    /// or all parts failed alone).
    async fn after_noop(self: &Arc<Self>, mut c: Cycle, version: u64) {
        let table = c.table.clone();
        let mut st = self.state.lock().unwrap();
        for q in &c.parts {
            untail(&mut st, q);
            leave(&mut st, q, Some(version), None);
        }
        std::mem::take(&mut c.failed)
            .into_iter()
            .for_each(|(q, e)| fail_part(&mut st, q, &e));
        c.whole.iter().for_each(|a| apply_ranges(&mut st, *a));
        let mut jobs: Vec<String> = c.jobs.clone();
        jobs.extend(
            c.whole
                .iter()
                .filter_map(|a| st.acks.get(a).map(|p| p.job.clone())),
        );
        let ts = table_mut(&mut st, &table);
        (ts.in_flight, ts.flight, ts.flight_parts) = (false, Vec::new(), Vec::new());
        let woken = mark_ready(&mut st, &jobs);
        jobs.iter().for_each(|j| drain(&mut st, j));
        c.parts.iter().for_each(|q| ack_due(&mut st, q.ack));
        c.replies.drain(..).for_each(|r| r.send(&Ok(version)));
        std::iter::once(&table)
            .chain(&woken)
            .for_each(|t| self.maybe_start(&mut st, t));
    }

    // changed: returns Option (None: no mutations or every part failed alone).
    async fn build(&self, c: &mut Cycle) -> Result<Option<CommitBatch>> {
        let table = c.table.clone();
        // In test mode multiple ProjectHosts can share one local store (e.g. two clients
        // writing to blobs.lance); refresh a held head if another host committed a newer version.
        if self.deps.test_mode
            && let Some(held) = self.deps.tables.held(&table)
            && let Ok(vs) = self.deps.tables.versions(&table).await
            && vs.iter().any(|v| v.version > held.version)
        {
            self.deps.tables.forget_head(&table);
        }
        if let Some(mut b) = c.batch.take() {
            let head =
                if table == CALLS_RECENT || matches!(b.maintenance, Some(Maintenance::Records)) {
                    Some(self.ensure_head(&table, None).await?)
                } else {
                    self.deps.tables.head(&table).await.ok()
                };
            if !b.rewrites.is_empty()
                && let Some(h) = &head
            {
                let open = if table == CALLS_RECENT {
                    BTreeSet::new()
                } else {
                    self.open_fragments_for(&table, h)
                };
                b.rewrites.retain(|g| {
                    Committer::group_still_valid(h, g)
                        && !g.old.iter().any(|o| open.contains(&o.id))
                });
                if b.rewrites.is_empty()
                    && b.appends.is_empty()
                    && b.op_files.is_empty()
                    && b.deletes.is_empty()
                    && b.updates.is_empty()
                    && b.new_fields.is_empty()
                    && b.maintenance.is_none()
                    && b.records.calls.is_empty()
                    && b.records.covered.is_empty()
                {
                    c.old = head;
                    return Ok(None);
                }
                if table != CALLS_RECENT {
                    c.carry.extend(b.rewrites.iter().map(|g| RewriteGroup {
                        old: g.old.clone(),
                        new: g.new.clone(),
                    }));
                }
            }
            c.files.removed.extend(
                b.rewrites
                    .iter()
                    .flat_map(|g| g.old.iter().flat_map(|o| o.files.iter().cloned())),
            );
            (c.old, c.moves, c.files.added) = (
                head,
                table == CALLS_RECENT && (b.kind == VersionKind::Move || !b.appends.is_empty()),
                paths(&b.appends),
            );
            b.properties
                .extend(properties(&self.state.lock().unwrap(), c));
            return Ok(Some(b));
        }
        let can_create_direct = c.extras.is_empty()
            && table != BLOBS
            && !c.parts.is_empty()
            && c.parts.iter().all(|q| {
                q.part.kind == PartKind::Append
                    && !q.part.files.is_empty()
                    && q.inline.is_none()
                    && q.put.is_none()
                    && q.part.deletes.is_empty()
                    && q.upserts.is_empty()
                    && q.noop.is_empty()
                    && q.schema.is_some()
            });
        if can_create_direct && self.deps.tables.held(&table).is_none() {
            let lock = self.declare_lock(&table);
            let _guard = lock.lock().await;
            let known_missing = table.starts_with("cache:")
                && self
                    .state
                    .lock()
                    .unwrap()
                    .tables
                    .get(&table)
                    .is_none_or(|t| t.schemas.is_empty());
            let missing = if known_missing {
                true
            } else {
                match self.deps.tables.head(&table).await {
                    Ok(_) => false,
                    Err(Error::NotFound(_)) => true,
                    Err(e) => return Err(e),
                }
            };
            if missing {
                let mut surviving = Vec::with_capacity(c.parts.len());
                let mut schema_opt: Option<SchemaRef> = None;
                let mut needs_widen = false;
                let mut b =
                    CommitBatch::new(&table, c.kind.unwrap_or(VersionKind::Job), c.jobs.clone());
                b.tags = c.last_of.clone();
                for q in std::mem::take(&mut c.parts) {
                    let gone: Vec<String> = {
                        let st = self.state.lock().unwrap();
                        q.known
                            .iter()
                            .filter(|k| st.deleted.contains(*k))
                            .map(|k| k.to_hex())
                            .collect()
                    };
                    if !gone.is_empty() {
                        c.failed.push((q, Error::BlobGone { ids: gone }));
                        continue;
                    }
                    let ps = q.schema.clone().expect("checked");
                    match &schema_opt {
                        None => schema_opt = Some(ps.clone()),
                        Some(cur) => {
                            match fg_store::tables::schema::unify_part(&table, cur, &ps, &[]) {
                                Ok(u) => {
                                    if !u.widen.is_empty() {
                                        needs_widen = true;
                                    }
                                    schema_opt = Some(u.schema);
                                }
                                Err(e) => {
                                    if table.starts_with("cache:")
                                        && matches!(e, Error::TypeConflict { .. })
                                    {
                                        surviving.push(q);
                                    } else {
                                        c.failed.push((q, e));
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                    for f in &q.part.files {
                        for w in &f.files {
                            let key = w.path.strip_prefix("data/").unwrap_or(&w.path);
                            b.file_schemas.insert(key.to_string(), ps.clone());
                        }
                    }
                    b.appends.extend(q.part.files.clone());
                    surviving.push(q);
                }
                c.parts = surviving;
                if !needs_widen && let Some(create_schema) = schema_opt {
                    let kind = if table.starts_with("cache:") {
                        fg_store::TableKind::Cache
                    } else {
                        self.deps
                            .tables
                            .kind(&table)
                            .unwrap_or(fg_store::TableKind::Output)
                    };
                    self.deps.tables.set_kind(&table, kind);
                    c.old = None;
                    b.create_schema = Some(create_schema);
                    let mut cycle_refs: HashMap<(u64, u32), u64> = HashMap::new();
                    for (idx, f) in b.appends.iter().enumerate() {
                        if let FragmentRef::Job { generation, n } = f.fragment {
                            cycle_refs.insert((generation, n), idx as u64);
                        }
                    }
                    {
                        let st = self.state.lock().unwrap();
                        let mut valid_whole = Vec::with_capacity(c.whole.len());
                        for ack in std::mem::take(&mut c.whole) {
                            let Some(pa) = st.acks.get(&ack) else {
                                continue;
                            };
                            if !pa.dropped
                                && !pa.failed
                                && !c.failed.iter().any(|(q, _)| q.ack == ack)
                            {
                                c.records.calls.extend(pa.calls.iter().cloned());
                                c.records.covered.extend(pa.covered.iter().cloned());
                                c.ranges.extend(pa.ranges.iter().cloned());
                                valid_whole.push(ack);
                            }
                        }
                        c.whole = valid_whole;
                        for cv in c.records.covered.iter_mut() {
                            if let FragmentRef::Job { generation, n } = cv.fragment {
                                let resolved = st
                                    .tables
                                    .get(&cv.table)
                                    .and_then(|t| t.refs.ids.get(&(generation, n)).copied())
                                    .or_else(|| {
                                        (cv.table == table)
                                            .then(|| cycle_refs.get(&(generation, n)).copied())
                                            .flatten()
                                    });
                                if let Some(id) = resolved {
                                    cv.fragment = FragmentRef::Id(id);
                                }
                            }
                        }
                        b.properties.extend(properties(&st, c));
                    }
                    b.records = Records {
                        calls: [c.records.calls.clone(), c.hit_calls.clone()].concat(),
                        covered: c.records.covered.clone(),
                    };
                    c.files.added = paths(&b.appends);
                    return Ok(Some(b));
                }
                if c.parts.is_empty() {
                    return Ok(None);
                }
            }
        }
        let hint_schema = c.parts.iter().find_map(|q| {
            q.schema
                .clone()
                .or_else(|| q.inline.as_ref().map(|b| b.schema()))
        });
        let mut head = self.ensure_head(&table, hint_schema.as_ref()).await?;
        let store = self.store_for(&table)?;
        let history = {
            let mut st = self.state.lock().unwrap();
            let ts = table_mut(&mut st, &table);
            ts.schemas
                .entry(head.schema_version)
                .or_insert_with(|| head.schema.clone());
            ts.schemas.clone()
        };
        c.old = Some(head.clone());
        let mut b = CommitBatch::new(&table, c.kind.unwrap_or(VersionKind::Job), c.jobs.clone());
        b.tags = c.last_of.clone();
        let mut x = Built {
            schema: head.schema.clone(),
            earlier: Vec::new(),
            keys: Vec::new(),
            bytes: Vec::new(),
            seen: HashSet::new(),
            blob_batches: Vec::new(),
            partial_cells: HashMap::new(),
        };
        for mut q in std::mem::take(&mut c.parts) {
            match self
                .build_part(&mut head, &history, &mut b, &mut x, &mut q)
                .await
            {
                Ok(()) => c.parts.push(q),
                Err(e) => c.failed.push((q, e)),
            }
        }
        c.old = Some(head.clone());
        let mut groups = Vec::new();
        for e in std::mem::take(&mut c.extras) {
            match e {
                Extra::Edit(edit, positions, r) => {
                    let res: Result<()> = async {
                        match edit {
                            Edit::Append(rows) if rows.num_rows() == 0 => Ok(()),
                            Edit::Update(rows) if rows.num_rows() == 0 => Ok(()),
                            Edit::Delete(ids) if ids.is_empty() => Ok(()),
                            Edit::Delete(ids) => {
                                let dels = resolve_deletes(
                                    &head,
                                    &x.earlier,
                                    &DeleteRows::Ids(StringArray::from(ids)),
                                    self.deps.id_pages.as_deref(),
                                    &HashMap::new(),
                                )
                                .await?;
                                push_part(&mut b, PartKind::Delete, Vec::new(), dels);
                                Ok(())
                            }
                            Edit::Append(rows) => {
                                let ids: Vec<String> = string_col(&rows, "_id")
                                    .map(|col| {
                                        (0..col.len()).map(|i| col.value(i).to_string()).collect()
                                    })
                                    .unwrap_or_default();
                                let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                                // Check committed head for upserts.
                                let hits = self.check_ids(&table, &id_refs).await?;
                                // Check earlier parts in this same cycle for duplicate `_id` upserts.
                                let wanted: HashSet<&str> = id_refs.iter().copied().collect();
                                let mut dels: Vec<FragmentDeletes> = hits
                                    .into_values()
                                    .map(|(address, _, _, _)| {
                                        place_delete(RowPlace::Committed { address })
                                    })
                                    .collect();
                                for earlier in &x.earlier {
                                    let (Some(eb), Some(ef)) =
                                        (&earlier.inline, earlier.part.files.first())
                                    else {
                                        continue;
                                    };
                                    let Some(ec) = string_col(eb, "_id") else {
                                        continue;
                                    };
                                    let offs: Vec<u32> = (0..ec.len())
                                        .filter(|&i| !ec.is_null(i) && wanted.contains(ec.value(i)))
                                        .map(|i| i as u32)
                                        .collect();
                                    if !offs.is_empty() {
                                        dels.push(FragmentDeletes {
                                            fragment: ef.fragment,
                                            offsets: offs,
                                        });
                                    }
                                }
                                let (part, del, schema) = fg_store::tables::write::write_edit(
                                    &head,
                                    &store,
                                    Edit::Append(rows.clone()),
                                    positions,
                                )
                                .await?;
                                if let Some(ps) = &schema {
                                    self.apply_part_schema(&table, &mut head, &mut b, &mut x, ps)
                                        .await?;
                                }
                                if let Some(d) = &del {
                                    dels.extend(
                                        resolve_deletes(
                                            &head,
                                            &x.earlier,
                                            d,
                                            self.deps.id_pages.as_deref(),
                                            &HashMap::new(),
                                        )
                                        .await?,
                                    );
                                }
                                let written_schema =
                                    schema.clone().unwrap_or_else(|| head.schema.clone());
                                for f in &part.files {
                                    for w in &f.files {
                                        let key = w.path.strip_prefix("data/").unwrap_or(&w.path);
                                        b.file_schemas
                                            .insert(key.to_string(), written_schema.clone());
                                    }
                                }
                                push_part(&mut b, part.kind, part.files.clone(), dels);
                                x.earlier.push(TakenPart {
                                    part,
                                    inline: Some(rows),
                                });
                                Ok(())
                            }
                            Edit::Update(rows) => {
                                let (part, del, schema) = fg_store::tables::write::write_edit(
                                    &head,
                                    &store,
                                    Edit::Update(rows.clone()),
                                    positions,
                                )
                                .await?;
                                if let Some(ps) = &schema {
                                    self.apply_part_schema(&table, &mut head, &mut b, &mut x, ps)
                                        .await?;
                                }
                                let dels = match &del {
                                    Some(d) => {
                                        resolve_deletes(
                                            &head,
                                            &x.earlier,
                                            d,
                                            self.deps.id_pages.as_deref(),
                                            &HashMap::new(),
                                        )
                                        .await?
                                    }
                                    None => Vec::new(),
                                };
                                let written_schema =
                                    schema.clone().unwrap_or_else(|| head.schema.clone());
                                for f in &part.files {
                                    for w in &f.files {
                                        let key = w.path.strip_prefix("data/").unwrap_or(&w.path);
                                        b.file_schemas
                                            .insert(key.to_string(), written_schema.clone());
                                    }
                                }
                                push_part(&mut b, part.kind, part.files.clone(), dels);
                                x.earlier.push(TakenPart {
                                    part,
                                    inline: Some(rows),
                                });
                                Ok(())
                            }
                        }
                    }
                    .await;
                    match res {
                        Ok(()) => c.replies.push(r),
                        Err(e) => r.send(&Err(e)),
                    }
                }
                Extra::Records(recs, _, r) => {
                    c.hit_calls.extend(recs.calls);
                    c.records.covered.extend(recs.covered);
                    c.replies.push(r);
                }
                Extra::Rewrites(g, _, r) => groups.push((g, r)),
                Extra::Batch(_, r) => c.replies.push(r), // take never mixes a batch in
            }
        }
        c.old = Some(head.clone());
        if !x.keys.is_empty() {
            let hashes =
                FixedSizeBinaryArray::try_from_iter(x.keys.iter()).map_err(Error::storage)?;
            let (_, rows) = self
                .deps
                .blobs
                .put_pack(&hashes, &LargeBinaryArray::from_iter_values(x.bytes.iter()))
                .await?;
            x.blob_batches.push(rows);
        }
        if !x.blob_batches.is_empty() {
            let combined = if x.blob_batches.len() == 1 {
                x.blob_batches.pop().unwrap()
            } else {
                let mut aligned = Vec::with_capacity(x.blob_batches.len());
                for batch in x.blob_batches.drain(..) {
                    aligned.push(fg_store::tables::schema::align_to_schema(
                        &batch,
                        &head.schema,
                    )?);
                }
                datafusion::arrow::compute::concat_batches(&head.schema, &aligned)
                    .map_err(Error::storage)?
            };
            b.appends.push(
                write_fragment(&store, BLOBS, &head.schema, FragmentRef::Id(0), combined)
                    .await?
                    .0,
            );
        }
        // 5.23-5.24: groups ride the cycle; never into a Merge, never over open fragments
        // or fragments mutated in this same cycle, and only while still valid.
        let mut blocked_frags = if groups.is_empty() {
            BTreeSet::new()
        } else {
            let mut set = self.open_fragments_for(&table, &head);
            let refs = Committer::job_refs(&head);
            let resolve_old = |r: &FragmentRef| match r {
                FragmentRef::Id(id) => Some(*id),
                FragmentRef::Job { generation, n } => refs.get(&(*generation, *n)).copied(),
            };
            for f in &b.op_files {
                if let Some(id) = resolve_old(&f.fragment) {
                    set.insert(id);
                }
            }
            for d in b
                .deletes
                .iter()
                .chain(b.updates.iter().flat_map(|u| u.deletes.iter()))
            {
                if let Some(id) = resolve_old(&d.fragment) {
                    set.insert(id);
                }
            }
            set
        };
        for (gs, r) in groups {
            let mut kept = false;
            for g in gs {
                if !b.new_fields.is_empty()
                    || g.old.iter().any(|o| blocked_frags.contains(&o.id))
                    || !Committer::group_still_valid(&head, &g)
                {
                    continue;
                }
                kept = true;
                blocked_frags.extend(g.old.iter().map(|o| o.id));
                c.files
                    .removed
                    .extend(g.old.iter().flat_map(|o| o.files.iter().cloned()));
                c.carry.push(RewriteGroup {
                    old: g.old.clone(),
                    new: g.new.clone(),
                });
                b.rewrites.push(g);
            }
            if kept {
                c.replies.push(r)
            } else {
                r.send(&Err(Error::Cancelled))
            }
        }
        // Predict fragment ids assigned to new appends/updates in this cycle so Job-ref
        // coverage rows resolve before being written into the Lance records sidecar.
        let m = head.dataset.manifest();
        let by_frags = m.fragments.iter().map(|f| f.id + 1).max().unwrap_or(0);
        let next_frag = m.max_fragment_id.map_or(0, |m| m as u64 + 1).max(by_frags);
        let mut cycle_refs: HashMap<(u64, u32), u64> = HashMap::new();
        for (idx, f) in b
            .appends
            .iter()
            .chain(b.updates.iter().flat_map(|u| u.appends.iter()))
            .enumerate()
        {
            if let FragmentRef::Job { generation, n } = f.fragment {
                cycle_refs.insert((generation, n), next_frag + idx as u64);
            }
        }
        {
            let st = self.state.lock().unwrap();
            // `c.whole` was populated atomically in `take()` for every PendingAck whose
            // last remaining part entered this cycle.
            let mut valid_whole = Vec::with_capacity(c.whole.len());
            for ack in std::mem::take(&mut c.whole) {
                let Some(pa) = st.acks.get(&ack) else {
                    continue;
                };
                if !pa.dropped && !pa.failed && !c.failed.iter().any(|(q, _)| q.ack == ack) {
                    c.records.calls.extend(pa.calls.iter().cloned());
                    c.records.covered.extend(pa.covered.iter().cloned());
                    c.ranges.extend(pa.ranges.iter().cloned());
                    valid_whole.push(ack);
                }
            }
            c.whole = valid_whole;
            // Resolve FragmentRef::Job coverage rows against committed refs and this cycle's appends.
            for cv in c.records.covered.iter_mut() {
                if let FragmentRef::Job { generation, n } = cv.fragment {
                    let resolved = st
                        .tables
                        .get(&cv.table)
                        .and_then(|t| t.refs.ids.get(&(generation, n)).copied())
                        .or_else(|| {
                            (cv.table == table)
                                .then(|| cycle_refs.get(&(generation, n)).copied())
                                .flatten()
                        });
                    if let Some(id) = resolved {
                        cv.fragment = FragmentRef::Id(id);
                    }
                }
            }
            b.properties.extend(properties(&st, c));
        }
        b.records = Records {
            calls: [c.records.calls.clone(), c.hit_calls.clone()].concat(),
            covered: c.records.covered.clone(),
        };
        let data = !(b.appends.is_empty()
            && b.op_files.is_empty()
            && b.deletes.is_empty()
            && b.updates.is_empty()
            && b.rewrites.is_empty()
            && b.new_fields.is_empty());
        if !data && b.records.calls.is_empty() && b.records.covered.is_empty() {
            return Ok(None);
        }
        if !data {
            (b.kind, c.kind, b.maintenance) = (
                VersionKind::Records,
                Some(VersionKind::Records),
                Some(Maintenance::Records),
            )
        }
        c.files.added = paths(&b.appends)
            .into_iter()
            .chain(b.updates.iter().flat_map(|u| paths(&u.appends)))
            .chain(paths(&b.op_files))
            .collect();
        Ok(Some(b))
    }

    /// Unifies `part_schema` into `x.schema`/`b.new_fields`, committing `Maintenance::Widen`
    /// first if any existing column needs widening.
    async fn apply_part_schema(
        &self,
        table: &str,
        head: &mut Head,
        b: &mut CommitBatch,
        x: &mut Built,
        part_schema: &SchemaRef,
    ) -> Result<()> {
        let unified = fg_store::tables::schema::unify_part(table, &x.schema, part_schema, &[])?;
        for w in &unified.widen {
            self.widen_column(table, head, w).await?;
        }
        let new: Vec<_> = unified
            .new_fields
            .into_iter()
            .filter(|f| !b.new_fields.iter().any(|g| g.name() == f.name()))
            .filter(|f| match x.schema.field_with_name(f.name()) {
                Err(_) => true,
                Ok(existing) => !same_data_type_shape(existing.data_type(), f.data_type()),
            })
            .collect();
        let changed = !new.is_empty() || !unified.widen.is_empty();
        b.new_fields.extend(new);
        if changed {
            x.schema = unified.schema;
        }
        Ok(())
    }

    /// Commits a `Maintenance::Widen` transaction rewriting column `w` on every existing fragment.
    async fn widen_column(
        &self,
        table: &str,
        head: &mut Head,
        w: &arrow_schema::Field,
    ) -> Result<()> {
        let store = self.store_for(table)?;
        let col_name = w.name();
        let is_none_col = head
            .schema
            .field_with_name(col_name)
            .is_ok_and(fg_store::tables::schema::is_no_values);
        let col_fid = head.dataset.schema().field(col_name).map(|f| f.id);
        let one_schema = Arc::new(arrow_schema::Schema::new(vec![
            w.clone().with_nullable(true),
        ]));
        let mut files = Vec::new();
        for frag in head.dataset.manifest().fragments.iter() {
            let nrows = frag.physical_rows.unwrap_or(0) as u64;
            if nrows == 0 {
                continue;
            }
            let has_col =
                col_fid.is_some_and(|fid| frag.files.iter().any(|df| df.fields.contains(&fid)));
            let wire = if is_none_col || !has_col {
                fg_store::tables::schema::null_file(&store, table, w, nrows).await?
            } else {
                let batch = read_physical(&head.dataset, frag.id, &[col_name]).await?;
                match batch.column_by_name(col_name) {
                    Some(c) if c.null_count() < c.len() => {
                        let cast_col = fg_store::tables::schema::cast_unified(c, w.data_type())?;
                        let one = RecordBatch::try_new(one_schema.clone(), vec![cast_col])
                            .map_err(Error::storage)?;
                        let (fr, _) = fg_store::tables::write::write_cells(
                            &store,
                            table,
                            &one_schema,
                            FragmentRef::Id(frag.id),
                            "",
                            one,
                        )
                        .await?;
                        fr.files
                            .into_iter()
                            .next()
                            .ok_or_else(|| Error::Storage("widen produced no file".into()))?
                    }
                    _ => fg_store::tables::schema::null_file(&store, table, w, nrows).await?,
                }
            };
            files.push((frag.id, wire));
        }
        let batch = CommitBatch::maintenance(
            table,
            Maintenance::Widen(fg_store::commit::Widen {
                column: col_name.clone(),
                to: w.clone(),
                files,
            }),
        );
        self.committer.commit(batch, Vec::new()).await?;
        *head = self.deps.tables.head(table).await?;
        {
            let mut st = self.state.lock().unwrap();
            table_mut(&mut st, table)
                .schemas
                .entry(head.schema_version)
                .or_insert_with(|| head.schema.clone());
        }
        let vrow = VersionRow {
            table: table.to_string(),
            seq: 0,
            version: head.version,
            jobs: Vec::new(),
            kind: VersionKind::Widen,
            rows: head.rows,
            time: fg_store::catalog::db::now_micros(),
            columns: vec![col_name.clone()],
            files: VersionFiles::default(),
            manifest_size: head.manifest.len() as u64,
        };
        if let Ok(tx) = self.deps.catalog.begin().await {
            if let Err(e) = self
                .write_catalog(tx, std::slice::from_ref(&vrow), &Records::default())
                .await
            {
                warn!(table = %table, "catalog txn of widen version {}: {e}", head.version);
            }
        }
        Ok(())
    }

    async fn build_part(
        &self,
        head: &mut Head,
        history: &BTreeMap<u64, SchemaRef>,
        b: &mut CommitBatch,
        x: &mut Built,
        q: &mut QueuedPart,
    ) -> Result<()> {
        let table = b.table.clone();
        let gone: Vec<String> = {
            let st = self.state.lock().unwrap();
            q.known
                .iter()
                .filter(|k| st.deleted.contains(*k))
                .map(|k| k.to_hex())
                .collect()
        };
        if !gone.is_empty() {
            return Err(Error::BlobGone { ids: gone });
        }
        let packed = table == BLOBS && q.part.pack.is_none() && q.inline.is_some();
        let blob_meta = table == BLOBS && q.part.pack.is_some() && q.inline.is_some();
        let (mut files, mut widened, mut written_schema) =
            (q.part.files.clone(), None, None::<SchemaRef>);
        let op_frag_id = (q.part.kind == PartKind::OpFiles)
            .then(|| match q.part.files.first().map(|f| f.fragment) {
                Some(FragmentRef::Id(id)) => Some(id),
                Some(FragmentRef::Job { generation, n }) => self
                    .state
                    .lock()
                    .unwrap()
                    .tables
                    .get(&table)
                    .and_then(|t| t.refs.ids.get(&(generation, n)).copied()),
                None => None,
            })
            .flatten();
        if q.part.kind == PartKind::OpFiles
            && let Some(rows) = q
                .inline
                .as_ref()
                .filter(|r| r.column_by_name("_pos").is_some())
            && let Some(id) = op_frag_id
        {
            let store = self.store_for(&table)?;
            let (file, w, fields) =
                merge_partial_cells(&store, &table, head, id, rows, &mut x.partial_cells).await?;
            let orig = q.part.files.first().map(|f| f.fragment);
            // Replace any earlier op-file for the same (fragment, op fields) written in this cycle.
            b.op_files.retain(|f| {
                !((f.fragment == FragmentRef::Id(id) || orig == Some(f.fragment))
                    && f.files
                        .iter()
                        .flat_map(|df| df.columns.iter())
                        .any(|c| fields.contains(c)))
            });
            written_schema = Some(w.clone().unwrap_or_else(|| head.schema.clone()));
            (files, widened) = (vec![file], w);
        } else if !packed
            && !blob_meta
            && let Some(h) = q.put.take().or_else(|| {
                q.inline.clone().map(|r| {
                    self.inline_put(&table, self.declare_lock(&table), q.generation, &q.part, r)
                })
            })
        {
            let (f, w) = joined(h.await)?;
            written_schema = Some(w.clone().unwrap_or_else(|| head.schema.clone()));
            (files, widened) = (vec![f], w);
        }
        // 5.13-5.15: unify in take order; a part at an older schema_version is read at that schema.
        let older = || {
            history
                .range(..=q.part.schema_version)
                .next_back()
                .map(|(_, s)| s.clone())
        };
        let part_schema = widened.or_else(|| q.schema.clone()).or_else(|| {
            (q.part.schema_version < head.schema_version)
                .then(older)
                .flatten()
        });
        if let Some(ps) = &part_schema {
            if let Err(e) = self.apply_part_schema(&table, head, b, x, ps).await {
                if table.starts_with("cache:") && matches!(e, Error::TypeConflict { .. }) {
                    return Ok(());
                }
                return Err(e);
            }
        }
        // Safety net for node-written `cache:*` files: if the live cache schema is already wider
        // than the node's batch schema, rewrite the file aligned to `x.schema` before committing.
        if written_schema.is_none()
            && table.starts_with("cache:")
            && !files.is_empty()
            && let Some(ps) = &q.schema
            && ps.fields().iter().any(|pf| {
                x.schema
                    .field_with_name(pf.name())
                    .is_ok_and(|tf| tf.data_type() != pf.data_type())
            })
        {
            let store = self.store_for(&table)?;
            let mut recast = Vec::with_capacity(files.len());
            for f in &files {
                recast.push(
                    fg_store::commit::recast_file(&store, &table, head, f, x.schema.as_ref())
                        .await?,
                );
            }
            files = recast;
            written_schema = Some(x.schema.clone());
        }
        let file_schema = written_schema.or_else(|| q.schema.clone()).or_else(|| {
            (q.part.schema_version > 0)
                .then(|| {
                    if q.part.schema_version == head.schema_version {
                        Some(head.schema.clone())
                    } else {
                        older()
                    }
                })
                .flatten()
        });
        if let Some(ws) = file_schema {
            for f in &files {
                for w in &f.files {
                    let key = w.path.strip_prefix("data/").unwrap_or(&w.path);
                    b.file_schemas.insert(key.to_string(), ws.clone());
                }
            }
        }
        let mut dels = q.noop.clone();
        if !q.part.deletes.is_empty() {
            dels.extend(resolve_pos_deletes(head, &x.earlier, &q.part.deletes).await?);
        }
        dels.extend(q.upserts.iter().map(|p| place_delete(*p)));
        let col = |n: &str| {
            q.inline
                .as_ref()
                .filter(|_| packed)
                .and_then(|r| r.column_by_name(n))
                .map(|c| c.as_any())
        };
        if let (Some(h), Some(v)) = (
            col("hash").and_then(|c| c.downcast_ref::<FixedSizeBinaryArray>()),
            col("bytes").and_then(|c| c.downcast_ref::<LargeBinaryArray>()),
        ) {
            for i in 0..h.len() {
                let k: [u8; 32] = h.value(i).try_into().map_err(Error::storage)?;
                if x.seen.insert(Key(k)) {
                    // 5.59: a hash repeated in the cycle is dropped
                    x.keys.push(k);
                    x.bytes.push(v.value(i).to_vec());
                }
            }
        }
        if blob_meta && let Some(rows) = q.inline.as_ref().filter(|r| r.num_rows() > 0) {
            x.blob_batches.push(rows.clone());
        }
        if packed || blob_meta {
            files.clear()
        }
        push_part(b, q.part.kind, files.clone(), dels);
        q.part.files = files;
        x.earlier.push(TakenPart {
            part: q.part.clone(),
            inline: q.inline.clone(),
        });
        Ok(())
    }

    async fn after_commit(self: &Arc<Self>, mut c: Cycle, version: u64) {
        let table = c.table.clone();
        let head = self.deps.tables.held(&table);
        let recs = {
            let mut st = self.state.lock().unwrap();
            let ts = table_mut(&mut st, &table);
            if let Some(h) = &head {
                let first = c
                    .old
                    .as_ref()
                    .and_then(|o| o.dataset.manifest().max_fragment_id)
                    .map_or(0, |m| m as u64 + 1);
                for f in h
                    .dataset
                    .manifest()
                    .fragments
                    .iter()
                    .rev()
                    .take_while(|f| f.id >= first)
                {
                    c.new_fragments.push(f.id);
                    if let Some(gn) = f
                        .files
                        .first()
                        .and_then(|d| fg_store::tables::write::parse_job_file(&d.path))
                    {
                        ts.refs.ids.insert(gn, f.id);
                    }
                }
                ts.schemas
                    .entry(h.schema_version)
                    .or_insert_with(|| h.schema.clone());
            }
            for q in &c.parts {
                untail(&mut st, q);
                let ts = table_mut(&mut st, &table);
                for f in q
                    .part
                    .files
                    .iter()
                    .filter(|_| matches!(q.part.kind, PartKind::Append | PartKind::Update))
                {
                    if let FragmentRef::Job { generation, n } = f.fragment {
                        add_n(ts.refs.committed.entry(generation).or_default(), n)
                    }
                }
                if let Some(jp) = st.jobs.get_mut(&q.job) {
                    for f in q
                        .part
                        .files
                        .iter()
                        .filter(|_| q.part.kind == PartKind::OpFiles)
                    {
                        f.files.iter().flat_map(|w| &w.columns).for_each(|col| {
                            drop(
                                jp.cells_done
                                    .insert((table.clone(), col.clone(), f.fragment)),
                            )
                        });
                    }
                    jp.packs_done.extend(q.part.pack.clone());
                    if matches!(q.part.kind, PartKind::Append | PartKind::Update)
                        && let Some(hi) = q
                            .max_pos
                            .or_else(|| part_max_pos(&q.part, q.inline.as_ref()))
                    {
                        let entry = jp.table_max_pos.entry(table.clone()).or_insert(0);
                        if hi > *entry {
                            *entry = hi;
                        }
                    }
                }
                leave(&mut st, q, Some(version), None);
            }
            std::mem::take(&mut c.failed)
                .into_iter()
                .for_each(|(q, e)| fail_part(&mut st, q, &e));
            for j in &c.jobs {
                if let Some(jp) = st.jobs.get_mut(j) {
                    jp.versions.insert(table.clone(), version);
                }
            }
            for j in &c.last_of {
                if let Some(jp) = st.jobs.get_mut(j) {
                    jp.tagged.insert(table.clone());
                }
            }
            c.whole.iter().for_each(|a| apply_ranges(&mut st, *a));
            let mut recs = std::mem::take(&mut c.records);
            recs.calls.extend(c.hit_calls.iter().cloned());
            if table == CALLS_RECENT {
                let moved = if c.moves {
                    std::mem::take(&mut st.calls_moved_pending)
                } else {
                    0
                };
                let ts = table_mut(&mut st, &table);
                if c.moves {
                    let drain_n = moved.min(ts.pending.len());
                    ts.pending.drain(..drain_n);
                    if ts.pending.is_empty() {
                        ts.pending_from = None;
                    }
                }
                if !c.hit_calls.is_empty() {
                    let now = fg_store::catalog::db::now_micros();
                    ts.pending
                        .extend(c.hit_calls.drain(..).map(|call| (call, now)));
                    ts.pending_from.get_or_insert(version);
                }
            }
            for call in &recs.calls {
                if let Some(jp) = st.jobs.get_mut(&call.job_id) {
                    jp.calls_done.insert(call.id.clone());
                }
            }
            // Drain any previously parked Job-ref coverage rows for `table` whose fragments
            // just landed in `ts.refs.ids`.
            if let Some(ts) = st.tables.get_mut(&table)
                && !ts.pending_covered.is_empty()
            {
                let mut still = Vec::new();
                for mut cv in std::mem::take(&mut ts.pending_covered) {
                    if let FragmentRef::Job { generation, n } = cv.fragment
                        && let Some(&id) = ts.refs.ids.get(&(generation, n))
                    {
                        cv.fragment = FragmentRef::Id(id);
                        if cv.version == 0 {
                            cv.version = version;
                        }
                        recs.covered.push(cv);
                    } else {
                        still.push(cv);
                    }
                }
                ts.pending_covered = still;
            }
            // 5.36: Job{g, n} coverage refs resolve through the table's job refs; any not yet
            // committed wait on that table until its Append lands.
            let mut resolved_covered = Vec::with_capacity(recs.covered.len());
            for mut cv in std::mem::take(&mut recs.covered) {
                match cv.fragment {
                    FragmentRef::Id(_) => {
                        if cv.version == 0 {
                            cv.version = if cv.table == table {
                                version
                            } else {
                                self.deps.tables.held(&cv.table).map_or(0, |h| h.version)
                            };
                        }
                        resolved_covered.push(cv);
                    }
                    FragmentRef::Job { generation, n } => {
                        if let Some(&id) = st
                            .tables
                            .get(&cv.table)
                            .and_then(|t| t.refs.ids.get(&(generation, n)))
                        {
                            cv.fragment = FragmentRef::Id(id);
                            if cv.version == 0 {
                                cv.version = if cv.table == table {
                                    version
                                } else {
                                    self.deps.tables.held(&cv.table).map_or(0, |h| h.version)
                                };
                            }
                            resolved_covered.push(cv);
                        } else {
                            table_mut(&mut st, &cv.table).pending_covered.push(cv);
                        }
                    }
                }
            }
            recs.covered = resolved_covered;
            let mut cov = self.deps.coverage.lock().unwrap();
            cov.record(&recs.covered);
            recs
        };
        let _ = self.notify.send(self.notice(&table, version, &c));
        let columns: Vec<String> = if matches!(c.kind, None | Some(VersionKind::Job))
            && !c.parts.is_empty()
            && c.parts.iter().all(|q| q.part.kind == PartKind::OpFiles)
        {
            let mut cols = BTreeSet::new();
            for q in &c.parts {
                for n in q
                    .part
                    .files
                    .iter()
                    .flat_map(|f| &f.files)
                    .flat_map(|w| &w.columns)
                {
                    if !n.starts_with('_') {
                        cols.insert(n.clone());
                    }
                }
                if let Some(s) = q
                    .schema
                    .as_ref()
                    .or_else(|| q.inline.as_ref().map(|b| b.schema_ref()))
                {
                    for f in s.fields() {
                        let n = f.name();
                        if !n.starts_with('_') {
                            cols.insert(n.clone());
                        }
                    }
                }
            }
            cols.into_iter().collect()
        } else {
            Vec::new()
        };
        let row = VersionRow {
            table: table.clone(),
            seq: 0,
            version,
            jobs: c.jobs.clone(),
            kind: c.kind.unwrap_or(VersionKind::Job),
            rows: head.as_ref().map_or(0, |h| h.rows),
            time: fg_store::catalog::db::now_micros(),
            columns,
            files: std::mem::take(&mut c.files),
            manifest_size: head.as_ref().map_or(0, |h| h.manifest.len() as u64),
        };
        // Send acks/replies and unlock table BEFORE beginning the catalog transaction so
        // ack latency is never stalled behind SQLite/Postgres lock contention.
        // Track `catalog_open` so `settle(job)` waits for `write_catalog` (calls/versions/coverage)
        // before `finish_inner` marks the job succeeded and wakes `job.wait()`.
        let (spawn_blobs_index, spawn_cache_index, catalog_jobs) = {
            let mut st = self.state.lock().unwrap();
            let spawn_blobs_index = if table == BLOBS {
                if c.kind == Some(VersionKind::Index) {
                    st.blobs_indexed_once = true;
                    st.blobs_unindexed_rows = 0;
                    st.blobs_unindexed_frags = 0;
                    false
                } else if let Some(h) = &head {
                    let old_rows = c.old.as_ref().map_or(0, |o| o.rows);
                    st.blobs_unindexed_rows = st
                        .blobs_unindexed_rows
                        .saturating_add(h.rows.saturating_sub(old_rows));
                    st.blobs_unindexed_frags = st
                        .blobs_unindexed_frags
                        .saturating_add(c.new_fragments.len().max(1));
                    let due = h.rows >= fg_store::tables::indexes::DELTA_ROWS
                        && (!st.blobs_indexed_once
                            || matches!(c.kind, Some(VersionKind::Compact | VersionKind::Gc))
                            || st.blobs_unindexed_rows >= fg_store::tables::indexes::DELTA_ROWS
                            || st.blobs_unindexed_frags
                                >= fg_store::tables::indexes::MAX_UNINDEXED_FRAGS);
                    if due {
                        st.blobs_index_dirty = true;
                        if !st.blobs_indexing {
                            st.blobs_indexing = true;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };
            let ts = table_mut(&mut st, &table);
            let spawn_cache_index = if table.starts_with("cache:") {
                if c.kind == Some(VersionKind::Index) {
                    ts.cache_indexed_once = true;
                    ts.cache_unindexed_rows = 0;
                    ts.cache_unindexed_frags = 0;
                    false
                } else if let Some(h) = &head {
                    let old_rows = c.old.as_ref().map_or(0, |o| o.rows);
                    ts.cache_unindexed_rows = ts
                        .cache_unindexed_rows
                        .saturating_add(h.rows.saturating_sub(old_rows));
                    ts.cache_unindexed_frags = ts
                        .cache_unindexed_frags
                        .saturating_add(c.new_fragments.len().max(1));
                    let due = h.rows >= fg_store::tables::indexes::DELTA_ROWS
                        && (!ts.cache_indexed_once
                            || matches!(c.kind, Some(VersionKind::Compact | VersionKind::Gc))
                            || ts.cache_unindexed_rows >= fg_store::tables::indexes::DELTA_ROWS
                            || ts.cache_unindexed_frags
                                >= fg_store::tables::indexes::MAX_UNINDEXED_FRAGS);
                    if due {
                        ts.cache_index_dirty = true;
                        if !ts.cache_indexing {
                            ts.cache_indexing = true;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };
            (ts.in_flight, ts.flight, ts.flight_parts) = (false, Vec::new(), Vec::new());
            let mut jobs: Vec<String> = c.jobs.clone();
            jobs.extend(
                c.whole
                    .iter()
                    .filter_map(|a| st.acks.get(a).map(|p| p.job.clone())),
            );
            let mut catalog_jobs: BTreeSet<String> = jobs.iter().cloned().collect();
            catalog_jobs.extend(recs.calls.iter().map(|c| c.job_id.clone()));
            for j in &catalog_jobs {
                if let Some(jp) = st.jobs.get_mut(j) {
                    jp.catalog_open += 1;
                }
            }
            let woken = mark_ready(&mut st, &jobs);
            jobs.iter().for_each(|j| drain(&mut st, j));
            self.maybe_spawn_final_tags(&mut st, &jobs);
            c.parts.iter().for_each(|q| ack_due(&mut st, q.ack));
            std::iter::once(&table)
                .chain(&woken)
                .for_each(|t| self.maybe_start(&mut st, t));
            (spawn_blobs_index, spawn_cache_index, catalog_jobs)
        };
        if spawn_blobs_index {
            self.spawn_blobs_index();
        }
        if spawn_cache_index {
            self.spawn_cache_index(table.clone());
        }
        let r = match self.deps.catalog.begin().await {
            Ok(tx) => {
                self.write_catalog(tx, std::slice::from_ref(&row), &recs)
                    .await
            }
            Err(e) => Err(e),
        };
        if let Err(e) = r {
            warn!(table = %table, "catalog txn of version {version}: {e}")
        }
        if !catalog_jobs.is_empty() {
            let mut st = self.state.lock().unwrap();
            for j in &catalog_jobs {
                if let Some(jp) = st.jobs.get_mut(j) {
                    jp.catalog_open = jp.catalog_open.saturating_sub(1);
                    if jp.open == 0 && jp.catalog_open == 0 {
                        jp.settled.notify_waiters();
                    }
                }
            }
        }
        c.replies.drain(..).for_each(|r| r.send(&Ok(version)));
        if table == CALLS_RECENT
            && c.kind != Some(VersionKind::Move)
            && head
                .as_ref()
                .is_some_and(|h| h.dataset.manifest().fragments.len() > CALLS_RECENT_MOVE_FRAGS)
        {
            self.maybe_move_calls();
        }
        let user_table = !table.starts_with("fg.")
            && table != CALLS_RECENT
            && table != BLOBS
            && !table.starts_with("cache:");
        if (user_table || table == BLOBS)
            && !matches!(
                c.kind,
                Some(VersionKind::Compact | VersionKind::Index | VersionKind::Records)
            )
        {
            self.maybe_compact(&table);
        }
        if user_table && c.kind != Some(VersionKind::Index) {
            self.maybe_upkeep(&table, c.kind == Some(VersionKind::Widen));
        }
    }

    /// 3.36, 3.38. plan gap: no test-mode flag (the delta always goes); no batch concat, so `added` names fragments.
    fn notice(&self, table: &str, version: u64, c: &Cycle) -> Notice {
        let mut body = Body::builder();
        let (mut fragments, mut schema) = (None, None);
        if let (Some(o), Some(n)) = (&c.old, &self.deps.tables.held(table)) {
            fragments = fg_store::tables::open::manifest_delta(o, n)
                .ok()
                .flatten()
                .map(|d| body.push(d));
            if n.schema_version != o.schema_version {
                schema = fg_protocol::ipc_bytes(&RecordBatch::new_empty(n.schema.clone()))
                    .ok()
                    .map(|s| (body.push(s), n.schema_version));
            }
        }
        let rows = if table == CALLS_RECENT {
            self.pending_records().map(|r| body.push(r))
        } else {
            None
        };
        let is_appended = fg_graph::APPENDED_TABLES.contains(&table) || table == CALLS_RECENT;
        let added = is_appended.then(|| Added {
            rows: None,
            fragments: if c.parts.iter().any(|q| q.part.kind == PartKind::Append) {
                c.new_fragments.clone()
            } else {
                Vec::new()
            },
        });
        let (project, table, ranges, jobs) = (
            self.deps.project.clone(),
            table.to_string(),
            c.ranges.clone(),
            c.jobs.clone(),
        );
        Arc::new((
            Committed {
                project,
                table,
                version,
                ranges,
                jobs,
                fragments,
                rows,
                schema,
                added,
            },
            Some(body.finish()),
        ))
    }

    /// Starts background output tag PUTs as soon as all writers of a table are Done/Cancelled
    /// and no parts remain queued or in flight, overlapping with slower tables' commits.
    fn maybe_spawn_final_tags(self: &Arc<Self>, st: &mut State, jobs: &[String]) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let is_final_writer =
            |s: GenState| matches!(s, GenState::Done | GenState::Fenced(FenceWhy::Cancel));
        for job in jobs {
            let to_tag: Vec<(String, u64)> = {
                let Some(jp) = st.jobs.get(job) else {
                    continue;
                };
                let written: BTreeSet<String> = jp
                    .leases
                    .values()
                    .flat_map(|(_, w)| w.iter().cloned())
                    .collect();
                written
                    .into_iter()
                    .filter(|t| !jp.tagged.contains(t))
                    .filter(|t| {
                        let writers_done = jp
                            .leases
                            .values()
                            .filter(|(_, w)| w.contains(t))
                            .all(|(s, _)| is_final_writer(*s));
                        let no_pending = st.tables.get(t).is_none_or(|ts| {
                            !ts.queues
                                .values()
                                .any(|q| q.parts.iter().any(|p| p.job == *job))
                                && !ts.flight_parts.iter().any(|f| f.job == *job)
                        });
                        writers_done && no_pending
                    })
                    .filter_map(|t| Some((t.clone(), *jp.versions.get(&t)?)))
                    .collect()
            };
            if to_tag.is_empty() {
                continue;
            }
            let Some(jp) = st.jobs.get_mut(job) else {
                continue;
            };
            for (t, v) in to_tag {
                jp.tagged.insert(t.clone());
                let (me, table, job_id) = (Arc::clone(self), t.clone(), job.clone());
                let handle = tokio::spawn(async move { me.tag_alone(&table, &job_id, v).await });
                jp.pending_tags.push((t, handle));
            }
        }
    }

    async fn tag_alone(&self, table: &str, job: &str, version: u64) -> Result<()> {
        let held_size = self
            .deps
            .tables
            .held(table)
            .filter(|h| h.version == version)
            .map(|h| {
                if !h.manifest.is_empty() {
                    h.manifest.len() as u64
                } else {
                    h.dataset.manifest_location().size.unwrap_or(0)
                }
            })
            .filter(|&s| s > 0);
        let size = match held_size {
            Some(s) => s,
            None => {
                self.deps
                    .tables
                    .versions(table)
                    .await?
                    .into_iter()
                    .find(|v| v.version == version)
                    .ok_or_else(|| Error::VersionGone(format!("version {version} of {table}")))?
                    .manifest_size
            }
        };
        self.deps.tables.tag_put(table, job, version, size).await
    }
}

/// Merges partial `_pos`-keyed OpFiles cells onto the current committed fragment's physical rows,
/// combining multiple partial batches for the same `(fragment, fields)` arriving in one cycle.
async fn merge_partial_cells(
    store: &fg_store::layout::Store,
    table: &str,
    head: &Head,
    id: u64,
    rows: &RecordBatch,
    acc: &mut HashMap<(u64, Vec<String>), RecordBatch>,
) -> Result<(FileRef, Option<SchemaRef>, Vec<String>)> {
    use arrow_array::cast::AsArray;
    let mut fields: Vec<String> = rows
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| !n.starts_with('_'))
        .collect();
    fields.sort();
    let key = (id, fields.clone());
    let combined = match acc.remove(&key) {
        Some(prev) => {
            let unified = fg_store::tables::schema::align_to_schema(&prev, &rows.schema())
                .ok()
                .map(|p| vec![p, rows.clone()]);
            match unified {
                Some(pair) => datafusion::arrow::compute::concat_batches(&rows.schema(), &pair)
                    .map_err(Error::storage)?,
                None => {
                    let r = fg_store::tables::schema::align_to_schema(rows, &prev.schema())?;
                    datafusion::arrow::compute::concat_batches(&prev.schema(), &[prev, r])
                        .map_err(Error::storage)?
                }
            }
        }
        None => rows.clone(),
    };
    acc.insert(key, combined.clone());
    let pos_col = combined
        .column_by_name("_pos")
        .ok_or_else(|| Error::Storage(format!("{table}: partial op-file without _pos")))?
        .as_list::<i32>();
    let phys_batch = read_physical(&head.dataset, id, &["_pos"]).await?;
    let phys_col = phys_batch
        .column_by_name("_pos")
        .ok_or_else(|| Error::Storage(format!("{table}: fragment {id} without _pos")))?
        .as_list::<i32>();
    let idx = if let (Some(comb_pos), Some(phys_pos)) =
        (single_i64_pos(pos_col), single_i64_pos(phys_col))
    {
        if comb_pos.windows(2).all(|w| w[0] < w[1]) && phys_pos.windows(2).all(|w| w[0] < w[1]) {
            let mut out = Vec::with_capacity(phys_pos.len());
            let mut j = 0usize;
            for &p in phys_pos {
                while j < comb_pos.len() && comb_pos[j] < p {
                    j += 1;
                }
                if j < comb_pos.len() && comb_pos[j] == p {
                    out.push(Some(j as u32));
                    j += 1;
                } else {
                    out.push(None);
                }
            }
            arrow_array::UInt32Array::from(out)
        } else {
            let mut at: HashMap<i64, u32> = HashMap::with_capacity(comb_pos.len());
            for (i, &p) in comb_pos.iter().enumerate() {
                at.insert(p, i as u32);
            }
            arrow_array::UInt32Array::from(
                phys_pos
                    .iter()
                    .map(|p| at.get(p).copied())
                    .collect::<Vec<_>>(),
            )
        }
    } else {
        let pos_at = |col: &arrow_array::ListArray, i: usize| -> Vec<i64> {
            col.value(i)
                .as_primitive::<arrow_array::types::Int64Type>()
                .values()
                .to_vec()
        };
        let mut at: HashMap<Vec<i64>, u32> = HashMap::with_capacity(combined.num_rows());
        for i in 0..combined.num_rows() {
            at.insert(pos_at(pos_col, i), i as u32);
        }
        arrow_array::UInt32Array::from(
            (0..phys_batch.num_rows())
                .map(|i| at.get(&pos_at(phys_col, i)).copied())
                .collect::<Vec<_>>(),
        )
    };
    let phys_pos_arr = phys_batch
        .column_by_name("_pos")
        .cloned()
        .ok_or_else(|| Error::Storage(format!("{table}: fragment {id} without _pos")))?;
    let schema = combined.schema();
    let cols: Result<Vec<arrow_array::ArrayRef>> = schema
        .fields()
        .iter()
        .zip(combined.columns())
        .map(|(fd, c)| match fd.name().as_str() {
            "_pos" => Ok(phys_pos_arr.clone()),
            _ => datafusion::arrow::compute::take(c.as_ref(), &idx, None).map_err(Error::storage),
        })
        .collect();
    let placed = RecordBatch::try_new(schema, cols?).map_err(Error::storage)?;
    let merged =
        fg_store::tables::write::merged_with_old(&head.dataset, id, &fields, placed).await?;
    let keep: Vec<usize> = (0..merged.num_columns())
        .filter(|&i| merged.schema().field(i).name() != "_pos")
        .collect();
    let cells = merged.project(&keep).map_err(Error::storage)?;
    let (file, widened) = fg_store::tables::write::write_cells(
        store,
        table,
        &head.schema,
        FragmentRef::Id(id),
        "",
        cells,
    )
    .await?;
    Ok((file, widened, fields))
}

fn single_i64_pos(col: &arrow_array::ListArray) -> Option<&[i64]> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    if col.null_count() > 0 {
        return None;
    }
    let vals = col
        .values()
        .as_primitive_opt::<arrow_array::types::Int64Type>()?;
    if vals.null_count() > 0 {
        return None;
    }
    let offsets = col.value_offsets();
    let n = col.len();
    if n == 0 {
        return Some(&[]);
    }
    let base = offsets[0];
    if offsets[n] != base + n as i32 {
        return None;
    }
    if !(0..n).all(|i| offsets[i + 1] - offsets[i] == 1) {
        return None;
    }
    Some(&vals.values()[base as usize..(base as usize + n)])
}

pub(crate) async fn read_physical(
    ds: &lance::Dataset,
    fragment: u64,
    columns: &[&str],
) -> Result<RecordBatch> {
    let f = ds
        .get_fragment(fragment as usize)
        .ok_or_else(|| Error::Storage(format!("no fragment {fragment}")))?;
    let rows = match f.metadata().physical_rows {
        Some(n) => n as u64,
        None => f
            .physical_rows()
            .await
            .map_err(|e| Error::Storage(e.to_string()))? as u64,
    };
    let proj = ds
        .schema()
        .project(columns)
        .map_err(|e| Error::Storage(e.to_string()))?;
    let parts: Vec<RecordBatch> = f
        .read_physical_slice(0..rows, &proj, 1 << 16)
        .await
        .map_err(|e| Error::Storage(e.to_string()))?
        .buffered(1)
        .try_collect()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?;
    datafusion::arrow::compute::concat_batches(&Arc::new(arrow_schema::Schema::from(&proj)), &parts)
        .map_err(Error::storage)
}

fn inline_fragment(generation: u64, seq: u64) -> FragmentRef {
    if generation > 0 {
        FragmentRef::Job {
            generation,
            n: seq as u32,
        }
    } else {
        FragmentRef::Id(0)
    }
}

async fn ensure_table_head_locked(
    tables: &fg_store::tables::Tables,
    lock: &tokio::sync::Mutex<()>,
    table: &str,
    hint: Option<&SchemaRef>,
) -> Result<Head> {
    if let Some(h) = tables.held(table) {
        return Ok(h);
    }
    let _guard = lock.lock().await;
    ensure_table_head(tables, table, hint).await
}

async fn ensure_table_head(
    tables: &fg_store::tables::Tables,
    table: &str,
    hint: Option<&SchemaRef>,
) -> Result<Head> {
    if let Some(h) = tables.held(table) {
        return Ok(h);
    }
    // Fixed-schema system/blobs tables never hit TypeConflict on `declare`, which checks
    // `head` itself; calling `declare` directly avoids a duplicate LIST round trip on create.
    let fixed = match table {
        BLOBS => Some((fg_store::blobs::blobs_schema(), fg_store::TableKind::Blobs)),
        "fg.errors" => Some((
            fg_store::system::errors_schema(),
            fg_store::TableKind::System,
        )),
        "fg.logs" => Some((fg_store::system::logs_schema(), fg_store::TableKind::System)),
        "fg.calls" | CALLS_RECENT => Some((
            fg_store::system::calls_schema(),
            fg_store::TableKind::System,
        )),
        _ => None,
    };
    if let Some((schema, kind)) = fixed {
        return tables.declare(table, schema, kind).await;
    }
    let kind = if table.starts_with("cache:") {
        fg_store::TableKind::Cache
    } else {
        tables.kind(table).unwrap_or(fg_store::TableKind::Output)
    };
    tables
        .ensure(table, kind, || {
            hint.cloned().unwrap_or_else(|| {
                if table.starts_with("cache:") {
                    Arc::new(arrow_schema::Schema::empty())
                } else {
                    Arc::new(arrow_schema::Schema::new(
                        fg_store::tables::columns::system_fields(),
                    ))
                }
            })
        })
        .await
}

/// Structural Arrow type equality ignoring nested `Field` metadata (such as `lance:field_id`)
/// so `unify_part` never treats an unchanged `List`/`Struct` column as a new schema field.
fn same_data_type_shape(a: &arrow_schema::DataType, b: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as D;
    match (a, b) {
        (D::List(fa), D::List(fb)) | (D::LargeList(fa), D::LargeList(fb)) => {
            same_data_type_shape(fa.data_type(), fb.data_type())
        }
        (D::FixedSizeList(fa, na), D::FixedSizeList(fb, nb)) => {
            na == nb && same_data_type_shape(fa.data_type(), fb.data_type())
        }
        (D::Struct(fa), D::Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(x, y)| {
                    x.name() == y.name() && same_data_type_shape(x.data_type(), y.data_type())
                })
        }
        (D::Map(fa, sa), D::Map(fb, sb)) => {
            sa == sb && same_data_type_shape(fa.data_type(), fb.data_type())
        }
        _ => a == b,
    }
}

fn table_mut<'a>(st: &'a mut State, table: &str) -> &'a mut TableState {
    st.tables.entry(table.to_string()).or_default()
}

fn new_ack(st: &mut State, pa: PendingAck) -> u64 {
    st.next_ack += 1;
    st.acks.insert(st.next_ack, pa);
    st.next_ack
}

fn gen_check(st: &State, job: &str, generation: u64) -> Result<()> {
    match st.jobs.get(job).and_then(|j| j.leases.get(&generation)) {
        Some((GenState::Running, _)) => Ok(()),
        _ => Err(Error::Fenced),
    }
}

/// 6.6: Ok(pending ack), Err(ack) when all parts already completed (or empty lease_done resend),
/// None when at least one part is new.
fn resend(st: &State, p: &Publish) -> Option<std::result::Result<u64, PublishAck>> {
    if p.parts.is_empty() {
        if p.lease_done
            && st
                .jobs
                .get(&p.job)
                .and_then(|j| j.leases.get(&p.generation))
                .is_some_and(|(s, _)| *s == GenState::Done)
        {
            return Some(Err(PublishAck {
                versions: Vec::new(),
                errors: Vec::new(),
                budget_full: st.inline_bytes > st.budget,
            }));
        }
        return None;
    }
    let (mut pending, mut versions, mut errors) = (None, Vec::new(), Vec::new());
    for part in &p.parts {
        let q = st.tables.get(&part.table)?.queues.get(&p.generation)?;
        if let Some(&a) = q.acks.get(&part.seq) {
            if st.acks.contains_key(&a) {
                pending = Some(a);
                versions.push(None);
                errors.push(None);
                continue;
            }
        }
        if let Some((ver, err)) = q.done.get(&part.seq) {
            versions.push(*ver);
            errors.push(err.clone());
            continue;
        }
        if part.seq <= q.committed_seq {
            versions.push(
                st.jobs
                    .get(&p.job)
                    .and_then(|j| j.versions.get(&part.table).copied()),
            );
            errors.push(None);
            continue;
        }
        return None;
    }
    let done = || PublishAck {
        errors: errors.clone(),
        versions: versions.clone(),
        budget_full: st.inline_bytes > st.budget,
    };
    Some(pending.filter(|a| st.acks.contains_key(a)).ok_or_else(done))
}

fn front_ready(p: &QueuedPart) -> bool {
    !p.checking && (p.waits.is_empty() || p.forced)
}

fn other_running(st: &State, job: &str, generation: u64, table: &str) -> bool {
    st.jobs.get(job).is_some_and(|j| {
        j.leases
            .iter()
            .any(|(g, (s, w))| *g != generation && *s == GenState::Running && w.contains(table))
    })
}

fn fenced_queued(st: &State, jp: &JobPub) -> bool {
    let fenced = |g: &u64| {
        jp.leases
            .get(g)
            .is_some_and(|(s, _)| matches!(s, GenState::Fenced(_)))
    };
    st.tables.values().any(|ts| {
        ts.queues
            .iter()
            .any(|(g, q)| fenced(g) && !q.parts.is_empty())
    })
}

fn find_part<'a>(
    st: &'a mut State,
    table: &str,
    generation: u64,
    seq: u64,
) -> Option<&'a mut QueuedPart> {
    st.tables
        .get_mut(table)?
        .queues
        .get_mut(&generation)?
        .parts
        .iter_mut()
        .find(|p| p.part.seq == seq)
}

fn same_job(a: &str, b: &str) -> bool {
    !a.is_empty() && a == b
}

fn other_parent(a: Option<&str>, b: Option<&str>) -> bool {
    a.is_some() && b.is_some() && a != b
}

fn tail_check(
    st: &mut State,
    table: &str,
    job: &str,
    frags: &[FragmentRef],
    ids: &RecordBatch,
) -> Result<(Vec<RowPlace>, Vec<FragmentDeletes>, Rest)> {
    let id = string_col(ids, "_id").ok_or_else(|| Error::Protocol("Part.ids has no _id".into()))?;
    let pos_list = ids
        .column_by_name("_pos")
        .and_then(|c| c.as_any().downcast_ref::<ListArray>());
    let pos_u64 = ids
        .column_by_name("_pos")
        .and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
    let parent_col = string_col(ids, "_parent");
    let file = ids
        .column_by_name("file")
        .and_then(|c| c.as_any().downcast_ref::<UInt16Array>());
    let ts = table_mut(st, table);
    let (mut ups, mut noop, mut rest, mut dups, mut added) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut seen, mut offsets) = (HashSet::new(), HashMap::<u16, u32>::new());
    for i in 0..ids.num_rows() {
        let f = file.map_or(0, |c| c.value(i));
        let o = offsets.entry(f).or_insert(0);
        let (offset, v) = (*o, id.value(i));
        *o += 1;
        let p: Vec<i64> = if let Some(list) = pos_list {
            if list.is_null(i) {
                Vec::new()
            } else {
                list.value(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|a| a.values().to_vec())
                    .unwrap_or_default()
            }
        } else if let Some(u) = pos_u64 {
            vec![u.value(i) as i64]
        } else {
            Vec::new()
        };
        let parent = parent_col
            .filter(|c| !c.is_null(i))
            .map(|c| c.value(i).to_string());
        let fragment = *frags
            .get(f as usize)
            .ok_or_else(|| Error::Protocol(format!("Part.ids names file {f}")))?;
        let row = (v.to_string(), p.clone(), parent.clone(), fragment, offset);
        match ts.tail.get(v) {
            _ if !seen.insert(v) => dups.push(v.to_string()),
            Some(r) if other_parent(r.parent.as_deref(), parent.as_deref()) => {
                dups.push(v.to_string())
            }
            Some(r) if same_job(job, &r.job) && r.pos == p => noop.push(FragmentDeletes {
                fragment,
                offsets: vec![offset],
            }),
            Some(r) if same_job(job, &r.job) => dups.push(v.to_string()),
            Some(r) => {
                ups.push(r.place);
                added.push(row)
            }
            None => {
                rest.push(row.clone());
                added.push(row)
            }
        }
    }
    dups.truncate(10);
    if !dups.is_empty() {
        return Err(Error::DuplicateId {
            table: table.to_string(),
            ids: dups,
        });
    }
    for (v, pos, parent, fragment, offset) in added {
        ts.tail.insert(
            v,
            TailRow {
                pos,
                job: job.to_string(),
                parent,
                place: RowPlace::Uncommitted { fragment, offset },
            },
        );
    }
    Ok((ups, noop, rest))
}

/// plan gap: the tail holds uncommitted rows only; committed ones are found by the probe.
fn untail(st: &mut State, q: &QueuedPart) {
    let (Some(ids), Some(ts)) = (
        q.ids.as_ref().and_then(|b| string_col(b, "_id")),
        st.tables.get_mut(&q.part.table),
    ) else {
        return;
    };
    let inline_frag = (q.part.files.is_empty() && q.inline.is_some())
        .then(|| inline_fragment(q.generation, q.part.seq));
    let mine = |r: &TailRow| {
        matches!(r.place, RowPlace::Uncommitted { fragment, .. }
            if q.part.files.iter().any(|f| f.fragment == fragment)
                || inline_frag == Some(fragment))
    };
    for v in (0..ids.len()).map(|i| ids.value(i)) {
        if ts.tail.get(v).is_some_and(mine) {
            ts.tail.remove(v);
        }
    }
}

fn leave(st: &mut State, q: &QueuedPart, version: Option<u64>, error: Option<&Error>) {
    st.inline_bytes = st.inline_bytes.saturating_sub(q.bytes);
    if let Some(lq) = st
        .tables
        .get_mut(&q.part.table)
        .and_then(|t| t.queues.get_mut(&q.generation))
    {
        lq.acks.remove(&q.part.seq);
        lq.done
            .insert(q.part.seq, (version, error.map(WireError::from)));
        lq.committed_seq = lq.committed_seq.max(version.map_or(0, |_| q.part.seq));
    }
    if let Some(pa) = st.acks.get_mut(&q.ack) {
        (pa.versions[q.index], pa.left) = (version, pa.left.saturating_sub(1));
        if !q.taken {
            pa.unclaimed = pa.unclaimed.saturating_sub(1);
        }
        if let Some(e) = error {
            (pa.errors[q.index], pa.failed) = (Some(WireError::from(e)), true)
        } else if version.is_none() {
            pa.dropped = true
        }
    }
    if let Some(jp) = st.jobs.get_mut(&q.job) {
        (jp.open, jp.error) = (
            jp.open.saturating_sub(1),
            jp.error.take().or(error.map(WireError::from)),
        );
        jp.settled.notify_waiters();
    }
}

fn drop_parts(st: &mut State, parts: Vec<QueuedPart>) {
    for p in parts {
        untail(st, &p);
        leave(st, &p, None, None);
        ack_due(st, p.ack);
    }
}

/// 5.17, 6.13a: the part fails alone, its job fails, later parts of its (generation, table) are dropped.
fn fail_part(st: &mut State, q: QueuedPart, e: &Error) {
    untail(st, &q);
    leave(st, &q, None, Some(e));
    let lq = table_mut(st, &q.part.table)
        .queues
        .entry(q.generation)
        .or_default();
    lq.failed = true;
    let (later, keep): (Vec<_>, Vec<_>) = lq.parts.drain(..).partition(|p| p.part.seq > q.part.seq);
    lq.parts = keep.into();
    drop_parts(st, later);
    ack_due(st, q.ack);
}

fn ack_due(st: &mut State, ack: u64) {
    if st.acks.get(&ack).is_none_or(|pa| pa.left > 0) {
        return;
    }
    let (pa, budget_full) = (
        st.acks.remove(&ack).expect("checked above"),
        st.inline_bytes > st.budget,
    );
    if let Some(tx) = pa.tx {
        drop(tx.send(Ok(PublishAck {
            versions: pa.versions.clone(),
            budget_full,
            errors: pa.errors.clone(),
        })))
    }
    let max = pa.versions.iter().flatten().copied().max().unwrap_or(0);
    if let Some(tx) = pa.done {
        drop(
            tx.send(
                pa.errors
                    .iter()
                    .flatten()
                    .next()
                    .map_or(Ok(max), |e| Err(e.to_error())),
            ),
        )
    }
}

fn apply_ranges(st: &mut State, ack: u64) {
    let Some(pa) = st.acks.get(&ack).filter(|p| !p.dropped && !p.failed) else {
        return;
    };
    let Some(jp) = st.jobs.get_mut(&pa.job) else {
        return;
    };
    let mut touched: BTreeSet<(String, String)> = BTreeSet::new();
    for r in &pa.ranges {
        if r.lo < r.hi {
            let key = (r.table.clone(), r.producer.clone());
            jp.prefixes
                .entry(key.clone())
                .or_default()
                .committed
                .push(r.lo..r.hi);
            touched.insert(key);
        }
    }
    for key in touched {
        if let Some(p) = jp.prefixes.get_mut(&key) {
            coalesce_ranges(&mut p.committed);
            p.prefix = prefix_of(&p.leased, &p.committed);
        }
    }
}

fn files_max_pos(files: &[FileRef]) -> Option<u64> {
    files
        .iter()
        .filter_map(|f| f.pos.as_ref()?.1.first().copied())
        .filter(|&p| p >= 0)
        .map(|p| p as u64)
        .max()
}

fn part_max_pos(part: &Part, inline: Option<&RecordBatch>) -> Option<u64> {
    if let Some(hi) = files_max_pos(&part.files) {
        return Some(hi);
    }
    let list = inline?
        .column_by_name("_pos")?
        .as_any()
        .downcast_ref::<ListArray>()?;
    let mut best: Option<u64> = None;
    for i in 0..list.len() {
        if list.is_null(i) {
            continue;
        }
        let vals = list.value(i);
        if let Some(a) = vals.as_any().downcast_ref::<Int64Array>()
            && let Some(&first) = a.values().first()
            && first >= 0
        {
            let p = first as u64;
            best = Some(best.map_or(p, |b| b.max(p)));
        }
    }
    best
}

/// An Append of the same generation is an earlier seq of the same queue, so FIFO covers it.
fn waits_of(
    st: &State,
    table: &str,
    job: &str,
    generation: u64,
    part: &Part,
    max_pos: Option<u64>,
) -> Vec<WaitKey> {
    let mut out = Vec::new();
    for d in &part.depends_on {
        match d {
            DependsOn::BlobPack { pack } => out.push(WaitKey::BlobPack { pack: pack.clone() }),
            DependsOn::Rows {
                table,
                producer,
                pos,
            } => out.push(WaitKey::Rows {
                job: job.to_string(),
                table: table.clone(),
                producer: producer.clone(),
                pos: *pos,
            }),
            DependsOn::Call { call } => out.push(WaitKey::Call { call: call.clone() }),
            DependsOn::Cells {
                table,
                column,
                fragments,
            } => out.extend(fragments.iter().map(|f| WaitKey::Cells {
                table: table.clone(),
                column: column.clone(),
                fragment: *f,
            })),
        }
    }
    if matches!(part.kind, PartKind::Append | PartKind::Update)
        && let Some(base) = st.jobs.get(job).and_then(|jp| jp.of_bases.get(table))
        && let Some(pos) = max_pos
    {
        out.push(WaitKey::BasePos {
            job: job.to_string(),
            table: base.clone(),
            pos,
        });
    }
    for f in part.files.iter().filter(|_| part.kind == PartKind::OpFiles) {
        if let FragmentRef::Job { generation: g, n } = f.fragment
            && g != generation
        {
            out.push(WaitKey::Append {
                table: table.to_string(),
                generation: g,
                n,
            })
        }
    }
    out.retain(|k| match k {
        WaitKey::BasePos { job, table, pos } => !st
            .jobs
            .get(job)
            .and_then(|j| j.table_max_pos.get(table))
            .is_some_and(|&hi| hi >= *pos),
        _ => !met(st, k),
    });
    out
}

fn met(st: &State, key: &WaitKey) -> bool {
    let any = |f: &dyn Fn(&JobPub) -> bool| st.jobs.values().any(f);
    match key {
        WaitKey::Rows {
            job,
            table,
            producer,
            pos,
        } => st
            .jobs
            .get(job)
            .and_then(|j| j.prefixes.get(&(table.clone(), producer.clone())))
            .is_some_and(|p| p.prefix > *pos),
        WaitKey::Call { call } => any(&|j| j.calls_done.contains(call)),
        WaitKey::Cells {
            table,
            column,
            fragment,
        } => any(&|j| {
            j.cells_done
                .contains(&(table.clone(), column.clone(), *fragment))
        }),
        WaitKey::BlobPack { pack } => any(&|j| j.packs_done.contains(pack)),
        // Taken is not checked: a wait is looked at again only after the cycle that took the Append commits.
        WaitKey::Append {
            table,
            generation: g,
            n,
        } => st
            .tables
            .get(table)
            .and_then(|t| t.refs.committed.get(g))
            .is_some_and(|v| v.iter().any(|(a, b)| a <= n && n < b)),
        WaitKey::BasePos { job, table, pos } => {
            if st
                .jobs
                .get(job)
                .and_then(|j| j.table_max_pos.get(table))
                .is_some_and(|&hi| hi >= *pos)
            {
                return true;
            }
            let has_pending = st.tables.get(table).is_some_and(|ts| {
                ts.queues
                    .values()
                    .any(|q| q.parts.iter().any(|p| p.job == *job))
                    || ts.flight_parts.iter().any(|f| f.job == *job)
            });
            if st.test_mode {
                return !has_pending;
            }
            let writer_running = st.jobs.get(job).is_some_and(|j| {
                j.leases
                    .values()
                    .any(|(s, w)| *s == GenState::Running && w.contains(table))
            });
            !writer_running && !has_pending
        }
    }
}

fn wait_table(w: &WaitKey) -> Option<String> {
    match w {
        WaitKey::Rows { table, .. }
        | WaitKey::Cells { table, .. }
        | WaitKey::Append { table, .. }
        | WaitKey::BasePos { table, .. } => Some(table.clone()),
        WaitKey::BlobPack { .. } => Some(BLOBS.to_string()),
        WaitKey::Call { .. } => None,
    }
}

/// Indexed lookup of which queued/in-flight parts carry each `WaitKey`, avoiding O(M^2) scans
/// inside `mark_ready` and `drain` when thousands of parts queue behind a busy table.
#[derive(Default)]
struct WaitProviders<'a> {
    by_pack: HashMap<&'a str, Vec<usize>>,
    by_call: HashMap<&'a str, Vec<usize>>,
    by_cells: HashMap<(&'a str, &'a str, FragmentRef), Vec<usize>>,
    by_append: HashMap<(&'a str, u64, u32), Vec<usize>>,
    /// Keyed by `(job, table, producer)`: `(lo, hi, node_id)` sorted by `lo`, with prefix-max `hi`.
    by_rows: HashMap<(&'a str, &'a str, &'a str), (Vec<(u64, u64, usize)>, Vec<u64>)>,
    /// Keyed by `(job, table)`: alive `(max_pos, node_id)` pairs.
    by_base_pos: HashMap<(&'a str, &'a str), BTreeSet<(u64, usize)>>,
}

impl<'a> WaitProviders<'a> {
    #[allow(clippy::too_many_arguments)]
    fn add_part(
        &mut self,
        id: usize,
        job: &'a str,
        table: &'a str,
        kind: PartKind,
        files: &'a [FileRef],
        pack: Option<&'a str>,
        max_pos: Option<u64>,
        pa: Option<&'a PendingAck>,
    ) {
        if let Some(p) = pack {
            self.by_pack.entry(p).or_default().push(id);
        }
        if let Some(a) = pa {
            for c in &a.calls {
                self.by_call.entry(c.id.as_str()).or_default().push(id);
            }
            for r in &a.ranges {
                if r.lo < r.hi {
                    self.by_rows
                        .entry((job, r.table.as_str(), r.producer.as_str()))
                        .or_default()
                        .0
                        .push((r.lo, r.hi, id));
                }
            }
        }
        match kind {
            PartKind::OpFiles => {
                for f in files {
                    for w in &f.files {
                        for col in &w.columns {
                            self.by_cells
                                .entry((table, col.as_str(), f.fragment))
                                .or_default()
                                .push(id);
                        }
                    }
                }
            }
            PartKind::Append => {
                for f in files {
                    if let FragmentRef::Job { generation, n } = f.fragment {
                        self.by_append
                            .entry((table, generation, n))
                            .or_default()
                            .push(id);
                    }
                }
                if let Some(hi) = max_pos {
                    self.by_base_pos
                        .entry((job, table))
                        .or_default()
                        .insert((hi, id));
                }
            }
            PartKind::Update => {
                if let Some(hi) = max_pos {
                    self.by_base_pos
                        .entry((job, table))
                        .or_default()
                        .insert((hi, id));
                }
            }
            PartKind::Delete => {}
        }
    }

    fn finalize(&mut self) {
        for (ranges, pref_hi) in self.by_rows.values_mut() {
            ranges.sort_unstable_by_key(|&(lo, hi, id)| (lo, hi, id));
            pref_hi.clear();
            pref_hi.reserve(ranges.len());
            let mut max_hi = 0u64;
            for &(_, hi, _) in ranges.iter() {
                max_hi = max_hi.max(hi);
                pref_hi.push(max_hi);
            }
        }
    }

    /// Appends all provider node ids satisfying `w` (for non-`BasePos` waits), deduplicated.
    fn collect_non_base(&self, w: &WaitKey, out: &mut Vec<usize>) {
        out.clear();
        match w {
            WaitKey::BlobPack { pack } => {
                if let Some(v) = self.by_pack.get(pack.as_str()) {
                    out.extend_from_slice(v);
                }
            }
            WaitKey::Call { call } => {
                if let Some(v) = self.by_call.get(call.as_str()) {
                    out.extend_from_slice(v);
                }
            }
            WaitKey::Cells {
                table,
                column,
                fragment,
            } => {
                if let Some(v) = self
                    .by_cells
                    .get(&(table.as_str(), column.as_str(), *fragment))
                {
                    out.extend_from_slice(v);
                }
            }
            WaitKey::Append {
                table,
                generation,
                n,
            } => {
                if let Some(v) = self.by_append.get(&(table.as_str(), *generation, *n)) {
                    out.extend_from_slice(v);
                }
            }
            WaitKey::Rows {
                job,
                table,
                producer,
                pos,
            } => {
                if let Some((ranges, pref_hi)) =
                    self.by_rows
                        .get(&(job.as_str(), table.as_str(), producer.as_str()))
                {
                    let mut i = ranges.partition_point(|&(lo, _, _)| lo <= *pos);
                    while i > 0 {
                        i -= 1;
                        if pref_hi[i] <= *pos {
                            break;
                        }
                        if ranges[i].1 > *pos {
                            out.push(ranges[i].2);
                        }
                    }
                }
            }
            WaitKey::BasePos { .. } => {}
        }
        if out.len() > 1 {
            out.sort_unstable();
            out.dedup();
        }
    }

    fn has_any(&self, w: &WaitKey) -> bool {
        match w {
            WaitKey::BlobPack { pack } => self.by_pack.contains_key(pack.as_str()),
            WaitKey::Call { call } => self.by_call.contains_key(call.as_str()),
            WaitKey::Cells {
                table,
                column,
                fragment,
            } => self
                .by_cells
                .contains_key(&(table.as_str(), column.as_str(), *fragment)),
            WaitKey::Append {
                table,
                generation,
                n,
            } => self
                .by_append
                .contains_key(&(table.as_str(), *generation, *n)),
            WaitKey::Rows {
                job,
                table,
                producer,
                pos,
            } => {
                if let Some((ranges, pref_hi)) =
                    self.by_rows
                        .get(&(job.as_str(), table.as_str(), producer.as_str()))
                {
                    let i = ranges.partition_point(|&(lo, _, _)| lo <= *pos);
                    i > 0 && pref_hi[i - 1] > *pos
                } else {
                    false
                }
            }
            WaitKey::BasePos { job, table, pos } => self
                .by_base_pos
                .get(&(job.as_str(), table.as_str()))
                .and_then(|s| s.last())
                .is_some_and(|&(hi, _)| hi >= *pos),
        }
    }
}

/// 6.16. changed: takes the jobs to look at (empty: all) and returns the tables to wake.
fn mark_ready(st: &mut State, jobs: &[String]) -> Vec<String> {
    let mut woken: BTreeSet<String> = BTreeSet::new();
    let mut blocked: BTreeSet<String> = BTreeSet::new();
    // Single pass: collect only parts that actually have met waits (by direct queue index,
    // avoiding O(M^2) `find_part` rescans) and jobs with at least one unchecking blocked part.
    let mut met_updates: Vec<(String, u64, usize, Vec<WaitKey>)> = Vec::new();
    for (t, ts) in &st.tables {
        for (&g, q) in &ts.queues {
            for (idx, p) in q.parts.iter().enumerate() {
                if p.waits.is_empty() || (!jobs.is_empty() && !jobs.contains(&p.job)) {
                    continue;
                }
                let mut met_now: Vec<WaitKey> = Vec::new();
                let mut unmet = 0usize;
                for w in &p.waits {
                    if met(st, w) {
                        met_now.push(w.clone());
                    } else {
                        unmet += 1;
                    }
                }
                if !met_now.is_empty() {
                    met_updates.push((t.clone(), g, idx, met_now));
                }
                if unmet > 0 && !p.checking {
                    blocked.insert(p.job.clone());
                }
            }
        }
    }
    for (t, g, idx, met_now) in met_updates {
        if let Some(p) = st
            .tables
            .get_mut(&t)
            .and_then(|ts| ts.queues.get_mut(&g)?.parts.get_mut(idx))
        {
            p.waits.retain(|w| !met_now.contains(w));
            if p.waits.is_empty() {
                woken.insert(t);
            }
        }
    }
    // Cycle detection (spec 6.16): find the maximal subset of unchecking blocked parts of `job`
    // where every member is at queue index 0 or immediately behind another member, and every wait
    // of every member is carried by some member. Computed in O((M + E) log M) via reverse-edge
    // worklist peeling instead of O(M^3) repeated quadratic scans.
    for job in blocked {
        let forced_nodes: Vec<(String, u64, usize)> = {
            let mut nodes: Vec<(&str, u64, usize)> = Vec::new();
            let mut queue_ok: Vec<bool> = Vec::new();
            let mut next_node: Vec<Option<usize>> = Vec::new();
            let mut providers = WaitProviders::default();
            for (t, ts) in &st.tables {
                for (&g, q) in &ts.queues {
                    let mut prev_added: Option<(usize, usize)> = None;
                    for (i, p) in q.parts.iter().enumerate() {
                        if p.job != job || p.checking || p.waits.is_empty() {
                            continue;
                        }
                        let id = nodes.len();
                        nodes.push((t.as_str(), g, i));
                        next_node.push(None);
                        let ok = if i == 0 {
                            true
                        } else if let Some((prev_i, prev_id)) = prev_added
                            && prev_i + 1 == i
                        {
                            next_node[prev_id] = Some(id);
                            true
                        } else {
                            false
                        };
                        queue_ok.push(ok);
                        prev_added = Some((i, id));
                        providers.add_part(
                            id,
                            &p.job,
                            &p.part.table,
                            p.part.kind,
                            &p.part.files,
                            p.part.pack.as_deref(),
                            p.max_pos,
                            st.acks.get(&p.ack),
                        );
                    }
                }
            }
            let m = nodes.len();
            if m == 0 {
                Vec::new()
            } else {
                providers.finalize();
                let mut alive = vec![true; m];
                let mut dead_q: VecDeque<usize> = VecDeque::new();
                let mut wait_counts: Vec<Vec<usize>> = vec![Vec::new(); m];
                let mut dependents: Vec<Vec<(usize, usize)>> = vec![Vec::new(); m];
                let mut base_pos_waiters: HashMap<(&str, &str), Vec<(u64, usize)>> = HashMap::new();
                let mut scratch: Vec<usize> = Vec::new();
                for (u, &(t, g, i)) in nodes.iter().enumerate() {
                    if !queue_ok[u] {
                        alive[u] = false;
                        dead_q.push_back(u);
                        continue;
                    }
                    let p = &st.tables[t].queues[&g].parts[i];
                    for w in &p.waits {
                        if let WaitKey::BasePos {
                            job: wj,
                            table: wt,
                            pos,
                        } = w
                        {
                            let max_hi = providers
                                .by_base_pos
                                .get(&(wj.as_str(), wt.as_str()))
                                .and_then(|s| s.last())
                                .map(|&(hi, _)| hi);
                            if max_hi.is_none_or(|hi| hi < *pos) {
                                alive[u] = false;
                                dead_q.push_back(u);
                                break;
                            }
                            base_pos_waiters
                                .entry((wj.as_str(), wt.as_str()))
                                .or_default()
                                .push((*pos, u));
                        } else {
                            providers.collect_non_base(w, &mut scratch);
                            if scratch.is_empty() {
                                alive[u] = false;
                                dead_q.push_back(u);
                                break;
                            }
                            let slot = wait_counts[u].len();
                            wait_counts[u].push(scratch.len());
                            for &prov in &scratch {
                                dependents[prov].push((u, slot));
                            }
                        }
                    }
                }
                let mut base_pos_cursors: HashMap<(&str, &str), (Vec<(u64, usize)>, usize)> =
                    base_pos_waiters
                        .into_iter()
                        .map(|(k, mut v)| {
                            v.sort_unstable_by(|a, b| b.0.cmp(&a.0));
                            (k, (v, 0usize))
                        })
                        .collect();
                while let Some(d) = dead_q.pop_front() {
                    if let Some(nxt) = next_node[d]
                        && alive[nxt]
                    {
                        alive[nxt] = false;
                        dead_q.push_back(nxt);
                    }
                    for &(u, slot) in &dependents[d] {
                        if wait_counts[u][slot] > 0 {
                            wait_counts[u][slot] -= 1;
                            if wait_counts[u][slot] == 0 && alive[u] {
                                alive[u] = false;
                                dead_q.push_back(u);
                            }
                        }
                    }
                    let (dt, dg, di) = nodes[d];
                    let dp = &st.tables[dt].queues[&dg].parts[di];
                    if matches!(dp.part.kind, PartKind::Append | PartKind::Update)
                        && let Some(hi) = dp.max_pos
                    {
                        let key = (dp.job.as_str(), dp.part.table.as_str());
                        if let Some(set) = providers.by_base_pos.get_mut(&key) {
                            set.remove(&(hi, d));
                            let new_max = set.last().map(|&(p, _)| p);
                            if let Some((waiters, cursor)) = base_pos_cursors.get_mut(&key) {
                                while *cursor < waiters.len()
                                    && new_max.is_none_or(|m| waiters[*cursor].0 > m)
                                {
                                    let u = waiters[*cursor].1;
                                    *cursor += 1;
                                    if alive[u] {
                                        alive[u] = false;
                                        dead_q.push_back(u);
                                    }
                                }
                            }
                        }
                    }
                }
                nodes
                    .into_iter()
                    .enumerate()
                    .filter(|(u, _)| alive[*u])
                    .map(|(_, (t, g, i))| (t.to_string(), g, i))
                    .collect()
            }
        };
        for (t, g, i) in forced_nodes {
            if let Some(p) = st
                .tables
                .get_mut(&t)
                .and_then(|ts| ts.queues.get_mut(&g)?.parts.get_mut(i))
                .filter(|p| !p.waits.is_empty())
            {
                p.forced = true;
                woken.insert(t);
            }
        }
    }
    woken.into_iter().collect()
}

fn drain(st: &mut State, job: &str) {
    let Some(jp) = st.jobs.get(job) else { return };
    let fenced: BTreeSet<u64> = jp
        .leases
        .iter()
        .filter(|(_, (s, _))| matches!(s, GenState::Fenced(_)))
        .map(|(g, _)| *g)
        .collect();
    let running: BTreeSet<u64> = jp
        .leases
        .iter()
        .filter(|(_, (s, _))| *s == GenState::Running)
        .map(|(g, _)| *g)
        .collect();
    if fenced.is_empty() {
        return;
    }
    loop {
        let hits: Vec<(String, u64, u64)> = {
            let mut providers = WaitProviders::default();
            let mut id = 0usize;
            for ts in st.tables.values() {
                for q in ts.queues.values() {
                    for p in &q.parts {
                        providers.add_part(
                            id,
                            &p.job,
                            &p.part.table,
                            p.part.kind,
                            &p.part.files,
                            p.part.pack.as_deref(),
                            p.max_pos,
                            st.acks.get(&p.ack),
                        );
                        id += 1;
                    }
                }
                for f in &ts.flight_parts {
                    providers.add_part(
                        id,
                        &f.job,
                        &f.table,
                        f.kind,
                        &f.files,
                        f.pack.as_deref(),
                        f.max_pos,
                        st.acks.get(&f.ack),
                    );
                    id += 1;
                }
            }
            providers.finalize();
            let lost = |w: &WaitKey| -> bool {
                !providers.has_any(w)
                    && match w {
                        WaitKey::Append { generation, .. }
                        | WaitKey::Cells {
                            fragment: FragmentRef::Job { generation, .. },
                            ..
                        } => fenced.contains(generation),
                        WaitKey::Cells { table, .. } | WaitKey::BasePos { table, .. } => {
                            !st.jobs.get(job).is_some_and(|j| {
                                j.leases
                                    .values()
                                    .any(|(s, w)| *s == GenState::Running && w.contains(table))
                            })
                        }
                        WaitKey::Rows {
                            table, producer, ..
                        } => !st
                            .jobs
                            .get(job)
                            .and_then(|j| j.prefixes.get(&(table.clone(), producer.clone())))
                            .is_some_and(|p| p.holders.iter().any(|g| running.contains(g))),
                        WaitKey::Call { .. } | WaitKey::BlobPack { .. } => running.is_empty(),
                    }
            };
            let mut found = Vec::new();
            for (t, ts) in &st.tables {
                for (&g, q) in &ts.queues {
                    if let Some(p) = q
                        .parts
                        .iter()
                        .find(|p| p.job == job && p.waits.iter().any(&lost))
                    {
                        found.push((t.clone(), g, p.part.seq));
                    }
                }
            }
            found
        };
        if hits.is_empty() {
            break;
        }
        for (t, g, seq) in hits {
            let lq = table_mut(st, &t).queues.entry(g).or_default();
            let (gone, keep): (Vec<_>, Vec<_>) =
                lq.parts.drain(..).partition(|p| p.part.seq >= seq);
            lq.parts = keep.into();
            drop_parts(st, gone);
        }
    }
}

/// 6.11: a batch rides alone; an `Edit::Update` does not share a cycle with earlier writes so it
/// reads their committed rows from the fresh head.
fn take(st: &mut State, table: &str) -> Option<Cycle> {
    let mut c = Cycle {
        table: table.to_string(),
        ..Default::default()
    };
    {
        let ts = st.tables.get_mut(table)?;
        if let Some(Extra::Batch(..)) = ts.extras.front()
            && let Some(Extra::Batch(b, r)) = ts.extras.pop_front()
        {
            (c.kind, c.jobs, c.batch, c.replies) = (Some(b.kind), b.jobs.clone(), Some(b), vec![r]);
            return Some(c);
        }
        for q in ts.queues.values_mut() {
            while q.parts.front().is_some_and(front_ready) {
                let mut p = q.parts.pop_front().expect("front checked");
                p.taken = true;
                ts.flight.extend(
                    p.part
                        .files
                        .iter()
                        .flat_map(|f| &f.files)
                        .map(|w| fg_store::gc::file_key(&w.path)),
                );
                ts.flight_parts.push(FlightPart {
                    job: p.job.clone(),
                    table: p.part.table.clone(),
                    kind: p.part.kind,
                    files: p.part.files.clone(),
                    pack: p.part.pack.clone(),
                    max_pos: p.max_pos,
                    ack: p.ack,
                });
                c.parts.push(p);
            }
        }
        // Take non-Batch extras, splitting before an `Edit::Update` if this cycle already
        // carries parts or an earlier edit so the update sees their committed head.
        let mut has_writes = !c.parts.is_empty();
        let mut take_n = 0usize;
        for e in &ts.extras {
            match e {
                Extra::Batch(..) => break,
                Extra::Edit(Edit::Update(_), _, _) if has_writes => break,
                Extra::Edit(Edit::Append(_), _, _) | Extra::Edit(Edit::Update(_), _, _) => {
                    has_writes = true;
                    take_n += 1;
                }
                _ => take_n += 1,
            }
        }
        let rest = ts.extras.split_off(take_n);
        c.extras = std::mem::replace(&mut ts.extras, rest).into();
        if c.parts.is_empty() && c.extras.is_empty() {
            return None;
        }
    }
    // Atomically claim multi-table PendingAck records/ranges when the LAST part is taken.
    for p in &c.parts {
        if let Some(pa) = st.acks.get_mut(&p.ack) {
            pa.unclaimed = pa.unclaimed.saturating_sub(1);
            if pa.unclaimed == 0 && !pa.claimed_records {
                pa.claimed_records = true;
                c.whole.push(p.ack);
            }
        }
    }
    let ts = st.tables.get_mut(table)?;
    let remaining: HashSet<String> = ts
        .queues
        .values()
        .flat_map(|q| q.parts.iter().map(|p| p.job.clone()))
        .collect();
    ts.first_at = (!remaining.is_empty()).then(Instant::now);
    for p in c.parts.iter().filter(|p| !p.job.is_empty()) {
        if !c.jobs.contains(&p.job) {
            c.jobs.push(p.job.clone())
        }
    }
    let has = |f: fn(&Extra) -> bool| c.extras.iter().any(f);
    c.kind = Some(match () {
        _ if !c.jobs.is_empty() => VersionKind::Job,
        _ if !c.parts.is_empty() || has(|e| matches!(e, Extra::Edit(..))) => VersionKind::Edit,
        _ if has(|e| matches!(e, Extra::Records(..))) => VersionKind::Records,
        _ => VersionKind::Compact,
    });
    for j in &c.jobs {
        let Some(jp) = st.jobs.get(j) else { continue };
        let writers: Vec<GenState> = jp
            .leases
            .values()
            .filter(|(_, w)| w.contains(table))
            .map(|(s, _)| *s)
            .collect();
        // Only write final output tags when every writer lease is Done or permanently Cancelled,
        // NEVER during a Relet or Handoff drain.
        let is_final_writer =
            |s: GenState| matches!(s, GenState::Done | GenState::Fenced(FenceWhy::Cancel));
        if !writers.is_empty()
            && writers.iter().all(|s| is_final_writer(*s))
            && !remaining.contains(j)
        {
            c.last_of.push(j.clone())
        }
    }
    Some(c)
}

fn fail_cycle(st: &mut State, c: Cycle, e: &Error) {
    let msg = Error::Storage(format!("commit of {} failed: {e}", c.table));
    c.parts.into_iter().for_each(|q| fail_part(st, q, &msg));
    c.failed
        .into_iter()
        .for_each(|(q, pe)| fail_part(st, q, &pe));
    let extras = c.extras.into_iter().map(|x| match x {
        Extra::Edit(_, _, r)
        | Extra::Batch(_, r)
        | Extra::Rewrites(_, _, r)
        | Extra::Records(_, _, r) => r,
    });
    c.replies
        .into_iter()
        .chain(extras)
        .for_each(|r| r.send(&Err(again(&msg))));
}

/// 5.49: `fg.ranges` is cumulative over running jobs. plan gap: no `fg.codes` (no code key reaches here).
fn properties(st: &State, c: &Cycle) -> BTreeMap<String, String> {
    let mut list: Vec<(String, String, u64, u64)> = Vec::new();
    let mut jobs: Vec<(&String, &JobPub)> = st.jobs.iter().collect();
    jobs.sort_by_key(|(j, _)| *j);
    for (j, jp) in jobs {
        for ((t, producer), p) in jp.prefixes.iter().filter(|((t, _), _)| *t == c.table) {
            let mut committed = p.committed.clone();
            let before_len = committed.len();
            for r in c
                .whole
                .iter()
                .filter_map(|a| st.acks.get(a))
                .filter(|pa| pa.job == *j)
                .flat_map(|pa| &pa.ranges)
                .filter(|r| r.table == *t && r.producer == *producer && r.lo < r.hi)
            {
                committed.push(r.lo..r.hi);
            }
            if committed.len() > before_len {
                coalesce_ranges(&mut committed);
            }
            list.extend(
                committed
                    .into_iter()
                    .map(|r| (j.clone(), producer.clone(), r.start, r.end)),
            );
        }
    }
    let mut out = BTreeMap::from([(
        "fg.ranges".to_string(),
        serde_json::to_string(&list).unwrap_or_default(),
    )]);
    let from = if c.moves {
        st.tables
            .get(&c.table)
            .filter(|t| t.pending.len() > st.calls_moved_pending)
            .and_then(|t| t.pending_from)
    } else {
        st.tables
            .get(&c.table)
            .and_then(|t| t.pending_from)
            .or_else(|| {
                (!c.hit_calls.is_empty()).then(|| c.old.as_ref().map_or(1, |h| h.version + 1))
            })
    };
    if let Some(f) = from.filter(|_| c.table == CALLS_RECENT) {
        out.insert("fg.pending_from".to_string(), f.to_string());
    }
    let mut codes: Vec<(String, String, String, bool)> = Vec::new();
    for j in &c.jobs {
        if let Some(jp) = st.jobs.get(j)
            && let Some(entries) = jp.codes.get(&c.table)
        {
            for (part, code) in entries {
                codes.push((j.clone(), part.clone(), code.clone(), jp.limited));
            }
        }
    }
    if !codes.is_empty()
        && let Ok(s) = serde_json::to_string(&codes)
    {
        out.insert("fg.codes".to_string(), s);
    }
    out
}

/// An upsert or a no-op makes an Append an Update (6.7).
fn push_part(b: &mut CommitBatch, kind: PartKind, files: Vec<FileRef>, dels: Vec<FragmentDeletes>) {
    match kind {
        PartKind::Append if dels.is_empty() => b.appends.extend(files),
        PartKind::OpFiles => {
            b.op_files.extend(files);
            b.deletes.extend(dels)
        }
        PartKind::Delete => b.deletes.extend(dels),
        PartKind::Append | PartKind::Update => b.updates.push(UpdatePart {
            deletes: dels,
            appends: files,
        }),
    }
}

fn place_delete(p: RowPlace) -> FragmentDeletes {
    match p {
        RowPlace::Uncommitted { fragment, offset } => FragmentDeletes {
            fragment,
            offsets: vec![offset],
        },
        RowPlace::Committed { address } => FragmentDeletes {
            fragment: FragmentRef::Id(address >> 32),
            offsets: vec![address as u32],
        },
    }
}

fn pending_events_batch(pending: &[(CallRecord, i64)]) -> Option<RecordBatch> {
    if pending.is_empty() {
        return None;
    }
    let events: Vec<fg_store::system::CallEvent> = pending
        .iter()
        .map(|(r, ts)| {
            let per_row_hit = r.call_key == Key([0; 32]);
            fg_store::system::CallEvent {
                id: r.id.clone(),
                job: r.job_id.clone(),
                op: r.op.clone(),
                op_key: String::new(),
                call_key: (!per_row_hit).then(|| r.call_key.to_hex()),
                partition: 0,
                worker: String::new(),
                attempt: 1,
                started: *ts,
                finished: Some(*ts),
                status: r.status.as_str().into(),
                rows_in: if per_row_hit { r.rows_cached } else { 0 },
                rows_out: r.rows_out,
                rows_cached: r.rows_cached,
                cursor: r.cursor.clone(),
                gpu_seconds: r.gpu_seconds,
                times: None,
                args: None,
            }
        })
        .collect();
    fg_store::system::calls_rows(&events).ok()
}

fn paths(files: &[FileRef]) -> Vec<String> {
    files
        .iter()
        .flat_map(|f| f.files.iter().map(|w| w.path.clone()))
        .collect()
}

fn joined<T>(r: std::result::Result<Result<T>, tokio::task::JoinError>) -> Result<T> {
    r.map_err(|e| Error::Storage(format!("data PUT task: {e}")))?
}

fn again(e: &Error) -> Error {
    WireError::from(e).to_error()
}

fn string_col<'a>(b: &'a RecordBatch, name: &str) -> Option<&'a StringArray> {
    b.column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
}

/// `Ids::File` was read into the body by `server::inline_ids` before `submit`.
fn decode_part(p: &Part, body: &Body) -> Result<Decoded> {
    let ids = match &p.ids {
        Some(Ids::Inline(i)) => Some(ipc_batch(body.get(*i)?)?),
        Some(Ids::File(f)) => {
            return Err(Error::Protocol(format!(
                "ids file {f}: send the ids inline"
            )));
        }
        None => None,
    };
    let schema = p
        .schema
        .map(|i| body.get(i).and_then(ipc_batch).map(|b| b.schema()))
        .transpose()?;
    Ok((
        ids,
        schema,
        p.known
            .map(|i| body.get(i).and_then(keys_of))
            .transpose()?
            .unwrap_or_default(),
    ))
}

fn ipc_batch(bytes: &[u8]) -> Result<RecordBatch> {
    let mut r = arrow_ipc::reader::StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(Error::protocol)?;
    let schema = r.schema();
    Ok(r.next()
        .transpose()
        .map_err(Error::protocol)?
        .unwrap_or_else(|| RecordBatch::new_empty(schema)))
}

/// `Part.known`: sorted 32 B keys, zstd.
fn keys_of(zipped: &[u8]) -> Result<Vec<Key>> {
    let bytes = zstd::decode_all(zipped).map_err(Error::protocol)?;
    if bytes.len() % 32 != 0 {
        return Err(Error::Protocol(format!(
            "Part.known is {} bytes",
            bytes.len()
        )));
    }
    Ok(bytes
        .chunks(32)
        .map(|c| Key(c.try_into().expect("32 bytes")))
        .collect())
}

fn coalesce_ranges(v: &mut Vec<Range<u64>>) {
    v.sort_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = Vec::with_capacity(v.len());
    for r in v.drain(..) {
        if r.start >= r.end {
            continue;
        }
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    *v = out;
}

fn merge_range(v: &mut Vec<Range<u64>>, r: Range<u64>) {
    if r.start < r.end {
        v.push(r);
        coalesce_ranges(v);
    }
}

fn prefix_of(leased: &[Range<u64>], committed: &[Range<u64>]) -> u64 {
    for l in leased {
        let mut at = l.start;
        while at < l.end {
            match committed.iter().find(|c| c.start <= at && at < c.end) {
                Some(c) => at = c.end,
                None => return at,
            }
        }
    }
    u64::MAX
}

fn add_n(v: &mut Vec<(u32, u32)>, n: u32) {
    let mut r: Vec<Range<u64>> = v.iter().map(|(a, b)| *a as u64..*b as u64).collect();
    merge_range(&mut r, n as u64..n as u64 + 1);
    *v = r
        .into_iter()
        .map(|r| (r.start as u32, r.end as u32))
        .collect();
}

fn open_fragments_in(
    st: &State,
    cov: &fg_store::coverage::Coverage,
    table: &str,
    head_version: u64,
    all_frags: &[u64],
    job_refs: &HashMap<(u64, u32), u64>,
) -> BTreeSet<u64> {
    let mut open = BTreeSet::new();
    for jp in st.jobs.values() {
        for (t, col, base) in &jp.column_writers {
            if t != table {
                continue;
            }
            match base {
                Some(b) => {
                    open.extend(cov.uncovered(table, col, b, head_version, all_frags));
                }
                None => {
                    open.extend(all_frags.iter().copied());
                }
            }
        }
    }
    if let Some(ts) = st.tables.get(table) {
        for q in ts.queues.values() {
            for qp in &q.parts {
                if qp.part.kind == PartKind::OpFiles {
                    for f in &qp.part.files {
                        match f.fragment {
                            FragmentRef::Id(fid) => {
                                open.insert(fid);
                            }
                            FragmentRef::Job { generation, n } => {
                                if let Some(&fid) = job_refs.get(&(generation, n)) {
                                    open.insert(fid);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    open
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_range_joins_touching_and_overlapping() {
        let mut v = Vec::new();
        merge_range(&mut v, 10..20);
        merge_range(&mut v, 0..5);
        merge_range(&mut v, 5..10);
        assert_eq!(v, vec![0..20]);
        merge_range(&mut v, 30..40);
        merge_range(&mut v, 15..32);
        assert_eq!(v, vec![0..40]);
        merge_range(&mut v, 50..50);
        assert_eq!(v, vec![0..40]);
    }

    #[test]
    fn prefix_is_first_uncommitted_leased_position() {
        assert_eq!(prefix_of(&[0..100], &[]), 0);
        assert_eq!(prefix_of(&[0..100], &[0..50]), 50);
        assert_eq!(prefix_of(&[0..100], &[0..100]), u64::MAX);
        assert_eq!(prefix_of(&[0..10, 20..30], &[0..10, 20..25]), 25);
        assert_eq!(prefix_of(&[10..20], &[0..15]), 15);
    }

    #[test]
    fn add_n_merges() {
        let mut v = Vec::new();
        add_n(&mut v, 2);
        add_n(&mut v, 0);
        add_n(&mut v, 1);
        assert_eq!(v, vec![(0, 3)]);
        add_n(&mut v, 5);
        assert_eq!(v, vec![(0, 3), (5, 6)]);
    }

    #[test]
    fn same_job_needs_a_job() {
        assert!(same_job("j1", "j1"));
        assert!(!same_job("", ""));
        assert!(!same_job("j1", "j2"));
    }

    #[test]
    fn place_delete_splits_addresses() {
        let d = place_delete(RowPlace::Committed {
            address: (7u64 << 32) | 9,
        });
        assert_eq!(d.fragment, FragmentRef::Id(7));
        assert_eq!(d.offsets, vec![9]);
    }

    #[test]
    fn keys_of_reads_32_byte_keys() {
        let mut b = vec![1u8; 32];
        b.extend([2u8; 32]);
        assert_eq!(
            keys_of(&zstd::encode_all(&b[..], 3).unwrap()).unwrap()[1].0,
            [2u8; 32]
        );
        assert!(keys_of(&zstd::encode_all(&[0u8; 5][..], 3).unwrap()).is_err());
    }

    fn dummy_part(table: &str, seq: u64) -> Part {
        Part {
            table: table.into(),
            seq,
            kind: PartKind::Append,
            files: vec![],
            inline: None,
            pack: None,
            deletes: vec![],
            ids: None,
            schema: None,
            schema_version: 0,
            depends_on: vec![],
            known: None,
        }
    }

    #[test]
    fn mark_ready_does_not_force_part_waiting_on_ready_part() {
        let mut st = State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget: 1 << 20,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: false,
        };
        let a1 = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ranges: vec![ProducerRange {
                    table: "t1".into(),
                    producer: "p1".into(),
                    lo: 0,
                    hi: 10,
                }],
                ..Default::default()
            },
        );
        let a2 = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ..Default::default()
            },
        );
        // Ready part on t1 (no waits)
        table_mut(&mut st, "t1")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(QueuedPart {
                ack: a1,
                index: 0,
                job: "j1".into(),
                generation: 1,
                part: dummy_part("t1", 1),
                inline: None,
                ids: None,
                schema: None,
                known: vec![],
                put: None,
                upserts: vec![],
                noop: vec![],
                waits: vec![],
                checking: false,
                forced: false,
                taken: false,
                now: false,
                lease_done: false,
                bytes: 0,
                max_pos: None,
            });
        // Waiting part on t2 waiting for t1 rows
        table_mut(&mut st, "t2")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(QueuedPart {
                ack: a2,
                index: 0,
                job: "j1".into(),
                generation: 1,
                part: dummy_part("t2", 1),
                inline: None,
                ids: None,
                schema: None,
                known: vec![],
                put: None,
                upserts: vec![],
                noop: vec![],
                waits: vec![WaitKey::Rows {
                    job: "j1".into(),
                    table: "t1".into(),
                    producer: "p1".into(),
                    pos: 5,
                }],
                checking: false,
                forced: false,
                taken: false,
                now: false,
                lease_done: false,
                bytes: 0,
                max_pos: None,
            });
        let woken = mark_ready(&mut st, &["j1".into()]);
        assert!(woken.is_empty());
        assert!(!st.tables["t2"].queues[&1].parts[0].forced);
    }

    #[test]
    fn take_does_not_tag_outputs_during_relet_fence_drain() {
        let mut st = State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget: 1 << 20,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: false,
        };
        let mut jp = JobPub::default();
        jp.leases.insert(
            1,
            (
                GenState::Fenced(FenceWhy::Relet),
                BTreeSet::from(["t1".into()]),
            ),
        );
        st.jobs.insert("j1".into(), jp);
        let a = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ..Default::default()
            },
        );
        table_mut(&mut st, "t1")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(QueuedPart {
                ack: a,
                index: 0,
                job: "j1".into(),
                generation: 1,
                part: dummy_part("t1", 1),
                inline: None,
                ids: None,
                schema: None,
                known: vec![],
                put: None,
                upserts: vec![],
                noop: vec![],
                waits: vec![],
                checking: false,
                forced: false,
                taken: false,
                now: false,
                lease_done: false,
                bytes: 0,
                max_pos: None,
            });
        let c = take(&mut st, "t1").unwrap();
        assert!(
            c.last_of.is_empty(),
            "Relet drain must not write final output tag"
        );
    }

    #[test]
    fn resend_allows_idempotent_empty_lease_done() {
        let mut st = State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget: 1 << 20,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: false,
        };
        let mut jp = JobPub::default();
        jp.leases.insert(1, (GenState::Done, BTreeSet::new()));
        st.jobs.insert("j1".into(), jp);
        let p = Publish {
            job: "j1".into(),
            generation: 1,
            node: "n1".into(),
            parts: vec![],
            ranges: vec![],
            calls: vec![],
            covered: vec![],
            lease_done: true,
            now: true,
            error: None,
            first_errors: vec![],
            shrunk: None,
        };
        assert!(matches!(resend(&st, &p), Some(Err(ack)) if ack.versions.is_empty()));
    }

    #[test]
    fn open_fragments_protects_column_writers_and_queued_op_files() {
        let mut st = State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget: 1 << 20,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: false,
        };
        let cov = fg_store::coverage::Coverage::default();
        let all_frags = vec![10, 11, 12, 13];
        let job_refs = HashMap::from([((100, 1), 10), ((300, 1), 13)]);

        let mut op_part = dummy_part("t1", 1);
        op_part.kind = PartKind::OpFiles;
        op_part.files = vec![
            FileRef {
                fragment: FragmentRef::Id(11),
                rows: 10,
                pos: None,
                files: vec![],
            },
            FileRef {
                fragment: FragmentRef::Job {
                    generation: 300,
                    n: 1,
                },
                rows: 10,
                pos: None,
                files: vec![],
            },
        ];
        table_mut(&mut st, "t1")
            .queues
            .entry(300)
            .or_default()
            .parts
            .push_back(QueuedPart {
                ack: 1,
                index: 0,
                job: "j1".into(),
                generation: 300,
                part: op_part,
                inline: None,
                ids: None,
                schema: None,
                known: vec![],
                put: None,
                upserts: vec![],
                noop: vec![],
                waits: vec![],
                checking: false,
                forced: false,
                taken: false,
                now: false,
                lease_done: false,
                bytes: 0,
                max_pos: None,
            });

        // Queued OpFiles protect both Id and Job fragment refs even with no column_writers entry.
        let open = open_fragments_in(&st, &cov, "t1", 5, &all_frags, &job_refs);
        assert_eq!(open, BTreeSet::from([11, 13]));

        // An active column_writer protects all uncovered fragments (including newly appended ones).
        let mut jp = JobPub::default();
        jp.column_writers
            .push(("t1".into(), "fetched".into(), None));
        st.jobs.insert("j1".into(), jp);
        let open_with_col = open_fragments_in(&st, &cov, "t1", 5, &all_frags, &job_refs);
        assert_eq!(open_with_col, BTreeSet::from([10, 11, 12, 13]));

        // With a coverage base, uncovered fragments stay open and covered fragments become closed.
        let base = Key([7u8; 32]);
        let mut cov_with_hit = fg_store::coverage::Coverage::default();
        cov_with_hit.record(&[Covered {
            table: "t1".into(),
            consumer: "fetched".into(),
            fragment: FragmentRef::Id(10),
            base: base.to_hex(),
            digest: Key([1u8; 32]).to_hex(),
            version: 5,
            spec: serde_json::Value::Null,
        }]);
        st.jobs.get_mut("j1").unwrap().column_writers =
            vec![("t1".into(), "fetched".into(), Some(base))];
        let open_partial = open_fragments_in(&st, &cov_with_hit, "t1", 5, &all_frags, &job_refs);
        assert_eq!(open_partial, BTreeSet::from([11, 12, 13]));
        assert!(
            !open_partial.contains(&10),
            "covered fragment may be compacted"
        );
    }

    fn empty_state() -> State {
        State {
            tables: HashMap::new(),
            jobs: HashMap::new(),
            acks: HashMap::new(),
            next_ack: 0,
            deleted: HashSet::new(),
            inline_bytes: 0,
            budget: 1 << 20,
            blobs_indexing: false,
            blobs_index_dirty: false,
            blobs_indexed_once: false,
            blobs_unindexed_rows: 0,
            blobs_unindexed_frags: 0,
            blobs_index_done: Arc::new(Notify::new()),
            calls_moving: false,
            calls_move_dirty: false,
            calls_moved_pending: 0,
            test_mode: false,
        }
    }

    fn dummy_queued(
        ack: u64,
        job: &str,
        generation: u64,
        part: Part,
        waits: Vec<WaitKey>,
        max_pos: Option<u64>,
    ) -> QueuedPart {
        QueuedPart {
            ack,
            index: 0,
            job: job.into(),
            generation,
            part,
            inline: None,
            ids: None,
            schema: None,
            known: vec![],
            put: None,
            upserts: vec![],
            noop: vec![],
            waits,
            checking: false,
            forced: false,
            taken: false,
            now: false,
            lease_done: false,
            bytes: 0,
            max_pos,
        }
    }

    #[test]
    fn mark_ready_detects_mutual_wait_cycle_and_skips_non_cycles() {
        let mut st = empty_state();
        st.jobs.insert("j1".into(), JobPub::default());

        // Mutual cycle: t1[0] waits on t2's BasePos(10), t2[0] waits on t1's BlobPack("p1").
        let a1 = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ..Default::default()
            },
        );
        let a2 = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ..Default::default()
            },
        );
        let mut p1 = dummy_part("t1", 1);
        p1.pack = Some("p1".into());
        let p2 = dummy_part("t2", 1);

        table_mut(&mut st, "t1")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(dummy_queued(
                a1,
                "j1",
                1,
                p1,
                vec![WaitKey::BasePos {
                    job: "j1".into(),
                    table: "t2".into(),
                    pos: 10,
                }],
                None,
            ));
        table_mut(&mut st, "t2")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(dummy_queued(
                a2,
                "j1",
                1,
                p2,
                vec![WaitKey::BlobPack { pack: "p1".into() }],
                Some(10),
            ));
        // A third part on t3 waits on a pack nobody in the blocked set carries -> NOT forced.
        let a3 = new_ack(
            &mut st,
            PendingAck {
                job: "j1".into(),
                versions: vec![None],
                errors: vec![None],
                left: 1,
                unclaimed: 1,
                ..Default::default()
            },
        );
        table_mut(&mut st, "t3")
            .queues
            .entry(1)
            .or_default()
            .parts
            .push_back(dummy_queued(
                a3,
                "j1",
                1,
                dummy_part("t3", 1),
                vec![WaitKey::BlobPack {
                    pack: "missing".into(),
                }],
                None,
            ));

        let woken = mark_ready(&mut st, &["j1".into()]);
        assert_eq!(woken, vec!["t1".to_string(), "t2".to_string()]);
        assert!(st.tables["t1"].queues[&1].parts[0].forced);
        assert!(st.tables["t2"].queues[&1].parts[0].forced);
        assert!(!st.tables["t3"].queues[&1].parts[0].forced);
    }

    #[test]
    fn mark_ready_scales_linearly_with_thousands_of_blocked_parts() {
        let mut st = empty_state();
        st.jobs.insert("j1".into(), JobPub::default());
        // Simulate 2,000 blob packs queued behind blobs.lance with corresponding blocked parts
        // on cache:upstream_fetch and upstream_clips (4,000 blocked parts total).
        let n = 2_000u64;
        for seq in 1..=n {
            let pack = format!("blobs/0/p{seq}.pack");
            let a_blob = new_ack(
                &mut st,
                PendingAck {
                    job: "j1".into(),
                    versions: vec![None],
                    errors: vec![None],
                    left: 1,
                    unclaimed: 1,
                    ..Default::default()
                },
            );
            let mut bp = dummy_part(BLOBS, seq);
            bp.pack = Some(pack.clone());
            table_mut(&mut st, BLOBS)
                .queues
                .entry(1)
                .or_default()
                .parts
                .push_back(dummy_queued(a_blob, "j1", 1, bp, vec![], None));

            for tbl in ["cache:upstream_fetch", "upstream_clips"] {
                let a = new_ack(
                    &mut st,
                    PendingAck {
                        job: "j1".into(),
                        versions: vec![None],
                        errors: vec![None],
                        left: 1,
                        unclaimed: 1,
                        ..Default::default()
                    },
                );
                table_mut(&mut st, tbl)
                    .queues
                    .entry(1)
                    .or_default()
                    .parts
                    .push_back(dummy_queued(
                        a,
                        "j1",
                        1,
                        dummy_part(tbl, seq),
                        vec![WaitKey::BlobPack { pack: pack.clone() }],
                        Some(seq * 10),
                    ));
            }
        }
        let started = Instant::now();
        for _ in 0..20 {
            let woken = mark_ready(&mut st, &["j1".into()]);
            assert!(woken.is_empty());
        }
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "20x mark_ready over 4,000 blocked parts took {:?} (expected O(M))",
            started.elapsed()
        );
        assert!(
            !st.tables["upstream_clips"].queues[&1].parts[0].forced,
            "parts waiting on unblocked blobs.lance must not be forced"
        );
    }

    #[test]
    fn drain_drops_cascading_lost_waits_in_linear_time() {
        let mut st = empty_state();
        let mut jp = JobPub::default();
        jp.leases.insert(
            1,
            (
                GenState::Fenced(FenceWhy::Relet),
                BTreeSet::from(["t1".into(), "t2".into()]),
            ),
        );
        st.jobs.insert("j1".into(), jp);

        // 500 parts on t2 waiting on a fenced generation's lost Append fragment.
        for seq in 1..=500u64 {
            let a = new_ack(
                &mut st,
                PendingAck {
                    job: "j1".into(),
                    versions: vec![None],
                    errors: vec![None],
                    left: 1,
                    unclaimed: 1,
                    ..Default::default()
                },
            );
            let mut p = dummy_part("t2", seq);
            p.kind = PartKind::OpFiles;
            table_mut(&mut st, "t2")
                .queues
                .entry(1)
                .or_default()
                .parts
                .push_back(dummy_queued(
                    a,
                    "j1",
                    1,
                    p,
                    vec![WaitKey::Append {
                        table: "t1".into(),
                        generation: 1,
                        n: seq as u32,
                    }],
                    None,
                ));
        }
        let started = Instant::now();
        drain(&mut st, "j1");
        assert!(st.tables["t2"].queues[&1].parts.is_empty());
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "drain over 500 lost parts took {:?}",
            started.elapsed()
        );
    }
}
