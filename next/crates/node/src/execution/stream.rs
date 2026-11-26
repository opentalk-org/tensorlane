//! Streaming calls (design §3.5): `StreamOp`, the variant of `Shape::{Stream, Reduce, Value,
//! RowStream, ExpandStream, Source}`, with `by=` buckets and DDP groups.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, FixedSizeBinaryArray, LargeBinaryArray, RecordBatch,
    UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use async_trait::async_trait;
use fg_core::{Error, Key, Result, StoredKey, new_call_id};
use fg_graph::streaming::{CallCursor, LiveLog, PassRead, Position, ReadOrder, StreamRead};
use fg_graph::{GraphIndex, derive};
use fg_protocol::{
    ArgValue, BY_BUCKETS, CallPlan, CallRecord, CallStatus, DependsOn, Msg, NodeKind, NodeSpec,
    OpSpec, Part, PartKind, PosRange, ProducerRange, Progress, RowKind, Shape, VersionRef,
    YieldPoint,
};
use fg_store::system::CallEvent;
use fg_store::tables::{
    Tables,
    columns::{KEY_COLUMN, pos_array},
    read::{Order, scan},
};
use futures::{StreamExt, future::BoxFuture};
use parking_lot::Mutex;
use tokio::{sync::watch, task::JoinSet};

use crate::execution::expand::{INDEX, Owner, Scope, rows_from_entries};
use crate::execution::loops::{LoopState, Loops, live_params};
use crate::execution::resume::{self, Covering, ResumeLog};
use crate::execution::runtime::Ctx;
use crate::execution::stage::{
    FAILED, Outlets, Output, Produced, StageSpec, Unit, UnitKind, Variant, args_text, call_args,
    now_us, report_call, report_errors, report_logs, resolve_value_args,
};
use crate::execution::util::{
    extract, is_user_column, positions, set_column, strings, take_rows, unify,
};
use crate::execution::worker::{
    RowError, StreamCall, StreamChunk, StreamFeed, StreamRequest, StreamStart,
};

const BUCKET: &str = "__fg_bucket";
const CURSOR: &str = "__fg_cursor";
const READ_ROWS: usize = 8192;
const INLINE_VALUE: usize = 256 * 1024;

#[derive(Clone)]
pub struct StreamArg {
    pub param: String,
    pub table: String,
    pub column: Option<(String, Vec<String>)>,
}

pub fn stream_args(node: &NodeSpec) -> Vec<StreamArg> {
    let NodeKind::Call { args, .. } = &node.kind else {
        return Vec::new();
    };
    let arg = |a: &fg_protocol::ArgSpec| match &a.value {
        ArgValue::Stream {
            table,
            column,
            fields,
        } => Some(StreamArg {
            param: a.param.clone(),
            table: table.clone(),
            column: column.clone().map(|c| (c, fields.clone())),
        }),
        _ => None,
    };
    args.iter().filter_map(arg).collect()
}

pub async fn resolve_values(ctx: &Ctx, node: &NodeSpec) -> Result<Option<RecordBatch>> {
    let NodeKind::Call { args, .. } = &node.kind else {
        return Ok(None);
    };
    let (mut fields, mut cols) = (Vec::new(), Vec::<ArrayRef>::new());
    for a in args {
        let ArgValue::Value { node: producer } = &a.value else {
            continue;
        };
        let (_, batch) = ctx.value(producer).await?;
        fields.push(batch.schema().field(0).clone().with_name(&a.param));
        cols.push(batch.column(0).clone());
    }
    if cols.is_empty() {
        return Ok(None);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
        .map(Some)
        .map_err(Error::storage)
}

#[derive(Clone, Copy, Debug)]
pub enum Select {
    All,
    Bucket { index: u32 },
    Rank { rank: u32, ranks: u32 },
}

#[derive(Clone)]
pub enum Source {
    Live { table: String, log: Arc<LiveLog> },
    Fixed { table: String, version: u64 },
}

#[derive(Clone)]
pub struct Param {
    pub name: String,
    pub source: Source,
    pub column: Option<(String, Vec<String>)>,
}

pub fn bucket_of(h: &Key) -> u32 {
    (u64::from_le_bytes(h.0[..8].try_into().expect("8 bytes")) % BY_BUCKETS as u64) as u32
}

fn split_by_bucket(batch: &RecordBatch, by: &str) -> Result<Vec<(u32, RecordBatch)>> {
    let (keys, _) = extract(batch, by, &[]);
    let mut groups: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for (i, h) in fg_store::cache::keys::hash_row_values(&[keys], batch.num_rows())
        .iter()
        .enumerate()
    {
        groups.entry(bucket_of(h)).or_default().push(i as u32);
    }
    groups
        .into_iter()
        .map(|(b, idx)| Ok((b, take_rows(batch, &idx)?)))
        .collect()
}

struct FixedCursor {
    stream: std::pin::Pin<
        Box<dyn futures::Stream<Item = std::result::Result<RecordBatch, datafusion::error::DataFusionError>> + Send>,
    >,
    /// Next raw row index that `stream.next()` will yield (after `buffered` if any).
    next_row: u64,
    buffered: Option<(u64, RecordBatch)>,
}

/// `raw`: rows read per (parameter, pass); `info`: (version, rows handed out, at the end).
pub struct CallFeed {
    tables: Arc<Tables>,
    params: Vec<Param>,
    select: Select,
    skipped: HashSet<String>,
    raw: Mutex<BTreeMap<(String, u64), u64>>,
    non_skipped: Mutex<BTreeMap<(String, u64), u64>>,
    info: Mutex<BTreeMap<(String, u64), (u64, u64, bool)>>,
    rank_tails: Mutex<HashMap<(String, u64), RecordBatch>>,
    fixed_cursors: tokio::sync::Mutex<HashMap<(String, u64), FixedCursor>>,
    cancelled: watch::Sender<bool>,
    prefetch: Option<(Arc<dyn crate::execution::WorkerPool>, String)>,
}

impl CallFeed {
    pub fn new(
        tables: Arc<Tables>,
        params: Vec<Param>,
        select: Select,
        skipped: HashSet<String>,
    ) -> Self {
        let (raw, non_skipped, info, rank_tails, fixed_cursors, cancelled) = (
            Mutex::default(),
            Mutex::default(),
            Mutex::default(),
            Mutex::default(),
            tokio::sync::Mutex::default(),
            watch::Sender::new(false),
        );
        CallFeed {
            tables,
            params,
            select,
            skipped,
            raw,
            non_skipped,
            info,
            rank_tails,
            fixed_cursors,
            cancelled,
            prefetch: None,
        }
    }

    pub fn with_prefetch(
        mut self,
        workers: Arc<dyn crate::execution::WorkerPool>,
        op: String,
    ) -> Self {
        self.prefetch = Some((workers, op));
        self
    }

    pub fn raw_read(&self, param: &str) -> u64 {
        self.raw
            .lock()
            .get(&(param.to_string(), 0))
            .copied()
            .unwrap_or(0)
    }

    pub fn cursor(&self) -> (Vec<Position>, CallCursor) {
        let info = self.info.lock().clone();
        let (mut positions, mut streams) = (Vec::new(), Vec::new());
        for p in &self.params {
            let (Source::Live { table, .. } | Source::Fixed { table, .. }) = &p.source;
            let mut passes = Vec::new();
            for ((_, pass), &(version, rows, complete)) in
                info.iter().filter(|((n, _), _)| *n == p.name)
            {
                positions.push(Position {
                    param: p.name.clone(),
                    pass: *pass,
                    offset: rows,
                });
                let order = if let (Source::Live { log, .. }, 0) = (&p.source, *pass) {
                    log.order()
                } else {
                    ReadOrder::Table
                };
                passes.push(PassRead {
                    version,
                    rows,
                    complete,
                    order,
                });
            }
            streams.push(StreamRead {
                param: p.name.clone(),
                table: table.clone(),
                passes,
            });
        }
        let mut skipped: Vec<String> = self.skipped.iter().cloned().collect();
        skipped.sort();
        (positions, CallCursor { streams, skipped })
    }

    pub fn cancel(&self) {
        self.cancelled.send_replace(true);
    }

    /// The leased version in `_pos` order from raw row `offset`, reusing an open chunked scan
    /// cursor per `(param, pass)` so reading N batches is O(N), not O(N²).
    async fn read_fixed(
        &self,
        param: &str,
        table: &str,
        version: u64,
        pass: u64,
        offset: u64,
    ) -> Result<Option<RecordBatch>> {
        if version == 0 {
            return Ok(None);
        }
        let key = (param.to_string(), pass);
        let mut cursors = self.fixed_cursors.lock().await;
        let need_open = match cursors.get(&key) {
            None => true,
            Some(c) => {
                let start = c.buffered.as_ref().map_or(c.next_row, |(s, _)| *s);
                offset < start
            }
        };
        if need_open {
            let ds = self.tables.at(table, version, 0).await?;
            let stream = scan(&ds, &[], None, Order::Pos)?;
            cursors.insert(
                key.clone(),
                FixedCursor {
                    stream: Box::pin(stream),
                    next_row: 0,
                    buffered: None,
                },
            );
        }
        let cursor = cursors.get_mut(&key).expect("just inserted");
        loop {
            if let Some((start, b)) = cursor.buffered.take() {
                let end = start + b.num_rows() as u64;
                if end > offset {
                    let k = (offset - start) as usize;
                    let out = b.slice(k, b.num_rows() - k);
                    cursor.buffered = Some((start, b));
                    return Ok((out.num_rows() > 0).then_some(out));
                }
            }
            let Some(next) = cursor.stream.next().await else {
                return Ok(None);
            };
            let b = next.map_err(Error::sql)?;
            let start = cursor.next_row;
            cursor.next_row += b.num_rows() as u64;
            if cursor.next_row > offset {
                let k = offset.saturating_sub(start) as usize;
                let out = b.slice(k, b.num_rows() - k);
                cursor.buffered = Some((start, b));
                return Ok((out.num_rows() > 0).then_some(out));
            }
        }
    }

    async fn read_live(&self, log: &LiveLog, raw: u64) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(b) = log.read(raw, READ_ROWS)? {
                return Ok(Some(b));
            }
            if !log.wait_beyond(raw).await {
                return Ok(None);
            }
        }
    }

    fn shape_rows(p: &Param, b: RecordBatch) -> Result<RecordBatch> {
        let id = b
            .column_by_name("_id")
            .cloned()
            .ok_or_else(|| Error::Storage("stream rows without _id".into()))?;
        if let Some((column, fields)) = &p.column {
            let (values, meta) = extract(&b, column, fields);
            let value = Field::new("value", values.data_type().clone(), true).with_metadata(meta);
            let schema = Schema::new(vec![Field::new("_id", DataType::Utf8, true), value]);
            return RecordBatch::try_new(Arc::new(schema), vec![id, values])
                .map_err(Error::storage);
        }
        let keep: Vec<usize> = (0..b.num_columns())
            .filter(|&i| {
                let n = b.schema().field(i).name().clone();
                n == "_id" || is_user_column(&n)
            })
            .collect();
        b.project(&keep).map_err(Error::storage)
    }

    /// Filters `skipped` rows BEFORE rank sharding so skipping a row never desyncs DDP ranks,
    /// and holds back incomplete DDP rounds so every rank receives the same number of rows.
    fn select_rows(
        &self,
        key: &(String, u64),
        p: &Param,
        non_skipped_start: u64,
        b: &RecordBatch,
    ) -> Result<(RecordBatch, u64)> {
        if let Select::Rank { rank, ranks } = self.select
            && ranks > 1
        {
            let non_skipped = if self.skipped.is_empty() {
                b.clone()
            } else {
                let ids = strings(b, "_id");
                let keep: BooleanArray = ids
                    .iter()
                    .map(|id| Some(!id.as_ref().is_some_and(|id| self.skipped.contains(id))))
                    .collect();
                arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)?
            };
            let combined = match self.rank_tails.lock().remove(key) {
                Some(tail) if non_skipped.num_rows() == 0 => tail,
                Some(tail) if tail.num_rows() > 0 => {
                    let parts = if tail.schema() == non_skipped.schema() {
                        vec![tail, non_skipped]
                    } else {
                        unify(&[tail, non_skipped])?
                    };
                    arrow::compute::concat_batches(&parts[0].schema(), &parts)
                        .map_err(Error::storage)?
                }
                _ => non_skipped,
            };
            let r = ranks as usize;
            let total = combined.num_rows();
            let complete = total - total % r;
            if total > complete {
                self.rank_tails
                    .lock()
                    .insert(key.clone(), combined.slice(complete, total - complete));
            }
            if complete == 0 {
                return Ok((Self::shape_rows(p, combined.slice(0, 0))?, 0));
            }
            let ready = combined.slice(0, complete);
            let keep: BooleanArray = (0..complete)
                .map(|i| Some(((non_skipped_start + i as u64) % ranks as u64) == rank as u64))
                .collect();
            let filtered =
                arrow::compute::filter_record_batch(&ready, &keep).map_err(Error::storage)?;
            return Ok((Self::shape_rows(p, filtered)?, complete as u64));
        }
        let ids = strings(b, "_id");
        let mut non_skipped_idx = non_skipped_start;
        let keep: BooleanArray = ids
            .iter()
            .map(|id| {
                let is_skipped = id.as_ref().is_some_and(|id| self.skipped.contains(id));
                if is_skipped {
                    return Some(false);
                }
                non_skipped_idx += 1;
                Some(true)
            })
            .collect();
        let non_skipped_delta = non_skipped_idx - non_skipped_start;
        let b = arrow::compute::filter_record_batch(b, &keep).map_err(Error::storage)?;
        Ok((Self::shape_rows(p, b)?, non_skipped_delta))
    }

    async fn read_inner(&self, param: &str, pass: u64, offset: u64) -> Result<Option<RecordBatch>> {
        let p = self
            .params
            .iter()
            .find(|p| p.name == param)
            .ok_or_else(|| Error::Worker(format!("{param:?} is not a stream parameter")))?;
        let key = (param.to_string(), pass);
        loop {
            let mut raw = self.raw.lock().get(&key).copied().unwrap_or(0);
            let mut ns = self.non_skipped.lock().get(&key).copied().unwrap_or(0);
            let (mut version, mut selected, _) =
                self.info.lock().get(&key).copied().unwrap_or_default();
            if offset < selected {
                (raw, ns, selected) = (0, 0, 0);
                self.rank_tails.lock().remove(&key);
            }
            let batch = match &p.source {
                Source::Live { log, .. } => self.read_live(log, raw).await?,
                Source::Fixed { table, version: v } => {
                    version = *v;
                    self.read_fixed(param, table, *v, pass, raw).await?
                }
            };
            let Some(b) = batch else {
                self.rank_tails.lock().remove(&key);
                self.info.lock().insert(key, (version, selected, true));
                return Ok(None);
            };
            let ((rows, ns_delta), before) = (self.select_rows(&key, p, ns, &b)?, selected);
            selected += rows.num_rows() as u64;
            self.raw
                .lock()
                .insert(key.clone(), raw + b.num_rows() as u64);
            self.non_skipped.lock().insert(key.clone(), ns + ns_delta);
            self.info
                .lock()
                .insert(key.clone(), (version, selected, false));
            let skip = offset.saturating_sub(before) as usize;
            if selected > offset {
                let out = rows.slice(skip, rows.num_rows() - skip);
                if let Some((workers, op)) = &self.prefetch {
                    let mut hashes = Vec::new();
                    fg_store::refs::batch_blobs(&out, &mut hashes);
                    if !hashes.is_empty() {
                        let (workers, op, store) =
                            (workers.clone(), op.clone(), self.tables.store().clone());
                        tokio::spawn(async move {
                            let blobs = fg_store::Blobs::new(store, None);
                            let _ = workers.fetch_blobs(&op, &blobs, &hashes).await;
                        });
                    }
                }
                return Ok(Some(out));
            }
        }
    }
}

impl StreamFeed for CallFeed {
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let param = param.to_string();
        Box::pin(async move {
            let mut cancelled = self.cancelled.subscribe();
            tokio::select! {
                r = self.read_inner(&param, pass, offset) => r,
                _ = cancelled.wait_for(|c| *c) => Ok(None),
            }
        })
    }
}

enum Start {
    Fresh,
    Resume {
        point: YieldPoint,
        value: RecordBatch,
        starts: Vec<StreamStart>,
    },
    Hit,
}

// plan gap: `drive` has the plan's argument list; what every call of the op shares rides in the
// bucket as this one added field. The bucket's producer range is not defined: all buckets take
// `_pos` from the lease's one range of the table (the entry of `ctx.node`, else the first).
struct Shared {
    job: String,
    shape: Shape,
    table: Option<String>,
    column: Option<String>,
    scope: Option<Scope>,
    streams: Vec<StreamArg>,
    producer: Option<(String, Range<u64>)>,
    next_pos: AtomicU64,
    replaced: AtomicBool,
    loop_logs: BTreeMap<String, Arc<LiveLog>>,
    done: watch::Sender<bool>,
}

struct Bucket {
    index: u32,
    call_id: String,
    key: Key,
    start: Start,
    logs: BTreeMap<String, Arc<LiveLog>>,
    running: bool,
    rows_in: u64,
    shared: Arc<Shared>,
}

struct Ended {
    bucket: u32,
    status: CallStatus,
    rows_in: u64,
    rows_out: u64,
    result: Option<RecordBatch>,
    cursor: CallCursor,
    errors: Vec<RowError>,
    error_rows: Vec<Option<String>>,
    end_error: Option<String>,
    call_id: String,
    key: Key,
    started: i64,
    gpu_seconds: f64,
}

pub(crate) struct Group {
    pub lead: Box<dyn StreamCall>,
    pub others: JoinSet<Box<dyn StreamCall>>,
    pub started: Instant,
    pub abort: watch::Sender<bool>,
    pub actor: Option<(
        Arc<crate::execution::actor::CallRows>,
        u64,
        tokio::sync::mpsc::Receiver<std::result::Result<(), String>>,
    )>,
}

impl Group {
    /// `kill` ends the processes: a rank blocked in a collective never returns.
    pub(crate) async fn stop(mut self, kill: bool) {
        if kill || self.actor.is_some() {
            self.abort.send_replace(true);
        }
        if let Some((rows, _, _)) = &self.actor {
            rows.close()
        }
        let mut calls = vec![self.lead];
        while let Some(r) = self.others.join_next().await {
            calls.extend(r.ok())
        }
        for mut c in calls {
            if kill {
                c.abort().await
            } else {
                c.close().await
            }
        }
    }
}

/// `buckets` is never locked across an await; `calls` is taken by `call` to spawn, by `end` to join.
pub struct StreamOp {
    ctx: Arc<Ctx>,
    node: Arc<NodeSpec>,
    op: Arc<OpSpec>,
    shape: Shape,
    plan: CallPlan,
    table: Option<String>,
    streams: Vec<StreamArg>,
    resume_type: Option<String>,
    values: Option<RecordBatch>,
    buckets: Mutex<BTreeMap<u32, Bucket>>,
    calls: tokio::sync::Mutex<JoinSet<Result<Ended>>>,
    in_loop: Option<Arc<LoopState>>,
    scope: Option<Scope>,
    covering: Arc<Mutex<Covering>>,
    out: Option<Outlets>,
    rows_in: AtomicU64,
    inputs: BTreeSet<String>,
    shared: Arc<Shared>,
}

/// A call's state across its attempts.
#[derive(Default)]
struct Run {
    skipped: HashSet<String>,
    fails: HashMap<Option<String>, u32>,
    errors: Vec<RowError>,
    error_rows: Vec<Option<String>>,
    end_error: Option<String>,
    rows_out: u64,
    first_pos: u64,
    gpu: f64,
    last: Option<(YieldPoint, RecordBatch, Vec<Position>)>,
    resumed: Option<(YieldPoint, RecordBatch, Vec<StreamStart>)>,
    oom_at: Option<Vec<Position>>,
}

enum Next {
    Chunk(StreamChunk),
    End,
    Failed(Option<String>, RowError),
    Edited(Vec<(String, u64)>),
    Cancelled,
    Capped,
}

struct Started {
    group: Group,
    rank_gpu: Arc<Mutex<f64>>,
    rank_rows_in: Arc<AtomicU64>,
    other_feeds: Vec<Arc<CallFeed>>,
}

impl StreamOp {
    pub fn new(
        ctx: &Arc<Ctx>,
        spec: &StageSpec,
        index: &GraphIndex<'_>,
        loops: &Loops,
        out: Outlets,
    ) -> Result<StreamOp> {
        let node = index.try_node(&spec.node)?;
        let NodeKind::Call { op, shape, .. } = &node.kind else {
            return Err(Error::Planning(format!("{} is not a call", node.id)));
        };
        let op = Arc::new(index.op(op)?.clone());
        let plan = ctx
            .plan
            .calls
            .get(&node.id)
            .cloned()
            .ok_or_else(|| Error::Planning(format!("{} has no call plan", node.id)))?;
        let (table, column, stored) = match &spec.output {
            Output::Table(t) | Output::Yields(t) => (Some(t.clone()), None, true),
            Output::Unstored(t) => (Some(t.clone()), None, false),
            Output::Column { table, column, .. } => {
                (Some(table.clone()), Some(column.clone()), false)
            }
            Output::None => (None, None, false),
        };
        let producer = table
            .as_ref()
            .filter(|_| stored)
            .and_then(|t| ctx.lease.positions.get(t))
            .and_then(|rs| {
                let r = rs
                    .iter()
                    .find(|r| r.producer == ctx.node)
                    .or_else(|| rs.first())?;
                Some((
                    r.producer.clone(),
                    r.range.start.max(r.committed)..r.range.end,
                ))
            });
        let (streams, in_loop, scope) = (
            stream_args(node),
            loops.of(&node.id),
            Scope::of(index, &node.id),
        );
        let in_this_loop = |t: &str| {
            in_loop
                .as_ref()
                .is_some_and(|l| index.producers(t).iter().any(|p| l.contains(p)))
        };
        let loop_logs = streams
            .iter()
            .filter(|s| {
                in_this_loop(&s.table)
                    || (matches!(shape, Shape::RowStream | Shape::ExpandStream)
                        && index.producers(&s.table).iter().any(|p| {
                            ctx.plan.listed.contains(p)
                                && !(!ctx.plan.follow
                                    && ctx.plan.limit.is_none()
                                    && ctx
                                        .plan
                                        .calls
                                        .get(p)
                                        .is_some_and(|cp| cp.by.is_none() && cp.hits.contains(&0))
                                    && !index.op_of(p).is_some_and(|o| ctx.plan.refreshes(&o.name)))
                        }))
            })
            .map(|s| (s.table.clone(), ctx.live_log(&s.table)))
            .collect();
        let resume_next = plan.resume.values().map(|y| y.pos + 1).max().unwrap_or(0);
        let next_pos =
            AtomicU64::new(producer.as_ref().map_or(0, |(_, r)| r.start).max(resume_next));
        let (done, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            job: ctx.job.clone(),
            shape: *shape,
            table: table.clone(),
            column,
            scope: scope.clone(),
            streams: streams.clone(),
            producer,
            next_pos,
            replaced: AtomicBool::new(false),
            loop_logs,
            done,
        });
        // plan gap: `new` gets no `Covering`; the op feeds its own from the `Committed` notices.
        let covering = Arc::new(Mutex::new(Covering::default()));
        let (weak, mut notices) = (Arc::downgrade(&covering), ctx.control.committed());
        tokio::spawn(async move {
            while let (r, Some(c)) = (notices.recv().await, weak.upgrade()) {
                if let Ok(n) = &r {
                    c.lock().observe(&n.0)
                } else if !matches!(r, Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) {
                    break;
                }
            }
        });
        Ok(StreamOp {
            ctx: ctx.clone(),
            node: Arc::new(node.clone()),
            resume_type: resume::resume_type(&op),
            op,
            shape: *shape,
            plan,
            table,
            streams,
            values: None,
            buckets: Mutex::default(),
            calls: Default::default(),
            in_loop,
            scope,
            covering,
            out: Some(out),
            rows_in: AtomicU64::new(0),
            inputs: spec.inputs.iter().cloned().collect(),
            shared,
        })
    }

    /// A `plan.resume[b]` start is read in `drive` (its value needs an await).
    fn bucket<'a>(&self, buckets: &'a mut BTreeMap<u32, Bucket>, b: u32) -> &'a mut Bucket {
        buckets.entry(b).or_insert_with(|| {
            let hit = self.in_loop.is_none()
                && self.plan.hits.contains(&b)
                && !self.ctx.refresh(&self.op.name);
            let logs = self
                .streams
                .iter()
                .filter(|s| self.inputs.contains(&s.table));
            let logs = logs
                .map(|s| {
                    (
                        s.param.clone(),
                        Arc::new(LiveLog::new(&s.table, &self.ctx.memory)),
                    )
                })
                .collect();
            let key = derive(
                &self.plan.call_key,
                b,
                if self.plan.by.is_some() {
                    BY_BUCKETS
                } else {
                    1
                },
            );
            let start = if hit { Start::Hit } else { Start::Fresh };
            Bucket {
                index: b,
                call_id: new_call_id(),
                key,
                start,
                logs,
                running: false,
                rows_in: 0,
                shared: self.shared.clone(),
            }
        })
    }

    fn spawn(&self, calls: &mut JoinSet<Result<Ended>>, b: &mut Bucket) {
        if std::mem::replace(&mut b.running, true) || matches!(b.start, Start::Hit) {
            return;
        }
        let Some(out) = self.out.clone() else { return };
        let start = std::mem::replace(&mut b.start, Start::Fresh);
        let moved = Bucket {
            call_id: b.call_id.clone(),
            start,
            logs: b.logs.clone(),
            shared: b.shared.clone(),
            ..*b
        };
        let (ctx, op, node, plan) = (
            self.ctx.clone(),
            self.op.clone(),
            self.node.clone(),
            self.plan.clone(),
        );
        let (values, rt, in_loop, cover) = (
            self.values.clone(),
            self.resume_type.clone(),
            self.in_loop.clone(),
            self.covering.clone(),
        );
        calls.spawn(Self::drive(
            ctx, op, node, plan, moved, values, rt, out, in_loop, cover,
        ));
    }

    async fn start(
        ctx: &Arc<Ctx>,
        op: &OpSpec,
        node: &NodeSpec,
        b: &Bucket,
        plan: &CallPlan,
        feed: Arc<CallFeed>,
        values: Option<RecordBatch>,
    ) -> Result<Started> {
        let (seed, abort, mut others) = (
            fg_protocol::seed(&b.key),
            watch::Sender::new(false),
            JoinSet::new(),
        );
        if b.shared.shape == Shape::Source
            && !matches!(b.start, Start::Resume { .. })
            && values.is_none()
        {
            let lead = ctx
                .workers
                .start_source(&ctx.job, &node.id, &op.name, &b.call_id, seed)
                .await?;
            return Ok(Started {
                group: Group {
                    lead,
                    others,
                    started: Instant::now(),
                    abort,
                    actor: None,
                },
                rank_gpu: Arc::new(Mutex::new(0.0)),
                rank_rows_in: Arc::new(AtomicU64::new(0)),
                other_feeds: Vec::new(),
            });
        }
        let (resume, starts) = if let Start::Resume { value, starts, .. } = &b.start {
            (Some(value.clone()), starts.clone())
        } else {
            (None, Vec::new())
        };
        let ranks = plan.ranks.max(1);
        let other_feeds: Vec<Arc<CallFeed>> = (1..ranks)
            .map(|rank| {
                let mut f = CallFeed::new(
                    feed.tables.clone(),
                    feed.params.clone(),
                    Select::Rank { rank, ranks },
                    feed.skipped.clone(),
                );
                if let Some((w, o)) = &feed.prefetch {
                    f = f.with_prefetch(w.clone(), o.clone());
                }
                Arc::new(f)
            })
            .collect();
        let requests = (0..ranks).map(|rank| {
            let feed = if rank == 0 {
                feed.clone()
            } else {
                other_feeds[rank as usize - 1].clone()
            };
            ctx.workers.start_stream(StreamRequest {
                job_id: ctx.job.clone(),
                node: node.id.clone(),
                op: op.name.clone(),
                call_id: b.call_id.clone(),
                seed,
                row: None,
                values: values.clone(),
                resume: resume.clone(),
                starts: starts.clone(),
                feed,
                rank,
                ranks,
                partition: plan.by.map_or(0, |n| b.index % n.max(1)),
            })
        });
        let mut calls = futures::future::try_join_all(requests).await?;
        let lead = calls.remove(0);
        let rank_gpu = Arc::new(Mutex::new(0.0f64));
        let rank_rows_in = Arc::new(AtomicU64::new(0));
        for (mut c, rfeed) in calls.into_iter().zip(other_feeds.iter().cloned()) {
            let (fail, mut stop, rctx, rop, rgpu, rrows) = (
                abort.clone(),
                abort.subscribe(),
                ctx.clone(),
                op.name.clone(),
                rank_gpu.clone(),
                rank_rows_in.clone(),
            );
            others.spawn(async move {
                let mut pos: Vec<Position> = Vec::new();
                loop {
                    tokio::select! {
                        r = c.next() => match r {
                            Ok(Some(chunk)) => {
                                if let Some(s) = chunk.positions.as_deref() {
                                    let (p, _) = chunk_positions(s);
                                    if !p.is_empty() {
                                        pos = p;
                                    }
                                }
                                report_logs(&rctx, &rop, &chunk.chunk.worker, &chunk.chunk.logs);
                                *rgpu.lock() += chunk.chunk.gpu_seconds;
                                if !chunk.chunk.errors.is_empty() {
                                    fail.send_replace(true);
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(_) => { fail.send_replace(true); break }
                        },
                        _ = stop.wait_for(|s| *s) => break,
                    }
                }
                let cursor = consumed(rfeed.cursor().1, &pos);
                let n: u64 = cursor
                    .streams
                    .iter()
                    .flat_map(|s| &s.passes)
                    .map(|p| p.rows)
                    .sum();
                rrows.fetch_add(n, Ordering::Relaxed);
                c
            });
        }
        Ok(Started {
            group: Group {
                lead,
                others,
                started: Instant::now(),
                abort,
                actor: None,
            },
            rank_gpu,
            rank_rows_in,
            other_feeds,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive(
        ctx: Arc<Ctx>,
        op: Arc<OpSpec>,
        node: Arc<NodeSpec>,
        plan: CallPlan,
        mut b: Bucket,
        values: Option<RecordBatch>,
        resume_type: Option<String>,
        out: Outlets,
        in_loop: Option<Arc<LoopState>>,
        covering: Arc<Mutex<Covering>>,
    ) -> Result<Ended> {
        let started_us = now_us();
        let sh = b.shared.clone();
        // plan gap: Value arguments are resolved here, `new` cannot await.
        let values = if values.is_some() {
            values
        } else {
            resolve_values(&ctx, &node).await?
        };
        let table = sh.table.clone().filter(|_| sh.producer.is_some());
        let mut initial_resumed = None;
        if let (true, Some(t)) = (
            resume_type.is_some() && plan.resume.contains_key(&b.index),
            &table,
        ) && let Some((point, value)) =
            resume::last_resume(&ctx, &plan, b.index, &b.call_id).await?
        {
            if point.call != b.call_id {
                let lo = vec![point.pos.saturating_add(1) as i64];
                let hi = vec![i64::MAX];
                let (lo, hi) = match &sh.scope {
                    Some(w) => (w.ranked(&lo), w.ranked(&hi)),
                    None => (lo, hi),
                };
                out.deletes(
                    vec![PosRange {
                        lo,
                        hi,
                        call: Some(point.call.clone()),
                    }],
                    None,
                )
                .await?;
                let needs_replay = out.live.is_some()
                    || fg_graph::GraphIndex::new(&ctx.graph).map_or(true, |idx| {
                        out.readers
                            .iter()
                            .any(|r| match ctx.graph.node(&r.to).map(|n| &n.kind) {
                                Some(NodeKind::Of { .. }) => {
                                    let of_table = idx.table_of(&r.to);
                                    let existing = of_table.is_some_and(|ot| {
                                        ctx.lease.outputs.get(ot).is_some_and(|h| {
                                            ctx.body.get(h.schema).is_ok_and(|b| !b.is_empty())
                                        })
                                    });
                                    !existing
                                        || of_table.is_some_and(|ot| {
                                            ctx.plan.listed.iter().any(|nid| {
                                                nid != &r.to
                                                    && idx.inputs(nid).iter().any(|i| i.table == ot)
                                            })
                                        })
                                }
                                _ => true,
                            })
                    });
                if needs_replay {
                    Self::replay_kept(&ctx, &out, t, &point, sh.scope.is_some()).await?;
                }
            } else {
                resume::drop_after(&ctx, &out, t, &point.call, point.pos).await?;
            }
            let starts = resume_starts(&value, &sh.streams);
            let stripped = strip_id(&value)?;
            initial_resumed = Some((point.clone(), stripped.clone(), starts.clone()));
            b.start = Start::Resume {
                starts,
                value: stripped,
                point,
            };
        }
        let (retries, timeout) = (
            op.options.retries.max(1),
            op.options.timeout.map(Duration::from_secs_f64),
        );
        let mut bucket_pos = plan.by.and_then(|_| {
            let (rstart, rend) = sh
                .producer
                .as_ref()
                .map_or((0, (BY_BUCKETS as u64) << 21), |(_, r)| (r.start, r.end));
            let stride = rend.saturating_sub(rstart) / (BY_BUCKETS as u64);
            (stride >= 1).then(|| {
                let lo = rstart + b.index as u64 * stride;
                (lo, lo + stride)
            })
        });
        let mut run = Run {
            first_pos: bucket_pos
                .map(|(lo, _)| lo)
                .unwrap_or_else(|| sh.next_pos.load(Ordering::SeqCst)),
            resumed: initial_resumed,
            ..Default::default()
        };
        let (mut next_index, mut log) = (0u64, ResumeLog::new(resume_type.clone()));
        let select = if plan.ranks > 1 {
            Select::Rank {
                rank: 0,
                ranks: plan.ranks,
            }
        } else if plan.by.is_some() {
            Select::Bucket { index: b.index }
        } else {
            Select::All
        };
        loop {
            ctx.check_cancelled()?;
            let feed = Arc::new(
                CallFeed::new(
                    ctx.tables.clone(),
                    Self::params(&ctx, &b),
                    select,
                    run.skipped.clone(),
                )
                .with_prefetch(ctx.workers.clone(), op.name.clone()),
            );
            let mut live: Vec<_> = feed
                .params
                .iter()
                .filter_map(|p| match &p.source {
                    Source::Live { log, .. } => Some((
                        p.name.clone(),
                        log.clone(),
                        log.epochs(),
                        *log.epochs().borrow(),
                    )),
                    Source::Fixed { .. } => None,
                })
                .collect();
            let mut positions: Vec<Position> = Vec::new();
            let started =
                Self::start(&ctx, &op, &node, &b, &plan, feed.clone(), values.clone()).await;
            let (mut group, rank_gpu, rank_rows_in, other_feeds, next) = match started {
                Err(Error::Cancelled) => return Err(Error::Cancelled),
                Err(e) => (
                    None,
                    Arc::new(Mutex::new(0.0)),
                    Arc::new(AtomicU64::new(0)),
                    Vec::new(),
                    Next::Failed(None, rank_died(&e)),
                ),
                Ok(Started {
                    mut group,
                    rank_gpu,
                    rank_rows_in,
                    other_feeds,
                }) => {
                    let mut rank_failed = group.abort.subscribe();
                    let next = loop {
                        let edited = async {
                            loop {
                                if live.is_empty() {
                                    std::future::pending::<()>().await
                                }
                                let _ = futures::future::select_all(
                                    live.iter_mut().map(|l| Box::pin(l.2.changed())),
                                )
                                .await;
                                let limits = Self::rewind_limits(&feed, &mut live);
                                if !limits.is_empty() {
                                    return limits;
                                }
                            }
                        };
                        let next = async {
                            tokio::select! {
                                c = group.lead.next() => match c {
                                    Ok(Some(c)) => Next::Chunk(c),
                                    Ok(None) => Next::End,
                                    Err(Error::Cancelled) => Next::Cancelled,
                                    Err(e) => Next::Failed(None, rank_died(&e)),
                                },
                                Ok(()) = rank_failed.changed() => Next::Failed(None, rank_died(&Error::Worker("a DDP rank failed".into()))),
                                l = edited => Next::Edited(l),
                                _ = ctx.cancelled() => Next::Cancelled,
                            }
                        };
                        let next = match timeout {
                            Some(t) => tokio::time::timeout(t, next)
                                .await
                                .unwrap_or_else(|_| Next::Failed(None, stall_error(t))),
                            None => next.await,
                        };
                        let Next::Chunk(mut chunk) = next else {
                            break next;
                        };
                        let (p, failing) = chunk
                            .positions
                            .as_deref()
                            .map(chunk_positions)
                            .unwrap_or_default();
                        if !p.is_empty() {
                            positions = p
                        }
                        report_logs(&ctx, &op.name, &chunk.chunk.worker, &chunk.chunk.logs);
                        run.gpu += chunk.chunk.gpu_seconds;
                        let has_rows = table.is_some()
                            && chunk.chunk.rows.num_rows() > 0
                            && chunk.chunk.rows.column_by_name(INDEX).is_some();
                        if has_rows {
                            // `run(limit=N)`: a source stops after N rows and ends `Partial` (kept, `E/stages/source.rs:218`).
                            let limit = ctx.plan.limit.filter(|_| sh.shape == Shape::Source);
                            if let Some(room) = limit
                                .map(|l| l.saturating_sub(run.rows_out) as usize)
                                .filter(|&r| chunk.chunk.rows.num_rows() > r)
                            {
                                chunk.chunk.rows = chunk.chunk.rows.slice(0, room);
                            }
                            let reads = Self::reads(&ctx, &feed);
                            let cover = covering.lock().covering(&reads).unwrap_or_default();
                            let cur = consumed(feed.cursor().1, &positions);
                            let extra = upstream_cursors(&ctx, &feed, &cur);
                            let batch = Self::yield_rows(
                                &chunk,
                                &b,
                                &plan,
                                next_index,
                                &cur,
                                &cover,
                                &extra,
                                bucket_pos.as_mut(),
                            )?;
                            let (n, p0) = (
                                batch.num_rows() as u64,
                                batch_first_pos(&batch, sh.scope.is_some()),
                            );
                            log.push(p0, &batch, &positions);
                            let types = strings(&batch, "type");
                            let mut yielded_point = None;
                            if let Some(i) = resume_type
                                .as_deref()
                                .and_then(|rt| types.iter().rposition(|x| x.as_deref() == Some(rt)))
                            {
                                let yp = yield_point(&b, p0 + i as u64);
                                yielded_point = Some((
                                    yp.clone(),
                                    sh.producer
                                        .as_ref()
                                        .map(|(p, _)| p.clone())
                                        .unwrap_or_default(),
                                ));
                                run.last = Some((yp, batch.slice(i, 1), positions.clone()));
                            }
                            // Exclude cyclic loop tables from `DependsOn::Rows` to avoid >256 KiB circular commit deadlock.
                            let depends = reads
                                .into_iter()
                                .filter(|(t, _, _)| !sh.loop_logs.contains_key(t))
                                .map(|(table, producer, pos)| DependsOn::Rows {
                                    table,
                                    producer,
                                    pos,
                                })
                                .collect();
                            let replaces = match (&plan.replaces, &table) {
                                (Some((old, lo, hi)), Some(_))
                                    if !sh.replaced.swap(true, Ordering::SeqCst) =>
                                {
                                    vec![PosRange {
                                        lo: lo.clone(),
                                        hi: hi.clone(),
                                        call: Some(old.clone()),
                                    }]
                                }
                                _ => Vec::new(),
                            };
                            out.write_yielded_replacing(
                                batch,
                                op.options.key.is_some(),
                                depends,
                                yielded_point,
                                replaces,
                            )
                            .await?;
                            (run.rows_out, next_index) = (run.rows_out + n, next_index + n);
                            ctx.count(
                                &op.name,
                                Progress {
                                    done: n,
                                    ..Default::default()
                                },
                            );
                            if limit.is_some_and(|l| run.rows_out >= l) {
                                break Next::Capped;
                            }
                        }
                        if let Some(e) = chunk.chunk.errors.first() {
                            let failing = if sh.shape == Shape::Reduce {
                                None
                            } else {
                                failing
                            };
                            break Next::Failed(failing, e.clone());
                        }
                    };
                    (Some(group), rank_gpu, rank_rows_in, other_feeds, next)
                }
            };
            feed.cancel();
            if !matches!(next, Next::End) {
                for f in &other_feeds {
                    f.cancel();
                }
            }
            let kill = plan.ranks > 1 || matches!(next, Next::Cancelled);
            let result = if let (Next::End, Some(g)) = (&next, &mut group) {
                g.lead.result().await?
            } else {
                None
            };
            if let Some(g) = group {
                g.stop(kill && !matches!(next, Next::End)).await
            }
            run.gpu += *rank_gpu.lock();
            let extra_rows_in = rank_rows_in.load(Ordering::Relaxed);
            b.start = match next {
                Next::End => {
                    if let (Some((old, lo, hi)), Some(_)) = (&plan.replaces, &table)
                        && !sh.replaced.swap(true, Ordering::SeqCst)
                    {
                        out.deletes(
                            vec![PosRange {
                                lo: lo.clone(),
                                hi: hi.clone(),
                                call: Some(old.clone()),
                            }],
                            None,
                        )
                        .await?;
                    }
                    if let Some(l) = &in_loop {
                        l.finished(&node.id, run.rows_out);
                    }
                    return Ok(Self::ended(
                        &b,
                        CallStatus::Succeeded,
                        result,
                        &feed,
                        &positions,
                        extra_rows_in,
                        started_us,
                        run,
                    ));
                }
                Next::Capped => {
                    if let Some(l) = &in_loop {
                        l.finished(&node.id, run.rows_out);
                    }
                    return Ok(Self::ended(
                        &b,
                        CallStatus::Partial,
                        None,
                        &feed,
                        &positions,
                        extra_rows_in,
                        started_us,
                        run,
                    ));
                }
                Next::Cancelled => return Err(Error::Cancelled),
                Next::Edited(limits) => {
                    run.last = None;
                    let Some(t) = &table else { continue };
                    if let Some((pos, _, _)) = log.before_with_row(&limits) {
                        out.drop_after(&b.call_id, pos).await;
                        out.close_base_quiet(t).await?;
                    }
                    match resume::rewind(&ctx, t, &b.call_id, 0, &log, &limits).await? {
                        Some((pos, value, starts)) => {
                            log.truncate_after(pos);
                            ctx.publisher.flush().await?;
                            let point = yield_point(&b, pos);
                            let ps = starts
                                .iter()
                                .map(|s| Position {
                                    param: s.param.clone(),
                                    pass: s.pass,
                                    offset: s.offset,
                                })
                                .collect();
                            run.last = Some((point.clone(), value.clone(), ps));
                            Start::Resume {
                                point,
                                value: strip_id(&value)?,
                                starts,
                            }
                        }
                        None => {
                            log.clear();
                            run.resumed = None;
                            if run.rows_out > 0 {
                                out.drop_from(&b.call_id, run.first_pos).await;
                                out.close_base_quiet(t).await?;
                                let end = sh.producer.as_ref().map_or(0, |(_, r)| r.end);
                                let prod = sh
                                    .producer
                                    .as_ref()
                                    .map(|(p, _)| p.as_str())
                                    .unwrap_or("");
                                ctx.publisher.open_call(&b.call_id, t, prod, end);
                                if ctx.publisher.drop_from(&b.call_id, run.first_pos).is_some() {
                                    ctx.publisher.flush().await?;
                                }
                            }
                            next_index = 0;
                            Start::Fresh
                        }
                    }
                }
                Next::Failed(row, err) => {
                    let cur_pos = if positions.is_empty() {
                        feed.cursor().0
                    } else {
                        positions.clone()
                    };
                    match Self::failed(
                        &ctx, &out, &op.name, &table, &b, &mut run, retries, row, err, &cur_pos,
                    )
                    .await?
                    {
                        Some(start) => {
                            match &start {
                                Start::Fresh => {
                                    log.clear();
                                    next_index = 0;
                                }
                                Start::Resume { point, .. } => log.truncate_after(point.pos),
                                Start::Hit => {}
                            }
                            start
                        }
                        None => {
                            if let Some(l) = &in_loop {
                                l.finished(&node.id, run.rows_out);
                            }
                            return Ok(Self::ended(
                                &b,
                                CallStatus::Failed,
                                None,
                                &feed,
                                &positions,
                                extra_rows_in,
                                started_us,
                                run,
                            ));
                        }
                    }
                }
                Next::Chunk(_) => unreachable!("chunks are handled in the loop"),
            };
        }
    }

    /// A failed attempt: a row failing `retries` times is skipped; None when the call failed.
    #[allow(clippy::too_many_arguments)]
    async fn failed(
        ctx: &Ctx,
        out: &Outlets,
        op_name: &str,
        table: &Option<String>,
        b: &Bucket,
        run: &mut Run,
        retries: u32,
        row: Option<String>,
        error: RowError,
        positions: &[Position],
    ) -> Result<Option<Start>> {
        let n = run.fails.entry(row.clone()).or_default();
        *n += 1;
        if error.out_of_memory && row.is_none() {
            if run.oom_at.as_deref() == Some(positions) {
                let idx = run.error_rows.len() as u32;
                run.end_error = Some(format!(
                    "{op_name}: OutOfMemory: call {} was killed by its memory limit twice at the same read positions: {}",
                    b.call_id, error.message
                ));
                run.errors.push(RowError {
                    row: idx,
                    attempt: *n,
                    ..error
                });
                run.error_rows.push(Some(b.call_id.clone()));
                ctx.count(
                    op_name,
                    Progress {
                        failed: 1,
                        ..Default::default()
                    },
                );
                return Ok(None);
            }
            run.oom_at = Some(positions.to_vec());
        }
        if *n >= retries {
            let idx = run.error_rows.len() as u32;
            run.errors.push(RowError {
                row: idx,
                attempt: *n,
                ..error
            });
            run.error_rows
                .push(row.clone().or_else(|| Some(b.call_id.clone())));
            ctx.count(
                op_name,
                Progress {
                    failed: 1,
                    ..Default::default()
                },
            );
            let Some(id) = row else { return Ok(None) };
            run.skipped.insert(id);
        }
        let Some(t) = table else {
            return Ok(Some(Start::Fresh));
        };
        if let Some((point, value, positions)) = &run.last {
            out.drop_after(&point.call, point.pos).await;
            out.close_base_quiet(t).await?;
            let end = b.shared.producer.as_ref().map_or(0, |(_, r)| r.end);
            let prod = b
                .shared
                .producer
                .as_ref()
                .map(|(p, _)| p.as_str())
                .unwrap_or("");
            ctx.publisher.open_call(&point.call, t, prod, end);
            if ctx.publisher.drop_after(&point.call, point.pos).is_some() {
                ctx.publisher.flush().await?;
            }
            return Ok(Some(Start::Resume {
                point: point.clone(),
                value: strip_id(value)?,
                starts: resume::starts(positions),
            }));
        }
        if run.rows_out > 0 {
            out.drop_from(&b.call_id, run.first_pos).await;
            out.close_base_quiet(t).await?;
            let end = b.shared.producer.as_ref().map_or(0, |(_, r)| r.end);
            let prod = b
                .shared
                .producer
                .as_ref()
                .map(|(p, _)| p.as_str())
                .unwrap_or("");
            ctx.publisher.open_call(&b.call_id, t, prod, end);
            if ctx.publisher.drop_from(&b.call_id, run.first_pos).is_some() {
                ctx.publisher.flush().await?;
            }
        }
        if let Some((point, value, starts)) = &run.resumed {
            return Ok(Some(Start::Resume {
                point: point.clone(),
                value: value.clone(),
                starts: starts.clone(),
            }));
        }
        Ok(Some(Start::Fresh))
    }

    #[allow(clippy::too_many_arguments)]
    fn ended(
        b: &Bucket,
        status: CallStatus,
        result: Option<RecordBatch>,
        feed: &CallFeed,
        positions: &[Position],
        extra_rows_in: u64,
        started: i64,
        run: Run,
    ) -> Ended {
        b.shared.done.send_replace(true);
        let (cursor, call_id, key) = (
            consumed(feed.cursor().1, positions),
            b.call_id.clone(),
            b.key,
        );
        let rows_in: u64 = cursor
            .streams
            .iter()
            .flat_map(|s| &s.passes)
            .map(|p| p.rows)
            .sum::<u64>()
            + extra_rows_in;
        Ended {
            bucket: b.index,
            status,
            rows_in,
            rows_out: run.rows_out,
            result,
            cursor,
            errors: run.errors,
            error_rows: run.error_rows,
            end_error: run.end_error,
            call_id,
            key,
            started,
            gpu_seconds: run.gpu,
        }
    }

    /// Bucket logs for inputs on an edge, else the leased version.
    fn params(ctx: &Ctx, b: &Bucket) -> Vec<Param> {
        let fixed = |t: &str| {
            ctx.lease
                .inputs
                .get(t)
                .map(|h| h.version)
                .or_else(|| ctx.plan.fixed.get(t).copied())
                .unwrap_or(0)
        };
        let source = |s: &StreamArg| match b.logs.get(&s.param) {
            Some(log) => Source::Live {
                table: s.table.clone(),
                log: log.clone(),
            },
            None => Source::Fixed {
                table: s.table.clone(),
                version: fixed(&s.table),
            },
        };
        b.shared
            .streams
            .iter()
            .map(|s| Param {
                name: s.param.clone(),
                source: source(s),
                column: s.column.clone(),
            })
            .collect()
    }

    // plan gap: an input produced by another lease has no producer id here: no `DependsOn::Rows`.
    fn reads(ctx: &Ctx, feed: &CallFeed) -> Vec<(String, String, u64)> {
        let mut out = Vec::new();
        for p in &feed.params {
            let (Source::Live { table, log }, raw) = (&p.source, feed.raw_read(&p.name)) else {
                continue;
            };
            let pos = log
                .pos_at(raw.saturating_sub(1))
                .ok()
                .flatten()
                .filter(|_| raw > 0);
            let Some(first) = pos.and_then(|p| p.first().copied()) else {
                continue;
            };
            let range = ctx
                .lease
                .positions
                .get(table)
                .and_then(|rs| rs.iter().find(|r| r.range.contains(&first)));
            out.extend(range.map(|r| (table.clone(), r.producer.clone(), first)));
        }
        out
    }

    async fn replay_kept(
        ctx: &Ctx,
        out: &Outlets,
        table: &str,
        point: &YieldPoint,
        scoped: bool,
    ) -> Result<()> {
        let vref = (point.yields_version > 0).then(|| VersionRef::Version(point.yields_version));
        let (head, body) = ctx.control.head(table, vref.as_ref()).await?;
        if head.version == 0 {
            return Ok(());
        }
        let ds = ctx.tables.open(table, &head, &body).await?;
        let mut stream = scan(&ds, &[], None, Order::Pos)?;
        while let Some(b) = stream.next().await {
            let b = b.map_err(Error::sql)?;
            if b.num_rows() == 0 {
                continue;
            }
            let calls = strings(&b, "_call");
            let pos = positions(&b);
            let mask: BooleanArray = (0..b.num_rows())
                .map(|i| {
                    let call_ok = calls[i].as_deref() == Some(point.call.as_str());
                    let row_pos = pos[i]
                        .get(usize::from(scoped))
                        .copied()
                        .unwrap_or(i64::MAX);
                    Some(call_ok && row_pos >= 0 && (row_pos as u64) <= point.pos)
                })
                .collect();
            if mask.true_count() > 0 {
                let kept =
                    arrow::compute::filter_record_batch(&b, &mask).map_err(Error::storage)?;
                out.emit(Msg {
                    batch: kept,
                    kind: RowKind::Replayed,
                    fragment: None,
                })
                .await?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn yield_rows(
        chunk: &StreamChunk,
        b: &Bucket,
        _plan: &CallPlan,
        first_index: u64,
        cursor: &CallCursor,
        covering: &BTreeMap<String, u64>,
        extra: &[resume::CursorEntry],
        bucket_pos: Option<&mut (u64, u64)>,
    ) -> Result<RecordBatch> {
        let (n, sh) = (chunk.chunk.rows.num_rows(), &b.shared);
        let owners: Vec<Owner<'_>> = (0..n)
            .map(|_| Owner {
                id: &b.call_id,
                pos: &[],
                key: None,
                is_parent: false,
            })
            .collect();
        let batch = entries(
            &chunk.chunk.rows,
            first_index,
            &owners,
            sh.table.as_deref(),
            &sh.job,
            Some(&b.call_id),
            sh.scope.as_ref(),
        )?;
        let (p0, start) = match bucket_pos {
            Some((next, end)) => {
                let p0 = *next;
                if p0.saturating_add(n as u64) > *end {
                    return Err(Error::Storage(format!(
                        "{}: bucket {} _pos range exhausted",
                        sh.table.as_deref().unwrap_or(""),
                        b.index,
                    )));
                }
                *next = p0 + n as u64;
                sh.next_pos.fetch_max(*next, Ordering::SeqCst);
                (p0, sh.producer.as_ref().map_or(0, |(_, r)| r.start))
            }
            None => {
                let (p0, start) = (
                    sh.next_pos.fetch_add(n as u64, Ordering::SeqCst),
                    sh.producer.as_ref().map_or(0, |(_, r)| r.start),
                );
                if let Some((_, r)) = &sh.producer
                    && p0.saturating_add(n as u64) > r.end
                {
                    return Err(Error::Storage(format!(
                        "{}: producer _pos range [{}..{}) exhausted",
                        sh.table.as_deref().unwrap_or(""),
                        r.start,
                        r.end
                    )));
                }
                (p0, start)
            }
        };
        let pos = pos_array((0..n as u64).map(|i| {
            let p = resume::yield_pos(start, p0 - start + i);
            sh.scope.as_ref().map_or(p.clone(), |s| s.ranked(&p))
        }));
        let one = resume::cursor_column_with(cursor, covering, extra);
        let cursors = arrow::compute::take(&one, &UInt32Array::from(vec![0u32; n]), None)
            .map_err(Error::storage)?;
        set_column(
            &set_column(&batch, "_pos", pos, Default::default())?,
            "_cursor",
            cursors,
            Default::default(),
        )
    }

    fn rewind_limits(
        feed: &CallFeed,
        live: &mut [(String, Arc<LiveLog>, watch::Receiver<u64>, u64)],
    ) -> Vec<(String, u64)> {
        let mut limits = Vec::new();
        for (param, log, rx, epoch) in live.iter_mut() {
            let changed = log.changed_since(*epoch);
            *epoch = *rx.borrow_and_update();
            if changed.rows.is_empty() || changed.first >= feed.raw_read(param) {
                continue;
            }
            // plan gap: skipped rows before the edit are not subtracted.
            let Select::Rank { rank, ranks } = feed.select else {
                limits.push((param.clone(), changed.first));
                continue;
            };
            limits.push((
                param.clone(),
                (changed.first + (ranks - 1 - rank) as u64) / ranks as u64,
            ));
        }
        limits
    }

    async fn put_value(ctx: &Ctx, value: &RecordBatch) -> Result<Key> {
        let bytes = fg_protocol::ipc_bytes(value)?;
        // plan gap: the plan says `Hasher`; blobs are named by `Key::of` of their bytes everywhere else.
        let key = Key::of(&bytes);
        let _ = ctx.blobs().cache(&key, &bytes).await;
        let hashes =
            FixedSizeBinaryArray::try_from_iter(std::iter::once(key.0)).map_err(Error::storage)?;
        let blobs = LargeBinaryArray::from_iter_values(std::iter::once(&bytes[..]));
        if bytes.len() <= INLINE_VALUE {
            let fields = vec![
                Field::new("hash", DataType::FixedSizeBinary(32), false),
                Field::new("bytes", DataType::LargeBinary, false),
            ];
            let rows = RecordBatch::try_new(
                Arc::new(Schema::new(fields)),
                vec![Arc::new(hashes), Arc::new(blobs)],
            )
            .map_err(Error::storage)?;
            ctx.publisher
                .add(append_part("blobs.lance"), Some(rows), None);
        } else {
            // plan gap: `Ctx` holds no `Blobs`; one is made over the node's store.
            let (pack, rows) = fg_store::Blobs::new(ctx.tables.store().clone(), None)
                .put_pack(&hashes, &blobs)
                .await?;
            ctx.publisher.add_blobs(rows, pack.name);
        }
        Ok(key)
    }

    fn call_record(&self, ctx: &Ctx, e: &Ended, result_blob: Option<Key>) -> CallRecord {
        CallRecord {
            id: e.call_id.clone(),
            job_id: ctx.job.clone(),
            op: self.op.name.clone(),
            call_key: e.key,
            table: self.table.clone(),
            status: e.status,
            rows_out: e.rows_out,
            result_blob: result_blob.map(|k| k.to_hex()),
            cursor: Some(e.cursor.to_json()),
            base: Some(self.plan.base),
            rows_cached: 0,
            gpu_seconds: e.gpu_seconds,
        }
    }

    fn unit_bucket(u: &Unit) -> u32 {
        u.rows
            .column_by_name(BUCKET)
            .and_then(|c| c.as_primitive_opt::<UInt32Type>())
            .map_or(0, |a| a.value(0))
    }

    fn stream_unit(b: u32) -> Result<Unit> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            BUCKET,
            DataType::UInt32,
            false,
        )]));
        let rows = RecordBatch::try_new(schema, vec![Arc::new(UInt32Array::from(vec![b]))])
            .map_err(Error::storage)?;
        Ok(Unit {
            rows,
            keys: Vec::new(),
            kind: UnitKind::Stream,
        })
    }

    /// A message of stream parameters `params` into the bucket logs; the units of buckets new now.
    fn route(&self, msg: &Msg, params: &[String]) -> Result<Vec<Unit>> {
        let rows = matches!(msg.kind, RowKind::Fresh | RowKind::Replayed);
        let parts = match (&self.op.options.by, rows) {
            (Some(by), true) => split_by_bucket(&msg.batch, by)?,
            (Some(_), false) => self
                .buckets
                .lock()
                .keys()
                .map(|&b| (b, msg.batch.clone()))
                .collect(),
            (None, _) => vec![(0, msg.batch.clone())],
        };
        let (mut units, mut buckets) = (Vec::new(), self.buckets.lock());
        for (b, batch) in parts {
            let n = batch.num_rows() as u64;
            let (m, bucket) = (
                Msg {
                    batch,
                    kind: msg.kind.clone(),
                    fragment: msg.fragment,
                },
                self.bucket(&mut buckets, b),
            );
            for log in params.iter().filter_map(|p| bucket.logs.get(p)) {
                log.push(&m)?
            }
            bucket.rows_in += if rows { n } else { 0 };
            let new = rows
                && !bucket.running
                && !matches!(bucket.start, Start::Hit)
                && !units.iter().any(|u| Self::unit_bucket(u) == b);
            if new {
                units.push(Self::stream_unit(b)?)
            }
        }
        Ok(units)
    }

    // plan gap: the plan spawns in-loop per-row calls and sends cells with `Outlets::cells`, which needs
    // a fragment a `Unit` lacks; they run here and RowStream cells return as `Produced.cells` (no key
    // columns: in-loop calls are cached with the loop). Every row's call seeds from the call key.
    async fn row_call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let began = Instant::now();
        let NodeKind::Call { args, key_base, .. } = &self.node.kind else {
            unreachable!("checked in new")
        };
        let args_txt = args_text(ctx, args).await.ok();
        let (values, _) = resolve_value_args(ctx, args, *key_base).await?;
        let (_, input) = call_args(&self.node.id, args, &unit.rows, &[], &values)?;
        let (mut produced, mut cells) = (Produced::empty(), Vec::new());
        let (ids, parent_pos) = (strings(&unit.rows, "_id"), positions(&unit.rows));
        for i in 0..unit.rows.num_rows() {
            let (call_id, started, mut had_error) = (new_call_id(), now_us(), false);
            let params = live_params(ctx, &self.streams, &self.shared.loop_logs);
            let feed = Arc::new(
                CallFeed::new(
                    ctx.tables.clone(),
                    params,
                    Select::All,
                    HashSet::new(),
                )
                .with_prefetch(ctx.workers.clone(), self.op.name.clone()),
            );
            let mut call = ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: ctx.job.clone(),
                    node: self.node.id.clone(),
                    op: self.op.name.clone(),
                    call_id: call_id.clone(),
                    seed: fg_protocol::seed(&self.plan.call_key),
                    row: Some(take_rows(&input, &[i as u32])?),
                    values: None,
                    resume: None,
                    starts: Vec::new(),
                    feed: feed.clone(),
                    rank: 0,
                    ranks: 1,
                    partition: 0,
                })
                .await?;
            let (mut index, mut finished) = (0u64, false);
            loop {
                let chunk = tokio::select! {
                    c = call.next() => c?,
                    _ = async { match &self.in_loop { Some(l) => l.done().await, None => std::future::pending().await } } => break,
                    _ = ctx.cancelled() => { call.abort().await; return Err(Error::Cancelled) }
                };
                let Some(chunk) = chunk else {
                    finished = true;
                    break;
                };
                report_logs(ctx, &self.op.name, &chunk.chunk.worker, &chunk.chunk.logs);
                if let Some(e) = chunk.chunk.errors.first() {
                    had_error = true;
                    produced.errors.push(RowError {
                        row: i as u32,
                        ..e.clone()
                    });
                    break;
                }
                let (n, Some(out)) = (chunk.chunk.rows.num_rows(), &self.out) else {
                    continue;
                };
                if self.shape == Shape::ExpandStream && n > 0 {
                    let pid = ids[i].clone().unwrap_or_default();
                    let owners: Vec<Owner<'_>> = (0..n)
                        .map(|_| Owner {
                            id: &pid,
                            pos: &parent_pos[i],
                            key: None,
                            is_parent: true,
                        })
                        .collect();
                    let children = entries(
                        &chunk.chunk.rows,
                        index,
                        &owners,
                        self.table.as_deref(),
                        &ctx.job,
                        Some(&call_id),
                        self.scope.as_ref(),
                    )?;
                    index += n as u64;
                    out.write(children, self.op.options.key.is_some(), Vec::new())
                        .await?;
                }
            }
            let value = if finished && self.shape == Shape::RowStream {
                call.result().await?
            } else {
                None
            };
            feed.cancel();
            call.close().await;
            if self.shape == Shape::ExpandStream {
                let status = if had_error {
                    "failed"
                } else if finished {
                    "succeeded"
                } else {
                    "cancelled"
                };
                report_call(
                    ctx,
                    CallEvent {
                        id: call_id,
                        job: ctx.job.clone(),
                        op: self.op.name.clone(),
                        op_key: self.op.op_key.to_hex(),
                        call_key: Some(self.plan.call_key.to_hex()),
                        partition: 0,
                        worker: "default".into(),
                        attempt: 1,
                        started,
                        finished: Some(now_us()),
                        status: status.into(),
                        rows_in: 1,
                        rows_out: index,
                        rows_cached: 0,
                        cursor: Some(feed.cursor().1.to_json()),
                        gpu_seconds: 0.0,
                        times: None,
                        args: args_txt.clone(),
                    },
                );
            }
            let meta = value
                .as_ref()
                .and_then(|v| v.schema().field_with_name("value").ok().cloned())
                .map(|f| f.metadata().clone());
            cells.push((
                value.and_then(|v| v.column_by_name("value").map(|a| a.slice(0, 1))),
                meta,
            ));
        }
        if self.shape == Shape::RowStream {
            // `_id`, `_pos` and the column; NULL where the call was cut off or failed.
            let dt = cells
                .iter()
                .filter_map(|(a, _)| a.as_ref())
                .next()
                .map_or(DataType::Null, |a| a.data_type().clone());
            let meta = cells
                .iter()
                .filter_map(|(_, m)| m.as_ref())
                .next()
                .cloned()
                .unwrap_or_default();
            let pieces: Vec<ArrayRef> = cells
                .into_iter()
                .map(|(v, _)| v.unwrap_or_else(|| arrow::array::new_null_array(&dt, 1)))
                .collect();
            let col =
                arrow::compute::concat(&pieces.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                    .map_err(Error::storage)?;
            let col_name = self.shared.column.as_deref().unwrap_or("value");
            let keep: Vec<usize> = ["_id", "_pos"]
                .iter()
                .filter_map(|n| unit.rows.schema().index_of(n).ok())
                .collect();
            let base = unit.rows.project(&keep).map_err(Error::storage)?;
            produced.cells = Some(set_column(&base, col_name, col.clone(), meta.clone())?);
            let mut rows = set_column(&unit.rows, col_name, col, meta)?;
            if !produced.errors.is_empty() {
                let mut bad = vec![false; unit.rows.num_rows()];
                for e in &produced.errors {
                    if let Some(b) = bad.get_mut(e.row as usize) {
                        *b = true;
                    }
                }
                rows = set_column(
                    &rows,
                    &format!("{FAILED}{col_name}"),
                    Arc::new(BooleanArray::from(bad)),
                    Default::default(),
                )?;
            }
            produced.rows = Some(rows);
        }
        produced.seconds = began.elapsed().as_secs_f64();
        Ok(produced)
    }
}

/// Yielded rows as table rows: `__fg_index` from `first_index`, then `rows_from_entries`.
fn entries(
    rows: &RecordBatch,
    first_index: u64,
    owners: &[Owner<'_>],
    table: Option<&str>,
    job: &str,
    call: Option<&str>,
    scope: Option<&Scope>,
) -> Result<RecordBatch> {
    let index: ArrayRef = Arc::new(UInt32Array::from_iter_values(
        (0..rows.num_rows() as u64).map(|i| (first_index + i) as u32),
    ));
    let rows = drop_columns(
        &set_column(rows, INDEX, index, Default::default())?,
        &[CURSOR],
    )?;
    drop_columns(
        &rows_from_entries(&rows, owners, table.unwrap_or_default(), job, call, scope)?,
        &[KEY_COLUMN],
    )
}

/// An `Append` part with nothing set but its table.
pub(crate) fn append_part(table: &str) -> Part {
    Part {
        table: table.to_string(),
        seq: 0,
        kind: PartKind::Append,
        files: Vec::new(),
        inline: None,
        pack: None,
        deletes: Vec::new(),
        ids: None,
        schema: None,
        schema_version: 0,
        depends_on: Vec::new(),
        known: None,
    }
}

fn drop_columns(b: &RecordBatch, names: &[&str]) -> Result<RecordBatch> {
    let keep: Vec<usize> = (0..b.num_columns())
        .filter(|&i| !names.contains(&b.schema().field(i).name().as_str()))
        .collect();
    b.project(&keep).map_err(Error::storage)
}

// plan gap: `YieldPoint.pos` is the first `_pos` element (spec 3.35); a writer's yields start with its rank.
fn batch_first_pos(batch: &RecordBatch, scoped: bool) -> u64 {
    positions(batch)
        .first()
        .and_then(|p| p.get(usize::from(scoped)).copied())
        .unwrap_or(0) as u64
}

fn yield_point(b: &Bucket, pos: u64) -> YieldPoint {
    YieldPoint {
        call: b.call_id.clone(),
        bucket: b.index,
        pos,
        yields_version: 0,
        fragment: None,
    }
}

/// A yield row without `_id`, as the `resume=` argument gets it.
fn strip_id(row: &RecordBatch) -> Result<RecordBatch> {
    drop_columns(&row.slice(0, row.num_rows().min(1)), &["_id"])
}

fn resume_starts(row: &RecordBatch, streams: &[StreamArg]) -> Vec<StreamStart> {
    let Some(c) = row.column_by_name("_cursor").filter(|_| row.num_rows() > 0) else {
        return Vec::new();
    };
    resume::starts(&resume::own_positions(
        resume::cursor_entries(c, 0),
        streams,
    ))
}

/// `_cursor` entries carried by the last consumed row of each unstored (`store=False`) live
/// upstream stream input (design §8).
fn upstream_cursors(ctx: &Ctx, feed: &CallFeed, cursor: &CallCursor) -> Vec<resume::CursorEntry> {
    let mut extra = Vec::new();
    for p in &feed.params {
        let Source::Live { table, log } = &p.source else {
            continue;
        };
        let stored = ctx.graph.table(table).is_some_and(|t| t.named);
        if stored {
            continue;
        }
        let off = cursor
            .streams
            .iter()
            .find(|s| s.param == p.name)
            .and_then(|s| s.passes.last())
            .map(|pass| pass.rows)
            .unwrap_or(0);
        if off == 0 {
            continue;
        }
        if let Ok(Some(row)) = log.read(off - 1, 1)
            && let Some(col) = row.column_by_name("_cursor")
        {
            extra.extend(resume::cursor_entries(col, 0));
        }
    }
    extra
}

/// The cursor at what the worker consumed (`positions`), not what it was handed.
fn consumed(mut cursor: CallCursor, positions: &[Position]) -> CallCursor {
    for s in &mut cursor.streams {
        for (k, p) in s.passes.iter_mut().enumerate() {
            let Some(q) = positions
                .iter()
                .find(|q| q.param == s.param && q.pass == k as u64)
            else {
                continue;
            };
            (p.complete, p.rows) = (p.complete && q.offset >= p.rows, q.offset);
        }
    }
    cursor
}

fn call_error(error_type: &str, message: String, out_of_memory: bool) -> RowError {
    RowError {
        row: 0,
        attempt: 1,
        error_type: error_type.into(),
        message,
        traceback: String::new(),
        out_of_memory,
    }
}

fn stall_error(t: Duration) -> RowError {
    call_error(
        "Stalled",
        format!("the DDP group made no progress for {t:?}; restarting the group"),
        false,
    )
}

fn rank_died(e: &Error) -> RowError {
    let oom = e.to_string().contains("OutOfMemory");
    call_error(
        if oom { "OutOfMemory" } else { "WorkerDied" },
        format!("the call's worker process died ({e}); restarting the call"),
        oom,
    )
}

/// `{"positions": [...], "row": "<_id>"}` or a plain list of positions.
fn chunk_positions(s: &str) -> (Vec<Position>, Option<String>) {
    #[derive(serde::Deserialize)]
    struct Report {
        #[serde(default)]
        positions: Vec<Position>,
        #[serde(default)]
        row: Option<String>,
    }
    serde_json::from_str::<Report>(s)
        .map(|r| (r.positions, r.row))
        .unwrap_or_else(|_| (serde_json::from_str(s).unwrap_or_default(), None))
}

#[async_trait]
impl Variant for StreamOp {
    async fn prepare(&self, _ctx: &Ctx) -> Result<()> {
        if self.in_loop.is_some()
            && self.plan.by.is_none()
            && matches!(self.shape, Shape::Stream | Shape::Reduce)
        {
            let (mut calls, mut buckets) = (self.calls.lock().await, self.buckets.lock());
            self.spawn(&mut calls, self.bucket(&mut buckets, 0));
        }
        Ok(())
    }

    async fn done(&self) {
        if self.in_loop.is_some()
            && self.plan.by.is_none()
            && matches!(self.shape, Shape::Stream | Shape::Reduce)
        {
            let mut rx = self.shared.done.subscribe();
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            return;
        }
        std::future::pending::<()>().await
    }

    /// Stream/Reduce rows reach the logs through `take`.
    async fn misses(
        &self,
        _ctx: &Ctx,
        rows: &RecordBatch,
        keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        let kind = if self.shape == Shape::RowStream {
            UnitKind::Rows
        } else {
            UnitKind::Parent
        };
        let unit = |i: usize| Unit {
            rows: rows.slice(i, 1),
            keys: keys.get(i).copied().into_iter().collect(),
            kind,
        };
        match self.shape {
            Shape::Source | Shape::Value => Ok(vec![Self::stream_unit(0)?]),
            Shape::RowStream | Shape::ExpandStream => Ok((0..rows.num_rows()).map(unit).collect()),
            _ => Ok(Vec::new()),
        }
    }

    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        if unit.kind != UnitKind::Stream {
            return self.row_call(ctx, unit).await;
        }
        let (mut calls, mut buckets) = (self.calls.lock().await, self.buckets.lock());
        self.spawn(
            &mut calls,
            self.bucket(&mut buckets, Self::unit_bucket(&unit)),
        );
        Ok(Produced::empty())
    }

    // plan gap: the plan routes rows through `misses`, which does not know their input table; rows of
    // a stream input are routed here with its markers.
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        let params: Vec<String> = self
            .streams
            .iter()
            .filter(|s| s.table == input)
            .map(|s| s.param.clone())
            .collect();
        let rows = matches!(msg.kind, RowKind::Fresh | RowKind::Replayed);
        let marker = rows
            || matches!(
                msg.kind,
                RowKind::Deleted | RowKind::ParentEnded { .. } | RowKind::Settled(_)
            );
        match self.shape {
            _ if params.is_empty() => Ok(None),
            Shape::RowStream | Shape::ExpandStream => Ok(Some(Vec::new())),
            Shape::Stream | Shape::Reduce if marker => {
                let n = if rows { msg.batch.num_rows() as u64 } else { 0 };
                self.rows_in.fetch_add(n, Ordering::Relaxed);
                ctx.count(
                    &self.op.name,
                    Progress {
                        rows_in: n,
                        ..Default::default()
                    },
                );
                Ok(Some(self.route(msg, &params)?))
            }
            _ => Ok(None),
        }
    }

    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()> {
        // A call with no input rows still runs (an empty stream, a reduce over nothing).
        if matches!(self.shape, Shape::Stream | Shape::Reduce) && self.plan.by.is_none() {
            let (mut calls, mut buckets) = (self.calls.lock().await, self.buckets.lock());
            self.spawn(&mut calls, self.bucket(&mut buckets, 0));
        }
        for log in self.buckets.lock().values().flat_map(|b| b.logs.values()) {
            log.close()
        }
        let (mut ended, mut first) = (Vec::new(), None);
        let mut ticker =
            tokio::time::interval(ctx.config.commit_interval.max(Duration::from_millis(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut calls = self.calls.lock().await;
        loop {
            tokio::select! {
                r = calls.join_next() => match r {
                    Some(r) => match r.map_err(Error::worker).and_then(|r| r) {
                        Ok(e) => ended.push(e),
                        Err(e) => first = first.or(Some(e)),
                    },
                    None => break,
                },
                _ = ticker.tick() => out.tick(Instant::now()).await?,
            }
        }
        drop(calls);
        let args = match &self.node.kind {
            NodeKind::Call { args, .. } => args_text(ctx, args).await.ok(),
            _ => None,
        };
        let op_key = fg_graph::group_op_key(&self.op.op_key, self.plan.ranks.max(1)).to_hex();
        let produces_value = self.plan.by.is_none()
            && matches!(
                self.shape,
                Shape::Stream | Shape::Reduce | Shape::Value | Shape::Source
            );
        for e in &ended {
            let blob = if let (Some(v), CallStatus::Succeeded) = (&e.result, e.status) {
                Some(Self::put_value(ctx, v).await?)
            } else {
                None
            };
            match (produces_value, blob) {
                (true, Some(k)) => ctx.value_ready(&self.node.id, Ok(k)),
                (true, None) => ctx.value_ready(
                    &self.node.id,
                    Err(format!("the call of {} produced no value", self.node.id)),
                ),
                _ => {}
            }
            report_errors(
                ctx,
                &self.op.name,
                Some(&e.call_id),
                &e.error_rows,
                &e.errors,
            );
            report_call(
                ctx,
                CallEvent {
                    id: e.call_id.clone(),
                    job: ctx.job.clone(),
                    op: self.op.name.clone(),
                    op_key: op_key.clone(),
                    call_key: Some(e.key.to_hex()),
                    partition: self.plan.by.map_or(0, |n| e.bucket % n.max(1)),
                    worker: "default".into(),
                    attempt: 1,
                    started: e.started,
                    finished: Some(now_us()),
                    status: e.status.as_str().into(),
                    rows_in: e.rows_in,
                    rows_out: e.rows_out,
                    rows_cached: 0,
                    cursor: Some(e.cursor.to_json()),
                    gpu_seconds: e.gpu_seconds,
                    times: None,
                    args: args.clone(),
                },
            );
            ctx.publisher.call_end(self.call_record(ctx, e, blob));
            if e.status == CallStatus::Failed && first.is_none() {
                if let Some(msg) = &e.end_error {
                    first = Some(Error::Worker(msg.clone()));
                } else if let Some(x) = e.errors.last() {
                    first = Some(Error::Worker(format!(
                        "{}: {}: {}",
                        self.op.name, x.error_type, x.message
                    )));
                }
            }
        }
        let hit_buckets = self
            .buckets
            .lock()
            .values()
            .filter(|b| matches!(b.start, Start::Hit))
            .count() as u64;
        if hit_buckets > 0 {
            report_call(
                ctx,
                CallEvent {
                    id: new_call_id(),
                    job: ctx.job.clone(),
                    op: self.op.name.clone(),
                    op_key,
                    call_key: None,
                    partition: 0,
                    worker: String::new(),
                    attempt: 1,
                    started: now_us(),
                    finished: Some(now_us()),
                    status: "succeeded".into(),
                    rows_in: 0,
                    rows_out: 0,
                    rows_cached: hit_buckets,
                    cursor: None,
                    gpu_seconds: 0.0,
                    times: None,
                    args,
                },
            );
            ctx.count(
                &self.op.name,
                Progress {
                    cached: hit_buckets,
                    ..Default::default()
                },
            );
        }
        if let Some(l) = &self.in_loop {
            l.finished(&self.node.id, ended.iter().map(|e| e.rows_out).sum())
        }
        let hi = self.shared.next_pos.load(Ordering::SeqCst);
        if let (Some(t), Some((producer, range))) = (&self.table, &self.shared.producer)
            && hi > range.start
        {
            ctx.publisher.ranges(ProducerRange {
                table: t.clone(),
                producer: producer.clone(),
                lo: range.start,
                hi,
            });
        }
        self.out.take();
        first.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_of_is_below_by_buckets_and_stable() {
        let k = Key::of(b"row");
        assert!(bucket_of(&k) < BY_BUCKETS);
        assert_eq!(bucket_of(&k), bucket_of(&Key::of(b"row")));
    }

    #[test]
    fn chunk_positions_reads_both_forms() {
        let (p, row) =
            chunk_positions(r#"{"positions":[{"param":"rows","pass":0,"offset":3}],"row":"r1"}"#);
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].offset, 3);
        assert_eq!(row.as_deref(), Some("r1"));
        let (p, row) = chunk_positions(r#"[{"param":"rows","pass":1,"offset":2}]"#);
        assert_eq!(p[0].pass, 1);
        assert!(row.is_none());
    }

    #[test]
    fn consumed_takes_the_worker_offsets() {
        let cursor = CallCursor {
            streams: vec![StreamRead {
                param: "rows".into(),
                table: "t".into(),
                passes: vec![PassRead {
                    version: 1,
                    rows: 10,
                    complete: true,
                    order: ReadOrder::Table,
                }],
            }],
            skipped: vec![],
        };
        let c = consumed(
            cursor,
            &[Position {
                param: "rows".into(),
                pass: 0,
                offset: 7,
            }],
        );
        assert_eq!(c.streams[0].passes[0].rows, 7);
        assert!(!c.streams[0].passes[0].complete);
    }

    #[test]
    fn errors_name_their_cause() {
        assert_eq!(stall_error(Duration::from_secs(1)).error_type, "Stalled");
        assert!(rank_died(&Error::Worker("OutOfMemory".into())).out_of_memory);
    }
}
