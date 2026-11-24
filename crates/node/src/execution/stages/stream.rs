//! Streaming calls (design §3.5, §5): N→M and N→1 calls, value calls, and their partitions
//! (`by=`) and DDP groups. Each call of a call site ends in one of four ways:
//! - **hit**: a finished call with the same call key; its committed yields are replayed
//! - **continue**: with `resume=`, the previous call read each stream once to its end and
//!   its inputs only grew; it continues from its last yield
//! - **rewind**: as above, but a row it read changed; it continues from its last yield whose
//!   read positions are before that row, and later yields are replaced
//! - **new call**: anything else; its yields replace the old ones when it finishes
//!
//! Failures retry in place: with `resume=` from the last yield of the resume type, without
//! it from the start. A row the call fails at `retries` times is recorded and skipped.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, Int64Builder, ListBuilder, RecordBatch, StringBuilder, StructBuilder,
};
use arrow::datatypes::{DataType, Schema};
use arrow_ipc::reader::StreamReader;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_graph::streaming::{CallCursor, LiveLog, Position, YieldPoint, resume_point};
use fg_protocol::{
    ArgValue, BY_BUCKETS, CallPlan, CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec, Progress,
    group_op_key,
};
use fg_store::cache::hash_row_values;
use fg_store::sql::{Params, Snapshot};
use fg_store::system::CallEvent;
use fg_store::tables::{KEY_COLUMN, cursor_type};
use futures::TryStreamExt;
use tokio::task::JoinSet;

use super::feed::{CallFeed, Kept, Param, Pushed, Select, Source, bucket_of, digests, prefix};
use std::time::Instant;

use super::Waited;
use super::yields::{INDEX, Owner, Scope, rows_from_entries};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Sender};
use crate::execution::runtime::Ctx;
use crate::execution::util::{extract, quote, set_column, strings};
use crate::execution::worker::{StreamCall, StreamChunk, StreamFeed, StreamRequest, StreamStart};

mod call;

pub const CURSOR: &str = "__fg_cursor";

/// A stream argument: parameter, table, and the Column passed (if any).
#[derive(Clone)]
pub(crate) struct StreamArg {
    pub param: String,
    pub table: String,
    pub column: Option<(String, Vec<String>)>,
}

pub(crate) fn stream_args(node: &NodeSpec) -> Vec<StreamArg> {
    let NodeKind::Call { args, .. } = &node.kind else {
        return Vec::new();
    };
    args.iter()
        .filter_map(|a| match &a.value {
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
        })
        .collect()
}

/// Values of a node's `Value` arguments as one row (one column per parameter), waiting for
/// calls that run in this job.
pub(crate) async fn resolve_values(ctx: &Arc<Ctx>, node: &NodeSpec) -> Result<Option<RecordBatch>> {
    let NodeKind::Call { args, .. } = &node.kind else {
        return Ok(None);
    };
    let mut fields = Vec::new();
    let mut cols: Vec<ArrayRef> = Vec::new();
    for a in args {
        let ArgValue::Value { node: producer } = &a.value else {
            continue;
        };
        let batch = ctx.value(producer).await?;
        let f = batch.schema().field(0).clone().with_name(&a.param);
        fields.push(f);
        cols.push(batch.column(0).clone());
    }
    if cols.is_empty() {
        return Ok(None);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
        .map(Some)
        .map_err(Error::storage)
}

/// The stream parameters of a per-row op, read in full for each row (design §3.1): each
/// is read at one version, once its producer in this job has finished. Returns the feed
/// and the identity of each stream (part of every cell key).
pub(crate) async fn row_feed(
    ctx: &Arc<Ctx>,
    op: &str,
    args: &[fg_protocol::ArgSpec],
) -> Result<Option<(Arc<CallFeed>, Vec<Key>)>> {
    let mut params = Vec::new();
    let mut ids = Vec::new();
    for a in args {
        let ArgValue::Stream {
            table,
            column,
            fields,
        } = &a.value
        else {
            continue;
        };
        let version = match ctx.plan.fixed.get(table) {
            Some(v) => *v,
            None => {
                ctx.wait_done(table).await?;
                ctx.tables.latest_version(table).await?.unwrap_or(0)
            }
        };
        let mut h = Hasher::new("fg-stream");
        h.field(table.as_bytes()).field(&version.to_le_bytes());
        if let Some(c) = column {
            h.field(c.as_bytes()).field(fields.join(".").as_bytes());
        }
        if let Some(cap) = ctx.plan.cap(table) {
            h.field(b"limit").field(&cap.to_le_bytes());
        }
        ids.push(h.finish());
        params.push(Param {
            name: a.param.clone(),
            source: Source::Fixed {
                table: table.clone(),
                version,
            },
            column: column.clone().map(|c| (c, fields.clone())),
        });
    }
    if params.is_empty() {
        return Ok(None);
    }
    let feed =
        CallFeed::new(ctx.clone(), params, Select::All, None, HashSet::new()).fetching_blobs(op);
    Ok(Some((Arc::new(feed), ids)))
}

/// The Arrow IPC value of a call's return (`.result`).
pub(crate) fn decode_value(bytes: &[u8]) -> Result<RecordBatch> {
    let mut r = StreamReader::try_new(std::io::Cursor::new(bytes.to_vec()), None)
        .map_err(Error::storage)?;
    r.next()
        .ok_or_else(|| Error::Storage("empty value".into()))?
        .map_err(Error::storage)
}

/// Keys of one partition of a call site.
fn derive(key: Key, partition: u32, partitions: u32) -> Key {
    if partitions <= 1 {
        return key;
    }
    let mut h = Hasher::new("fg-partition");
    h.raw(&key.0)
        .field(&partition.to_le_bytes())
        .field(&partitions.to_le_bytes());
    h.finish()
}

/// Rows of a batch grouped by their `by=` bucket, in table order within each bucket.
fn split_by_bucket(batch: &RecordBatch, by: &str) -> Result<Vec<(u32, RecordBatch)>> {
    let (keys, _) = extract(batch, by, &[]);
    let mut groups: std::collections::BTreeMap<u32, Vec<u32>> = Default::default();
    for (i, h) in hash_row_values(&[keys], batch.num_rows())
        .into_iter()
        .enumerate()
    {
        groups.entry(bucket_of(&h)).or_default().push(i as u32);
    }
    groups
        .into_iter()
        .map(|(b, idx)| {
            let idx = arrow::array::UInt32Array::from(idx);
            let cols = batch
                .columns()
                .iter()
                .map(|c| arrow::compute::take(c, &idx, None))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(Error::storage)?;
            Ok((
                b,
                RecordBatch::try_new(batch.schema(), cols).map_err(Error::storage)?,
            ))
        })
        .collect()
}

/// How a partition whose output stands sends it on: at once, or, for a `by=` bucket with
/// earlier output, in the stage's one scan of the output (`Replays`).
enum Replay {
    Now,
    Shared(Decision),
}

impl Replay {
    async fn send(
        self,
        stage: &StreamStage,
        ctx: &Arc<Ctx>,
        p: u32,
        out: Option<&Sender>,
    ) -> Result<()> {
        match self {
            Replay::Now => stage.replay(ctx, &[p], out).await,
            Replay::Shared(d) => {
                d.0.stand.lock().unwrap().push(d.1);
                Ok(())
            }
        }
    }
}

/// The `by=` buckets with earlier output whose output stands: one scan of the output sends
/// theirs once every such bucket has decided.
struct Replays {
    undecided: tokio::sync::watch::Sender<usize>,
    stand: Mutex<Vec<u32>>,
}

/// A bucket's decision, counted when dropped: dropped unsent, the bucket runs its call.
struct Decision(Arc<Replays>, u32);

impl Drop for Decision {
    fn drop(&mut self) {
        self.0.undecided.send_modify(|n| *n -= 1);
    }
}

/// Where a call starts.
enum Start {
    Fresh,
    Resume {
        /// Yields up to this index are kept; later ones are replaced.
        keep_until: u64,
        value: Option<RecordBatch>,
        starts: Vec<StreamStart>,
        skipped: Vec<String>,
        /// Read positions the kept yields end at (for the final cursor of passes not read).
        continues: String,
    },
}

/// What a call continuing an earlier one does.
enum Continuation {
    Start(Start),
    /// It read every row it would read now, and there are no new ones: its output stands.
    /// The earlier call's cursor, at the versions read now.
    Unchanged(CallCursor),
}

/// How an attempt ended.
enum Attempt {
    Done {
        result: Option<RecordBatch>,
        positions: Vec<Position>,
        yields: u64,
    },
    Failed {
        positions: Vec<Position>,
        row: Option<String>,
        error: crate::execution::worker::RowError,
    },
    /// A live input row the call had read was edited: it starts again from the last yield
    /// of the `resume=` type before the edit, `(parameter, offset)` (design §3.5 rewind).
    Rewound { limits: Vec<(String, u64)> },
}

/// What an attempt waits for next.
enum Next {
    Chunk(StreamChunk, bool),
    End,
    /// A live input changed where this call read it: where to rewind to.
    Edited(Vec<(String, u64)>),
    Cancelled,
}

/// A live input changed under a running call: the `(parameter, offset)` it must rewind to,
/// for each input edited at or before what the call has read. Edits further on need none.
async fn rewind_limits(
    feed: &CallFeed,
    live: &mut [(String, Arc<LiveLog>, tokio::sync::watch::Receiver<u64>, u64)],
) -> Result<Vec<(String, u64)>> {
    let mut limits = Vec::new();
    for (param, log, rx, epoch) in live.iter_mut() {
        let Some(changed) = log.changed_since(*epoch) else {
            continue;
        };
        *epoch = *rx.borrow_and_update();
        let raw = changed.first;
        if raw < feed.raw_read(param) && feed.touches(&changed.rows) {
            limits.push((param.clone(), feed.selected_before(param, raw).await?));
        }
    }
    Ok(limits)
}

/// The last yield of the `resume=` type, kept to restart a failed attempt from it.
#[derive(Clone)]
struct ResumeState {
    index: u64,
    value: RecordBatch,
    positions: Vec<Position>,
}

#[derive(Clone)]
pub struct StreamStage {
    node: NodeSpec,
    op: OpSpec,
    plan: CallPlan,
    table: Option<String>,
    scope: Option<Scope>,
    streams: Vec<StreamArg>,
    resume_type: Option<String>,
    in_loop: bool,
    /// A `store=False` call read only through `t.of(T)` tables: those tables and their
    /// types. They hold its yields, so they serve its hits.
    projections: Vec<(String, String)>,
    slots: Arc<tokio::sync::Semaphore>,
    /// For a `by=` op: each bucket's rows of a stream table at a version, from one scan
    /// that every bucket's continue check shares (`None`: the version is gone).
    sums: Arc<tokio::sync::Mutex<SumsByVersion>>,
    /// Calls (`by=` buckets) that hit or whose rows did not change.
    hits: Arc<super::Hits>,
    /// `fg.calls.args`, set when the stage starts.
    call_args: Arc<fg_store::system::CallArgs>,
}

/// Per bucket: how many rows it has, and a hash over their digests in table order.
type BucketSums = HashMap<u32, (u64, Key)>;
type SumsByVersion = HashMap<(String, u64), Option<Arc<BucketSums>>>;

const SETUP_SLOTS: usize = 4;

impl StreamStage {
    pub fn new(ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<StreamStage> {
        let NodeKind::Call { op, .. } = &node.kind else {
            return Err(Error::Planning(format!("{} is not a call", node.id)));
        };
        let op = index.op(op)?.clone();
        let plan = ctx
            .plan
            .calls
            .get(&node.id)
            .cloned()
            .ok_or_else(|| Error::Planning(format!("{} has no call plan", node.id)))?;
        let resume_type = op.options.resume.as_ref().and_then(|r| {
            op.params
                .iter()
                .find(|p| &p.name == r)
                .and_then(|p| p.annotation.clone())
        });
        let table = index.table_of(&node.id).map(str::to_string);
        let projections = match &table {
            Some(t) if !op.options.store => projections(index, &node.id, t),
            _ => Vec::new(),
        };
        Ok(StreamStage {
            node: node.clone(),
            plan,
            table,
            scope: Scope::of(index, &node.id),
            streams: stream_args(node),
            resume_type,
            in_loop: ctx.plan.loop_of(&node.id).is_some(),
            projections,
            op,
            slots: Arc::new(tokio::sync::Semaphore::new(SETUP_SLOTS)),
            sums: Default::default(),
            hits: Default::default(),
            call_args: Arc::default(),
        })
    }

    fn stored(&self) -> bool {
        self.op.options.store && self.table.is_some()
    }

    fn sources(&self, ctx: &Ctx, logs: &HashMap<String, (Arc<LiveLog>, Kept)>) -> Vec<Param> {
        self.streams
            .iter()
            .map(|s| Param {
                name: s.param.clone(),
                source: match logs.get(&s.table) {
                    Some((log, kept)) => Source::Live {
                        table: s.table.clone(),
                        log: log.clone(),
                        kept: *kept,
                    },
                    None => Source::Fixed {
                        table: s.table.clone(),
                        version: ctx.plan.fixed.get(&s.table).copied().unwrap_or(0),
                    },
                },
                column: s.column.clone(),
            })
            .collect()
    }

    pub async fn run(
        mut self,
        ctx: Arc<Ctx>,
        logs: HashMap<String, (Arc<LiveLog>, Kept)>,
        out: Option<Sender>,
    ) -> Result<()> {
        let values = resolve_values(&ctx, &self.node).await?;
        if let NodeKind::Call { args, .. } = &self.node.kind {
            self.call_args = super::args_text(&ctx, args).await?;
        }
        let this = Arc::new(self);
        let first = match this.plan.by {
            None => {
                this.partition(&ctx, 0, &logs, values, out, None, true, Replay::Now)
                    .await
            }
            Some(_) => this.buckets(&ctx, &logs, values, out).await,
        }
        .err();
        this.hits.record(
            &ctx,
            &this.op.name,
            group_op_key(this.op.op_key, this.plan.ranks),
            Some(this.call_args.clone()),
        );
        if let Some(t) = &this.table {
            if ctx.has_sink(t) {
                ctx.sink(t).flush().await?;
            }
            if first.is_none() && this.stored() {
                super::yields::ensure_declared(&ctx, t, &this.op).await?;
            }
        }
        ctx.call_finished(&this.node.id, first.is_none());
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// A `by=` op: one call per bucket that has rows now or output from earlier runs. One
    /// reader reads the first stream's first pass once and hands each bucket its rows.
    async fn buckets(
        self: &Arc<Self>,
        ctx: &Arc<Ctx>,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        values: Option<RecordBatch>,
        out: Option<Sender>,
    ) -> Result<()> {
        let by = self.op.options.by.clone().expect("a by= op");
        let params = self.sources(ctx, logs);
        let first = params
            .first()
            .cloned()
            .ok_or_else(|| Error::Planning(format!("op {:?}: by= needs a stream", self.op.name)))?;
        if first.column.is_some() {
            return Err(Error::Planning(format!(
                "op {:?}: by= routes whole rows, so its stream takes a Table, not a Column",
                self.op.name
            )));
        }
        let mut set: JoinSet<Result<()>> = JoinSet::new();
        let mut senders: HashMap<u32, tokio::sync::mpsc::Sender<(u64, RecordBatch)>> =
            HashMap::new();
        let earlier: HashSet<u32> = self.output_buckets(ctx).await?.into_iter().collect();
        let replays = Arc::new(Replays {
            undecided: tokio::sync::watch::Sender::new(earlier.len()),
            stand: Mutex::default(),
        });
        {
            let (this, ctx, out, replays) =
                (self.clone(), ctx.clone(), out.clone(), replays.clone());
            set.spawn(async move {
                let mut undecided = replays.undecided.subscribe();
                undecided
                    .wait_for(|n| *n == 0)
                    .await
                    .map_err(Error::worker)?;
                let mut stand = std::mem::take(&mut *replays.stand.lock().unwrap());
                stand.sort_unstable();
                this.replay(&ctx, &stand, out.as_ref()).await
            });
        }
        let open = |b: u32, set: &mut JoinSet<Result<()>>| {
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let (this, ctx, logs, values, out) = (
                self.clone(),
                ctx.clone(),
                logs.clone(),
                values.clone(),
                out.clone(),
            );
            let had_output = earlier.contains(&b);
            let replay = match had_output {
                true => Replay::Shared(Decision(replays.clone(), b)),
                false => Replay::Now,
            };
            set.spawn(async move {
                this.partition(&ctx, b, &logs, values, out, Some(rx), had_output, replay)
                    .await
            });
            tx
        };
        // A bucket with earlier output runs even without rows: they may have been deleted.
        for &b in &earlier {
            senders.insert(b, open(b, &mut set));
        }
        let reader = CallFeed::new(
            ctx.clone(),
            vec![first.clone()],
            Select::All,
            None,
            HashSet::new(),
        );
        let mut offset = 0u64;
        // A live input can be rewritten under the reader (edits during the job): it goes on
        // after the last row it read, wherever that row is now.
        let live = match &first.source {
            Source::Live { log, .. } => Some(log.clone()),
            Source::Fixed { .. } => None,
        };
        let mut epochs = live.as_ref().map(|l| l.epochs());
        let mut last_pos: Option<Vec<u64>> = None;
        let read = async {
            loop {
                let next = reader.read(&first.name, 0, offset);
                let batch = match (epochs.as_mut(), &live) {
                    (Some(rx), Some(log)) => tokio::select! {
                        b = next => b?,
                        _ = rx.changed() => {
                            offset = match &last_pos {
                                Some(p) => log.rows_through(p)?,
                                None => 0,
                            };
                            continue;
                        }
                    },
                    _ => next.await?,
                };
                let Some(batch) = batch else { break };
                offset += batch.num_rows() as u64;
                if let Some(log) = &live {
                    last_pos = log.pos_at(offset - 1)?;
                }
                for (b, rows) in split_by_bucket(&batch, &by)? {
                    let tx = match senders.get(&b) {
                        Some(tx) => tx.clone(),
                        None => senders
                            .entry(b)
                            .or_insert_with(|| open(b, &mut set))
                            .clone(),
                    };
                    // A bucket whose call is a hit, or was replaced, does not read its rows.
                    let _ = tx.send((offset, rows)).await;
                }
                if let Some(r) = set.try_join_next() {
                    r.map_err(Error::worker)??;
                }
            }
            Ok::<_, Error>(())
        };
        let read = read.await;
        drop(senders);
        let mut first_err = read.err();
        while let Some(r) = set.join_next().await {
            if let Err(e) = r.map_err(Error::worker).and_then(|r| r)
                && first_err.is_none()
            {
                first_err = Some(e);
                set.abort_all();
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Buckets of a `by=` op's output table from earlier runs.
    async fn output_buckets(&self, ctx: &Ctx) -> Result<Vec<u32>> {
        let Some(t) = &self.table else {
            return Ok(Vec::new());
        };
        if !self.stored() || ctx.tables.latest(t).await?.is_none() {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT DISTINCT array_element(_pos, {}) AS b FROM \"{}\" WHERE {}",
            self.element(1),
            t.replace('"', "\"\""),
            Scope::filter(self.scope.as_ref(), "true")
        );
        let batches: Vec<RecordBatch> = ctx
            .sql
            .query(&sql, &Params::None, &own_rows(ctx))
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let mut out = Vec::new();
        for b in &batches {
            let col =
                arrow::compute::cast(b.column(0), &DataType::UInt64).map_err(Error::storage)?;
            out.extend(
                col.as_primitive::<arrow::datatypes::UInt64Type>()
                    .iter()
                    .flatten()
                    .map(|v| v as u32),
            );
        }
        Ok(out)
    }

    fn select(&self, partition: u32, rank: u32) -> Select {
        if self.plan.by.is_some() {
            Select::Bucket { index: partition }
        } else if self.plan.ranks > 1 {
            Select::Rank {
                rank,
                ranks: self.plan.ranks,
            }
        } else {
            Select::All
        }
    }

    /// The SQL index of `_pos` element `k` (1-based) of its yields: a writer's rows start
    /// with its rank.
    fn element(&self, k: usize) -> usize {
        k + usize::from(self.scope.is_some())
    }

    fn prefix_pos(&self, partition: u32) -> Vec<u64> {
        if self.plan.by.is_some() {
            vec![partition as u64]
        } else {
            Vec::new()
        }
    }

    /// `had_output`: the partition has yields from earlier runs.
    #[allow(clippy::too_many_arguments)]
    async fn partition(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        values: Option<RecordBatch>,
        out: Option<Sender>,
        pushed: Option<Pushed>,
        had_output: bool,
        replay: Replay,
    ) -> Result<()> {
        let parts = if self.plan.by.is_some() {
            BY_BUCKETS
        } else {
            1
        };
        let key = derive(self.plan.call_key, p, parts);
        let base = derive(self.plan.base, p, parts);
        let refresh = ctx.refresh(&self.op.name);
        let cacheable = !self.in_loop && !refresh;
        let slot = self.slot().await?;
        let found = match refresh {
            true => None,
            false => ctx.control.find_call(key).await?,
        };
        let hit = match &found {
            Some(prev) if cacheable && prev.status == CallStatus::Succeeded => {
                self.stored_or_value() || self.projected(ctx, p, &prev.id).await?
            }
            _ => false,
        };
        if hit && let Some(prev) = &found {
            replay.send(self, ctx, p, out.as_ref()).await?;
            self.hits.add(0, prev.rows_out, 1, Some(key));
            ctx.control.progress(
                &ctx.job_id,
                &self.op.name,
                Progress {
                    rows_in: prev.rows_out,
                    done: 0,
                    cached: prev.rows_out,
                    failed: 0,
                    ..Default::default()
                },
            );
            return Ok(());
        }
        let mut start = Start::Fresh;
        if cacheable
            && self.op.options.resume.is_some()
            && self.stored()
            && let Some(prev) = ctx.control.latest_call(base).await?
            && let Some(cursor) = prev.cursor.as_deref().and_then(CallCursor::from_json)
            && !cursor.streams.is_empty()
            && cursor.read_each_stream_once()
        {
            match self.continuation(ctx, p, logs, &cursor).await? {
                Continuation::Start(s) => start = s,
                // A `by=` bucket whose rows did not change while others did.
                Continuation::Unchanged(cursor) => {
                    replay.send(self, ctx, p, out.as_ref()).await?;
                    self.hits.add(0, prev.rows_out, 1, Some(key));
                    ctx.control
                        .record_call(CallRecord {
                            id: new_call_id(),
                            job_id: ctx.job_id.clone(),
                            call_key: key,
                            status: CallStatus::Succeeded,
                            cursor: Some(cursor.to_json()),
                            base: Some(base),
                            ..prev.clone()
                        })
                        .await?;
                    ctx.control.progress(
                        &ctx.job_id,
                        &self.op.name,
                        Progress {
                            rows_in: prev.rows_out,
                            done: 0,
                            cached: prev.rows_out,
                            failed: 0,
                            ..Default::default()
                        },
                    );
                    return Ok(());
                }
            }
        }
        // The same call was running when its node runtime went away (a re-lease): it goes
        // on from its last committed yield, as after a failed attempt (design §3.4, §5).
        // Inside a loop too: resuming is not a cache hit (§3.10).
        if matches!(start, Start::Fresh)
            && let Some(prev) = &found
            && prev.status == CallStatus::Running
            && let Some(r) = self.last_resume(ctx, p, &Start::Fresh).await?
        {
            start = resume_from(r, Vec::new());
        }
        drop((slot, replay));
        self.run_call(
            ctx, p, key, base, logs, values, start, out, pushed, had_output,
        )
        .await
    }

    /// One of `SETUP_SLOTS` buckets of this op that may look up or record its call at once
    /// (with the queries of its own output and of where to resume): thousands of `by=`
    /// buckets start and end together. Never held while a call reads its rows or waits for
    /// a commit.
    async fn slot(&self) -> Result<tokio::sync::SemaphorePermit<'_>> {
        self.slots.acquire().await.map_err(Error::worker)
    }

    fn stored_or_value(&self) -> bool {
        self.stored() || self.table.is_none()
    }

    /// Rows of this partition of the output table, in table order, as the query yields them.
    async fn partition_rows(
        &self,
        ctx: &Ctx,
        p: u32,
        columns: &str,
    ) -> Result<Option<datafusion::execution::SendableRecordBatchStream>> {
        match &self.table {
            Some(t) => self.rows_of(ctx, t, &[p], columns, "ORDER BY _pos").await,
            None => Ok(None),
        }
    }

    /// `SELECT columns FROM t` over the rows of partitions `parts`, then `tail`.
    async fn rows_of(
        &self,
        ctx: &Ctx,
        t: &str,
        parts: &[u32],
        columns: &str,
        tail: &str,
    ) -> Result<Option<datafusion::execution::SendableRecordBatchStream>> {
        if ctx.tables.latest(t).await?.is_none() {
            return Ok(None);
        }
        let filter = if self.plan.by.is_some() {
            let parts: Vec<String> = parts.iter().map(u32::to_string).collect();
            format!(
                "array_element(_pos, {}) IN ({})",
                self.element(1),
                parts.join(", ")
            )
        } else {
            "true".to_string()
        };
        let filter = format!(" WHERE {}", Scope::filter(self.scope.as_ref(), &filter));
        let sql = format!(
            "SELECT {columns} FROM \"{}\"{filter} {tail}",
            t.replace('"', "\"\"")
        );
        Ok(Some(
            ctx.sql.query(&sql, &Params::None, &own_rows(ctx)).await?,
        ))
    }

    /// Whether the `t.of(T)` tables of a `store=False` call hold this partition's yields of
    /// `call` and no others.
    async fn projected(&self, ctx: &Ctx, p: u32, call: &str) -> Result<bool> {
        if self.projections.is_empty() {
            return Ok(false);
        }
        let columns = format!(
            "count(*) AS n, count(CASE WHEN _call = {} THEN 1 END) AS own",
            quote(call)
        );
        let mut rows = 0;
        for (t, _) in &self.projections {
            let Some(stream) = self.rows_of(ctx, t, &[p], &columns, "").await? else {
                return Ok(false);
            };
            let b: Vec<RecordBatch> = stream.try_collect().await.map_err(Error::sql)?;
            let count = |c: &str| {
                b.first()
                    .and_then(|b| b.column_by_name(c))
                    .map(|a| a.as_primitive::<arrow::datatypes::Int64Type>().value(0))
                    .unwrap_or(0)
            };
            if count("n") != count("own") {
                return Ok(false);
            }
            rows += count("n");
        }
        Ok(rows > 0)
    }

    /// Send the stored output of partitions `parts` on, in table order.
    async fn replay(&self, ctx: &Arc<Ctx>, parts: &[u32], out: Option<&Sender>) -> Result<()> {
        let Some(out) = out else { return Ok(()) };
        if parts.is_empty() {
            return Ok(());
        }
        if !self.stored_or_value() {
            // The yields as the `t.of(T)` stages read them: each table's rows with its type.
            for (t, type_name) in &self.projections {
                let columns = format!(
                    "*, _pos, _job, _parent, _call, _cursor, {} AS \"type\"",
                    quote(type_name)
                );
                let Some(mut rows) = self
                    .rows_of(ctx, t, parts, &columns, "ORDER BY _pos")
                    .await?
                else {
                    continue;
                };
                while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
                    out.send(Msg::rows(b, false)).await?;
                }
            }
            return Ok(());
        }
        let Some(t) = &self.table else { return Ok(()) };
        let Some(mut rows) = self
            .rows_of(
                ctx,
                t,
                parts,
                "*, _pos, _job, _parent, _call, _cursor",
                "ORDER BY _pos",
            )
            .await?
        else {
            return Ok(());
        };
        while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
            out.send(Msg::rows(b, false)).await?;
        }
        Ok(())
    }

    /// The yields of this partition with their read positions.
    async fn yield_points(&self, ctx: &Ctx, p: u32) -> Result<Vec<YieldPoint>> {
        let mut out = Vec::new();
        let Some(mut rows) = self
            .partition_rows(ctx, p, "_pos, \"type\", _cursor")
            .await?
        else {
            return Ok(out);
        };
        while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
            let pos = crate::execution::util::positions(&b);
            let types = strings(&b, "type");
            let cursors = b.column_by_name("_cursor").cloned();
            for i in 0..b.num_rows() {
                out.push(YieldPoint {
                    index: pos[i].last().copied().unwrap_or(0),
                    is_resume_type: self.resume_type.is_some() && types[i] == self.resume_type,
                    positions: cursors
                        .as_ref()
                        .map(|c| self.own_positions(c, i))
                        .unwrap_or_default(),
                });
            }
        }
        Ok(out)
    }

    /// This call's read positions in one `_cursor` cell, without the entries that a
    /// `store=False` input's producer had read (`cursor_rows`).
    fn own_positions(&self, col: &ArrayRef, row: usize) -> Vec<Position> {
        cursor_entries(col, row)
            .into_iter()
            .filter(|(q, table, _)| {
                self.streams
                    .iter()
                    .any(|s| s.param == q.param && s.table == *table)
            })
            .map(|(q, _, _)| q)
            .collect()
    }

    /// The yielded value at `index` of this partition, as one row of its columns.
    async fn yield_value(&self, ctx: &Ctx, p: u32, index: u64) -> Result<Option<RecordBatch>> {
        let Some(t) = &self.table else {
            return Ok(None);
        };
        let mut cond = format!(
            "array_element(_pos, {}) = {index}",
            self.element(self.prefix_pos(p).len() + 1)
        );
        if self.plan.by.is_some() {
            cond.push_str(&format!(
                " AND array_element(_pos, {}) = {p}",
                self.element(1)
            ));
        }
        let cond = Scope::filter(self.scope.as_ref(), &cond);
        let sql = format!("SELECT * FROM \"{}\" WHERE {cond}", t.replace('"', "\"\""));
        let batches: Vec<RecordBatch> = ctx
            .sql
            .query(&sql, &Params::None, &own_rows(ctx))
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let Some(b) = batches.into_iter().find(|b| b.num_rows() > 0) else {
            return Ok(None);
        };
        let keep: Vec<usize> = (0..b.num_columns())
            .filter(|i| b.schema().field(*i).name() != "_id")
            .collect();
        Ok(Some(b.slice(0, 1).project(&keep).map_err(Error::storage)?))
    }

    /// Continue or rewind (design §3.5): compare what the previous call read with the
    /// inputs now, and pick the yield to resume from.
    async fn continuation(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        cursor: &CallCursor,
    ) -> Result<Continuation> {
        let fresh = Ok(Continuation::Start(Start::Fresh));
        let skipped: HashSet<String> = cursor.skipped.iter().cloned().collect();
        let current = self.sources(ctx, logs);
        let mut limits = Vec::new();
        let mut unchanged = cursor.clone();
        let mut same = self.plan.by.is_some();
        for (read, now_read) in cursor.streams.iter().zip(&mut unchanged.streams) {
            let Some(now) = current.iter().find(|c| c.name == read.param) else {
                return fresh;
            };
            // Offsets into rows as they arrived name other rows of the table: start over.
            if read.passes[0].order == fg_graph::streaming::ReadOrder::Arrival {
                limits.push((read.param.clone(), 0));
                same = false;
                continue;
            }
            if skipped.is_empty()
                && let Some(version) = self.same_bucket_rows(ctx, p, read, now).await
            {
                now_read.passes[0].version = version;
                continue;
            }
            let old = Param {
                name: read.param.clone(),
                source: Source::Fixed {
                    table: read.table.clone(),
                    version: read.passes[0].version,
                },
                column: now.column.clone(),
            };
            let rows = read.passes[0].rows;
            let select = self.select(p, 0);
            let by = self.op.options.by.clone();
            let before = prefix(
                &CallFeed::new(ctx.clone(), vec![old], select, by.clone(), skipped.clone()),
                &read.param,
                rows,
            )
            .await;
            let Ok(before) = before else {
                // The version it read is gone: start over.
                return fresh;
            };
            // A fixed version: one row more than it read, to see whether rows were added (a
            // live input waits for its rows).
            let fixed = matches!(now.source, Source::Fixed { .. });
            let after = prefix(
                &CallFeed::new(ctx.clone(), vec![now.clone()], select, by, skipped.clone()),
                &read.param,
                rows + fixed as u64,
            )
            .await?;
            let changed = before
                .iter()
                .zip(after.iter())
                .position(|(a, b)| a != b)
                .or((after.len() < before.len()).then_some(after.len()));
            if let Some(m) = changed {
                limits.push((read.param.clone(), m as u64));
            }
            match &now.source {
                Source::Fixed { version, .. } if after.len() == before.len() => {
                    now_read.passes[0].version = *version;
                }
                _ => same = false,
            }
        }
        if same && limits.is_empty() {
            return Ok(Continuation::Unchanged(unchanged));
        }
        let yields = self.yield_points(ctx, p).await?;
        let Some(point) = resume_point(&yields, &limits) else {
            return fresh;
        };
        Ok(Continuation::Start(
            self.resume_at(ctx, p, point, cursor.skipped.clone())
                .await?,
        ))
    }

    /// For a `by=` bucket: the version `now` reads, when the bucket's rows in it are the
    /// rows the previous call read, all of them and no more. `None` when they may differ:
    /// the exact comparison decides.
    async fn same_bucket_rows(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        read: &fg_graph::streaming::StreamRead,
        now: &Param,
    ) -> Option<u64> {
        let Source::Fixed { table, version } = &now.source else {
            return None;
        };
        if self.plan.by.is_none() || now.column.is_some() || *table != read.table {
            return None;
        }
        let before = self.bucket_sums(ctx, now, read.passes[0].version).await?;
        let after = self.bucket_sums(ctx, now, *version).await?;
        let old = before.get(&p).copied().unwrap_or((0, Key([0; 32])));
        (old.0 == read.passes[0].rows && after.get(&p).copied().unwrap_or((0, Key([0; 32]))) == old)
            .then_some(*version)
    }

    /// Every bucket's rows of `param`'s table at `version`, in one scan shared by the stage.
    async fn bucket_sums(
        &self,
        ctx: &Arc<Ctx>,
        param: &Param,
        version: u64,
    ) -> Option<Arc<BucketSums>> {
        let table = param.source.table().to_string();
        let mut sums = self.sums.lock().await;
        if let Some(s) = sums.get(&(table.clone(), version)) {
            return s.clone();
        }
        let by = self.op.options.by.as_deref()?;
        let feed = CallFeed::new(
            ctx.clone(),
            vec![Param {
                name: param.name.clone(),
                source: Source::Fixed {
                    table: table.clone(),
                    version,
                },
                column: None,
            }],
            Select::All,
            None,
            HashSet::new(),
        );
        let scan = async {
            let mut out = BucketSums::new();
            let mut offset = 0u64;
            while let Some(b) = feed.read(&param.name, 0, offset).await? {
                offset += b.num_rows() as u64;
                for (bucket, rows) in split_by_bucket(&b, by)? {
                    let (n, h) = out.entry(bucket).or_insert((0, Key([0; 32])));
                    for (id, digest) in digests(&rows) {
                        *h = Hasher::new("fg-bucket-rows")
                            .raw(&h.0)
                            .field(id.unwrap_or_default().as_bytes())
                            .raw(&digest.0)
                            .finish();
                        *n += 1;
                    }
                }
            }
            Ok::<_, Error>(out)
        };
        let s = scan.await.ok().map(Arc::new);
        sums.insert((table, version), s.clone());
        s
    }

    /// Start from yield `point`: its value and the read positions it was yielded at.
    async fn resume_at(
        &self,
        ctx: &Ctx,
        p: u32,
        point: &YieldPoint,
        skipped: Vec<String>,
    ) -> Result<Start> {
        let value = self.yield_value(ctx, p, point.index).await?;
        Ok(Start::Resume {
            keep_until: point.index,
            value,
            starts: point
                .positions
                .iter()
                .map(|q| StreamStart {
                    param: q.param.clone(),
                    pass: q.pass,
                    offset: q.offset,
                })
                .collect(),
            skipped,
            continues: serde_json::to_string(&point.positions).unwrap_or_default(),
        })
    }
}

/// The `_cursor` column of yields from the positions the worker sent with each. A position
/// in a `store=False` input is followed by the positions its producer had read at that row,
/// so every yield points at stored rows.
pub(crate) async fn cursor_rows(
    cursors: &[Option<String>],
    streams: &[StreamArg],
    feed: &CallFeed,
) -> ArrayRef {
    let mut positions = Vec::with_capacity(cursors.len());
    for c in cursors {
        let ps = c.as_deref().map(parse_positions).unwrap_or_default();
        let mut with_versions = Vec::new();
        let mut upstream = Vec::new();
        for q in ps {
            let v = feed.pass_version(&q.param, q.pass).await;
            let table = streams
                .iter()
                .find(|s| s.param == q.param)
                .map(|s| s.table.clone())
                .unwrap_or_default();
            upstream.extend(feed.upstream(&q.param, q.offset).await);
            with_versions.push((q, table, v));
        }
        with_versions.extend(upstream);
        positions.push(with_versions);
    }
    cursor_array(&positions)
}

/// Start again from a committed yield of the resume type and the read positions it carries.
/// How the stage reads its own output table: with the job's recipes, so that thousands of
/// `by=` buckets do not each read the catalog's.
/// The `t.of(T)` tables and types of `node`'s yields table `yields`, when those are its only
/// readers (none if another node reads it).
fn projections(index: &GraphIndex<'_>, node: &str, yields: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for n in index.spec.nodes.iter().filter(|n| n.id != node) {
        if !index.inputs(n).iter().any(|i| i.table == yields) {
            continue;
        }
        match (&n.kind, index.table_of(&n.id)) {
            (NodeKind::Of { type_name, .. }, Some(t)) => {
                out.push((t.to_string(), type_name.clone()))
            }
            _ => return Vec::new(),
        }
    }
    out
}

fn own_rows(ctx: &Ctx) -> Snapshot {
    Snapshot {
        recipes: Some(ctx.plan.recipes.clone().into_iter().collect()),
        ..Snapshot::default()
    }
}

fn resume_from(r: ResumeState, skipped: Vec<String>) -> Start {
    Start::Resume {
        keep_until: r.index,
        value: Some(r.value),
        starts: r
            .positions
            .iter()
            .map(|q| StreamStart {
                param: q.param.clone(),
                pass: q.pass,
                offset: q.offset,
            })
            .collect(),
        skipped,
        continues: serde_json::to_string(&r.positions).unwrap_or_default(),
    }
}

/// The failure of a DDP rank whose process went away (killed, crashed).
fn process_died(e: &Error) -> crate::execution::worker::RowError {
    let oom = e.to_string().contains("OutOfMemory");
    crate::execution::worker::RowError {
        row: 0,
        attempt: 1,
        error_type: if oom { "OutOfMemory" } else { "WorkerDied" }.into(),
        message: format!("the call's worker process died ({e})"),
        traceback: String::new(),
        out_of_memory: oom,
    }
}

fn rank_died(e: &Error) -> StreamChunk {
    StreamChunk {
        chunk: crate::execution::worker::YieldChunk {
            rows: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
            errors: vec![crate::execution::worker::RowError {
                row: 0,
                attempt: 1,
                error_type: "WorkerDied".into(),
                message: format!("a rank of the DDP group died ({e}); restarting the group"),
                traceback: String::new(),
                out_of_memory: false,
            }],
            logs: vec![],
        },
        positions: None,
    }
}

fn stall_error(t: std::time::Duration) -> crate::execution::worker::RowError {
    crate::execution::worker::RowError {
        row: 0,
        attempt: 1,
        error_type: "Stalled".into(),
        message: format!("the DDP group made no progress for {t:?}; restarting the group"),
        traceback: String::new(),
        out_of_memory: false,
    }
}

/// Read positions sent by the worker: `{"positions": [...], "row": "<_id>"}` or a list.
fn parse_positions(s: &str) -> Vec<Position> {
    #[derive(serde::Deserialize)]
    struct Report {
        positions: Vec<Position>,
    }
    serde_json::from_str::<Report>(s)
        .map(|r| r.positions)
        .or_else(|_| serde_json::from_str::<Vec<Position>>(s))
        .unwrap_or_default()
}

/// The `_id` of the stream row a failed function was processing.
fn failed_row(s: &str) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Report {
        row: Option<String>,
    }
    serde_json::from_str::<Report>(s).ok().and_then(|r| r.row)
}

/// One entry of a `_cursor` cell: the position, its table and the version read.
pub(crate) type CursorEntry = (Position, String, u64);

fn cursor_array(rows: &[Vec<CursorEntry>]) -> ArrayRef {
    let DataType::List(item) = cursor_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = item.data_type().clone() else {
        unreachable!()
    };
    let mut b = ListBuilder::new(StructBuilder::from_fields(fields.clone(), 0)).with_field(item);
    for row in rows {
        for (q, table, version) in row {
            let s = b.values();
            s.field_builder::<StringBuilder>(0)
                .unwrap()
                .append_value(&q.param);
            s.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value(table);
            s.field_builder::<Int64Builder>(2)
                .unwrap()
                .append_value(*version as i64);
            s.field_builder::<Int64Builder>(3)
                .unwrap()
                .append_value(q.pass as i64);
            s.field_builder::<Int64Builder>(4)
                .unwrap()
                .append_value(q.offset as i64);
            s.append(true);
        }
        b.append(true);
    }
    Arc::new(b.finish())
}

/// The entries of one `_cursor` cell.
pub(crate) fn cursor_entries(col: &ArrayRef, row: usize) -> Vec<CursorEntry> {
    let Some(list) = col.as_list_opt::<i32>() else {
        return Vec::new();
    };
    if list.is_null(row) {
        return Vec::new();
    }
    let items = list.value(row);
    let s = items.as_struct();
    let param = s.column(0).as_string::<i32>();
    let table = s.column(1).as_string::<i32>();
    let version = s.column(2).as_primitive::<arrow::datatypes::Int64Type>();
    let pass = s.column(3).as_primitive::<arrow::datatypes::Int64Type>();
    let offset = s.column(4).as_primitive::<arrow::datatypes::Int64Type>();
    (0..s.len())
        .map(|i| {
            let q = Position {
                param: param.value(i).to_string(),
                pass: pass.value(i) as u64,
                offset: offset.value(i) as u64,
            };
            (q, table.value(i).to_string(), version.value(i) as u64)
        })
        .collect()
}
