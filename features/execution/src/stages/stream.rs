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
use fg_cache::hash_row_values;
use fg_core::{Error, Hasher, Key, Result, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{
    ArgValue, BY_BUCKETS, CallPlan, CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec, Progress,
    group_op_key,
};
use fg_sql::{Params, Snapshot};
use fg_streaming::{CallCursor, LiveLog, Position, YieldPoint, resume_point};
use fg_system::CallEvent;
use fg_tables::{KEY_COLUMN, cursor_type};
use futures::TryStreamExt;
use tokio::task::JoinSet;

use super::feed::{CallFeed, Kept, Param, Pushed, Select, Source, bucket_of, digests, prefix};
use std::time::Instant;

use super::Waited;
use super::yields::{INDEX, Owner, Scope, rows_from_entries};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::commit::Write;
use crate::edge::{Msg, Sender};
use crate::runtime::Ctx;
use crate::util::{extract, quote, set_column, strings};
use crate::worker::{StreamCall, StreamChunk, StreamFeed, StreamRequest, StreamStart};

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
        error: crate::worker::RowError,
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
    call_args: Arc<fg_system::CallArgs>,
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
            let pos = crate::util::positions(&b);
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
            if read.passes[0].order == fg_streaming::ReadOrder::Arrival {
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
        read: &fg_streaming::StreamRead,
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

    #[allow(clippy::too_many_arguments)]
    async fn run_call(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        key: Key,
        base: Key,
        logs: &HashMap<String, (Arc<LiveLog>, Kept)>,
        values: Option<RecordBatch>,
        mut start: Start,
        out: Option<Sender>,
        mut pushed: Option<Pushed>,
        had_output: bool,
    ) -> Result<()> {
        let retries = self.op.options.retries;
        let mut skipped: HashSet<String> = match &start {
            Start::Resume { skipped, .. } => skipped.iter().cloned().collect(),
            Start::Fresh => HashSet::new(),
        };
        let mut fails: HashMap<Option<String>, u32> = HashMap::new();
        // Read positions where the call's process was last killed by its memory limit.
        let mut oom_at: Option<Vec<Position>> = None;
        let mut run_calls: Vec<String>;
        let mut attempt = 0u32;
        // Readers in this job saw the yields a failed attempt or an in-job rewind leaves
        // behind; they get deletes.
        let mut replaced = false;
        loop {
            attempt += 1;
            ctx.check_cancelled()?;
            let call_id = new_call_id();
            // Only this attempt's yields survive past the resume point.
            run_calls = vec![call_id.clone()];
            let keep_until = match &start {
                Start::Resume { keep_until, .. } => Some(*keep_until),
                Start::Fresh => None,
            };
            // A bucket without earlier output has nothing to replace in its first attempt.
            let earlier = had_output || replaced;
            if self.stored() && earlier {
                let readers = out.as_ref().filter(|_| replaced);
                self.drop_after(ctx, p, keep_until, &run_calls, readers)
                    .await?;
                // Readers in this job get the yields a resumed call keeps, then its own.
                if keep_until.is_some() && !replaced {
                    self.replay(ctx, &[p], out.as_ref()).await?;
                }
            }
            let record = |status, rows_out, result_blob: Option<String>, cursor: Option<String>| {
                CallRecord {
                    id: call_id.clone(),
                    job_id: ctx.job_id.clone(),
                    op: self.op.name.clone(),
                    call_key: key,
                    table: self.table.clone(),
                    status,
                    rows_out,
                    result_blob,
                    cursor,
                    base: Some(base),
                }
            };
            let slot = self.slot().await?;
            ctx.control
                .record_call(record(CallStatus::Running, 0, None, None))
                .await?;
            drop(slot);
            let started = fg_catalog_now();
            let feed_params = self.sources(ctx, logs);
            let feeds: Vec<Arc<CallFeed>> = (0..self.plan.ranks.max(1))
                .map(|r| {
                    let mut feed = CallFeed::new(
                        ctx.clone(),
                        feed_params.clone(),
                        self.select(p, r),
                        self.op.options.by.clone(),
                        skipped.clone(),
                    )
                    .fetching_blobs(&self.op.name);
                    // Only a first attempt reads the shared reader's rows; a retry reads its
                    // bucket again from the start.
                    if let Some(rows) = pushed.take() {
                        feed = feed.pushed(rows);
                    }
                    Arc::new(feed)
                })
                .collect();
            let outcome = self
                .attempt(
                    ctx,
                    p,
                    attempt,
                    &call_id,
                    fg_protocol::seed(&key),
                    &feeds,
                    values.clone(),
                    &start,
                    out.as_ref(),
                )
                .await?;
            match outcome {
                Attempt::Done {
                    result,
                    positions,
                    yields,
                } => {
                    let result_blob = match &result {
                        Some(b) => Some(ctx.put_result(b).await?),
                        None => None,
                    };
                    let cursor = CallCursor {
                        streams: feeds[0].reads(&positions).await?,
                        skipped: skipped.iter().cloned().collect(),
                    };
                    if let Some(t) = &self.table
                        && self.stored()
                    {
                        let sink = ctx.sink(t);
                        sink.flush().await?;
                        if earlier {
                            self.drop_after(ctx, p, keep_until, &run_calls, None)
                                .await?;
                            sink.flush().await?;
                        }
                    }
                    // `FOR VERSION AS OF '<call id>'`: the rows this call read.
                    for s in &cursor.streams {
                        if let Some(last) = s.passes.first()
                            && last.version > 0
                        {
                            ctx.tables.tag(&s.table, &call_id, last.version).await?;
                        }
                    }
                    let cursor_json = cursor.to_json();
                    let slot = self.slot().await?;
                    ctx.control
                        .record_call(record(
                            CallStatus::Succeeded,
                            yields,
                            result_blob,
                            Some(cursor_json.clone()),
                        ))
                        .await?;
                    drop(slot);
                    let rows_in: u64 = cursor
                        .streams
                        .iter()
                        .flat_map(|s| s.passes.iter().map(|p| p.rows))
                        .sum();
                    ctx.system.call(CallEvent {
                        id: call_id.clone(),
                        job: ctx.job_id.clone(),
                        op: self.op.name.clone(),
                        op_key: group_op_key(self.op.op_key, self.plan.ranks).to_hex(),
                        call_key: Some(key.to_hex()),
                        partition: p,
                        worker: "default".into(),
                        attempt,
                        started,
                        finished: Some(fg_catalog_now()),
                        status: "succeeded".into(),
                        rows_in,
                        rows_out: yields,
                        rows_cached: 0,
                        cursor: Some(cursor_json),
                        gpu_seconds: 0.0,
                        times: None,
                        args: Some(self.call_args.clone()),
                    });
                    ctx.control.progress(
                        &ctx.job_id,
                        &self.op.name,
                        Progress {
                            rows_in: yields,
                            done: yields,
                            cached: 0,
                            failed: 0,
                            ..Default::default()
                        },
                    );
                    return Ok(());
                }
                Attempt::Failed {
                    positions,
                    row,
                    error,
                } => {
                    replaced = true;
                    let n = fails.entry(row.clone()).or_default();
                    *n += 1;
                    let tries = *n;
                    // `fg.errors` has the row (or call) once, when its attempts are spent.
                    let report = || {
                        report_errors(
                            ctx,
                            &self.op.name,
                            Some(&call_id),
                            std::slice::from_ref(&row),
                            &[crate::worker::RowError {
                                row: 0,
                                attempt: tries,
                                ..error.clone()
                            }],
                        )
                    };
                    let slot = self.slot().await?;
                    ctx.control
                        .record_call(record(
                            CallStatus::Failed,
                            0,
                            None,
                            Some(serde_json::to_string(&positions).unwrap_or_default()),
                        ))
                        .await?;
                    drop(slot);
                    ctx.system.call(CallEvent {
                        id: call_id.clone(),
                        job: ctx.job_id.clone(),
                        op: self.op.name.clone(),
                        op_key: group_op_key(self.op.op_key, self.plan.ranks).to_hex(),
                        call_key: Some(key.to_hex()),
                        partition: p,
                        worker: "default".into(),
                        attempt,
                        started,
                        finished: Some(fg_catalog_now()),
                        status: "failed".into(),
                        rows_in: 0,
                        rows_out: 0,
                        rows_cached: 0,
                        cursor: None,
                        gpu_seconds: 0.0,
                        times: None,
                        args: Some(self.call_args.clone()),
                    });
                    if error.out_of_memory && row.is_none() {
                        if oom_at.as_ref() == Some(&positions) {
                            report();
                            ctx.system.flush().await?;
                            return Err(Error::Worker(format!(
                                "{}: OutOfMemory: call {call_id} was killed by its memory limit \
                                 twice at the same read positions: {}",
                                self.op.name, error.message
                            )));
                        }
                        oom_at = Some(positions.clone());
                    }
                    // A row that keeps failing is skipped (design §3.5); a call that keeps
                    // failing fails the job.
                    let spent = tries >= retries;
                    if spent || attempt > 64 {
                        report();
                    }
                    if let Some(id) = row.as_ref().filter(|_| spent) {
                        skipped.insert(id.clone());
                        ctx.control.progress(
                            &ctx.job_id,
                            &self.op.name,
                            Progress {
                                failed: 1,
                                ..Default::default()
                            },
                        );
                    }
                    if (spent && row.is_none()) || attempt > 64 {
                        ctx.system.flush().await?;
                        return Err(Error::Worker(format!(
                            "{}: {}: {}",
                            self.op.name, error.error_type, error.message
                        )));
                    }
                    start = match self.last_resume(ctx, p, &start).await? {
                        Some(r) => resume_from(r, skipped.iter().cloned().collect()),
                        None => Start::Fresh,
                    };
                }
                Attempt::Rewound { limits } => {
                    replaced = true;
                    if let Some(t) = &self.table {
                        ctx.sink(t).flush().await?;
                    }
                    let yields = self.yield_points(ctx, p).await?;
                    start = match resume_point(&yields, &limits) {
                        Some(point) => {
                            self.resume_at(ctx, p, point, skipped.iter().cloned().collect())
                                .await?
                        }
                        None => Start::Fresh,
                    };
                }
            }
        }
    }

    /// With `resume=`, the newest yield of the resume type committed so far (by this run's
    /// calls or kept from the call it continues).
    async fn last_resume(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        start: &Start,
    ) -> Result<Option<ResumeState>> {
        if self.op.options.resume.is_none() || !self.stored() {
            return Ok(None);
        }
        if let Some(t) = &self.table {
            ctx.sink(t).flush().await?;
        }
        let yields = self.yield_points(ctx, p).await?;
        let Some(point) = resume_point(&yields, &[]) else {
            return Ok(match start {
                Start::Resume {
                    keep_until,
                    value: Some(v),
                    continues,
                    ..
                } => Some(ResumeState {
                    index: *keep_until,
                    value: v.clone(),
                    positions: serde_json::from_str(continues).unwrap_or_default(),
                }),
                _ => None,
            });
        };
        let Some(value) = self.yield_value(ctx, p, point.index).await? else {
            return Ok(None);
        };
        Ok(Some(ResumeState {
            index: point.index,
            value,
            positions: point.positions.clone(),
        }))
    }

    /// Delete yields of this partition that the current run replaces: those after
    /// `keep_until`, except the ones this run's calls wrote.
    async fn drop_after(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        keep_until: Option<u64>,
        run_calls: &[String],
        out: Option<&Sender>,
    ) -> Result<()> {
        let Some(t) = &self.table else { return Ok(()) };
        let sink = ctx.sink(t);
        sink.flush().await?;
        if ctx.tables.latest(t).await?.is_none() {
            return Ok(());
        }
        let mut conds = Vec::new();
        if self.plan.by.is_some() {
            conds.push(format!("array_element(_pos, {}) = {p}", self.element(1)));
        }
        if let Some(k) = keep_until {
            let depth = self.element(self.prefix_pos(p).len() + 1);
            conds.push(format!("array_element(_pos, {depth}) > {k}"));
        }
        if let Some(w) = &self.scope {
            conds.push(w.only());
        }
        let calls: Vec<String> = run_calls.iter().map(|c| quote(c)).collect();
        conds.push(format!(
            "(_call IS NULL OR _call NOT IN ({}))",
            calls.join(",")
        ));
        // Readers get the rows that go, in full.
        let columns = match out {
            Some(_) => "*, _pos, _job, _parent, _call, _cursor",
            None => "_id",
        };
        let sql = format!(
            "SELECT {columns} FROM \"{}\" WHERE {}",
            t.replace('"', "\"\""),
            conds.join(" AND ")
        );
        let slot = self.slot().await?;
        let mut rows = ctx.sql.query(&sql, &Params::None, &own_rows(ctx)).await?;
        let mut gone = Vec::new();
        while let Some(b) = rows.try_next().await.map_err(Error::sql)? {
            gone.extend(
                strings(&b, "_id")
                    .into_iter()
                    .flatten()
                    .map(|id| quote(&id)),
            );
            if let Some(o) = out
                && b.num_rows() > 0
            {
                o.send(Msg::deleted_rows(b)).await?;
            }
        }
        drop(slot);
        for chunk in gone.chunks(1000) {
            sink.write(Write::Delete(format!("_id IN ({})", chunk.join(","))))
                .await?;
        }
        sink.flush().await
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt(
        &self,
        ctx: &Arc<Ctx>,
        p: u32,
        attempt: u32,
        call_id: &str,
        seed: u64,
        feeds: &[Arc<CallFeed>],
        values: Option<RecordBatch>,
        start: &Start,
        out: Option<&Sender>,
    ) -> Result<Attempt> {
        let (resume, starts, mut next_index) = match start {
            Start::Fresh => (None, Vec::new(), 0),
            Start::Resume {
                keep_until,
                value,
                starts,
                ..
            } => (value.clone(), starts.clone(), keep_until + 1),
        };
        let mut calls: Vec<Box<dyn StreamCall>> = Vec::new();
        for (rank, feed) in feeds.iter().enumerate() {
            let started = ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: ctx.job_id.clone(),
                    node: self.node.id.clone(),
                    op: self.op.name.clone(),
                    call_id: call_id.to_string(),
                    seed,
                    row: None,
                    values: values.clone(),
                    resume: resume.clone(),
                    starts: starts.clone(),
                    feed: feed.clone(),
                    rank: rank as u32,
                    ranks: feeds.len() as u32,
                    // A retried bucket moves on to the next process, with its own state.
                    partition: self.plan.by.map_or(0, |n| (p + attempt - 1) % n.max(1)),
                })
                .await;
            let call = match started {
                // A rank's process is not back yet: this attempt of the group fails.
                Err(e) if feeds.len() > 1 && !matches!(e, Error::Cancelled) => {
                    for mut c in calls {
                        c.abort().await;
                    }
                    return Ok(Attempt::Failed {
                        positions: Vec::new(),
                        row: None,
                        error: rank_died(&e).chunk.errors.remove(0),
                    });
                }
                r => r?,
            };
            calls.push(call);
        }
        let mut lead = calls.remove(0);
        // Other ranks run alongside; their yields are not the call's (rank 0's are).
        let (fail_tx, mut fail_rx) = tokio::sync::mpsc::channel::<StreamChunk>(1);
        let (abort_tx, abort_rx) = tokio::sync::watch::channel(false);
        let mut others = JoinSet::new();
        for mut c in calls {
            let fail_tx = fail_tx.clone();
            let mut abort = abort_rx.clone();
            // Each rank's call comes back when it ends or the attempt is over, so the attempt
            // decides how all of them stop.
            others.spawn(async move {
                loop {
                    tokio::select! {
                        r = c.next() => match r {
                            Ok(Some(chunk)) if !chunk.chunk.errors.is_empty() => {
                                let _ = fail_tx.send(chunk).await;
                                break;
                            }
                            Ok(Some(_)) => {}
                            Ok(None) => break,
                            Err(e) => {
                                let _ = fail_tx.send(rank_died(&e)).await;
                                break;
                            }
                        },
                        Ok(()) = abort.changed() => break,
                    }
                }
                c
            });
        }
        drop(fail_tx);
        let mut positions: Vec<Position> = Vec::new();
        let prefix_pos = self.prefix_pos(p);
        let timeout = self
            .op
            .options
            .timeout
            .map(std::time::Duration::from_secs_f64);
        // Edits of live inputs the call reads: (parameter, log, epoch when it started).
        let mut live: Vec<(String, Arc<LiveLog>, tokio::sync::watch::Receiver<u64>, u64)> = feeds
            [0]
        .live_logs()
        .into_iter()
        .map(|(param, log)| {
            let rx = log.epochs();
            let epoch = *rx.borrow();
            (param, log, rx, epoch)
        })
        .collect();
        let outcome = loop {
            ctx.check_cancelled()?;
            // Resolves only on an edit this call must rewind for: any other edit leaves the
            // pending `next` running (a dropped `next` would leave the generator mid-step).
            let edited = async {
                if live.is_empty() {
                    return std::future::pending().await;
                }
                loop {
                    let changes = live.iter_mut().map(|(_, _, rx, _)| Box::pin(rx.changed()));
                    let _ = futures::future::select_all(changes).await;
                    let limits = rewind_limits(&feeds[0], &mut live).await?;
                    if !limits.is_empty() {
                        return Ok::<_, Error>(limits);
                    }
                }
            };
            // A cancel stops the call wherever it is: blocked in user code with nothing to
            // yield, or mid-step on the rows it read.
            let next = async {
                tokio::select! {
                    c = lead.next() => c.map(|c| match c {
                        Some(c) => Next::Chunk(c, true),
                        None => Next::End,
                    }),
                    Some(c) = fail_rx.recv() => Ok(Next::Chunk(c, false)),
                    r = edited => r.map(Next::Edited),
                    _ = ctx.cancelled() => Ok(Next::Cancelled),
                }
            };
            let next = match (timeout, feeds.len() > 1) {
                (Some(t), true) => match tokio::time::timeout(t, next).await {
                    Ok(r) => r,
                    // The group stopped making progress: restart it from its last yield.
                    Err(_) => {
                        break Attempt::Failed {
                            positions: positions.clone(),
                            row: None,
                            error: stall_error(t),
                        };
                    }
                },
                _ => next.await,
            };
            let next = match next {
                // A rank's process died: the group restarts from its last yield.
                Err(e) if feeds.len() > 1 && !matches!(e, Error::Cancelled) => {
                    break Attempt::Failed {
                        positions: positions.clone(),
                        row: None,
                        error: rank_died(&e).chunk.errors.remove(0),
                    };
                }
                // The call's process died: a failed attempt, resumed like any other (§3.5).
                Err(e @ (Error::Protocol(_) | Error::Worker(_))) => {
                    break Attempt::Failed {
                        positions: positions.clone(),
                        row: None,
                        error: process_died(&e),
                    };
                }
                r => r,
            };
            let (chunk, is_lead) = match next? {
                Next::Chunk(c, lead) => (c, lead),
                Next::End => {
                    let result = lead.result().await?;
                    break Attempt::Done {
                        result,
                        positions,
                        yields: next_index,
                    };
                }
                Next::Edited(limits) => break Attempt::Rewound { limits },
                Next::Cancelled => {
                    let _ = abort_tx.send(true);
                    lead.abort().await;
                    while let Some(c) = others.join_next().await {
                        if let Ok(mut c) = c {
                            c.abort().await;
                        }
                    }
                    return Err(Error::Cancelled);
                }
            };
            if let Some(ps) = &chunk.positions
                && is_lead
            {
                positions = parse_positions(ps);
            }
            report_logs(ctx, &self.op.name, "default", &chunk.chunk.logs);
            if let Some(e) = chunk.chunk.errors.first() {
                let row = chunk.positions.as_deref().and_then(failed_row);
                break Attempt::Failed {
                    positions: positions.clone(),
                    row,
                    error: e.clone(),
                };
            }
            let rows = chunk.chunk.rows;
            if rows.num_rows() == 0 || rows.column_by_name(INDEX).is_none() {
                continue;
            }
            let batch = self
                .yield_rows(ctx, &rows, call_id, &prefix_pos, next_index, &feeds[0])
                .await?;
            next_index += batch.num_rows() as u64;
            if let Some(t) = &self.table
                && self.stored()
            {
                ctx.sink(t).write(Write::Upsert(batch.clone())).await?;
            }
            if let Some(o) = out {
                let sending = Instant::now();
                o.send(Msg::rows(batch, true)).await?;
                Waited::Blocked(sending.elapsed()).report(ctx, [&self.op.name]);
            }
        };
        if feeds.len() > 1 && matches!(outcome, Attempt::Failed { .. } | Attempt::Rewound { .. }) {
            // Every rank's process ends, so the next attempt starts the whole group fresh.
            let _ = abort_tx.send(true);
            lead.abort().await;
            while let Some(c) = others.join_next().await {
                if let Ok(mut c) = c {
                    c.abort().await;
                }
            }
        } else if matches!(outcome, Attempt::Rewound { .. }) {
            // The call may be blocked reading the live input: its reads end, then it closes.
            feeds[0].cancel();
            lead.close().await;
            others.abort_all();
        } else {
            if matches!(outcome, Attempt::Failed { .. }) || feeds.len() > 1 {
                lead.close().await;
            }
            others.abort_all();
        }
        Ok(outcome)
    }

    /// Table rows of yielded records: `_id` from the key field or `<call>:<index>`, `_pos`
    /// = [partition,] index, `_call`, and `_cursor` from the positions at each yield.
    async fn yield_rows(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
        call_id: &str,
        prefix_pos: &[u64],
        start_index: u64,
        feed: &CallFeed,
    ) -> Result<RecordBatch> {
        let n = rows.num_rows();
        let index: ArrayRef = Arc::new(arrow::array::UInt32Array::from(
            (0..n)
                .map(|i| (start_index + i as u64) as u32)
                .collect::<Vec<_>>(),
        ));
        let rows = set_column(rows, INDEX, index, Default::default())?;
        let cursors = strings(&rows, CURSOR);
        let keep: Vec<usize> = (0..rows.num_columns())
            .filter(|i| rows.schema().field(*i).name() != CURSOR)
            .collect();
        let rows = rows.project(&keep).map_err(Error::storage)?;
        let owners: Vec<Owner<'_>> = (0..n)
            .map(|_| Owner {
                id: call_id,
                pos: prefix_pos,
                key: None,
                is_parent: false,
            })
            .collect();
        let batch = rows_from_entries(
            &rows,
            &owners,
            self.table.as_deref().unwrap_or(&self.op.name),
            &ctx.job_id,
            Some(call_id),
            self.scope.as_ref(),
        )?;
        let keep: Vec<usize> = (0..batch.num_columns())
            .filter(|i| batch.schema().field(*i).name() != KEY_COLUMN)
            .collect();
        let batch = batch.project(&keep).map_err(Error::storage)?;
        let cursor = cursor_rows(&cursors, &self.streams, feed).await;
        set_column(&batch, "_cursor", cursor, Default::default())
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
fn process_died(e: &Error) -> crate::worker::RowError {
    let oom = e.to_string().contains("OutOfMemory");
    crate::worker::RowError {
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
        chunk: crate::worker::YieldChunk {
            rows: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
            errors: vec![crate::worker::RowError {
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

fn stall_error(t: std::time::Duration) -> crate::worker::RowError {
    crate::worker::RowError {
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
