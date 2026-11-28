//! The one stage loop for every op (spec 7.3), `Outlets`, and the per-row helpers.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray, UInt16Array, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use fg_core::{Error, Key, Result, StoredKey};
use fg_graph::streaming::LiveLog;
use fg_protocol::{
    ArgSpec, ArgValue, Covered, DependsOn, FileRef, FragmentRef, NodeKind, OpSpec, Part, PartKind,
    PosRange, Progress, Shape, SplitMode, YieldPoint,
};
use fg_store::cache::store::{OpCache, Probe};
use fg_store::system::CallEvent;
use futures::{FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio::task::JoinHandle;

use crate::execution::edge::{Kind, Msg, Receiver, Sender};
use crate::execution::publish::{NodePublisher, PartBody, Trigger};
use crate::execution::runtime::Ctx;
use crate::execution::util::{
    batch_bytes, extract, gather, positions, row_struct, strings, take_rows, unify,
};
use crate::execution::worker::{LogLine, RowError};

// plan gap: `Produced` has no field for the 1→N ranges that ride the children's base-file
// part, nor for "rows bring `_id` by value", and `Unit` has no fragment: schema metadata.
pub(crate) const META_DELETES: &str = "__fg_deletes";
pub(crate) const META_COMMIT_DELETES: &str = "__fg_commit_deletes";
pub(crate) const META_GIVEN_IDS: &str = "__fg_given_ids";
pub(crate) const META_FRAGMENT: &str = "__fg_fragment";
// plan gap: one `Receiver` carries every input table; a message names its table by this
// metadata when a stage has several, else it is the first input.
pub(crate) const META_INPUT: &str = "__fg_input";

pub struct StageSpec {
    pub node: String,
    pub op: Option<Arc<OpSpec>>,
    pub shape: Shape,
    pub output: Output,
    pub inputs: Vec<String>,
}

pub enum Output {
    Column {
        table: String,
        column: String,
        stored: bool,
    },
    Table(String),
    Unstored(String),
    Yields(String),
    None,
}

#[async_trait]
pub trait Variant: Send + Sync {
    async fn prepare(&self, ctx: &Ctx) -> Result<()> {
        let _ = ctx;
        Ok(())
    }
    async fn misses(&self, ctx: &Ctx, rows: &RecordBatch, keys: &[StoredKey]) -> Result<Vec<Unit>>;
    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced>;
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced> {
        let _ = ctx;
        hit_cells(rows, probe)
    }
    /// Bounded-chunk cache-hit materialization for 1→N stages from pre-probed row addresses.
    async fn hits_from_addrs(
        &self,
        ctx: &Ctx,
        cache: &OpCache,
        rows: &RecordBatch,
        keys: &[StoredKey],
        addrs: &[Vec<u64>],
    ) -> Result<Vec<Produced>> {
        let _ = (ctx, cache, rows, keys, addrs);
        Ok(Vec::new())
    }
    async fn replay_covered(&self, ctx: &Ctx, rows: &RecordBatch) -> Result<Option<Produced>> {
        let _ = (ctx, rows);
        Ok(None)
    }
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        let _ = (ctx, input, msg);
        Ok(None)
    }
    async fn done(&self) {
        std::future::pending::<()>().await
    }
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()>;
}

pub struct Unit {
    pub rows: RecordBatch,
    pub keys: Vec<StoredKey>,
    pub kind: UnitKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnitKind {
    Rows,
    Parent,
    Stream,
    ActorCall,
}

/// `rows`: a column stage's input rows with the cell joined (and `__fg_failed:<c>`); else new table rows.
/// `replayed`: already-committed rows of a `1→N` table to emit downstream (`Kind::Replayed`) with
/// their existing `FragmentRef::Id` without re-writing them to storage.
pub struct Produced {
    pub cells: Option<RecordBatch>,
    pub rows: Option<RecordBatch>,
    pub replayed: Vec<(FragmentRef, RecordBatch)>,
    pub errors: Vec<RowError>,
    pub seconds: f64,
    pub entries: Option<RecordBatch>,
    pub call: Option<String>,
}

impl Produced {
    pub fn empty() -> Produced {
        Produced {
            cells: None,
            rows: None,
            replayed: Vec::new(),
            errors: Vec::new(),
            seconds: 0.0,
            entries: None,
            call: None,
        }
    }
}

pub struct StageEnd {
    pub rows_in: u64,
    pub cached: u64,
    pub failed: u64,
    pub waits: Waits,
}

#[derive(Default, Clone, Copy, Debug)]
pub struct Waits {
    pub starved_s: f64,
    pub saturated_s: f64,
    pub blocked_s: f64,
}

struct Piece {
    ids: Option<ArrayRef>,
    task: Option<JoinHandle<Result<(Produced, u64)>>>,
    done: Option<Result<(Produced, u64)>>,
}

struct SplitCredit {
    remaining: AtomicUsize,
    credits: u32,
}

impl SplitCredit {
    fn new(pieces: usize, credits: u32) -> Arc<Self> {
        Arc::new(SplitCredit {
            remaining: AtomicUsize::new(pieces.div_ceil(2).max(1)),
            credits,
        })
    }

    fn finish_one(&self) -> u32 {
        if self.credits == 0 {
            return 0;
        }
        let prev = self
            .remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        if prev == Ok(1) { self.credits } else { 0 }
    }
}

enum BatchAsk {
    None,
    Direct(u32),
    Split(Arc<SplitCredit>),
}

impl BatchAsk {
    fn direct(credits: u32) -> Self {
        if credits > 0 {
            BatchAsk::Direct(credits)
        } else {
            BatchAsk::None
        }
    }

    fn take(&self) -> u32 {
        match self {
            BatchAsk::None => 0,
            BatchAsk::Direct(n) => *n,
            BatchAsk::Split(s) => s.finish_one(),
        }
    }
}

enum Queued {
    Msg {
        seq: u64,
        msg: Msg,
    },
    Settle {
        seq: u64,
        table: String,
        version: u64,
    },
    Batch {
        seq: u64,
        fragment: Option<FragmentRef>,
        pieces: Vec<Piece>,
        order: Option<Vec<(usize, usize)>>,
        fresh: bool,
        ask: BatchAsk,
    },
}

impl Queued {
    fn ready(&self) -> bool {
        let Queued::Batch { pieces, .. } = self else {
            return true;
        };
        pieces
            .iter()
            .all(|p| p.done.is_some() || p.task.as_ref().is_some_and(|t| t.is_finished()))
    }
}

struct Keying {
    args: Vec<ArgSpec>,
    values: Vec<ResolvedValue>,
    key_base: Key,
    probe: bool,
}

struct Loop {
    ctx: Arc<Ctx>,
    variant: Arc<dyn Variant>,
    queue: VecDeque<Queued>,
    reorder: crate::execution::reorder::ReorderBuffer,
    next_seq: u64,
    inflight_cap: usize,
    chunks: Arc<ChunkRows>,
    per_row: bool,
    keying: Option<Keying>,
    name: String,
    /// (table, consumer) of the stage's coverage rows.
    consumer: Option<(String, String)>,
    input_table: String,
    end: StageEnd,
    done: Vec<FragmentRef>,
    failed_fragments: BTreeSet<FragmentRef>,
    covered_hits: Hits,
    paces: Vec<Arc<crate::execution::runtime::Pace>>, // of this stage's rebalanceable set (7.5)
}

impl Loop {
    fn ask(&self, units: u32) {
        self.paces.iter().for_each(|p| p.ask(&self.name, units));
    }

    fn take_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq += 1;
        s
    }
}

pub async fn run_stage(
    ctx: Arc<Ctx>,
    spec: StageSpec,
    mut input: Receiver,
    out: Outlets,
    variant: Box<dyn Variant>,
) -> Result<StageEnd> {
    variant.prepare(&ctx).await?;
    let per_row = matches!(spec.shape, Shape::Row | Shape::RowStream | Shape::Expand)
        && ctx.plan.loop_of(&spec.node).is_none();
    let keying = match (
        &spec.op,
        per_row,
        ctx.graph.node(&spec.node).map(|n| &n.kind),
    ) {
        (Some(op), true, Some(NodeKind::Call { args, key_base, .. })) => {
            let key_base = init_values_key(&ctx, op, ctx.plan.coded(&op.name, *key_base)).await?;
            let (values, key_base) = resolve_value_args(&ctx, args, key_base).await?;
            // A 1→N stage probes with `probe_all`: its parent key holds one entry per child.
            let probe = ctx.lease.caches.contains_key(&op.name)
                && !ctx.plan.refresh.contains(&op.name)
                && !ctx.plan.refresh.contains("*");
            Some(Keying {
                args: args.clone(),
                values,
                key_base,
                probe,
            })
        }
        _ => None,
    };
    let consumer = coverage_consumer(&spec).filter(|_| per_row);
    let min = spec.op.as_ref().map_or(1, |o| {
        o.options
            .batch
            .as_ref()
            .map_or(o.options.concurrency, |b| b.max_items)
            .max(1) as usize
    });
    let timed = spec
        .op
        .as_ref()
        .is_some_and(|o| o.options.timeout.is_some());
    let batched = spec
        .op
        .as_ref()
        .is_some_and(|o| o.options.batch.as_ref().is_some_and(|b| b.max_cost.is_none()));
    let max = if timed || batched {
        min
    } else {
        ctx.config.batch_rows.max(min)
    };
    let by = spec.op.as_ref().is_some_and(|o| o.options.by.is_some());
    let name = spec
        .op
        .as_ref()
        .map_or_else(|| spec.node.clone(), |o| o.name.clone());
    let pace_cap = spec
        .op
        .as_ref()
        .map_or(8, |o| (o.options.concurrency as usize * 4).clamp(8, 32));
    let inflight_cap = spec
        .op
        .as_ref()
        .map_or(8, |o| (node_slots(&ctx, o) * 4).clamp(8, 256));
    let mut lp = Loop {
        ctx: ctx.clone(),
        variant: Arc::from(variant),
        queue: VecDeque::new(),
        reorder: crate::execution::reorder::ReorderBuffer::new(&ctx.memory),
        next_seq: 0,
        inflight_cap,
        chunks: Arc::new(ChunkRows::new(min, max)),
        per_row,
        keying,
        name,
        consumer,
        input_table: spec.inputs.first().cloned().unwrap_or_default(),
        end: StageEnd {
            rows_in: 0,
            cached: 0,
            failed: 0,
            waits: Waits::default(),
        },
        done: Vec::new(),
        failed_fragments: BTreeSet::new(),
        covered_hits: Hits::default(),
        paces: ctx
            .set_of(&spec.node)
            .map(|s| ctx.paces_of(s))
            .unwrap_or_default(),
    };
    // Initial batch credits match Pace::hand_on's 1-credit-per-batch consumption.
    lp.ask(pace_cap as u32);
    if let Err(e) = lp.run(&spec, &mut input, &out, by).await {
        lp.abort().await;
        if matches!(e, Error::Cancelled) {
            if let Some(v) = Arc::get_mut(&mut lp.variant) {
                v.end(&ctx, &out).await?;
            }
            out.end(Trigger::Cancelled).await?;
        } else if let Some(live) = &out.live {
            live.close();
        }
        return Err(e);
    }
    let Some(v) = Arc::get_mut(&mut lp.variant) else {
        return Err(Error::Protocol(format!(
            "stage {}: a unit still holds the variant",
            spec.node
        )));
    };
    let end_res = v.end(&ctx, &out).await;
    if end_res.is_ok() {
        if !lp.covered_hits.is_empty()
            && let Some(op) = &spec.op
        {
            let args = match ctx.graph.node(&spec.node).map(|n| &n.kind) {
                Some(NodeKind::Call { args, .. }) => args_text(&ctx, args).await.ok(),
                _ => None,
            };
            lp.covered_hits
                .record(&ctx, &op.name, ctx.plan.coded(&op.name, op.op_key), args);
        }
        let done: Vec<FragmentRef> = lp
            .done
            .iter()
            .filter(|f| !lp.failed_fragments.contains(f))
            .copied()
            .collect();
        let covered = covered_rows(&ctx, &spec, &done).await;
        if !covered.is_empty() {
            ctx.publisher.covered(covered);
        }
    }
    let (us, w) = (|s: f64| (s * 1e6) as u64, lp.end.waits);
    let p = Progress {
        starved_us: us(w.starved_s),
        saturated_us: us(w.saturated_s),
        blocked_us: us(w.blocked_s),
        ..Default::default()
    };
    ctx.count(&lp.name, p);
    if let Some(op) = &spec.op {
        ctx.workers.input_ended(&ctx.job, &op.name)
    }
    out.end(Trigger::Idle).await?;
    end_res?;
    Ok(lp.end)
}

impl Loop {
    async fn run(
        &mut self,
        spec: &StageSpec,
        input: &mut Receiver,
        out: &Outlets,
        by: bool,
    ) -> Result<()> {
        let ctx = self.ctx.clone();
        let source = spec.inputs.is_empty();
        let reorder_column = matches!(spec.output, Output::Column { .. });
        let out_ordered = out.has_ordered();
        let unordered_expand = spec.shape == Shape::Expand
            && matches!(spec.output, Output::Table(_) | Output::Yields(_))
            && !out_ordered;
        let drain_any = reorder_column || unordered_expand;
        let is_of = matches!(
            ctx.graph.node(&spec.node).map(|n| &n.kind),
            Some(NodeKind::Of { .. })
        );
        if source {
            let units = self.variant.misses(&ctx, &empty_batch(), &[]).await?;
            let pieces = self.spawn(units);
            let seq = self.take_seq();
            self.queue.push_back(Queued::Batch {
                seq,
                fragment: None,
                pieces,
                order: None,
                fresh: true,
                ask: BatchAsk::Direct(1),
            });
        }
        let mut ticker =
            tokio::time::interval(ctx.config.commit_interval.max(Duration::from_millis(1)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let rows = if self.per_row && self.chunks.max == 1 {
            self.inflight_cap.max(64).min(ctx.config.batch_rows)
        } else {
            ctx.config.batch_rows
        };
        let (mut input_done, mut idle_sent) = (source, false);
        loop {
            // Drain ready items: for column stages and unordered expand stages, completed non-front
            // batches finish immediately so one slow row never stalls other workers or `Pace` credits.
            loop {
                if self.queue.front().is_some_and(Queued::ready) {
                    let q = self.queue.pop_front().expect("front");
                    self.finish(q, spec, out, reorder_column).await?;
                    while let Some(m) = self.reorder.pop()? {
                        out.emit_ordered(m).await?;
                    }
                    continue;
                }
                if drain_any
                    && let Some(idx) = self
                        .queue
                        .iter()
                        .skip(1)
                        .take_while(|q| {
                            !matches!(
                                q,
                                Queued::Settle { .. }
                                    | Queued::Msg {
                                        msg: Msg {
                                            kind: Kind::Deleted
                                                | Kind::Settled(_)
                                                | Kind::FragmentEnd { .. },
                                            ..
                                        },
                                        ..
                                    }
                            )
                        })
                        .position(|q| matches!(q, Queued::Batch { .. }) && q.ready())
                {
                    let q = self.queue.remove(idx + 1).expect("checked");
                    self.finish(q, spec, out, reorder_column).await?;
                    continue;
                }
                break;
            }
            if input_done && self.queue.is_empty() {
                while let Some(m) = self.reorder.pop()? {
                    out.emit_ordered(m).await?;
                }
                return Ok(());
            }
            if !input_done && self.queue.is_empty() && !idle_sent {
                match next(input, by, rows).now_or_never() {
                    Some(Ok(Some((m, credits)))) => {
                        self.handle(spec, out, m, credits, out_ordered, reorder_column)
                            .await?;
                        continue;
                    }
                    Some(Ok(None)) => input_done = true,
                    Some(Err(e)) => return Err(e),
                    None => {
                        out.idle().await?;
                        idle_sent = true;
                    }
                }
                continue;
            }
            if self.queue.front().is_some_and(Queued::ready) {
                continue;
            }
            let waiting = Instant::now();
            let has_running = self.queue.iter().any(|q| !q.ready());
            if !has_running && !self.queue.is_empty() {
                continue;
            }
            let can_read = !input_done && self.queue.len() < self.inflight_cap;
            tokio::select! {
                biased;
                _ = ctx.cancelled(), if spec.shape != Shape::Actor => return Err(Error::Cancelled),
                _ = self.variant.done(), if !input_done => {
                    input_done = true;
                }
                _ = wait_any(&mut self.queue), if has_running => {
                    if input_done {
                        self.end.waits.saturated_s += waiting.elapsed().as_secs_f64();
                    }
                }
                _ = ticker.tick(), if !is_of => out.tick(Instant::now()).await?,
                m = next(input, by, rows), if can_read => {
                    if self.queue.is_empty() {
                        self.end.waits.starved_s += waiting.elapsed().as_secs_f64();
                    }
                    match m? {
                        Some((m, credits)) => {
                            idle_sent = false;
                            self.handle(spec, out, m, credits, out_ordered, reorder_column)
                                .await?;
                        }
                        None => input_done = true,
                    }
                }
            }
        }
    }

    async fn handle(
        &mut self,
        spec: &StageSpec,
        out: &Outlets,
        msg: Msg,
        credits: u32,
        out_ordered: bool,
        reorder_column: bool,
    ) -> Result<()> {
        let ctx = self.ctx.clone();
        ctx.check_cancelled()?;
        let (input, msg) = match msg.batch.schema().metadata().get(META_INPUT).cloned() {
            Some(input) => {
                let mut meta = msg.batch.schema().metadata().clone();
                meta.remove(META_INPUT);
                let schema = Arc::new(msg.batch.schema().as_ref().clone().with_metadata(meta));
                let batch = crate::execution::util::replace_schema(msg.batch, schema)?;
                (input, Msg { batch, ..msg })
            }
            None => (self.input_table.clone(), msg),
        };
        if msg.kind == Kind::Deleted && msg.batch.schema().metadata().contains_key(META_DELETES) {
            if matches!(
                self.ctx.graph.node(&spec.node).map(|n| &n.kind),
                Some(NodeKind::Of { .. })
            ) {
                let seq = self.take_seq();
                self.queue.push_back(Queued::Msg { seq, msg });
                return Ok(());
            }
            if msg.batch.num_rows() == 0 {
                return Ok(());
            }
        }
        if let Some(units) = self.variant.take(&ctx, &input, &msg).await? {
            let row_credits = if matches!(msg.kind, Kind::Fresh | Kind::Replayed) {
                credits
            } else {
                0
            };
            if !units.is_empty() {
                let pieces = self.spawn(units);
                let seq = self.take_seq();
                self.queue.push_back(Queued::Batch {
                    seq,
                    fragment: msg.fragment,
                    pieces,
                    order: None,
                    fresh: true,
                    ask: BatchAsk::direct(row_credits),
                });
            } else if row_credits > 0 {
                self.ask(row_credits);
            }
            return Ok(());
        }
        let stored = match &spec.output {
            Output::Column {
                table,
                stored: true,
                ..
            } => Some(table.clone()),
            _ => None,
        };
        match (msg.kind.clone(), stored) {
            (Kind::Cells { fragment }, Some(table)) => {
                let op = spec.op.as_ref().map_or("", |o| o.name.as_str());
                ctx.cells.add(&table, fragment, op, msg.batch);
            }
            (Kind::Cells { .. }, None) => {}
            (Kind::Settled(v), Some(table)) => {
                let seq = self.take_seq();
                self.queue.push_back(Queued::Settle {
                    seq,
                    table,
                    version: v,
                });
            }
            (Kind::Fresh | Kind::Replayed, _) => {
                self.rows(spec, out, msg, &input, credits, out_ordered, reorder_column)
                    .await?
            }
            (Kind::Blobs, _) => {
                learn_blobs(&ctx, &msg.batch).await;
                let seq = self.take_seq();
                self.queue.push_back(Queued::Msg { seq, msg });
            }
            _ => {
                let seq = self.take_seq();
                self.queue.push_back(Queued::Msg { seq, msg });
            }
        }
        Ok(())
    }

    async fn rows(
        &mut self,
        spec: &StageSpec,
        out: &Outlets,
        msg: Msg,
        input: &str,
        credits: u32,
        out_ordered: bool,
        reorder_column: bool,
    ) -> Result<()> {
        let (ctx, n) = (self.ctx.clone(), msg.batch.num_rows());
        if n == 0 {
            if credits > 0 {
                self.ask(credits);
            }
            return Ok(());
        }
        self.end.rows_in += n as u64;
        ctx.count(
            &self.name,
            Progress {
                rows_in: n as u64,
                ..Default::default()
            },
        );
        let has_col = match &spec.output {
            Output::Column { column, .. } => msg.batch.column_by_name(column).is_some(),
            _ => true,
        };
        if let (Some((table, consumer)), Some(f)) = (&self.consumer, msg.fragment)
            && table == input
            && has_col
            && !spec
                .op
                .as_ref()
                .is_some_and(|o| ctx.plan.slices.contains_key(&o.name))
            && covered(&ctx, table, consumer, f)
        {
            if spec.shape == Shape::Expand {
                if let Some(prod) = self.variant.replay_covered(&ctx, &msg.batch).await? {
                    self.end.cached += n as u64;
                    self.covered_hits.add(0, 0, n as u64, None);
                    ctx.count(
                        &self.name,
                        Progress {
                            cached: n as u64,
                            ..Default::default()
                        },
                    );
                    let seq = self.take_seq();
                    self.queue.push_back(Queued::Batch {
                        seq,
                        fragment: msg.fragment,
                        pieces: vec![Piece {
                            ids: msg.batch.column_by_name("_id").cloned(),
                            task: None,
                            done: Some(Ok((prod, 0))),
                        }],
                        order: None,
                        fresh: false,
                        ask: BatchAsk::direct(credits),
                    });
                    return Ok(());
                }
            } else {
                self.end.cached += n as u64;
                self.covered_hits.add(0, 0, n as u64, None);
                ctx.count(
                    &self.name,
                    Progress {
                        cached: n as u64,
                        ..Default::default()
                    },
                );
                let seq = self.take_seq();
                self.queue.push_back(Queued::Msg {
                    seq,
                    msg: Msg {
                        batch: msg.batch,
                        kind: Kind::Replayed,
                        fragment: msg.fragment,
                    },
                });
                if credits > 0 {
                    self.ask(credits);
                }
                return Ok(());
            }
        }
        let mut batch = msg.batch;
        if let (Shape::Expand, Some(f)) = (spec.shape, msg.fragment) {
            let mut meta = batch.schema().metadata().clone();
            meta.insert(
                META_FRAGMENT.into(),
                serde_json::to_string(&f).map_err(Error::protocol)?,
            );
            let fields = batch.schema().fields().clone();
            batch = crate::execution::util::replace_schema(
                batch,
                Arc::new(Schema::new_with_metadata(fields, meta)),
            )?;
        }
        let (mut keys, mut miss, mut pieces) =
            (Vec::new(), (0..n as u32).collect::<Vec<u32>>(), Vec::new());
        let mut order = vec![(0usize, 0usize); n];
        if let (Some(k), Some(op)) = (&self.keying, &spec.op) {
            keys = self::keys(&ctx, &spec.node, &k.args, &batch, &k.values, k.key_base)?;
            if k.probe && spec.shape == Shape::Expand {
                let cache = ctx.op_cache(&op.name)?;
                let all_addrs = cache.probe_addrs(&keys, true).await?;
                let slice: BTreeSet<&str> = ctx
                    .plan
                    .slices
                    .get(&op.name)
                    .into_iter()
                    .flatten()
                    .map(String::as_str)
                    .collect();
                let ids = strings(&batch, "_id");
                let hit_counts: Vec<usize> = (0..n)
                    .map(|i| {
                        if !all_addrs[i].is_empty()
                            && !ids[i].as_deref().is_some_and(|id| slice.contains(id))
                        {
                            all_addrs[i].len()
                        } else {
                            0
                        }
                    })
                    .collect();
                let expand_hit_cap = if out_ordered {
                    fg_store::tables::read::TAKE_ROWS_CHUNK
                } else {
                    fg_store::tables::read::TAKE_ROWS_CHUNK * 8
                };
                let parent_slices = expand_parent_slices(&hit_counts, expand_hit_cap);
                let last_slice = parent_slices.len().saturating_sub(1);
                let split_expand = matches!(spec.output, Output::Table(_) | Output::Yields(_))
                    && !out_ordered;
                for (slice_i, (s, e)) in parent_slices.into_iter().enumerate() {
                    let slice_credits = if slice_i == last_slice { credits } else { 0 };
                    let sub_batch = if s == 0 && e == n {
                        batch.clone()
                    } else {
                        batch.slice(s, e - s)
                    };
                    let sub_n = e - s;
                    let (hits, sub_miss): (Vec<u32>, Vec<u32>) =
                        (0..sub_n as u32).partition(|j| hit_counts[s + *j as usize] > 0);
                    let mut sub_pieces: Vec<Piece> = Vec::new();
                    if !hits.is_empty() {
                        let hit_rows = if hits.len() == sub_n {
                            sub_batch.clone()
                        } else {
                            take_rows(&sub_batch, &hits)?
                        };
                        let hit_keys: Vec<StoredKey> = hits
                            .iter()
                            .map(|j| keys[s + *j as usize])
                            .collect();
                        let hit_addrs: Vec<Vec<u64>> = hits
                            .iter()
                            .map(|j| all_addrs[s + *j as usize].clone())
                            .collect();
                        let prods = self
                            .variant
                            .hits_from_addrs(&ctx, &cache, &hit_rows, &hit_keys, &hit_addrs)
                            .await?;
                        self.end.cached += hits.len() as u64;
                        ctx.count(
                            &self.name,
                            Progress {
                                cached: hits.len() as u64,
                                ..Default::default()
                            },
                        );
                        let hit_ids = hit_rows.column_by_name("_id").cloned();
                        if sub_miss.is_empty() {
                            if prods.is_empty() {
                                let seq = self.take_seq();
                                self.queue.push_back(Queued::Batch {
                                    seq,
                                    fragment: msg.fragment,
                                    pieces: vec![Piece {
                                        ids: hit_ids,
                                        task: None,
                                        done: Some(Ok((Produced::empty(), 0))),
                                    }],
                                    order: None,
                                    fresh: false,
                                    ask: BatchAsk::direct(slice_credits),
                                });
                            } else {
                                let last_p = prods.len() - 1;
                                for (pi, prod) in prods.into_iter().enumerate() {
                                    let is_last_p = pi == last_p;
                                    let seq = self.take_seq();
                                    self.queue.push_back(Queued::Batch {
                                        seq,
                                        fragment: msg.fragment,
                                        pieces: vec![Piece {
                                            ids: is_last_p.then(|| hit_ids.clone()).flatten(),
                                            task: None,
                                            done: Some(Ok((prod, 0))),
                                        }],
                                        order: None,
                                        fresh: false,
                                        ask: if is_last_p {
                                            BatchAsk::direct(slice_credits)
                                        } else {
                                            BatchAsk::None
                                        },
                                    });
                                }
                            }
                            while self.queue.front().is_some_and(Queued::ready) {
                                let q = self.queue.pop_front().expect("checked");
                                self.finish(q, spec, out, reorder_column).await?;
                            }
                            continue;
                        }
                        if prods.is_empty() {
                            sub_pieces.push(Piece {
                                ids: hit_ids,
                                task: None,
                                done: Some(Ok((Produced::empty(), 0))),
                            });
                        } else {
                            let last_p = prods.len() - 1;
                            for (pi, prod) in prods.into_iter().enumerate() {
                                sub_pieces.push(Piece {
                                    ids: (pi == last_p).then(|| hit_ids.clone()).flatten(),
                                    task: None,
                                    done: Some(Ok((prod, 0))),
                                });
                            }
                        }
                    }
                    let rows = if sub_miss.len() == sub_n {
                        sub_batch
                    } else {
                        take_rows(&sub_batch, &sub_miss)?
                    };
                    let mkeys: Vec<StoredKey> = sub_miss
                        .iter()
                        .map(|j| keys[s + *j as usize])
                        .collect();
                    let mut step = if self.per_row {
                        self.chunks.rows()
                    } else {
                        rows.num_rows()
                    };
                    let ramp = self.per_row && step == 1 && self.chunks.max > 1;
                    let mut at = 0;
                    let mut unit_i = 0usize;
                    let mut split_batches: Vec<Vec<Piece>> = Vec::new();
                    while at < rows.num_rows() {
                        if ramp && unit_i >= 4 {
                            step = (step * 2).min(self.chunks.max);
                        }
                        let len = step.max(1).min(rows.num_rows() - at);
                        unit_i += 1;
                        let ck = mkeys[at..at + len].to_vec();
                        let units = self.variant.misses(&ctx, &rows.slice(at, len), &ck).await?;
                        if split_expand {
                            for u in units {
                                split_batches.push(self.spawn(vec![u]));
                            }
                        } else {
                            for u in units {
                                sub_pieces.extend(self.spawn(vec![u]));
                            }
                        }
                        at += len;
                    }
                    if split_expand {
                        if !sub_pieces.is_empty() {
                            let seq = self.take_seq();
                            self.queue.push_back(Queued::Batch {
                                seq,
                                fragment: msg.fragment,
                                pieces: sub_pieces,
                                order: None,
                                fresh: false,
                                ask: BatchAsk::None,
                            });
                        }
                        if split_batches.is_empty() {
                            if slice_credits > 0 {
                                self.ask(slice_credits);
                            }
                        } else {
                            let shared = (slice_credits > 0)
                                .then(|| SplitCredit::new(split_batches.len(), slice_credits));
                            for chunk_pieces in split_batches {
                                let seq = self.take_seq();
                                let ask = match &shared {
                                    Some(c) => BatchAsk::Split(c.clone()),
                                    None => BatchAsk::None,
                                };
                                self.queue.push_back(Queued::Batch {
                                    seq,
                                    fragment: msg.fragment,
                                    pieces: chunk_pieces,
                                    order: None,
                                    fresh: true,
                                    ask,
                                });
                            }
                        }
                    } else if !sub_pieces.is_empty() {
                        let seq = self.take_seq();
                        self.queue.push_back(Queued::Batch {
                            seq,
                            fragment: msg.fragment,
                            pieces: sub_pieces,
                            order: None,
                            fresh: true,
                            ask: BatchAsk::direct(slice_credits),
                        });
                    } else if slice_credits > 0 {
                        self.ask(slice_credits);
                    }
                }
                return Ok(());
            }
            if k.probe {
                let cache = ctx.op_cache(&op.name)?;
                let p = cache.probe(&keys).await?;
                let slice: BTreeSet<&str> = ctx
                    .plan
                    .slices
                    .get(&op.name)
                    .into_iter()
                    .flatten()
                    .map(String::as_str)
                    .collect();
                let ids = strings(&batch, "_id");
                let hit = |i: usize| {
                    p.hits[i].is_some() && !ids[i].as_deref().is_some_and(|id| slice.contains(id))
                };
                let (hits, rest): (Vec<u32>, Vec<u32>) =
                    (0..n as u32).partition(|i| hit(*i as usize));
                if !hits.is_empty() {
                    let rows = take_rows(&batch, &hits)?;
                    let all = match p.all.is_empty() {
                        true => Vec::new(),
                        false => hits.iter().map(|i| p.all[*i as usize].clone()).collect(),
                    };
                    let sub = Probe {
                        hits: hits.iter().map(|i| p.hits[*i as usize]).collect(),
                        values: p.values.clone(),
                        all,
                    };
                    let done = Some(self.variant.hits(&ctx, &rows, &sub).await);
                    self.end.cached += hits.len() as u64;
                    ctx.count(
                        &self.name,
                        Progress {
                            cached: hits.len() as u64,
                            ..Default::default()
                        },
                    );
                    for (j, i) in hits.iter().enumerate() {
                        order[*i as usize] = (0, j);
                    }
                    pieces.push(Piece {
                        ids: rows.column_by_name("_id").cloned(),
                        task: None,
                        done: done.map(|r| r.map(|p| (p, 0))),
                    });
                }
                miss = rest;
            }
        }
        let (fresh, mut in_order) = (!miss.is_empty(), true);
        if !fresh && credits > 0 {
            self.ask(credits);
        }
        let split_column = fresh
            && pieces.is_empty()
            && matches!(spec.output, Output::Column { .. });
        let split_expand = fresh
            && spec.shape == Shape::Expand
            && matches!(spec.output, Output::Table(_) | Output::Yields(_))
            && !out_ordered;
        let split_pieces = split_column || split_expand;
        if fresh {
            let rows = if miss.len() == n {
                batch.clone()
            } else {
                take_rows(&batch, &miss)?
            };
            let mkeys: Vec<StoredKey> = match keys.is_empty() {
                true => Vec::new(),
                false => miss.iter().map(|i| keys[*i as usize]).collect(),
            };
            let mut step = if self.per_row {
                self.chunks.rows()
            } else {
                rows.num_rows()
            };
            let ramp = self.per_row && step == 1 && self.chunks.max > 1;
            let mut at = 0;
            let mut unit_i = 0usize;
            let mut split_batches: Vec<Vec<Piece>> = Vec::new();
            while at < rows.num_rows() {
                if ramp && unit_i >= 4 {
                    step = (step * 2).min(self.chunks.max);
                }
                let len = step.max(1).min(rows.num_rows() - at);
                unit_i += 1;
                let ck = if mkeys.is_empty() {
                    Vec::new()
                } else {
                    mkeys[at..at + len].to_vec()
                };
                if split_pieces {
                    let units = self.variant.misses(&ctx, &rows.slice(at, len), &ck).await?;
                    for u in units {
                        split_batches.push(self.spawn(vec![u]));
                    }
                } else {
                    let mut seen = 0;
                    for u in self.variant.misses(&ctx, &rows.slice(at, len), &ck).await? {
                        for j in 0..u.rows.num_rows() {
                            match miss.get(at + seen + j) {
                                Some(i) => order[*i as usize] = (pieces.len(), j),
                                None => in_order = false,
                            }
                        }
                        seen += u.rows.num_rows();
                        pieces.extend(self.spawn(vec![u]));
                    }
                    in_order &= seen == len;
                }
                at += len;
            }
            if split_pieces {
                if !pieces.is_empty() {
                    let seq = self.take_seq();
                    self.queue.push_back(Queued::Batch {
                        seq,
                        fragment: msg.fragment,
                        pieces,
                        order: None,
                        fresh: false,
                        ask: BatchAsk::None,
                    });
                }
                if split_batches.is_empty() {
                    if credits > 0 {
                        self.ask(credits);
                    }
                } else {
                    let shared = (credits > 0).then(|| SplitCredit::new(split_batches.len(), credits));
                    for chunk_pieces in split_batches {
                        let seq = self.take_seq();
                        let ask = match &shared {
                            Some(c) => BatchAsk::Split(c.clone()),
                            None => BatchAsk::None,
                        };
                        self.queue.push_back(Queued::Batch {
                            seq,
                            fragment: msg.fragment,
                            pieces: chunk_pieces,
                            order: None,
                            fresh: true,
                            ask,
                        });
                    }
                }
                return Ok(());
            }
        }
        if !pieces.is_empty() {
            let order = (in_order && pieces.len() > 1).then_some(order);
            let seq = self.take_seq();
            self.queue.push_back(Queued::Batch {
                seq,
                fragment: msg.fragment,
                pieces,
                order,
                fresh,
                ask: if fresh {
                    BatchAsk::direct(credits)
                } else {
                    BatchAsk::None
                },
            });
        } else if fresh && credits > 0 {
            self.ask(credits);
        }
        Ok(())
    }

    fn spawn(&self, units: Vec<Unit>) -> Vec<Piece> {
        let spawn_one = |u: Unit| {
            let (ctx, variant, chunks, per_row, op_name) = (
                self.ctx.clone(),
                self.variant.clone(),
                self.chunks.clone(),
                self.per_row,
                self.name.clone(),
            );
            if has_blob_field(&u.rows.schema()) {
                let (pctx, op, rows) = (ctx.clone(), self.name.clone(), u.rows.clone());
                tokio::spawn(async move { prefetch(&pctx, &op, &rows).await });
            }
            let ids = u.rows.column_by_name("_id").cloned();
            let err_ids = ids.clone();
            let task = tokio::spawn(async move {
                let (n, started) = (u.rows.num_rows(), Instant::now());
                let mut p = variant.call(&ctx, u).await?;
                if per_row {
                    chunks.finished(
                        n,
                        Worked {
                            compute: Duration::from_secs_f64(p.seconds.max(0.0)),
                            queued: Duration::ZERO,
                        },
                        started.elapsed(),
                    );
                }
                // Cache entries and row errors are order-independent: publish them as soon as
                // this piece finishes so slow earlier pieces cannot hold back cache durability
                // or fg.errors visibility.
                let mut published_early = false;
                if let Some(entries) = p.entries.take().filter(|e| e.num_rows() > 0) {
                    ctx.publisher.add_cache_entries(&op_name, entries);
                    published_early = true;
                }
                let early_failed = if !p.errors.is_empty() {
                    let id_vec = err_ids.as_ref().map(id_strings).unwrap_or_default();
                    report_errors(&ctx, &op_name, p.call.as_deref(), &id_vec, &p.errors);
                    let count = p.errors.len() as u64;
                    p.errors.clear();
                    published_early = true;
                    count
                } else {
                    0
                };
                if published_early && p.seconds > ctx.config.commit_interval.as_secs_f64() {
                    ctx.publisher.trigger(Trigger::SlowRow);
                }
                Ok((p, early_failed))
            });
            Piece {
                ids,
                task: Some(task),
                done: None,
            }
        };
        units.into_iter().map(spawn_one).collect()
    }

    async fn finish(
        &mut self,
        q: Queued,
        spec: &StageSpec,
        out: &Outlets,
        reorder_column: bool,
    ) -> Result<()> {
        let blocked = Instant::now();
        match q {
            Queued::Msg { seq, msg: m } => {
                if m.kind == Kind::Deleted
                    && let Some(j) = m.batch.schema().metadata().get(META_DELETES)
                {
                    let commit_all = m
                        .batch
                        .schema()
                        .metadata()
                        .contains_key(META_COMMIT_DELETES);
                    let ranges: Vec<PosRange> =
                        serde_json::from_str(j).map_err(Error::protocol)?;
                    let of_scope = fg_graph::GraphIndex::new(&self.ctx.graph)
                        .ok()
                        .and_then(|idx| crate::execution::expand::Scope::of(&idx, &spec.node));
                    let scope_range = |r: PosRange| match &of_scope {
                        Some(w) if r.lo != vec![i64::MIN] => PosRange {
                            lo: w.ranked(&r.lo),
                            hi: w.ranked(&r.hi),
                            call: r.call,
                        },
                        _ => r,
                    };
                    let mut commit_deletes = Vec::new();
                    let mut scan_ranges = Vec::new();
                    let mut dropped_batches = Vec::new();
                    let mut drop_calls = Vec::new();
                    for r in ranges {
                        if let Some(call) = &r.call {
                            let sr = scope_range(r.clone());
                            if commit_all || r.lo == vec![i64::MIN] {
                                scan_ranges.push(sr.clone());
                                commit_deletes.push(sr);
                            } else {
                                let from_pos = r.lo.last().copied().unwrap_or(0).max(0) as u64;
                                dropped_batches
                                    .extend(out.drop_from_returning(call, from_pos).await);
                                scan_ranges.push(sr.clone());
                                drop_calls.push((call.clone(), from_pos, sr));
                            }
                        }
                    }
                    let downstream_rows = if !out.readers.is_empty() || out.live.is_some() {
                        if !scan_ranges.is_empty()
                            && let Output::Table(t) | Output::Yields(t) = &spec.output
                        {
                            dropped_batches.extend(
                                committed_matching_ranges(&self.ctx, t, &scan_ranges).await?,
                            );
                        }
                        if dropped_batches.is_empty() {
                            None
                        } else {
                            Some(concat(&dropped_batches)?)
                        }
                    } else {
                        None
                    };
                    if let Output::Table(t) | Output::Yields(t) = &spec.output {
                        for (call, from_pos, sr) in drop_calls {
                            self.ctx.publisher.open_call(&call, t, "", i64::MAX as u64);
                            let handed = self.ctx.publisher.drop_from(&call, from_pos).is_some();
                            if handed && of_scope.is_some() {
                                commit_deletes.push(sr);
                            }
                        }
                    }
                    if !commit_deletes.is_empty() {
                        out.deletes(commit_deletes, downstream_rows).await?;
                    } else if let Some(batch) = downstream_rows {
                        out.emit(Msg {
                            batch,
                            kind: Kind::Deleted,
                            fragment: None,
                        })
                        .await?;
                    }
                    if reorder_column {
                        self.reorder.insert(seq, None)?;
                    }
                    self.end.waits.blocked_s += blocked.elapsed().as_secs_f64();
                    return Ok(());
                }
                if let Kind::FragmentEnd { fragment, rows } = &m.kind {
                    if let Output::Column {
                        table,
                        stored: true,
                        ..
                    } = &spec.output
                    {
                        self.ctx.cells.fragment_end(table, *fragment, *rows);
                    }
                    if matches!(
                        self.ctx.graph.node(&spec.node).map(|n| &n.kind),
                        Some(NodeKind::Of { .. })
                    ) && let Output::Table(t) = &spec.output
                    {
                        out.close_base(t, Trigger::FragmentClosed).await?;
                    }
                    if self.ctx.plan.follow && !self.failed_fragments.contains(fragment) {
                        out.due(false).await?;
                        let covered = covered_rows(&self.ctx, spec, &[*fragment]).await;
                        if !covered.is_empty() {
                            self.ctx.publisher.covered(covered);
                        }
                    } else {
                        self.done.push(*fragment);
                    }
                }
                if matches!(m.kind, Kind::Settled(_))
                    && let Output::Table(t) = &spec.output
                {
                    out.close_base(t, Trigger::Interval).await?;
                    self.ctx.publisher.trigger(Trigger::Interval);
                }
                if reorder_column {
                    out.emit_unordered(m.clone()).await?;
                    self.reorder.insert(seq, out.has_ordered().then_some(m))?;
                } else {
                    out.emit(m).await?;
                }
            }
            Queued::Settle {
                seq,
                table,
                version: v,
            } => {
                let v = crate::execution::follow::settle_through(&self.ctx, &table, v).await?;
                let m = Msg {
                    batch: empty_batch(),
                    kind: Kind::Settled(v),
                    fragment: None,
                };
                if reorder_column {
                    out.emit_unordered(m.clone()).await?;
                    self.reorder.insert(seq, out.has_ordered().then_some(m))?;
                } else {
                    out.emit(m).await?;
                }
            }
            Queued::Batch {
                seq,
                fragment,
                pieces,
                order,
                fresh,
                ask,
            } => {
                let credits = ask.take();
                if credits > 0 {
                    self.ask(credits);
                }
                let (column, count, mut joined) = (
                    matches!(spec.output, Output::Column { .. }),
                    pieces.len(),
                    Vec::new(),
                );
                let mut parent_ids: Vec<String> = Vec::new();
                let reorder_expand =
                    spec.shape == Shape::Expand && pieces.len() > 1 && out.has_ordered();
                let mut expand_rows: Vec<RecordBatch> = Vec::new();
                let mut expand_replayed: Vec<(FragmentRef, RecordBatch)> = Vec::new();
                let mut expand_deletes: Vec<PosRange> = Vec::new();
                let mut expand_given = false;
                for piece in pieces {
                    let (mut p, early_failed) = match (piece.done, piece.task) {
                        (Some(r), _) => r?,
                        (None, Some(t)) => t
                            .await
                            .map_err(|e| Error::Worker(format!("{}: {e}", self.name)))??,
                        (None, None) => (Produced::empty(), 0),
                    };
                    let failed_count = p.errors.len() as u64 + early_failed;
                    if failed_count > 0 {
                        self.end.failed += failed_count;
                        self.failed_fragments.extend(fragment);
                    }
                    let need_ids = spec.shape == Shape::Expand || !p.errors.is_empty();
                    let ids = if need_ids {
                        piece
                            .ids
                            .as_ref()
                            .map(id_strings)
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    if spec.shape == Shape::Expand {
                        parent_ids.extend(ids.iter().flatten().cloned());
                    }
                    if column && let Some(r) = p.rows.take() {
                        joined.push(r);
                    }
                    if reorder_expand {
                        if let Some(r) = p.rows.take() {
                            let schema = r.schema();
                            let meta = schema.metadata();
                            if let Some(j) = meta.get(META_DELETES) {
                                let ds: Vec<PosRange> =
                                    serde_json::from_str(j).map_err(Error::protocol)?;
                                expand_deletes.extend(ds);
                            }
                            if meta.get(META_GIVEN_IDS).is_some_and(|v| v == "1") {
                                expand_given = true;
                            }
                            if r.num_rows() > 0 {
                                expand_rows.push(r);
                            }
                        }
                        if !p.replayed.is_empty() {
                            expand_replayed.extend(std::mem::take(&mut p.replayed));
                        }
                    }
                    out.produced_with(fragment, p, &ids).await?;
                }
                if reorder_expand
                    && (!expand_rows.is_empty()
                        || !expand_replayed.is_empty()
                        || !expand_deletes.is_empty())
                {
                    let with_expand_meta = |b: RecordBatch,
                                            deletes: &[PosRange],
                                            given: bool|
                     -> Result<RecordBatch> {
                        if deletes.is_empty() && !given {
                            return Ok(b);
                        }
                        let mut meta = b.schema().metadata().clone();
                        if !deletes.is_empty() {
                            meta.insert(
                                META_DELETES.into(),
                                serde_json::to_string(deletes).map_err(Error::protocol)?,
                            );
                        }
                        if given {
                            meta.insert(META_GIVEN_IDS.into(), "1".into());
                        }
                        let schema = Arc::new(b.schema().as_ref().clone().with_metadata(meta));
                        crate::execution::util::replace_schema(b, schema)
                    };
                    let merged_rows = if expand_rows.is_empty() {
                        None
                    } else {
                        let b = if expand_rows.len() == 1 {
                            expand_rows.pop().expect("one")
                        } else {
                            concat(&expand_rows)?
                        };
                        Some(sort_by_pos(b)?)
                    };
                    let interleaved = match (&merged_rows, expand_replayed.last()) {
                        (Some(mr), Some((_, last_rep))) => {
                            let rep_max = positions(last_rep).into_iter().max();
                            let row_min = positions(mr).into_iter().min();
                            matches!((rep_max, row_min), (Some(rm), Some(mn)) if rm > mn)
                        }
                        _ => false,
                    };
                    if interleaved {
                        let mut all = Vec::with_capacity(expand_replayed.len() + 1);
                        for (_, rb) in expand_replayed {
                            all.push(rb);
                        }
                        if let Some(mr) = merged_rows {
                            all.push(mr);
                        }
                        let mut p = Produced::empty();
                        p.rows = Some(with_expand_meta(
                            sort_by_pos(concat(&all)?)?,
                            &expand_deletes,
                            expand_given,
                        )?);
                        out.produced_with(fragment, p, &[]).await?;
                    } else {
                        if !expand_replayed.is_empty() {
                            let mut p = Produced::empty();
                            p.replayed = expand_replayed;
                            out.produced_with(fragment, p, &[]).await?;
                        }
                        if let Some(mr) = merged_rows {
                            let mut p = Produced::empty();
                            p.rows = Some(with_expand_meta(mr, &expand_deletes, expand_given)?);
                            out.produced_with(fragment, p, &[]).await?;
                        } else if !expand_deletes.is_empty() {
                            out.deletes(expand_deletes, None).await?;
                        }
                    }
                }
                if spec.shape == Shape::Expand && !parent_ids.is_empty() {
                    let batch = RecordBatch::try_from_iter([(
                        "_id",
                        Arc::new(StringArray::from(parent_ids)) as ArrayRef,
                    )])
                    .map_err(Error::storage)?;
                    out.emit(Msg {
                        batch,
                        kind: Kind::ParentEnded {
                            call: self.name.clone(),
                        },
                        fragment: None,
                    })
                    .await?;
                }
                if !joined.is_empty() {
                    let batch = match (joined.len(), order) {
                        (1, _) => joined.pop().expect("one"),
                        (k, Some(o)) if k == count => gather(&unify(&joined)?, &o)?,
                        _ => concat(&joined)?,
                    };
                    let m = Msg {
                        batch,
                        kind: if fresh { Kind::Fresh } else { Kind::Replayed },
                        fragment,
                    };
                    if reorder_column {
                        out.emit_unordered(m.clone()).await?;
                        self.reorder.insert(seq, out.has_ordered().then_some(m))?;
                    } else {
                        out.emit(m).await?;
                    }
                } else if reorder_column {
                    self.reorder.insert(seq, None)?;
                }
            }
        }
        self.end.waits.blocked_s += blocked.elapsed().as_secs_f64();
        Ok(())
    }

    async fn abort(&mut self) {
        for q in self.queue.drain(..) {
            let Queued::Batch { pieces, .. } = q else {
                continue;
            };
            for t in pieces.into_iter().filter_map(|p| p.task) {
                t.abort();
                let _ = t.await;
            }
        }
    }
}

fn node_slots(ctx: &Ctx, op: &OpSpec) -> usize {
    let worker = ctx
        .graph
        .workers
        .iter()
        .find(|w| w.ops.iter().any(|o| o == &op.name))
        .map_or(fg_protocol::DEFAULT_WORKER, |w| w.name.as_str());
    let procs: usize = ctx
        .lease
        .placement
        .iter()
        .filter(|p| p.worker == worker && p.node == ctx.node && p.unplaced.is_none())
        .map(|p| p.count as usize)
        .sum();
    procs.max(1) * op.options.concurrency.max(1) as usize
}

async fn next(input: &mut Receiver, by: bool, rows: usize) -> Result<Option<(Msg, u32)>> {
    match by {
        true => joined(input, rows, 1 << 20, Duration::from_millis(1)).await,
        false => input.recv_batch_counted(rows).await,
    }
}

/// Polls all in-flight piece tasks across `queue` until any one completes so finished later
/// batches can drain into `ReorderBuffer` while an earlier batch is slow.
async fn wait_any(queue: &mut VecDeque<Queued>) {
    let mut futs = Vec::new();
    for (qi, q) in queue.iter_mut().enumerate() {
        if let Queued::Batch { pieces, .. } = q {
            for (pi, p) in pieces.iter_mut().enumerate() {
                if p.done.is_none()
                    && let Some(t) = p.task.as_mut()
                {
                    futs.push(
                        async move { (qi, pi, t.await) }.boxed(),
                    );
                }
            }
        }
    }
    if futs.is_empty() {
        return;
    }
    let ((qi, pi, r), _, _) = futures::future::select_all(futs).await;
    if let Some(Queued::Batch { pieces, .. }) = queue.get_mut(qi)
        && let Some(p) = pieces.get_mut(pi)
    {
        p.done = Some(
            r.map_err(|e| Error::Worker(format!("a unit stopped: {e}")))
                .and_then(|r| r),
        );
        p.task = None;
    }
}

fn empty_batch() -> RecordBatch {
    RecordBatch::new_empty(Arc::new(Schema::empty()))
}

fn id_strings(arr: &ArrayRef) -> Vec<Option<String>> {
    if let Some(s) = arr.as_string_opt::<i32>() {
        return (0..s.len())
            .map(|i| (!s.is_null(i)).then(|| s.value(i).to_string()))
            .collect();
    }
    let Ok(c) = arrow::compute::cast(arr, &DataType::Utf8) else {
        return vec![None; arr.len()];
    };
    let s = c.as_string::<i32>();
    (0..s.len())
        .map(|i| (!s.is_null(i)).then(|| s.value(i).to_string()))
        .collect()
}

fn field_has_blob(f: &Field) -> bool {
    if f.metadata().contains_key("fg.blob") {
        return true;
    }
    match f.data_type() {
        DataType::Struct(fs) => fs.iter().any(|c| field_has_blob(c)),
        DataType::List(c) | DataType::LargeList(c) | DataType::FixedSizeList(c, _) => {
            field_has_blob(c)
        }
        _ => false,
    }
}

fn has_blob_field(schema: &Schema) -> bool {
    schema.fields().iter().any(|f| field_has_blob(f))
}

fn deletes_marker(ranges: &[PosRange], ids: &[String], commit: bool) -> Result<Msg> {
    let mut meta = HashMap::new();
    meta.insert(
        META_DELETES.into(),
        serde_json::to_string(ranges).map_err(Error::protocol)?,
    );
    if commit {
        meta.insert(META_COMMIT_DELETES.into(), "1".into());
    }
    let batch = if ids.is_empty() {
        let schema = Arc::new(Schema::new_with_metadata(Vec::<Field>::new(), meta));
        RecordBatch::new_empty(schema)
    } else {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("_id", DataType::Utf8, true)],
            meta,
        ));
        RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(ids.to_vec())) as ArrayRef])
            .map_err(Error::storage)?
    };
    Ok(Msg {
        batch,
        kind: Kind::Deleted,
        fragment: None,
    })
}

fn concat(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let unified = unify(batches)?;
    arrow::compute::concat_batches(&unified[0].schema(), &unified).map_err(Error::storage)
}

fn sort_by_pos(batch: RecordBatch) -> Result<RecordBatch> {
    if batch.num_rows() <= 1 || batch.column_by_name("_pos").is_none() {
        return Ok(batch);
    }
    let pos = positions(&batch);
    if pos.windows(2).all(|w| w[0] <= w[1]) {
        return Ok(batch);
    }
    let mut idx: Vec<u32> = (0..batch.num_rows() as u32).collect();
    idx.sort_by(|&a, &b| pos[a as usize].cmp(&pos[b as usize]));
    take_rows(&batch, &idx)
}

async fn learn_blobs(ctx: &Ctx, batch: &RecordBatch) {
    let (Some(h), Some(b)) = (batch.column_by_name("hash"), batch.column_by_name("bytes")) else {
        return;
    };
    let (Some(h), Some(b)) = (h.as_fixed_size_binary_opt(), b.as_binary_opt::<i64>()) else {
        return;
    };
    let blobs = node_blobs(ctx);
    for i in 0..h.len() {
        if let Ok(k) = <[u8; 32]>::try_from(h.value(i))
            && let Err(e) = blobs.cache(&Key(k), b.value(i)).await
        {
            tracing::debug!("caching a pushed blob: {e}");
        }
    }
}

// plan gap: `Ctx` holds no `Blobs` (for `fetch_blobs`, pushed blobs): one over the lease's store.
pub(crate) fn node_blobs(ctx: &Ctx) -> fg_store::Blobs {
    fg_store::Blobs::new(ctx.tables.store().clone(), None)
}

#[derive(Clone)]
pub struct Outlets {
    pub readers: Arc<Vec<Outlet>>,
    pub live: Option<Arc<LiveLog>>,
    pub publisher: NodePublisher,
    ctx: Arc<Ctx>,
    bases: Arc<tokio::sync::Mutex<BTreeMap<String, OpenBase>>>,
    /// Serializes `Fresh` emission and `FragmentEnd` close so `FragmentEnd` never overtakes rows.
    emit_order: Arc<tokio::sync::Mutex<()>>,
    cells_to: Arc<BTreeMap<String, Sender>>,
    op: Option<String>,
    table: Option<String>,
    stored_table: bool,
    column: Option<(String, bool)>,
    set: Option<String>,
    source: bool,
    is_of: bool,
    last_write: Arc<Mutex<BTreeMap<String, Duration>>>,
}

pub struct Outlet {
    pub to: String,
    pub tx: Sender,
    pub reads: Reads,
}

pub enum Reads {
    Rows,
    Columns(Vec<String>),
    Marked,
}

impl Reads {
    pub fn of(node: &fg_protocol::NodeSpec, table: &str) -> Reads {
        Self::of_with_op(node, None, table)
    }

    pub fn of_with_op(
        node: &fg_protocol::NodeSpec,
        op: Option<&fg_protocol::OpSpec>,
        table: &str,
    ) -> Reads {
        let NodeKind::Call { args, .. } = &node.kind else {
            return Reads::Rows;
        };
        let mut reads = Vec::new();
        for a in args {
            match &a.value {
                ArgValue::Column {
                    table: t, column, ..
                }
                | ArgValue::Stream {
                    table: t,
                    column: Some(column),
                    ..
                } if t == table => reads.push(column.clone()),
                ArgValue::Rows { table: t } | ArgValue::Stream { table: t, .. } if t == table => {
                    return Reads::Rows;
                }
                _ => {}
            }
        }
        if let Some(fg_protocol::Cost::Column(name)) = op
            .and_then(|o| o.options.batch.as_ref())
            .and_then(|b| b.cost.as_ref())
        {
            reads.push(name.clone());
        }
        Reads::Columns(reads)
    }
}

struct OpenBase {
    fragment: FragmentRef,
    rows: Vec<RecordBatch>,
    count: u64,
    bytes: u64,
    target: u64,
    given_ids: bool,
    deletes: Vec<PosRange>,
    depends_on: Vec<DependsOn>,
    first: Option<Instant>,
    yielded: Option<YieldPoint>,
}

const CLAMP_MIN: u64 = 65_536;
const INLINE_PART: u64 = 256 << 10;

impl Outlets {
    pub fn new(
        ctx: &Arc<Ctx>,
        spec: &StageSpec,
        readers: Vec<Outlet>,
        cells_to: BTreeMap<String, Sender>,
    ) -> Outlets {
        let (table, stored_table, column) = match &spec.output {
            Output::Column {
                table,
                column,
                stored,
            } => (Some(table.clone()), true, Some((column.clone(), *stored))),
            Output::Table(t) | Output::Yields(t) => (Some(t.clone()), true, None),
            Output::Unstored(t) => (Some(t.clone()), false, None),
            Output::None => (None, false, None),
        };
        // plan gap: "a live reader reads its output" is taken as: a reader runs in a loop.
        let live = table
            .as_ref()
            .filter(|_| {
                readers.iter().any(|r| {
                    ctx.plan.loop_of(&r.to).is_some()
                        || matches!(
                            ctx.graph.node(&r.to).map(|n| &n.kind),
                            Some(NodeKind::Call {
                                shape: Shape::RowStream | Shape::ExpandStream,
                                ..
                            })
                        )
                })
            })
            .map(|t| ctx.live_log(t));
        let set = ctx
            .lease
            .sets
            .iter()
            .find(|s| s.stages.contains(&spec.node))
            .map(|s| s.set.clone());
        let is_of = matches!(
            ctx.graph.node(&spec.node).map(|n| &n.kind),
            Some(NodeKind::Of { .. })
        );
        Outlets {
            readers: Arc::new(readers),
            live,
            publisher: ctx.publisher.clone(),
            ctx: ctx.clone(),
            bases: Arc::default(),
            emit_order: Arc::default(),
            cells_to: Arc::new(cells_to),
            op: spec.op.as_ref().map(|o| o.name.clone()),
            table,
            stored_table,
            column,
            set,
            source: spec.inputs.is_empty(),
            is_of,
            last_write: Arc::default(),
        }
    }

    pub async fn write(
        &self,
        rows: RecordBatch,
        ids: bool,
        depends_on: Vec<DependsOn>,
    ) -> Result<()> {
        self.write_yielded(rows, ids, depends_on, None).await
    }

    pub async fn write_yielded(
        &self,
        rows: RecordBatch,
        ids: bool,
        depends_on: Vec<DependsOn>,
        yielded: Option<(YieldPoint, String)>,
    ) -> Result<()> {
        self.write_yielded_replacing(rows, ids, depends_on, yielded, vec![])
            .await
    }

    pub(crate) async fn write_yielded_replacing(
        &self,
        rows: RecordBatch,
        ids: bool,
        depends_on: Vec<DependsOn>,
        yielded: Option<(YieldPoint, String)>,
        deletes: Vec<PosRange>,
    ) -> Result<()> {
        let table = self.output_table()?;
        if !depends_on.is_empty() {
            self.bases
                .lock()
                .await
                .entry(table.clone())
                .or_insert_with(|| self.open(&table))
                .depends_on
                .extend(depends_on);
        }
        if !deletes.is_empty() && !self.readers.is_empty() {
            self.emit(deletes_marker(&deletes, &[], true)?).await?;
        }
        self.rows(&table, rows, ids, deletes, yielded)
            .await
            .map(|_| ())
    }

    fn output_table(&self) -> Result<String> {
        self.table
            .clone()
            .ok_or_else(|| Error::Planning("this stage has no output table".into()))
    }

    pub async fn send(&self, mut msg: Msg, fragment: Option<FragmentRef>) -> Result<()> {
        msg.fragment = fragment;
        self.emit(msg).await
    }

    pub async fn cells(&self, cells: RecordBatch, fragment: FragmentRef) -> Result<()> {
        let (Some(table), Some(op)) = (&self.table, &self.op) else {
            return Err(Error::Planning(
                "cells from a stage that computes no column".into(),
            ));
        };
        self.ctx.cells.add(table, fragment, op, cells);
        Ok(())
    }

    pub async fn deletes(&self, ranges: Vec<PosRange>, rows: Option<RecordBatch>) -> Result<()> {
        let table = self.output_table()?;
        if !ranges.is_empty() {
            self.publisher.add(
                new_part(
                    &table,
                    PartKind::Delete,
                    Vec::new(),
                    ranges.clone(),
                    Vec::new(),
                ),
                None,
                None,
            );
        }
        match rows {
            Some(batch) => {
                self.emit(Msg {
                    batch,
                    kind: Kind::Deleted,
                    fragment: None,
                })
                .await
            }
            None if !ranges.is_empty() && !self.readers.is_empty() => {
                self.emit(deletes_marker(&ranges, &[], true)?).await
            }
            None => Ok(()),
        }
    }

    pub async fn emit(&self, msg: Msg) -> Result<()> {
        if let Some(live) = &self.live {
            live.push(&msg)?;
        }
        for r in self.readers.iter() {
            if let Some(m) = part(&r.reads, &msg)? {
                r.tx.send(m).await?;
            }
        }
        Ok(())
    }

    pub(crate) fn has_ordered(&self) -> bool {
        self.live.is_some() || self.readers.iter().any(|r| r.tx.is_ordered())
    }

    pub async fn emit_unordered(&self, msg: Msg) -> Result<()> {
        for r in self.readers.iter().filter(|r| !r.tx.is_ordered()) {
            if let Some(m) = part(&r.reads, &msg)? {
                r.tx.send(m).await?;
            }
        }
        Ok(())
    }

    pub async fn emit_ordered(&self, msg: Msg) -> Result<()> {
        if let Some(live) = &self.live {
            live.push(&msg)?;
        }
        for r in self.readers.iter().filter(|r| r.tx.is_ordered()) {
            if let Some(m) = part(&r.reads, &msg)? {
                r.tx.send(m).await?;
            }
        }
        Ok(())
    }

    pub async fn produced(&self, fragment: Option<FragmentRef>, p: Produced) -> Result<()> {
        let ids = if p.errors.is_empty() {
            Vec::new()
        } else {
            p.rows
                .as_ref()
                .map(|r| strings(r, "_id"))
                .unwrap_or_default()
        };
        self.produced_with(fragment, p, &ids).await
    }

    // plan gap: `produced` has no unit rows; `run_stage` passes their `_id`s beside it.
    pub(crate) async fn produced_with(
        &self,
        fragment: Option<FragmentRef>,
        p: Produced,
        ids: &[Option<String>],
    ) -> Result<()> {
        let op = self.op.clone().unwrap_or_default();
        if let Some(cells) = p
            .cells
            .filter(|c| c.num_rows() > 0 && matches!(self.column, Some((_, true))))
        {
            let resolved = match fragment {
                Some(f) => Some(f),
                None => match self.table.as_deref() {
                    Some(t)
                        if self
                            .ctx
                            .lease
                            .inputs
                            .get(t)
                            .is_some_and(|h| h.version > 0) =>
                    {
                        self.ctx.open_input(t).await.ok().and_then(|ds| {
                            let frags = &ds.manifest().fragments;
                            (frags.len() == 1).then(|| FragmentRef::Id(frags[0].id))
                        })
                    }
                    _ => None,
                },
            };
            if let Some(f) = resolved {
                self.cells(cells, f).await?;
            } else {
                tracing::warn!("cells of {op} without a fragment: skipped op-file write");
            }
        }
        report_errors(&self.ctx, &op, p.call.as_deref(), ids, &p.errors);
        match p.rows {
            Some(batch) if self.column.is_some() || !self.stored_table => {
                let fields = batch.schema().fields().clone();
                let batch = crate::execution::util::replace_schema(
                    batch,
                    Arc::new(Schema::new(fields)),
                )?;
                self.emit(Msg {
                    batch,
                    kind: Kind::Fresh,
                    fragment,
                })
                .await?
            }
            Some(rows) => {
                let meta = rows.schema().metadata().clone();
                let deletes: Vec<PosRange> = match meta.get(META_DELETES) {
                    Some(j) => serde_json::from_str(j).map_err(Error::protocol)?,
                    None => Vec::new(),
                };
                let given = meta.get(META_GIVEN_IDS).is_some_and(|v| v == "1");
                let fields = rows.schema().fields().clone();
                let rows = crate::execution::util::replace_schema(
                    rows,
                    Arc::new(Schema::new(fields)),
                )?;
                match rows.num_rows() {
                    0 => self.deletes(deletes, None).await?,
                    _ => self
                        .rows(&self.output_table()?, rows, given, deletes, None)
                        .await
                        .map(|_| ())?,
                }
            }
            None => {}
        }
        for (frag, batch) in p.replayed {
            if batch.num_rows() > 0 {
                self.emit(Msg {
                    batch,
                    kind: Kind::Replayed,
                    fragment: Some(frag),
                })
                .await?;
            }
        }
        if let Some(entries) = p.entries.filter(|e| e.num_rows() > 0) {
            self.publisher.add_cache_entries(&op, entries);
        }
        if p.seconds > self.ctx.config.commit_interval.as_secs_f64() {
            self.due(true).await?;
            self.publisher.trigger(Trigger::SlowRow);
        }
        Ok(())
    }

    fn open(&self, table: &str) -> OpenBase {
        // plan gap: the planned rows of spec 5.7 are not in the lease: a job's base files clamp
        // at the floor; sources and `follow=True` jobs at `FRAGMENT_ROWS`.
        let target = if self.source || self.ctx.plan.follow {
            fg_store::tables::compact::FRAGMENT_ROWS
        } else {
            CLAMP_MIN
        };
        let fragment = self.publisher.new_fragment(table);
        OpenBase {
            fragment,
            rows: Vec::new(),
            count: 0,
            bytes: 0,
            target,
            given_ids: false,
            deletes: Vec::new(),
            depends_on: Vec::new(),
            first: None,
            yielded: None,
        }
    }

    pub async fn rows(
        &self,
        table: &str,
        rows: RecordBatch,
        given_ids: bool,
        deletes: Vec<PosRange>,
        yielded: Option<(YieldPoint, String /* producer */)>,
    ) -> Result<FragmentRef> {
        let _order = self.emit_order.lock().await;
        let (fragment, full) = {
            let mut bases = self.bases.lock().await;
            let b = bases
                .entry(table.to_string())
                .or_insert_with(|| self.open(table));
            b.count += rows.num_rows() as u64;
            b.bytes += batch_bytes(&rows) as u64;
            b.given_ids |= given_ids;
            b.deletes.extend(deletes);
            b.yielded = yielded.map(|(p, _)| p).or(b.yielded.take());
            b.first.get_or_insert_with(Instant::now);
            b.rows.push(rows.clone());
            (
                b.fragment,
                b.count >= b.target || b.bytes >= self.ctx.config.commit_bytes,
            )
        };
        self.emit(Msg {
            batch: rows,
            kind: Kind::Fresh,
            fragment: Some(fragment),
        })
        .await?;
        if full {
            self.close_base_locked(table, Some(Trigger::FragmentClosed))
                .await?;
        }
        Ok(fragment)
    }

    pub async fn close_base(&self, table: &str, why: Trigger) -> Result<()> {
        let _order = self.emit_order.lock().await;
        self.close_base_locked(table, Some(why)).await
    }

    /// Closes an open base file without triggering a publish (caller flushes immediately).
    pub(crate) async fn close_base_quiet(&self, table: &str) -> Result<()> {
        let _order = self.emit_order.lock().await;
        self.close_base_locked(table, None).await
    }

    async fn close_base_locked(&self, table: &str, why: Option<Trigger>) -> Result<()> {
        let Some(b) = self.bases.lock().await.remove(table) else {
            return Ok(());
        };
        if b.rows.is_empty() {
            if !b.deletes.is_empty() {
                self.publisher.add(
                    new_part(table, PartKind::Delete, Vec::new(), b.deletes, b.depends_on),
                    None,
                    None,
                );
                if let Some(why) = why {
                    self.publisher.trigger(why);
                }
            }
            return Ok(());
        }
        let (rows, out) = (concat(&b.rows)?, output_schema(&self.ctx, table)?);
        let rows = if rows.num_rows() > 1 && rows.column_by_name("_pos").is_some() {
            let pos = positions(&rows);
            if pos.windows(2).all(|w| w[0] <= w[1]) {
                rows
            } else {
                let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
                order.sort_by(|&a, &b| pos[a as usize].cmp(&pos[b as usize]));
                take_rows(&rows, &order)?
            }
        } else {
            rows
        };
        fg_store::tables::schema::check_kinds(table, &out, rows.schema().as_ref())?;
        let n = rows.num_rows() as u64;
        let ids = if b.given_ids {
            Some(ids_batch(&rows)?)
        } else {
            None
        };
        let mut known = Vec::new();
        fg_store::refs::batch_blobs(&rows, &mut known);
        let kind = if b.deletes.is_empty() {
            PartKind::Append
        } else {
            PartKind::Update
        };
        let yielded = b.yielded.map(|p| (p.call.clone(), p));
        let body = if b.bytes < INLINE_PART && !self.publisher.budget_full() {
            let changed = rows.schema().fields().iter().any(|f| {
                out.field_with_name(f.name())
                    .map_or(true, |s| s.data_type() != f.data_type())
            });
            let file = FileRef {
                files: Vec::new(),
                rows: n,
                fragment: b.fragment,
                pos: pos_bounds(&rows),
            };
            (
                file,
                PartBody {
                    schema: changed.then(|| rows.schema()),
                    inline: Some(rows),
                    ids,
                    known,
                    yielded,
                },
            )
        } else {
            let started = Instant::now();
            let (file, schema) = fg_store::tables::write::write_fragment(
                self.ctx.tables.store(),
                table,
                &out,
                b.fragment,
                rows,
            )
            .await?;
            self.last_write
                .lock()
                .insert(table.to_string(), started.elapsed());
            (
                file,
                PartBody {
                    inline: None,
                    ids,
                    schema,
                    known,
                    yielded,
                },
            )
        };
        self.publisher.add_with(
            new_part(table, kind, vec![body.0], b.deletes, b.depends_on),
            body.1,
        )?;
        let end = Kind::FragmentEnd {
            fragment: b.fragment,
            rows: n,
        };
        self.emit(Msg {
            batch: empty_batch(),
            kind: end,
            fragment: Some(b.fragment),
        })
        .await?;
        if let Some(why) = why {
            self.publisher.trigger(why);
        }
        Ok(())
    }

    pub(crate) async fn drop_ids(&self, table: &str, ids: &[String]) {
        if ids.is_empty() {
            return;
        }
        let gone: std::collections::HashSet<&str> = ids.iter().map(String::as_str).collect();
        let mut bases = self.bases.lock().await;
        let Some(b) = bases.get_mut(table) else {
            return;
        };
        let mut kept = Vec::new();
        for r in b.rows.drain(..) {
            let keep: BooleanArray = strings(&r, "_id")
                .into_iter()
                .map(|id| Some(!id.as_deref().is_some_and(|id| gone.contains(id))))
                .collect();
            match arrow::compute::filter_record_batch(&r, &keep) {
                Ok(r) if r.num_rows() > 0 => kept.push(r),
                Ok(_) => {}
                Err(e) => tracing::warn!("drop_ids: {e}"),
            }
        }
        b.count = kept.iter().map(|r| r.num_rows() as u64).sum();
        b.bytes = kept.iter().map(|r| batch_bytes(r) as u64).sum();
        b.rows = kept;
    }

    pub(crate) async fn drop_ranges_returning(
        &self,
        table: &str,
        ranges: &[PosRange],
    ) -> Vec<RecordBatch> {
        let mut dropped = Vec::new();
        if ranges.is_empty() {
            return dropped;
        }
        let mut bases = self.bases.lock().await;
        let Some(b) = bases.get_mut(table) else {
            return dropped;
        };
        let mut kept = Vec::new();
        for r in b.rows.drain(..) {
            let at = positions(&r);
            let mut keep_flags = Vec::with_capacity(r.num_rows());
            let mut drop_flags = Vec::with_capacity(r.num_rows());
            for p in &at {
                let hit = ranges.iter().any(|rg| *p >= rg.lo && *p < rg.hi);
                keep_flags.push(Some(!hit));
                drop_flags.push(Some(hit));
            }
            let keep: BooleanArray = keep_flags.into_iter().collect();
            let drop_mask: BooleanArray = drop_flags.into_iter().collect();
            if drop_mask.true_count() > 0
                && let Ok(d) = arrow::compute::filter_record_batch(&r, &drop_mask)
                && d.num_rows() > 0
            {
                dropped.push(d);
            }
            match arrow::compute::filter_record_batch(&r, &keep) {
                Ok(r) if r.num_rows() > 0 => kept.push(r),
                Ok(_) => {}
                Err(e) => tracing::warn!("drop_ranges_returning: {e}"),
            }
        }
        b.count = kept.iter().map(|r| r.num_rows() as u64).sum();
        b.bytes = kept.iter().map(|r| batch_bytes(r) as u64).sum();
        b.rows = kept;
        dropped
    }

    pub async fn drop_after(&self, call: &str, pos: u64) {
        self.drop_from(call, pos.saturating_add(1)).await;
    }

    pub(crate) async fn drop_from_returning(
        &self,
        call: &str,
        from_pos: u64,
    ) -> Vec<RecordBatch> {
        let mut dropped = Vec::new();
        for b in self.bases.lock().await.values_mut() {
            let mut kept = Vec::new();
            for r in b.rows.drain(..) {
                let (calls, at) = (strings(&r, "_call"), positions(&r));
                let mut keep_flags = Vec::with_capacity(r.num_rows());
                let mut drop_flags = Vec::with_capacity(r.num_rows());
                for i in 0..r.num_rows() {
                    let k = calls[i].as_deref() != Some(call)
                        || at[i].last().is_none_or(|p| (*p as u64) < from_pos);
                    keep_flags.push(Some(k));
                    drop_flags.push(Some(!k));
                }
                let keep: BooleanArray = keep_flags.into_iter().collect();
                let drop_mask: BooleanArray = drop_flags.into_iter().collect();
                if drop_mask.true_count() > 0
                    && let Ok(d) = arrow::compute::filter_record_batch(&r, &drop_mask)
                    && d.num_rows() > 0
                {
                    dropped.push(d);
                }
                match arrow::compute::filter_record_batch(&r, &keep) {
                    Ok(r) if r.num_rows() > 0 => kept.push(r),
                    Ok(_) => {}
                    Err(e) => tracing::warn!("drop_from: {e}"),
                }
            }
            b.count = kept.iter().map(|r| r.num_rows() as u64).sum();
            b.bytes = kept.iter().map(|r| batch_bytes(r) as u64).sum();
            b.rows = kept;
        }
        dropped
    }

    pub async fn drop_from(&self, call: &str, from_pos: u64) {
        let dropped = self.drop_from_returning(call, from_pos).await;
        if !self.readers.is_empty() {
            let dropped_ids: Vec<String> = dropped
                .iter()
                .flat_map(|b| strings(b, "_id").into_iter().flatten())
                .collect();
            let range = PosRange {
                lo: vec![from_pos as i64],
                hi: vec![i64::MAX],
                call: Some(call.to_string()),
            };
            if let Ok(m) = deletes_marker(&[range], &dropped_ids, false) {
                let _ = self.emit(m).await;
            }
        }
    }

    pub async fn idle(&self) -> Result<()> {
        if !self.ctx.plan.follow {
            return Ok(());
        }
        if !self.is_of {
            self.close_all(Trigger::Idle).await?;
        }
        self.due(false).await?;
        self.publisher.trigger(Trigger::Idle);
        Ok(())
    }

    pub async fn tick(&self, now: Instant) -> Result<()> {
        let interval = self.ctx.config.commit_interval;
        let due: Vec<String> = {
            let (bases, last) = (self.bases.lock().await, self.last_write.lock());
            let t =
                |table: &String| interval.max(10 * last.get(table).copied().unwrap_or_default());
            bases
                .iter()
                .filter(|(k, b)| b.first.is_some_and(|f| now.duration_since(f) >= t(k)))
                .map(|(k, _)| k.clone())
                .collect()
        };
        for t in due {
            self.close_base(&t, Trigger::Interval).await?;
        }
        self.due(false).await
    }

    async fn close_all(&self, why: Trigger) -> Result<()> {
        let tables: Vec<String> = self.bases.lock().await.keys().cloned().collect();
        for t in tables {
            self.close_base(&t, why).await?;
        }
        Ok(())
    }

    async fn close_all_quiet(&self) -> Result<()> {
        let tables: Vec<String> = self.bases.lock().await.keys().cloned().collect();
        for t in tables {
            self.close_base_quiet(&t).await?;
        }
        Ok(())
    }

    // plan gap: `CellWriters::due` writes every due file of the lease's shared writers.
    async fn due(&self, end: bool) -> Result<()> {
        if self.column.is_none() {
            return Ok(());
        }
        let only = self
            .table
            .as_deref()
            .zip(self.op.as_deref());
        self.ctx.cells.set_budget_full(self.publisher.budget_full());
        for (part, inline, schema) in self
            .ctx
            .cells
            .due(self.ctx.tables.store(), Instant::now(), end, only)
            .await?
        {
            self.publisher.add_with(
                part,
                PartBody {
                    inline,
                    ids: None,
                    schema,
                    known: Vec::new(),
                    yielded: None,
                },
            )?;
        }
        Ok(())
    }

    pub async fn end(self, why: Trigger) -> Result<()> {
        self.publisher.start_cache_uploads();
        let publish_now = why != Trigger::Idle
            || self.ctx.plan.follow
            || self.live.is_some()
            || self.table.is_none();
        if publish_now {
            self.close_all(why).await?;
        } else {
            self.close_all_quiet().await?;
        }
        self.due(true).await?;
        if let Some(live) = &self.live {
            live.close();
        }
        if publish_now {
            self.publisher.trigger(why);
        }
        Ok(())
    }
}

pub(crate) async fn committed_matching_ranges(
    ctx: &Ctx,
    table: &str,
    ranges: &[PosRange],
) -> Result<Vec<RecordBatch>> {
    let Ok((head, body)) = ctx.control.head(table, None).await else {
        return Ok(Vec::new());
    };
    if head.version == 0 {
        return Ok(Vec::new());
    }
    let ds = ctx.tables.open(table, &head, &body).await?;
    let mut stream = fg_store::tables::read::scan(
        &ds,
        &[],
        None,
        fg_store::tables::read::Order::Pos,
    )?;
    let mut out = Vec::new();
    while let Some(b) = stream.next().await {
        let b = b.map_err(Error::sql)?;
        if b.num_rows() == 0 {
            continue;
        }
        let pos = positions(&b);
        let calls = strings(&b, "_call");
        let mask: BooleanArray = (0..b.num_rows())
            .map(|i| {
                let hit = ranges.iter().any(|r| {
                    let call_ok = r
                        .call
                        .as_ref()
                        .is_none_or(|want| calls[i].as_deref() == Some(want.as_str()));
                    call_ok && pos[i] >= r.lo && pos[i] < r.hi
                });
                Some(hit)
            })
            .collect();
        if mask.true_count() > 0 {
            out.push(arrow::compute::filter_record_batch(&b, &mask).map_err(Error::storage)?);
        }
    }
    Ok(out)
}

pub(crate) fn new_part(
    table: &str,
    kind: PartKind,
    files: Vec<FileRef>,
    deletes: Vec<PosRange>,
    depends_on: Vec<DependsOn>,
) -> Part {
    let table = table.to_string();
    Part {
        table,
        seq: 0,
        kind,
        files,
        inline: None,
        pack: None,
        deletes,
        ids: None,
        schema: None,
        schema_version: 0,
        depends_on,
        known: None,
    }
}

fn ids_batch(rows: &RecordBatch) -> Result<RecordBatch> {
    let pos = rows
        .column_by_name("_pos")
        .cloned()
        .unwrap_or_else(|| fg_store::tables::columns::pos_array(positions(rows)));
    RecordBatch::try_from_iter([
        (
            "file",
            Arc::new(UInt16Array::from(vec![0u16; rows.num_rows()])) as ArrayRef,
        ),
        ("_id", Arc::new(StringArray::from(strings(rows, "_id")))),
        ("_pos", pos),
        (
            "_parent",
            Arc::new(StringArray::from(strings(rows, "_parent"))),
        ),
    ])
    .map_err(Error::storage)
}

fn pos_bounds(rows: &RecordBatch) -> Option<(Vec<i64>, Vec<i64>)> {
    let p = positions(rows);
    Some((p.iter().min()?.clone(), p.iter().max()?.clone()))
}

// plan gap: the encoding of `OutputHead.schema` is not named: an IPC schema message is read,
// empty bytes or no head being a new table.
pub(crate) fn output_schema(ctx: &Ctx, table: &str) -> Result<SchemaRef> {
    let Some(head) = ctx.lease.outputs.get(table) else {
        return Ok(Arc::new(Schema::empty()));
    };
    let bytes = ctx.body.get(head.schema)?;
    if bytes.is_empty() {
        return Ok(Arc::new(Schema::empty()));
    }
    let s = arrow::ipc::convert::try_schema_from_ipc_buffer(bytes)
        .map_err(|e| Error::Protocol(format!("output schema of {table}: {e}")))?;
    Ok(Arc::new(s))
}

/// kept: `E/stages/table.rs:154-202`: a reader's part, without rows whose read cells failed.
fn part(reads: &Reads, msg: &Msg) -> Result<Option<Msg>> {
    let schema = msg.batch.schema();
    let failed: Vec<usize> = (0..schema.fields().len())
        .filter(|i| schema.field(*i).name().starts_with(FAILED))
        .collect();
    if !matches!(msg.kind, Kind::Fresh | Kind::Replayed)
        || failed.is_empty()
        || matches!(reads, Reads::Marked)
    {
        return Ok(Some(msg.clone()));
    }
    let mut drop = vec![false; msg.batch.num_rows()];
    for i in &failed {
        let column = &schema.field(*i).name()[FAILED.len()..];
        if matches!(reads, Reads::Columns(r) if !r.iter().any(|c| c == column)) {
            continue;
        }
        let f = msg.batch.column(*i).as_boolean();
        for (j, d) in drop.iter_mut().enumerate() {
            *d |= f.is_valid(j) && f.value(j);
        }
    }
    let keep: Vec<u32> = (0..drop.len() as u32)
        .filter(|j| !drop[*j as usize])
        .collect();
    if keep.is_empty() {
        return Ok(None);
    }
    let strip_failed = |col: &str| match reads {
        Reads::Columns(r) => r.iter().any(|c| c == col),
        Reads::Rows => true,
        Reads::Marked => false,
    };
    let visible: Vec<usize> = (0..schema.fields().len())
        .filter(|i| {
            let name = schema.field(*i).name();
            !name.starts_with(FAILED) || !strip_failed(&name[FAILED.len()..])
        })
        .collect();
    let batch = take_rows(&msg.batch, &keep)?
        .project(&visible)
        .map_err(Error::storage)?;
    Ok(Some(Msg {
        batch,
        kind: msg.kind.clone(),
        fragment: msg.fragment,
    }))
}

pub fn hit_cells(rows: &RecordBatch, probe: &Probe) -> Result<Produced> {
    let values = probe
        .values
        .column_by_name("value")
        .ok_or_else(|| Error::Storage("op cache probe without a value column".into()))?;
    let v = arrow::compute::take(
        values.as_ref(),
        &UInt32Array::from(probe.hits.clone()),
        None,
    )
    .map_err(Error::storage)?;
    let mut cols = vec![("value", v)];
    if let Some(p) = rows.column_by_name("_pos") {
        cols.insert(0, ("_pos", p.clone()));
    }
    Ok(Produced {
        cells: Some(RecordBatch::try_from_iter(cols).map_err(Error::storage)?),
        ..Produced::empty()
    })
}

/// The key of `LeaseSpec.coverage`: "<table>/<consumer>" (spec 3: uncovered fragments per
/// (table, consumer)); the coordinator's `plan::coverage_key` is the same. A pair the lease
/// does not list counts as uncovered.
pub(crate) fn coverage_key(table: &str, consumer: &str) -> String {
    format!("{table}/{consumer}")
}

/// (table, consumer) of a stage's coverage (spec 5.36): a column's consumer is the column
/// on its table (as the coordinator lists it); any other stage's is its node on its input.
fn coverage_consumer(spec: &StageSpec) -> Option<(String, String)> {
    match &spec.output {
        Output::Column { table, column, .. } => Some((table.clone(), column.clone())),
        _ => Some((spec.inputs.first()?.clone(), spec.node.clone())),
    }
}

fn covered(ctx: &Ctx, table: &str, consumer: &str, fragment: FragmentRef) -> bool {
    if ctx.plan.follow || ctx.plan.limit.is_some() {
        return false;
    }
    let FragmentRef::Id(f) = fragment else {
        return false;
    };
    ctx.lease
        .coverage
        .get(&coverage_key(table, consumer))
        .is_some_and(|uncovered| !uncovered.contains(&f))
}

async fn covered_rows(ctx: &Ctx, spec: &StageSpec, done: &[FragmentRef]) -> Vec<Covered> {
    let (Some(op), Some((table, consumer))) = (&spec.op, coverage_consumer(spec)) else {
        return Vec::new();
    };
    // Coverage is of the fragments the stage read: a column's own table only.
    if spec.inputs.first() != Some(&table) {
        return Vec::new();
    }
    let Some(NodeKind::Call { args, key_base, .. }) = ctx.graph.node(&spec.node).map(|n| &n.kind)
    else {
        return Vec::new();
    };
    if !matches!(spec.shape, Shape::Row | Shape::RowStream | Shape::Expand) {
        return Vec::new();
    }
    let in_rows_mode = ctx
        .lease
        .sets
        .iter()
        .find(|s| s.stages.contains(&spec.node))
        .is_some_and(|s| {
            s.mode == SplitMode::Rows
                && ctx.own_range(&s.set).is_none_or(|(lo, hi, after)| {
                    lo != 0 || hi + 1 != ctx.lease.partitions || after.is_some()
                })
        });
    let base_key = ctx.plan.coded(&op.name, *key_base);
    let (base, version) = (
        base_key.to_hex(),
        ctx.lease.inputs.get(&table).map_or(0, |h| h.version),
    );
    let reads: Vec<(String, fg_store::coverage::Read)> = args
        .iter()
        .filter_map(|a| match &a.value {
            ArgValue::Column {
                table: t,
                column,
                fields,
            } if t == &table => {
                let mut path = vec![column.clone()];
                path.extend(fields.iter().cloned());
                Some((a.param.clone(), fg_store::coverage::Read::Path(path)))
            }
            ArgValue::Rows { table: t } if t == &table => Some((
                a.param.clone(),
                fg_store::coverage::Read::Rows {
                    except: computed_columns(ctx, args),
                },
            )),
            _ => None,
        })
        .collect();
    let cov_consumer = fg_store::coverage::Consumer {
        name: consumer.clone(),
        base: base_key,
        reads,
        keeps_rows: spec.shape == Shape::Expand,
    };
    let ds_and_spec = match ctx.open_input(&table).await {
        Ok(ds) => {
            let s = cov_consumer.spec(&ds);
            Some((ds, s))
        }
        Err(_) => None,
    };
    let spec_json = ds_and_spec
        .as_ref()
        .and_then(|(_, s)| serde_json::to_value(s).ok())
        .unwrap_or(serde_json::Value::Null);
    let mut seen = BTreeSet::new();
    let new = |f: &FragmentRef| {
        let digest = match (f, &ds_and_spec) {
            (FragmentRef::Id(id), Some((ds, s))) => ds
                .get_fragment(*id as usize)
                .map(|frag| fg_store::coverage::Coverage::digest(frag.metadata(), s))
                .unwrap_or_default(),
            _ => String::new(),
        };
        Covered {
            table: table.clone(),
            consumer: consumer.clone(),
            fragment: *f,
            base: base.clone(),
            digest,
            version,
            spec: spec_json.clone(),
        }
    };
    done.iter()
        .filter(|f| {
            (!in_rows_mode
                || matches!(f, FragmentRef::Job { generation, .. } if *generation == ctx.lease.generation))
                && seen.insert(**f)
                && ctx.cells.failed(&table, **f) == 0
        })
        .map(new)
        .collect()
}

pub fn keys(
    ctx: &Ctx,
    node: &str,
    args: &[ArgSpec],
    batch: &RecordBatch,
    values: &[ResolvedValue],
    key_base: Key,
) -> Result<Vec<StoredKey>> {
    let (arrays, _) = call_args(node, args, batch, &computed_columns(ctx, args), values)?;
    let extra = ctx
        .plan
        .calls
        .get(node)
        .map(|c| c.streams.clone())
        .unwrap_or_default();
    Ok(
        fg_store::cache::keys::cell_keys(&key_base, &arrays, &extra, batch.num_rows())
            .into_iter()
            .map(StoredKey::from)
            .collect(),
    )
}

pub(crate) fn computed_columns(ctx: &Ctx, args: &[ArgSpec]) -> Vec<String> {
    let table = args.iter().find_map(|a| match &a.value {
        ArgValue::Rows { table } => ctx.graph.table(table),
        _ => None,
    });
    table
        .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default()
}

// plan gap: `Unit.keys` are `StoredKey`s (16 B) while `seed` and `Owner.key` take a `Key`:
// the stored key zero-padded (deterministic per cell).
pub(crate) fn full_key(k: &StoredKey) -> Key {
    let mut b = [0u8; 32];
    b[..16].copy_from_slice(&k.0);
    Key(b)
}

pub fn call_args(
    node: &str,
    args: &[ArgSpec],
    batch: &RecordBatch,
    computed: &[String],
    values: &[ResolvedValue],
) -> Result<(Vec<ArrayRef>, RecordBatch)> {
    let id = batch
        .column_by_name("_id")
        .cloned()
        .ok_or_else(|| Error::Storage("batch without _id".into()))?;
    let (mut arrays, mut fields, mut cols) = (
        Vec::new(),
        vec![Field::new("_id", DataType::Utf8, true)],
        vec![id],
    );
    for a in args {
        let (arr, meta, hashed) = match &a.value {
            ArgValue::Column { column, fields, .. } => {
                let (a, m) = extract(batch, column, fields);
                (a, m, true)
            }
            ArgValue::Rows { .. } => (row_struct(batch, computed)?, Default::default(), true),
            ArgValue::Value { .. } => {
                let v = values.iter().find(|v| v.param == a.param).ok_or_else(|| {
                    Error::Planning(format!("node {node}: Value {} was not resolved", a.param))
                })?;
                let zeros = UInt32Array::from(vec![0u32; batch.num_rows()]);
                (
                    arrow::compute::take(&v.array, &zeros, None).map_err(Error::storage)?,
                    v.metadata.clone(),
                    false,
                )
            }
            ArgValue::Const { .. } | ArgValue::Secret { .. } | ArgValue::Stream { .. } => continue,
        };
        if hashed {
            arrays.push(arr.clone());
        }
        fields.push(Field::new(&a.param, arr.data_type().clone(), true).with_metadata(meta));
        cols.push(arr);
    }
    Ok((
        arrays,
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?,
    ))
}

#[derive(Clone)]
pub struct ResolvedValue {
    pub param: String,
    pub array: ArrayRef,
    pub metadata: HashMap<String, String>,
}

pub async fn resolve_value_args(
    ctx: &Ctx,
    args: &[ArgSpec],
    key_base: Key,
) -> Result<(Vec<ResolvedValue>, Key)> {
    let (mut values, mut key) = (Vec::new(), key_base);
    for a in args {
        let ArgValue::Value { node } = &a.value else {
            continue;
        };
        let (blob, batch) = ctx.value(node).await?;
        key = fg_core::Hasher::new("fg-value")
            .raw(&key.0)
            .field(a.param.as_bytes())
            .raw(blob.to_hex().as_bytes())
            .finish();
        let metadata = batch.schema().field(0).metadata().clone();
        values.push(ResolvedValue {
            param: a.param.clone(),
            array: batch.column(0).clone(),
            metadata,
        });
    }
    Ok((values, key))
}

pub(crate) async fn init_values_key(ctx: &Ctx, op: &OpSpec, key_base: Key) -> Result<Key> {
    let mut key = key_base;
    for iv in &op.init_values {
        let (blob, _) = ctx
            .value(&iv.node)
            .await
            .map_err(|e| Error::Planning(format!("op {}: init Value: {e}", op.name)))?;
        key = fg_core::Hasher::new("fg-init")
            .raw(&key.0)
            .raw(blob.to_hex().as_bytes())
            .finish();
    }
    Ok(key)
}

pub struct Attempt<R> {
    pub resp: R,
    pub rows: Vec<u32>,
}

const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(30);

fn retry_delay(backoff: Duration, elapsed: Duration) -> Duration {
    backoff.max(elapsed / 2).min(MAX_RETRY_BACKOFF)
}

/// kept: `E/stages/mod.rs:127-174`: failed rows (and transient/worker crashes) again after a
/// doubling backoff, up to `retries` attempts.
pub async fn with_retries<R, F, Fut>(
    input: &RecordBatch,
    retries: u32,
    errors: impl Fn(&R) -> &[RowError],
    mut attempt: F,
) -> Result<(Vec<Attempt<R>>, Vec<RowError>)>
where
    F: FnMut(Vec<u32>, RecordBatch) -> Fut,
    Fut: std::future::Future<Output = Result<R>>,
{
    let max_tries = retries.max(1);
    let mut rows: Vec<u32> = (0..input.num_rows() as u32).collect();
    let (mut started, mut backoff) = (Instant::now(), Duration::from_millis(100));
    let (mut attempts, mut failures) = (Vec::new(), Vec::new());
    for tries in 1..=max_tries {
        let batch = if tries == 1 {
            input.clone()
        } else {
            take_rows(input, &rows)?
        };
        let resp = match attempt(rows.clone(), batch).await {
            Ok(r) => r,
            Err(e @ (Error::Worker(_) | Error::Transient { .. })) if tries < max_tries => {
                tracing::warn!("attempt {tries}/{max_tries} failed transiently: {e}");
                tokio::time::sleep(retry_delay(backoff, started.elapsed())).await;
                (backoff, started) = ((backoff * 2).min(MAX_RETRY_BACKOFF), Instant::now());
                continue;
            }
            Err(e) => return Err(e),
        };
        let mut bad = vec![false; rows.len()];
        failures.clear();
        for e in errors(&resp) {
            if let Some(b) = bad.get_mut(e.row as usize) {
                *b = true;
                failures.push(RowError {
                    row: rows[e.row as usize],
                    attempt: tries,
                    ..e.clone()
                });
            }
        }
        let failed: Vec<u32> = rows
            .iter()
            .zip(&bad)
            .filter(|(_, b)| **b)
            .map(|(r, _)| *r)
            .collect();
        attempts.push(Attempt { resp, rows });
        rows = failed;
        if rows.is_empty() || tries >= max_tries {
            break;
        }
        tokio::time::sleep(retry_delay(backoff, started.elapsed())).await;
        (backoff, started) = ((backoff * 2).min(MAX_RETRY_BACKOFF), Instant::now());
    }
    Ok((attempts, failures))
}

// plan gap: `Receiver` has no public peek, so the 1 ms `wait` cannot hold back a message;
// this joins what `recv_batch_counted` finds queued (≤ `max_rows`, ≤ its 1 MiB).
pub async fn joined(
    rx: &mut Receiver,
    max_rows: usize,
    max_bytes: usize,
    wait: Duration,
) -> Result<Option<(Msg, u32)>> {
    let _ = (max_bytes, wait);
    rx.recv_batch_counted(max_rows).await
}

pub async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Worker(format!("a blocking task panicked: {e}")))?
}

// plan gap: `prefetch(ctx, batch)` has no op, which `fetch_blobs` takes; it is passed.
async fn prefetch(ctx: &Ctx, op: &str, batch: &RecordBatch) {
    let mut hashes = Vec::new();
    fg_store::refs::batch_blobs(batch, &mut hashes);
    if !hashes.is_empty()
        && let Err(e) = ctx.workers.fetch_blobs(op, &node_blobs(ctx), &hashes).await
    {
        tracing::debug!("prefetching blobs of {op}: {e}");
    }
}

fn utc_now(n: usize) -> ArrayRef {
    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![now_us(); n]).with_timezone("UTC"))
}

fn texts<'a>(v: impl IntoIterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(v))
}

pub fn report_errors(
    ctx: &Ctx,
    op: &str,
    call: Option<&str>,
    ids: &[Option<String>],
    errors: &[RowError],
) {
    if errors.is_empty() {
        return;
    }
    let n = errors.len();
    let column = ctx
        .graph
        .nodes
        .iter()
        .find(|n| matches!(&n.kind, NodeKind::Call { op: o, .. } if o == op))
        .and_then(|node| {
            ctx.graph.tables.iter().find_map(|t| {
                t.columns
                    .iter()
                    .find(|c| c.node == node.id)
                    .map(|c| format!("{}.{}", t.name, c.name))
            })
        });
    let id = |e: &RowError| ids.get(e.row as usize).cloned().flatten();
    let unfit = |e: &RowError| e.error_type == "_Unfit";
    let message = |e: &RowError| match unfit(e) {
        true => format!(
            "{}: {}, for row {}",
            column.as_deref().unwrap_or(op),
            e.message,
            id(e).unwrap_or_default()
        ),
        false => e.message.clone(),
    };
    let (messages, row_ids): (Vec<String>, Vec<Option<String>>) =
        errors.iter().map(|e| (message(e), id(e))).unzip();
    let mut fields: Vec<Field> = fg_store::system::errors_schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(Field::new("_id", DataType::Utf8, true));
    let attempts: ArrayRef = Arc::new(UInt32Array::from_iter_values(
        errors.iter().map(|e| e.attempt),
    ));
    let types = texts(errors.iter().map(|e| {
        Some(if unfit(e) {
            "ValueError"
        } else {
            e.error_type.as_str()
        })
    }));
    let cols = vec![
        texts(vec![Some(ctx.job.as_str()); n]),
        texts(vec![Some(op); n]),
        texts(vec![call; n]),
        attempts,
        types,
        texts(messages.iter().map(|m| Some(m.as_str()))),
        texts(errors.iter().map(|e| Some(e.traceback.as_str()))),
        utc_now(n),
        texts(row_ids.iter().map(Option::as_deref)),
    ];
    match RecordBatch::try_new(Arc::new(Schema::new(fields)), cols) {
        Ok(rows) => ctx.publisher.record("fg.errors", rows),
        Err(e) => tracing::error!("fg.errors rows of {op}: {e}"),
    }
}

pub fn report_logs(ctx: &Ctx, op: &str, worker: &str, logs: &[LogLine]) {
    if logs.is_empty() {
        return;
    }
    let (n, process) = (logs.len(), std::process::id().to_string());
    let cols = vec![
        texts(vec![Some(ctx.job.as_str()); n]),
        texts(vec![Some(op); n]),
        texts(vec![Some(worker); n]),
        texts(vec![Some(process.as_str()); n]),
        utc_now(n),
        texts(logs.iter().map(|l| Some(l.stream.as_str()))),
        texts(logs.iter().map(|l| Some(l.line.as_str()))),
    ];
    match RecordBatch::try_new(fg_store::system::logs_schema(), cols) {
        Ok(rows) => ctx.publisher.record("fg.logs", rows),
        Err(e) => tracing::error!("fg.logs rows of {op}: {e}"),
    }
}

pub async fn args_text(ctx: &Ctx, args: &[ArgSpec]) -> Result<Arc<Vec<(String, String)>>> {
    let mut out = Vec::with_capacity(args.len());
    for a in args {
        let dotted = |parts: Vec<&String>| {
            parts
                .into_iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(".")
        };
        let text = match &a.value {
            ArgValue::Const { text, .. } => text.clone(),
            ArgValue::Column {
                table,
                column,
                fields,
            } => dotted([table, column].into_iter().chain(fields).collect()),
            ArgValue::Rows { table } => table.clone(),
            ArgValue::Stream {
                table,
                column,
                fields,
            } => dotted(std::iter::once(table).chain(column).chain(fields).collect()),
            ArgValue::Value { node } => ctx.value(node).await?.0.to_hex(),
            ArgValue::Secret { name } => format!("secret('{name}')"),
        };
        out.push((a.param.clone(), text));
    }
    Ok(Arc::new(out))
}

#[derive(Default)]
pub struct Hits(Mutex<Option<Summed>>);

struct Summed {
    started: i64,
    rows: [u64; 3],
    call_key: Option<Key>,
    many: bool,
}

impl Hits {
    pub fn is_empty(&self) -> bool {
        self.0.lock().is_none()
    }

    pub fn add(&self, rows_in: u64, rows_out: u64, rows_cached: u64, call: Option<Key>) {
        let mut s = self.0.lock();
        let s = s.get_or_insert_with(|| Summed {
            started: now_us(),
            rows: [0; 3],
            call_key: call,
            many: call.is_none(),
        });
        s.rows = [
            s.rows[0] + rows_in,
            s.rows[1] + rows_out,
            s.rows[2] + rows_cached,
        ];
        s.many |= call.is_none() || s.call_key != call;
    }

    pub fn record(
        &self,
        ctx: &Ctx,
        op: &str,
        op_key: Key,
        args: Option<Arc<Vec<(String, String)>>>,
    ) {
        let Some(s) = self.0.lock().take() else {
            return;
        };
        let call_key = s.call_key.filter(|_| !s.many).map(|k| k.to_hex());
        report_call(
            ctx,
            CallEvent {
                id: fg_core::new_call_id(),
                job: ctx.job.clone(),
                op: op.to_string(),
                op_key: op_key.to_hex(),
                call_key,
                partition: 0,
                worker: String::new(),
                attempt: 1,
                started: s.started,
                finished: Some(now_us()),
                status: "succeeded".into(),
                rows_in: s.rows[0],
                rows_out: s.rows[1],
                rows_cached: s.rows[2],
                cursor: None,
                gpu_seconds: 0.0,
                times: None,
                args,
            },
        );
    }
}

pub fn report_call(ctx: &Ctx, e: CallEvent) {
    report_calls(ctx, std::slice::from_ref(&e));
}

pub fn report_calls(ctx: &Ctx, events: &[CallEvent]) {
    if events.is_empty() {
        return;
    }
    match fg_store::system::calls_rows(events) {
        Ok(rows) => ctx.publisher.record("calls_recent", rows),
        Err(err) => tracing::error!("calls_recent rows of {}: {err}", events[0].op),
    }
}

pub fn call_partition(ctx: &Ctx, rows: &RecordBatch, i: usize) -> u32 {
    let root = ["_parent", "_id"].iter().find_map(|c| {
        let a = rows.column_by_name(c)?.as_string_opt::<i32>()?;
        a.is_valid(i).then(|| a.value(i))
    });
    fg_core::partition_of(root.unwrap_or(""), ctx.lease.partitions)
}

pub fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

#[derive(Clone, Copy, Default)]
#[allow(dead_code)]
struct Worked {
    compute: Duration,
    queued: Duration,
}

struct ChunkRows {
    rows: AtomicUsize,
    min: usize,
    max: usize,
}

impl ChunkRows {
    fn new(min: usize, max: usize) -> ChunkRows {
        let min = min.clamp(1, max.max(1));
        ChunkRows {
            rows: AtomicUsize::new(min),
            min,
            max: max.max(min),
        }
    }

    fn rows(&self) -> usize {
        self.rows.load(Ordering::Relaxed)
    }

    fn finished(&self, rows: usize, worked: Worked, _wall: Duration) {
        let fit = (rows as f64 * CHUNK_TIME.as_secs_f64() / worked.compute.as_secs_f64().max(1e-6))
            as usize;
        self.rows.store(
            fit.min(2 * self.rows()).clamp(self.min, self.max),
            Ordering::Relaxed,
        );
    }
}

const CHUNK_TIME: Duration = Duration::from_millis(100);

pub(crate) const FAILED: &str = "__fg_failed:";

/// Partitions parent rows `0..hit_counts.len()` into contiguous `[start..end)` slices such
/// that each multi-parent slice holds at most `max_children` cached child entries, while any
/// single parent with more than `max_children` entries is isolated into its own 1-parent slice.
fn expand_parent_slices(hit_counts: &[usize], max_children: usize) -> Vec<(usize, usize)> {
    let n = hit_counts.len();
    if n == 0 {
        return Vec::new();
    }
    let cap = max_children.max(1);
    let mut out = Vec::new();
    let mut start = 0;
    let mut acc = 0usize;
    for (i, &c) in hit_counts.iter().enumerate() {
        if i > start && (acc + c > cap || c > cap) {
            out.push((start, i));
            start = i;
            acc = 0;
        }
        acc += c;
        if c > cap {
            out.push((start, i + 1));
            start = i + 1;
            acc = 0;
        }
    }
    if start < n {
        out.push((start, n));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn err(row: u32) -> RowError {
        RowError {
            row,
            attempt: 1,
            error_type: "E".into(),
            message: "m".into(),
            traceback: String::new(),
            out_of_memory: false,
        }
    }

    fn batch(n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "v",
            Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())) as ArrayRef,
        )])
        .unwrap()
    }

    #[tokio::test]
    async fn with_retries_sends_only_failed_rows_again_and_keeps_their_last_error() {
        let input = batch(4);
        let mut calls = Vec::new();
        let (attempts, failed) = with_retries(
            &input,
            3,
            |r: &Vec<RowError>| r.as_slice(),
            |rows, b| {
                calls.push(rows.clone());
                let n = b.num_rows();
                async move {
                    // Row 1 always fails, row 3 only on the first attempt.
                    Ok(rows
                        .iter()
                        .enumerate()
                        .filter(|(_, r)| **r == 1 || (**r == 3 && n == 4))
                        .map(|(j, _)| err(j as u32))
                        .collect())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(calls, vec![vec![0, 1, 2, 3], vec![1, 3], vec![1]]);
        assert_eq!(attempts.len(), 3);
        assert_eq!(failed.len(), 1);
        assert_eq!((failed[0].row, failed[0].attempt), (1, 3));
    }

    #[test]
    fn a_reader_does_not_get_rows_whose_read_cell_failed() {
        let b = RecordBatch::try_from_iter([
            ("v", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (
                "__fg_failed:c",
                Arc::new(BooleanArray::from(vec![false, true, false])) as ArrayRef,
            ),
        ])
        .unwrap();
        let msg = Msg {
            batch: b,
            kind: Kind::Fresh,
            fragment: None,
        };
        let got = part(&Reads::Columns(vec!["c".into()]), &msg)
            .unwrap()
            .unwrap();
        assert_eq!(got.batch.num_rows(), 2);
        assert!(got.batch.column_by_name("__fg_failed:c").is_none());
        assert_eq!(
            part(&Reads::Columns(vec!["d".into()]), &msg)
                .unwrap()
                .unwrap()
                .batch
                .num_rows(),
            3
        );
        assert!(
            part(&Reads::Marked, &msg)
                .unwrap()
                .unwrap()
                .batch
                .column_by_name("__fg_failed:c")
                .is_some()
        );
    }

    #[test]
    fn chunk_rows_double_while_fast_and_shrink_when_slow() {
        let c = ChunkRows::new(2, 64);
        c.finished(
            2,
            Worked {
                compute: Duration::from_millis(1),
                queued: Duration::ZERO,
            },
            Duration::ZERO,
        );
        assert_eq!(c.rows(), 4);
        c.finished(
            4,
            Worked {
                compute: Duration::from_millis(400),
                queued: Duration::ZERO,
            },
            Duration::ZERO,
        );
        assert_eq!(c.rows(), 2);
    }

    #[test]
    fn hit_cells_take_the_probe_values_at_the_hit_rows() {
        let values = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
        )])
        .unwrap();
        let p = hit_cells(
            &batch(2),
            &Probe {
                hits: vec![Some(1), Some(0)],
                values,
                all: Vec::new(),
            },
        )
        .unwrap();
        let v = p
            .cells
            .unwrap()
            .column_by_name("value")
            .unwrap()
            .as_primitive::<arrow::datatypes::Int64Type>()
            .values()
            .to_vec();
        assert_eq!(v, vec![20, 10]);
    }

    #[test]
    fn hits_sum_into_one_row_with_one_call_key_only_when_all_share_it() {
        let h = Hits::default();
        h.add(1, 1, 1, Some(Key([1; 32])));
        h.add(2, 2, 2, Some(Key([1; 32])));
        assert_eq!(
            h.0.lock().as_ref().map(|s| (s.rows[0], s.many)),
            Some((3, false))
        );
        h.add(1, 1, 1, Some(Key([2; 32])));
        assert!(h.0.lock().as_ref().unwrap().many);
    }

    #[test]
    fn retry_delay_is_capped_after_long_queue_wait_or_timeout() {
        assert_eq!(
            retry_delay(Duration::from_millis(100), Duration::from_secs(1)),
            Duration::from_millis(500)
        );
        assert_eq!(
            retry_delay(Duration::from_millis(100), Duration::from_secs(3 * 3600)),
            MAX_RETRY_BACKOFF
        );
        assert_eq!(
            retry_delay(Duration::from_secs(60), Duration::ZERO),
            MAX_RETRY_BACKOFF
        );
    }

    #[test]
    fn split_credit_releases_coalesced_credits_once_at_halfway_despite_stragglers() {
        let credit = SplitCredit::new(10, 4);
        let mut released = Vec::new();
        for _ in 0..10 {
            released.push(credit.finish_one());
        }
        assert_eq!(released, vec![0, 0, 0, 0, 4, 0, 0, 0, 0, 0]);
        assert_eq!(released.iter().sum::<u32>(), 4);

        let single = SplitCredit::new(1, 3);
        assert_eq!(single.finish_one(), 3);
        assert_eq!(single.finish_one(), 0);
    }

    #[test]
    fn expand_parent_slices_bounds_children_and_isolates_mega_parents() {
        // All misses or within cap: single slice.
        assert_eq!(expand_parent_slices(&[0, 0, 0, 0], 100), vec![(0, 4)]);
        assert_eq!(expand_parent_slices(&[30, 0, 70], 100), vec![(0, 3)]);
        // Multiple parents exceeding cap: contiguous slices each <= cap.
        assert_eq!(
            expand_parent_slices(&[60, 50, 40, 30, 80], 100),
            vec![(0, 1), (1, 3), (3, 4), (4, 5)]
        );
        // Single mega-parent (> cap) is isolated in its own 1-parent slice.
        assert_eq!(
            expand_parent_slices(&[20, 500, 30, 0, 60], 100),
            vec![(0, 1), (1, 2), (2, 5)]
        );
    }
}
