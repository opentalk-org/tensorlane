//! Actors (design §3.11): one stream call per rank over the call log `<name>`; rank 0 replies.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, StructArray};
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType, Field, Fields, Schema};
use async_trait::async_trait;
use fg_core::{Error, Key, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_graph::streaming::{CallCursor, PassRead, ReadOrder, StreamRead};
use fg_protocol::{
    CallPlan, CallRecord, CallStatus, NodeKind, NodeSpec, Notice, OpSpec, PosRange, WireError,
};
use fg_store::system::CallEvent;
use fg_store::tables::columns::{
    KEY_COLUMN, SystemColumns, YIELD_IDVAL, YIELD_INDEX, YIELD_ROW, key_array, key_at,
    with_system_columns,
};
use fg_store::tables::read;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::sync::{Notify, broadcast, mpsc, oneshot};
use tokio::task::JoinSet;

use crate::execution::runtime::Ctx;
use crate::execution::stage::{
    Outlets, Produced, StageSpec, Unit, UnitKind, Variant, args_text, now_us, report_call,
    report_errors, report_logs,
};
use crate::execution::stream::Group;
use crate::execution::util::{set_column, strings};
use crate::execution::worker::{RowError, StreamChunk, StreamFeed, StreamRequest};

pub const UNANSWERED: usize = 64;
const CALLS: &str = "calls";
pub(crate) const RAISED: &str = "fieldgraph.workers.worker:Raised";
const MAX_RECENT_LOG: usize = 1024;

pub struct ActorCall {
    pub handle: String,
    pub client: String,
    pub index: u64,
    pub method: String,
    pub args: RecordBatch,
    pub hash: Key,
    pub reply: oneshot::Sender<Result<Reply>>,
}

pub enum ActorMsg {
    Call(ActorCall),
    Stop {
        handle: String,
        reply: oneshot::Sender<Result<()>>,
    },
    Detach {
        handle: String,
    },
    Flush {
        reply: oneshot::Sender<Result<u64>>,
    },
}

pub struct Reply {
    pub outcome: Outcome,
    pub committed: u64,
}

#[derive(Clone)]
pub enum Outcome {
    Value(RecordBatch),
    Raised(RecordBatch),
    Failed(String),
}

#[derive(Default)]
pub struct Actors {
    running: Mutex<HashMap<String, (String, mpsc::Sender<ActorMsg>)>>,
    changed: Notify,
}

impl Actors {
    pub fn get(&self, name: &str) -> Option<(String, mpsc::Sender<ActorMsg>)> {
        self.running.lock().get(name).cloned()
    }

    pub async fn wait(
        &self,
        name: &str,
        job: Option<&str>,
        timeout: Duration,
    ) -> Option<mpsc::Sender<ActorMsg>> {
        let until = tokio::time::Instant::now() + timeout;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some((_, tx)) = self.get(name).filter(|(j, _)| job.is_none_or(|w| w == j)) {
                return Some(tx);
            }
            tokio::time::timeout_at(until, changed).await.ok()?;
        }
    }

    fn register(&self, name: &str, job: &str, tx: mpsc::Sender<ActorMsg>) {
        self.running
            .lock()
            .insert(name.to_string(), (job.to_string(), tx));
        self.changed.notify_waiters();
    }

    fn unregister(&self, name: &str, job: &str) {
        let mut r = self.running.lock();
        if r.get(name).is_some_and(|(j, _)| j == job) {
            r.remove(name);
        }
    }
}

pub(crate) struct CallRows {
    state: Mutex<RowsState>,
    grew: Notify,
    drained: Notify,
}

struct RowsState {
    rows: VecDeque<RecordBatch>,
    base: u64,
    read: Vec<u64>,
    closed: bool,
}

const HELD_ROWS: usize = 2;

impl CallRows {
    fn new(ranks: u32) -> Arc<CallRows> {
        let state = RowsState {
            rows: VecDeque::new(),
            base: 0,
            read: vec![0; ranks as usize],
            closed: false,
        };
        Arc::new(CallRows {
            state: Mutex::new(state),
            grew: Notify::new(),
            drained: Notify::new(),
        })
    }

    async fn push(&self, row: RecordBatch) {
        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            {
                let mut st = self.state.lock();
                if st.rows.len() < HELD_ROWS {
                    st.rows.push_back(row);
                    break;
                }
            }
            drained.await;
        }
        self.grew.notify_waiters();
    }

    pub(crate) fn close(&self) {
        self.state.lock().closed = true;
        self.grew.notify_waiters();
    }

    async fn read(&self, rank: usize, offset: u64) -> Result<Option<RecordBatch>> {
        loop {
            let grew = self.grew.notified();
            tokio::pin!(grew);
            grew.as_mut().enable();
            {
                let mut st = self.state.lock();
                st.read[rank] = offset;
                let low = st.read.iter().copied().min().unwrap_or(0);
                let gone = (low.saturating_sub(st.base) as usize).min(st.rows.len());
                if gone > 0 {
                    st.rows.drain(..gone);
                    st.base += gone as u64;
                    self.drained.notify_waiters();
                }
                if offset < st.base + st.rows.len() as u64 {
                    let rows: Vec<RecordBatch> = st
                        .rows
                        .iter()
                        .skip((offset - st.base) as usize)
                        .cloned()
                        .collect();
                    return arrow::compute::concat_batches(&rows[0].schema(), &rows)
                        .map(Some)
                        .map_err(Error::storage);
                }
                if st.closed {
                    return Ok(None);
                }
            }
            grew.await;
        }
    }
}

struct RankFeed {
    rows: Arc<CallRows>,
    rank: usize,
}

impl StreamFeed for RankFeed {
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let bad = param != CALLS || pass != 0;
        Box::pin(async move {
            if bad {
                return Err(Error::Worker(format!(
                    "an actor reads its calls once, as {CALLS:?}"
                )));
            }
            self.rows.read(self.rank, offset).await
        })
    }
}

enum Ran {
    Reply(RecordBatch),
    Raised(RecordBatch),
    Died(String),
}

#[derive(Default)]
struct Log {
    len: u64,
    committed: u64,
    stale: bool,
    skipped: BTreeSet<u64>,
    recent: BTreeMap<u64, RecordBatch>,
    types: HashMap<String, DataType>,
}

type Driver = (String, String);

pub struct ActorOp {
    node: Arc<NodeSpec>,
    op: Arc<OpSpec>,
    plan: CallPlan,
    table: String,
    resume_type: Option<String>,
    actors: Arc<Actors>,
    call_id: String,
    started: i64,
    out: Option<Outlets>,
    state: tokio::sync::Mutex<ActorState>,
}

struct ActorState {
    rx: Option<mpsc::Receiver<ActorMsg>>,
    attempt: u32,
    group: Option<Group>,
    driver: Option<Driver>,
    log: Log,
    notices: broadcast::Receiver<Notice>,
    // plan gap: how `serve` ended, for the final `CallRecord` of `end`.
    ended: Option<CallStatus>,
    recorded: bool,
}

fn gone(name: &str) -> Error {
    Error::NotFound(format!("actor {name:?} is not running"))
}

fn first_str(b: &RecordBatch, col: &str) -> Option<String> {
    strings(b, col).into_iter().next().flatten()
}

fn one_col(f: Field, col: ArrayRef) -> Result<RecordBatch> {
    RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![col]).map_err(Error::storage)
}

impl ActorOp {
    pub fn new(
        ctx: &Ctx,
        spec: &StageSpec,
        index: &GraphIndex<'_>,
        actors: Arc<Actors>,
        out: Outlets,
    ) -> Result<ActorOp> {
        let node = index.try_node(&spec.node)?;
        let NodeKind::Call { op, .. } = &node.kind else {
            return Err(Error::Planning(format!("{} is not a call", node.id)));
        };
        let op = Arc::new(index.op(op)?.clone());
        let Some(plan) = ctx.plan.calls.get(&node.id).cloned() else {
            return Err(Error::Planning(format!("{} has no call plan", node.id)));
        };
        let Some(table) = index.table_of(&node.id).map(str::to_string) else {
            return Err(Error::Planning(format!(
                "actor {} has no call log",
                node.id
            )));
        };
        let (tx, rx) = mpsc::channel(UNANSWERED);
        actors.register(&table, &ctx.job, tx);
        let state = ActorState {
            rx: Some(rx),
            attempt: 1,
            group: None,
            driver: None,
            log: Log::default(),
            notices: ctx.control.committed(),
            ended: None,
            recorded: false,
        };
        Ok(ActorOp {
            node: Arc::new(node.clone()),
            resume_type: crate::execution::resume::resume_type(&op),
            op,
            plan,
            table,
            actors,
            call_id: new_call_id(),
            started: now_us(),
            out: Some(out),
            state: tokio::sync::Mutex::new(state),
        })
    }

    fn out(&self) -> Result<&Outlets> {
        self.out.as_ref().ok_or_else(|| gone(&self.table))
    }

    async fn latest_dataset(&self, ctx: &Ctx) -> Result<Option<lance::Dataset>> {
        match ctx.control.head(&self.table, None).await {
            Ok((head, body)) if head.version > 0 => {
                Ok(Some(ctx.tables.open(&self.table, &head, &body).await?))
            }
            Ok(_) | Err(Error::NotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    // plan gap: `CallPlan` has no cursor, so calls an earlier lease skipped are replayed.
    async fn open_log(&self, s: &mut ActorState, ctx: &Ctx) -> Result<()> {
        s.log = Log {
            stale: self.plan.replaces.is_some(),
            ..Log::default()
        };
        let ds = if ctx
            .lease
            .inputs
            .get(&self.table)
            .is_some_and(|h| h.version > 0)
        {
            Some(ctx.open_input(&self.table).await?)
        } else {
            self.latest_dataset(ctx).await?
        };
        if let Some(ds) = ds {
            for f in Schema::from(ds.schema())
                .fields()
                .iter()
                .filter(|f| ["args", "reply"].contains(&f.name().as_str()))
            {
                s.log.types.insert(f.name().clone(), f.data_type().clone());
            }
            s.log.len = ds.count_rows(None).await.map_err(Error::storage)? as u64;
            s.log.committed = s.log.len;
            // Restore skipped/failed calls (rows with NULL reply) so re-lease does not replay them.
            if ds.schema().field("reply").is_some() {
                use futures::TryStreamExt;
                let cols = vec!["_id".to_string(), "reply".to_string()];
                if let Ok(mut stream) = read::scan(&ds, &cols, None, read::Order::Any) {
                    while let Ok(Some(b)) = stream.try_next().await {
                        if let Some(reply) = b.column_by_name("reply") {
                            for (i, id) in strings(&b, "_id").into_iter().enumerate() {
                                if reply.is_null(i)
                                    && let Some(k) = id.and_then(|s| s.parse::<u64>().ok())
                                {
                                    s.log.skipped.insert(k);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn commit_log(&self, s: &mut ActorState, ctx: &Ctx) -> Result<()> {
        self.out()?.close_base_quiet(&self.table).await?;
        if ctx
            .publisher
            .flush()
            .await?
            .versions
            .iter()
            .any(Option::is_none)
        {
            return Err(Error::Fenced);
        }
        s.log.committed = s.log.len;
        Ok(())
    }

    async fn serve(&self, s: &mut ActorState, ctx: &Ctx) -> Result<()> {
        let Some(mut rx) = s.rx.take() else {
            return Ok(());
        };
        let idle = ctx.plan.idle_ms.map(Duration::from_millis);
        let mut last = tokio::time::Instant::now();
        let mut notices_open = true;
        let outcome: Result<Option<oneshot::Sender<Result<()>>>> = loop {
            let msg = tokio::select! {
                m = rx.recv() => m,
                n = s.notices.recv(), if notices_open => {
                    notices_open = !matches!(n, Err(broadcast::error::RecvError::Closed));
                    for r in n.iter().flat_map(|n| n.0.ranges.iter()).filter(|r| r.table == self.table) {
                        s.log.committed = s.log.committed.max(r.hi.min(s.log.len));
                    }
                    continue;
                }
                _ = tokio::time::sleep_until(last + idle.unwrap_or_default()), if idle.is_some() => None,
                _ = ctx.cancelled() => break Err(Error::Cancelled),
            };
            match msg {
                None => break Ok(None),
                Some(ActorMsg::Call(mut c)) => {
                    let (tx, mut answer) = oneshot::channel();
                    let reply = std::mem::replace(&mut c.reply, tx);
                    let r = self.take_call(s, ctx, c).await;
                    let ended = r
                        .as_ref()
                        .err()
                        .map_or_else(|| gone(&self.table), |e| WireError::from(e).to_error());
                    let _ = reply.send(answer.try_recv().unwrap_or(Err(ended)));
                    if let Err(e) = r {
                        break Err(e);
                    }
                }
                Some(ActorMsg::Flush { reply }) => {
                    let r = self.commit_log(s, ctx).await;
                    let _ = reply.send(r.map(|_| s.log.len));
                }
                Some(ActorMsg::Stop { handle, reply }) => {
                    if s.driver.as_ref().is_none_or(|d| d.0 == handle) {
                        break Ok(Some(reply));
                    }
                    let _ = reply.send(Ok(()));
                }
                Some(ActorMsg::Detach { handle }) => {
                    s.driver = s.driver.take().filter(|d| d.0 != handle)
                }
            }
            last = tokio::time::Instant::now();
        };
        self.actors.unregister(&self.table, &ctx.job);
        rx.close();
        let ended = || {
            outcome
                .as_ref()
                .err()
                .map_or_else(|| gone(&self.table), |e| WireError::from(e).to_error())
        };
        while let Ok(m) = rx.try_recv() {
            match m {
                ActorMsg::Call(c) => drop(c.reply.send(Err(ended()))),
                ActorMsg::Stop { reply, .. } => drop(reply.send(Ok(()))),
                ActorMsg::Flush { reply } => drop(reply.send(Err(gone(&self.table)))),
                ActorMsg::Detach { .. } => {}
            }
        }
        if let Some(g) = s.group.take() {
            g.stop(outcome.is_err()).await;
        }
        s.ended = Some(match &outcome {
            Ok(_) => CallStatus::Succeeded,
            Err(Error::Cancelled) => CallStatus::Cancelled,
            Err(_) => CallStatus::Failed,
        });
        let stopped = outcome?;
        self.record_end(s, ctx, CallStatus::Succeeded).await;
        self.commit_log(s, ctx).await?;
        let _ = stopped.map(|reply| reply.send(Ok(())));
        Ok(())
    }

    async fn take_call(&self, s: &mut ActorState, ctx: &Ctx, c: ActorCall) -> Result<()> {
        if let Some(d) = s.driver.as_ref().filter(|d| d.0 != c.handle) {
            let e = format!(
                "actor {:?} is driven by another handle, from client {}",
                self.table, d.1
            );
            let _ = c.reply.send(Err(Error::PermissionDenied(format!(
                "{e}; one handle drives an actor at a time"
            ))));
            return Ok(());
        }
        s.driver
            .get_or_insert_with(|| (c.handle.clone(), c.client.clone()));
        if s.log.stale && s.log.len > 0 {
            self.rewind(s, ctx, 0).await?;
        }
        s.log.stale = false;
        let k = c.index;
        if k > s.log.len {
            let e = format!(
                "call {k} of actor {:?} is past the end of its log ({} calls)",
                self.table, s.log.len
            );
            let _ = c.reply.send(Err(Error::NotFound(e)));
            return Ok(());
        }
        if k < s.log.len {
            let row = self.row(s, ctx, k).await?;
            let hash = row
                .column_by_name(KEY_COLUMN)
                .and_then(|h| key_at(h.as_ref(), 0));
            if hash == Some(StoredKey::from(c.hash)) {
                let why = format!(
                    "call {k} of actor {:?} ({}) raised or failed when it ran",
                    self.table, c.method
                );
                let outcome = match reply_record(&row)? {
                    Some(r) => Outcome::Value(r),
                    None => Outcome::Failed(format!("{why}; fg.errors has why")),
                };
                self.answer(s, c.reply, outcome);
                return Ok(());
            }
            self.rewind(s, ctx, k).await?;
        }
        self.run_new(s, ctx, c).await
    }

    fn answer(&self, s: &ActorState, reply: oneshot::Sender<Result<Reply>>, outcome: Outcome) {
        let _ = reply.send(Ok(Reply {
            outcome,
            committed: s.log.committed,
        }));
    }

    // plan gap: `drop_after` cannot name row 0: the base file closes and one whole-range Delete drops rows ≥ k.
    async fn rewind(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<()> {
        let out = self.out()?;
        out.close_base_quiet(&self.table).await?;
        out.deletes(
            vec![PosRange {
                lo: vec![k as i64],
                hi: vec![i64::MAX],
                call: None,
            }],
            None,
        )
        .await?;
        s.log.len = k;
        s.log.committed = s.log.committed.min(k);
        s.log.skipped.retain(|i| *i < k);
        s.log.recent.split_off(&k);
        if s.group
            .as_ref()
            .and_then(|g| g.actor.as_ref())
            .is_some_and(|a| a.1 > k)
            && let Some(g) = s.group.take()
        {
            g.stop(true).await;
        }
        self.commit_log(s, ctx).await?;
        Ok(())
    }

    async fn run_new(&self, s: &mut ActorState, ctx: &Ctx, c: ActorCall) -> Result<()> {
        let k = c.index;
        let row = call_row(k, &c.method, &c.args)?;
        let mut died = 0u32;
        let (outcome, reply) = loop {
            ctx.check_cancelled()?;
            self.at(s, ctx, k).await?;
            match self.run_row(s, ctx, row.clone()).await? {
                Ran::Reply(r) => break (Outcome::Value(r.clone()), Some(r)),
                Ran::Raised(r) => {
                    self.report_raised(ctx, k, &r);
                    break (Outcome::Raised(r), None);
                }
                Ran::Died(why) => {
                    died += 1;
                    let spent = died >= self.op.options.retries.max(1);
                    self.failed_attempt(s, ctx, k, &why, spent.then_some(died))
                        .await?;
                    if spent {
                        s.log.skipped.insert(k);
                        let m = format!(
                            "call {k} of actor {:?} ({}) failed {died} times: {why}",
                            self.table, c.method
                        );
                        break (Outcome::Failed(m), None);
                    }
                }
            }
        };
        let resume = reply.as_ref().is_some_and(|r| {
            self.resume_type.is_some() && first_str(r, "type") == self.resume_type
        });
        let files = reply
            .as_ref()
            .is_some_and(|r| r.schema().fields().iter().any(|f| holds_files(f)));
        self.write(s, ctx, k, &c, reply.as_ref()).await?;
        if resume || files || s.log.skipped.contains(&k) {
            self.commit_log(s, ctx).await?;
        }
        self.answer(s, c.reply, outcome);
        Ok(())
    }

    fn report_error(
        &self,
        ctx: &Ctx,
        k: u64,
        attempt: u32,
        kind: String,
        message: String,
        traceback: String,
    ) {
        let e = RowError {
            row: 0,
            attempt,
            error_type: kind,
            message,
            traceback,
            out_of_memory: false,
        };
        report_errors(
            ctx,
            &self.op.name,
            Some(&self.call_id),
            &[Some(k.to_string())],
            &[e],
        );
    }

    async fn failed_attempt(
        &self,
        s: &mut ActorState,
        ctx: &Ctx,
        k: u64,
        why: &str,
        spent: Option<u32>,
    ) -> Result<()> {
        if let Some(attempts) = spent {
            self.report_error(
                ctx,
                k,
                attempts,
                "ProcessDied".into(),
                why.to_string(),
                String::new(),
            );
        }
        let args = match &self.node.kind {
            NodeKind::Call { args, .. } => Some(args_text(ctx, args).await?),
            _ => None,
        };
        report_call(
            ctx,
            CallEvent {
                id: self.call_id.clone(),
                job: ctx.job.clone(),
                op: self.op.name.clone(),
                op_key: fg_graph::group_op_key(&self.op.op_key, self.plan.ranks).to_hex(),
                call_key: Some(self.plan.call_key.to_hex()),
                partition: 0,
                worker: "default".into(),
                attempt: s.attempt,
                started: self.started,
                finished: Some(now_us()),
                status: "failed".into(),
                rows_in: s.log.len,
                rows_out: s.log.len,
                rows_cached: 0,
                cursor: None,
                gpu_seconds: 0.0,
                times: None,
                args,
            },
        );
        s.attempt += 1;
        if let Some(g) = s.group.take() {
            g.stop(true).await;
        }
        Ok(())
    }

    fn report_raised(&self, ctx: &Ctx, k: u64, raised: &RecordBatch) {
        let f = |n: &str| first_str(raised, n).unwrap_or_default();
        self.report_error(ctx, k, 1, f("error_type"), f("message"), f("traceback"));
    }

    async fn write(
        &self,
        s: &mut ActorState,
        ctx: &Ctx,
        k: u64,
        c: &ActorCall,
        reply: Option<&RecordBatch>,
    ) -> Result<()> {
        let reply: ArrayRef = match reply {
            Some(r) => Arc::new(StructArray::from(r.clone())),
            None => Arc::new(StructArray::new_null(
                Fields::from(vec![Field::new("type", DataType::Utf8, true)]),
                1,
            )),
        };
        let args = c.args.column(0).clone();
        let (args_field, args) = fit(
            &self.table,
            c.args.schema().field(0).clone(),
            args,
            &mut s.log.types,
        )?;
        let reply_field = Field::new("reply", reply.data_type().clone(), true);
        let (reply_field, reply) = fit(&self.table, reply_field, reply, &mut s.log.types)?;
        let user = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("method", DataType::Utf8, true),
                args_field,
                reply_field,
            ])),
            vec![
                Arc::new(StringArray::from(vec![c.method.as_str()])),
                args,
                reply,
            ],
        )
        .map_err(Error::storage)?;
        let system = SystemColumns {
            ids: vec![k.to_string()],
            positions: vec![vec![k as i64]],
            job: Some(ctx.job.clone()),
            parents: None,
            call: Some(self.call_id.clone()),
            source: None,
        };
        let rows = with_system_columns(system, &user)?;
        let rows = set_column(
            &rows,
            KEY_COLUMN,
            key_array([Some(StoredKey::from(c.hash))]),
            Default::default(),
        )?;
        self.out()?.write(rows.clone(), true, vec![]).await?;
        s.log.recent.insert(k, rows);
        s.log.len = k + 1;
        if s.log.recent.len() > MAX_RECENT_LOG {
            let cutoff = s.log.committed.min(k.saturating_sub(MAX_RECENT_LOG as u64));
            s.log.recent.retain(|&idx, _| idx >= cutoff);
        }
        Ok(())
    }

    async fn row(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<RecordBatch> {
        if !s.log.recent.contains_key(&k) {
            if k >= s.log.committed {
                self.commit_log(s, ctx).await?;
            }
            if let Some(ds) = self.latest_dataset(ctx).await? {
                let ids: Vec<String> = (k..(k + 256).min(s.log.len))
                    .map(|i| i.to_string())
                    .collect();
                let columns: Vec<String> =
                    ds.schema().fields.iter().map(|f| f.name.clone()).collect();
                let batch = read::by_ids(&ds, &StringArray::from(ids), &columns).await?;
                for (i, id) in strings(&batch, "_id").into_iter().enumerate() {
                    if let Some(ik) = id.and_then(|s| s.parse::<u64>().ok()) {
                        s.log.recent.entry(ik).or_insert_with(|| batch.slice(i, 1));
                    }
                }
            }
        }
        let missing = || Error::NotFound(format!("row {k} of actor {:?}", self.table));
        s.log.recent.get(&k).cloned().ok_or_else(missing)
    }

    async fn at(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<()> {
        let mut deaths = 0u32;
        while let Some(why) = self.catch_up(s, ctx, k).await? {
            deaths += 1;
            self.check_deaths(deaths, k, &why)?;
            if let Some(g) = s.group.take() {
                g.stop(true).await;
            }
            tokio::time::sleep(Duration::from_millis(100 * deaths as u64)).await;
        }
        Ok(())
    }

    async fn catch_up(&self, s: &mut ActorState, ctx: &Ctx, k: u64) -> Result<Option<String>> {
        let at = s
            .group
            .as_ref()
            .and_then(|g| g.actor.as_ref())
            .map(|a| a.1)
            .filter(|at| *at <= k);
        let from = match at {
            Some(at) => at,
            None => {
                if let Some(g) = s.group.take() {
                    g.stop(true).await;
                }
                let (from, resume) = self.resume_before(s, ctx, k).await?;
                match self.start(ctx, resume).await {
                    Ok(g) => s.group = Some(g),
                    Err(Error::Cancelled) => return Err(Error::Cancelled),
                    Err(e) => return Ok(Some(e.to_string())),
                }
                s.group
                    .as_mut()
                    .and_then(|g| g.actor.as_mut())
                    .expect("an actor group")
                    .1 = from;
                from
            }
        };
        let todo: Vec<u64> = (from..k).filter(|i| !s.log.skipped.contains(i)).collect();
        for i in todo {
            let logged = self.row(s, ctx, i).await?;
            let Some(method) = first_str(&logged, "method") else {
                continue;
            };
            let args = match logged.column_by_name("args") {
                Some(col) => {
                    let args = one_col(
                        Field::new("args", col.data_type().clone(), true),
                        col.clone(),
                    )?;
                    unpacked(&args, "args")?.unwrap_or(args)
                }
                None => one_col(
                    Field::new("args", DataType::Null, true),
                    arrow::array::new_null_array(&DataType::Null, 1),
                )?,
            };
            if let Ran::Died(why) = self.run_row(s, ctx, call_row(i, &method, &args)?).await? {
                return Ok(Some(why));
            }
        }
        if let Some(a) = s.group.as_mut().and_then(|g| g.actor.as_mut()) {
            a.1 = k;
        }
        Ok(None)
    }

    // plan gap: the kept text names call k, so this takes it.
    fn check_deaths(&self, deaths: u32, k: u64, why: &str) -> Result<()> {
        if deaths >= self.op.options.retries.max(1) * 4 {
            return Err(Error::Worker(format!(
                "actor {} keeps dying before it reaches call {k}: {why}",
                self.table
            )));
        }
        Ok(())
    }

    async fn resume_before(
        &self,
        s: &mut ActorState,
        ctx: &Ctx,
        k: u64,
    ) -> Result<(u64, Option<RecordBatch>)> {
        let Some(t) = self.resume_type.as_deref().filter(|_| k > 0) else {
            return Ok((0, None));
        };
        let mut best: Option<(u64, RecordBatch)> = None;
        for (i, row) in s.log.recent.range(..k).rev() {
            if let Some(r) =
                reply_record(row)?.filter(|r| first_str(r, "type").as_deref() == Some(t))
            {
                best = Some((*i + 1, r));
                break;
            }
        }
        if let Some((point, row)) =
            crate::execution::resume::last_resume(ctx, &self.plan, 0, &self.call_id).await?
            && point.pos < k
            && best.as_ref().is_none_or(|(b, _)| point.pos + 1 > *b)
            && let Some(r) = reply_record(&row)?
        {
            best = Some((point.pos + 1, r));
        }
        if s.log.committed > 0
            && best.as_ref().is_none_or(|(b, _)| *b <= s.log.committed)
            && let Some(ds) = self.latest_dataset(ctx).await?
            && ds.schema().field("reply").is_some()
        {
            use futures::TryStreamExt;
            let cols = vec!["_id".to_string(), "reply".to_string()];
            let mut stream = read::scan(&ds, &cols, None, read::Order::Any)?;
            while let Some(b) = stream.try_next().await.map_err(Error::storage)? {
                for (row_idx, id) in strings(&b, "_id").into_iter().enumerate() {
                    let Some(i) = id.and_then(|s| s.parse::<u64>().ok()) else {
                        continue;
                    };
                    if i >= k || best.as_ref().is_some_and(|(prev, _)| i + 1 <= *prev) {
                        continue;
                    }
                    let one = b.slice(row_idx, 1);
                    if let Some(r) =
                        reply_record(&one)?.filter(|r| first_str(r, "type").as_deref() == Some(t))
                    {
                        best = Some((i + 1, r));
                    }
                }
            }
        }
        Ok(best.map_or((0, None), |(i, r)| (i, Some(r))))
    }

    async fn start(&self, ctx: &Ctx, resume: Option<RecordBatch>) -> Result<Group> {
        let ranks = self.plan.ranks.max(1);
        let rows = CallRows::new(ranks);
        let start_id = new_call_id();
        let mut calls = Vec::new();
        for rank in 0..ranks {
            let call = ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: ctx.job.clone(),
                    node: self.node.id.clone(),
                    op: self.op.name.clone(),
                    call_id: start_id.clone(),
                    seed: fg_protocol::seed(&self.plan.call_key),
                    row: None,
                    values: None,
                    resume: resume.clone(),
                    starts: Vec::new(),
                    feed: Arc::new(RankFeed {
                        rows: rows.clone(),
                        rank: rank as usize,
                    }),
                    rank,
                    ranks,
                    partition: 0,
                })
                .await;
            match call {
                Ok(c) => calls.push(c),
                Err(e) => {
                    rows.close();
                    for mut c in calls {
                        c.abort().await;
                    }
                    return Err(e);
                }
            }
        }
        let lead = calls.remove(0);
        let (ran, ranks_rx) = mpsc::channel(ranks as usize);
        let (abort, aborted) = tokio::sync::watch::channel(false);
        let mut others = JoinSet::new();
        for mut c in calls {
            let (ran, mut aborted) = (ran.clone(), aborted.clone());
            others.spawn(async move {
                loop {
                    let sent = tokio::select! {
                        n = c.next() => match n {
                            Ok(Some(_)) => Ok(()),
                            Ok(None) => Err("a rank's instance ended".to_string()),
                            Err(e) => Err(e.to_string()),
                        },
                        _ = aborted.changed() => break,
                    };
                    let end = sent.is_err();
                    if ran.send(sent).await.is_err() || end {
                        break;
                    }
                }
                c
            });
        }
        Ok(Group {
            lead,
            others,
            started: Instant::now(),
            abort,
            actor: Some((rows, 0, ranks_rx)),
        })
    }

    async fn run_row(&self, s: &mut ActorState, ctx: &Ctx, row: RecordBatch) -> Result<Ran> {
        let others = self.plan.ranks.max(1) - 1;
        let Some(Group {
            lead,
            actor: Some((rows, at, ranks)),
            ..
        }) = s.group.as_mut()
        else {
            return Ok(Ran::Died("the instance is not running".into()));
        };
        while let Ok(r) = ranks.try_recv() {
            if let Err(why) = r {
                return Ok(Ran::Died(why));
            }
        }
        let timeout = self
            .op
            .options
            .timeout
            .map_or(Duration::MAX, Duration::from_secs_f64);
        let push_and_wait = async {
            tokio::select! {
                _ = rows.push(row) => {}
                Some(r) = ranks.recv() => {
                    r.map_err(Error::Worker)?;
                    return Err(Error::Worker("a rank finished before accepting the call".into()));
                }
                _ = ctx.cancelled() => return Ok(None),
            }
            *at += 1;
            let (mut acks, mut reply) = (0, None);
            // One pending `next` for the whole call: a dropped one would leave the rank's read running.
            let mut lead_next = lead.next();
            while reply.is_none() || acks < others {
                tokio::select! {
                    c = &mut lead_next, if reply.is_none() => reply = Some(c?),
                    Some(r) = ranks.recv() => {
                        r.map_err(Error::Worker)?;
                        acks += 1;
                    }
                    _ = ctx.cancelled() => return Ok(None),
                }
            }
            Ok(reply)
        };
        let Ok(next) = tokio::time::timeout(timeout, push_and_wait).await else {
            return Ok(Ran::Died(format!(
                "the call exceeded timeout={}s",
                timeout.as_secs_f64()
            )));
        };
        let chunk: StreamChunk = match next {
            Ok(Some(Some(c))) => c,
            Ok(Some(None)) => return Ok(Ran::Died("the instance ended".into())),
            Ok(None) | Err(Error::Cancelled) => return Err(Error::Cancelled),
            Err(e) => return Ok(Ran::Died(e.to_string())),
        };
        report_logs(ctx, &self.op.name, &chunk.chunk.worker, &chunk.chunk.logs);
        if let Some(e) = chunk.chunk.errors.first() {
            let (kind, msg, tb) = (&e.error_type, &e.message, &e.traceback);
            return Ok(Ran::Died(format!("{kind}: {msg}\n{tb}")));
        }
        let record = user_record(&chunk.chunk.rows)?;
        if first_str(&record, "type").as_deref() == Some(RAISED) {
            return Ok(Ran::Raised(record));
        }
        Ok(Ran::Reply(record))
    }

    async fn record_end(&self, s: &mut ActorState, ctx: &Ctx, status: CallStatus) {
        if s.recorded {
            return;
        }
        s.recorded = true;
        let record = self.call_record(s, ctx, status);
        let (attempt, len) = (s.attempt, s.log.len);
        let args = match &self.node.kind {
            NodeKind::Call { args, .. } => args_text(ctx, args).await.ok(),
            _ => None,
        };
        report_call(
            ctx,
            CallEvent {
                id: self.call_id.clone(),
                job: ctx.job.clone(),
                op: self.op.name.clone(),
                op_key: fg_graph::group_op_key(&self.op.op_key, self.plan.ranks).to_hex(),
                call_key: Some(self.plan.call_key.to_hex()),
                partition: 0,
                worker: "default".into(),
                attempt,
                started: self.started,
                finished: Some(now_us()),
                status: record.status.as_str().into(),
                rows_in: len,
                rows_out: len,
                rows_cached: 0,
                cursor: record.cursor.clone(),
                gpu_seconds: 0.0,
                times: None,
                args,
            },
        );
        ctx.publisher.call_end(record);
    }

    // plan gap: takes `ctx` for the job id and the log version.
    fn call_record(&self, s: &ActorState, ctx: &Ctx, status: CallStatus) -> CallRecord {
        let leased = ctx.lease.inputs.get(&self.table).map(|h| h.version);
        let version = ctx
            .versions
            .borrow()
            .get(&self.table)
            .copied()
            .or(leased)
            .unwrap_or(0);
        let cursor = CallCursor {
            streams: vec![StreamRead {
                param: CALLS.into(),
                table: self.table.clone(),
                passes: vec![PassRead {
                    version,
                    rows: s.log.len,
                    complete: false,
                    order: ReadOrder::Table,
                }],
            }],
            skipped: s.log.skipped.iter().map(u64::to_string).collect(),
        };
        CallRecord {
            id: self.call_id.clone(),
            job_id: ctx.job.clone(),
            op: self.op.name.clone(),
            call_key: self.plan.call_key,
            table: Some(self.table.clone()),
            status,
            rows_out: s.log.len,
            result_blob: None,
            cursor: Some(cursor.to_json()),
            base: Some(self.plan.base),
            rows_cached: 0,
            gpu_seconds: 0.0,
        }
    }
}

fn call_row(k: u64, method: &str, args: &RecordBatch) -> Result<RecordBatch> {
    let a = args
        .column_by_name("args")
        .ok_or_else(|| Error::Protocol("an actor call without args".into()))?;
    let f = args
        .schema()
        .field_with_name("args")
        .map_err(Error::storage)?
        .clone();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, true),
            Field::new("method", DataType::Utf8, true),
            f,
        ])),
        vec![
            Arc::new(StringArray::from(vec![k.to_string()])),
            Arc::new(StringArray::from(vec![method])),
            a.clone(),
        ],
    )
    .map_err(Error::storage)
}

fn user_record(rows: &RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema();
    let skip = [YIELD_ROW, YIELD_INDEX, YIELD_IDVAL, "__fg_cursor"];
    let keep: Vec<usize> = (0..rows.num_columns())
        .filter(|i| !skip.contains(&schema.field(*i).name().as_str()))
        .collect();
    rows.slice(0, 1.min(rows.num_rows()))
        .project(&keep)
        .map_err(Error::storage)
}

fn reply_record(row: &RecordBatch) -> Result<Option<RecordBatch>> {
    let Some(col) = row.column_by_name("reply").filter(|c| !c.is_null(0)) else {
        return Ok(None);
    };
    if let Some(packed) = unpacked(row, "reply")? {
        return Ok(Some(RecordBatch::from(
            packed.column(0).as_struct().slice(0, 1),
        )));
    }
    Ok(col
        .as_struct_opt()
        .map(|s| RecordBatch::from(s.slice(0, 1))))
}

fn holds_files(f: &Field) -> bool {
    fg_store::refs::is_blob(f)
        || match f.data_type() {
            DataType::Struct(fs) => fs.iter().any(|f| holds_files(f)),
            DataType::List(f) | DataType::LargeList(f) => holds_files(f),
            _ => false,
        }
}

const PACKED: &str = "__fg_ipc";

// plan gap: takes the table for the `TypeConflict` it raises.
fn fit(
    table: &str,
    field: Field,
    col: ArrayRef,
    types: &mut HashMap<String, DataType>,
) -> Result<(Field, ArrayRef)> {
    use fg_store::tables::schema::unify;
    let name = field.name().clone();
    let (field, col) = match types.get(&name) {
        Some(t) if unify(t, field.data_type()).is_none() => {
            if holds_files(&field) {
                return Err(Error::TypeConflict {
                    table: table.to_string(),
                    column: name.clone(),
                    detail: format!(
                        "{table}.{name}: a value holding files of type {} does not fit {t}",
                        field.data_type()
                    ),
                });
            }
            let bytes = fg_protocol::ipc_bytes(&one_col(field.clone(), col.clone())?)?;
            let mut fields = Vec::new();
            let mut cols: Vec<ArrayRef> = Vec::new();
            let type_ok = match t {
                DataType::Struct(fs) => fs
                    .iter()
                    .find(|f| f.name() == "type")
                    .is_none_or(|f| *f.data_type() == DataType::Utf8),
                _ => true,
            };
            if type_ok
                && let Some(tc) = col.as_struct_opt().and_then(|s| s.column_by_name("type"))
                && *tc.data_type() == DataType::Utf8
            {
                fields.push(Field::new("type", DataType::Utf8, true));
                cols.push(tc.clone());
            }
            fields.push(Field::new(PACKED, DataType::Binary, true));
            cols.push(Arc::new(arrow::array::BinaryArray::from(vec![
                bytes.as_slice(),
            ])));
            let packed =
                StructArray::try_new(Fields::from(fields), cols, None).map_err(Error::storage)?;
            (
                Field::new(&name, packed.data_type().clone(), true),
                Arc::new(packed) as ArrayRef,
            )
        }
        _ => (field, col),
    };
    let unified = types.get(&name).and_then(|t| unify(t, field.data_type()));
    types.insert(name, unified.unwrap_or_else(|| field.data_type().clone()));
    Ok((field, col))
}

fn unpacked(row: &RecordBatch, name: &str) -> Result<Option<RecordBatch>> {
    let packed = row
        .column_by_name(name)
        .and_then(|c| c.as_struct_opt())
        .and_then(|s| s.column_by_name(PACKED));
    let Some(b) = packed
        .map(|b| b.as_binary::<i32>())
        .filter(|b| !b.is_null(0))
    else {
        return Ok(None);
    };
    fg_protocol::ipc_decode(Buffer::from(b.value(0).to_vec())).map(Some)
}

pub fn reply_to_wire(r: &Reply) -> (serde_json::Value, Option<RecordBatch>) {
    let (kind, message, body) = match &r.outcome {
        Outcome::Value(b) => ("value", None, Some(b.clone())),
        Outcome::Raised(b) => ("raised", None, Some(b.clone())),
        Outcome::Failed(m) => ("failed", Some(m.clone()), None),
    };
    (
        serde_json::json!({"kind": kind, "message": message, "committed": r.committed}),
        body,
    )
}

pub fn reply_from_wire(v: &serde_json::Value, body: Option<RecordBatch>) -> Result<Reply> {
    let outcome = match (v["kind"].as_str(), body) {
        (Some("value"), Some(b)) => Outcome::Value(b),
        (Some("raised"), Some(b)) => Outcome::Raised(b),
        (Some("failed"), _) => Outcome::Failed(v["message"].as_str().unwrap_or_default().into()),
        _ => return Err(Error::Protocol(format!("a bad actor reply: {v}"))),
    };
    Ok(Reply {
        outcome,
        committed: v["committed"].as_u64().unwrap_or(0),
    })
}

#[async_trait]
impl Variant for ActorOp {
    async fn misses(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
        _keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        self.open_log(&mut *self.state.lock().await, ctx).await?;
        Ok(vec![Unit {
            rows: rows.clone(),
            keys: Vec::new(),
            kind: UnitKind::ActorCall,
        }])
    }

    async fn call(&self, ctx: &Ctx, _unit: Unit) -> Result<Produced> {
        let started = Instant::now();
        self.serve(&mut *self.state.lock().await, ctx).await?;
        Ok(Produced {
            seconds: started.elapsed().as_secs_f64(),
            ..Produced::empty()
        })
    }

    async fn end(&mut self, ctx: &Ctx, _out: &Outlets) -> Result<()> {
        self.actors.unregister(&self.table, &ctx.job);
        let cancelled = if ctx.check_cancelled().is_err() {
            CallStatus::Cancelled
        } else {
            CallStatus::Failed
        };
        let mut s = self.state.lock().await;
        let status = s.ended.unwrap_or(cancelled);
        self.record_end(&mut s, ctx, status).await;
        drop(s);
        self.out.take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn row(v: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![v])) as _)]).unwrap()
    }

    #[tokio::test]
    async fn call_rows_wait_for_every_rank_to_read_past_them() {
        let rows = CallRows::new(2);
        rows.push(row(0)).await;
        rows.push(row(1)).await;
        let third = rows.push(row(2));
        tokio::pin!(third);
        assert!(futures::poll!(third.as_mut()).is_pending());
        rows.read(0, 1).await.unwrap();
        assert!(futures::poll!(third.as_mut()).is_pending());
        rows.read(1, 1).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), third)
            .await
            .expect("the push goes ahead once both ranks read past row 0");
    }

    #[test]
    fn replies_round_trip_the_wire() {
        let r = Reply {
            outcome: Outcome::Failed("x".into()),
            committed: 3,
        };
        let (v, body) = reply_to_wire(&r);
        let back = reply_from_wire(&v, body).unwrap();
        assert_eq!(back.committed, 3);
        assert!(matches!(back.outcome, Outcome::Failed(m) if m == "x"));
        assert!(reply_from_wire(&serde_json::json!({"kind": "value"}), None).is_err());
    }

    #[test]
    fn a_value_of_another_type_is_packed_and_unpacked() {
        let mut types = HashMap::new();
        let int = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
        let (f, _) = fit(
            "log",
            Field::new("args", DataType::Int64, true),
            int,
            &mut types,
        )
        .unwrap();
        assert_eq!(f.data_type(), &DataType::Int64);
        let s = Arc::new(StringArray::from(vec!["a"])) as ArrayRef;
        let (f, c) = fit(
            "log",
            Field::new("args", DataType::Utf8, true),
            s,
            &mut types,
        )
        .unwrap();
        assert!(matches!(f.data_type(), DataType::Struct(_)));
        let back = unpacked(&one_col(f, c).unwrap(), "args").unwrap().unwrap();
        assert_eq!(back.column(0).data_type(), &DataType::Utf8);
    }
}
