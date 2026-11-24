//! Actors (design §3.11): a class instance driven by method calls from a client, run as one
//! streaming call over its call log, the table `<name>`. Each rank of the op's worker runs
//! the instance as a stream call whose rows are the calls (every rank reads every call);
//! rank 0's yield is the reply. Calls run at once, one at a time in order; their log rows
//! commit behind them. A call equal to the logged row at its index is a hit and runs
//! nothing; a different one rewinds the log to it. A restart builds the instance from the
//! last reply of the `resume=` type and runs the logged calls after it again (catch-up),
//! keeping their logged replies.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Key, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_graph::streaming::{CallCursor, PassRead, StreamRead};
use fg_protocol::{CallPlan, CallRecord, CallStatus, NodeKind, NodeSpec, OpSpec};
use fg_store::sql::{Params, Snapshot};
use fg_store::system::CallEvent;
use fg_store::tables::{KEY_COLUMN, SystemColumns, key_array, key_at, with_system_columns};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;

use super::yields::{IDVAL, INDEX, ROW};
use super::{fg_catalog_now, report_errors, report_logs};
use crate::execution::commit::Write;
use crate::execution::runtime::Ctx;
use crate::execution::util::{quote, strings};
use crate::execution::worker::{RowError, StreamCall, StreamChunk, StreamFeed, StreamRequest};

/// Calls a handle may have unanswered; the next call waits (design §3.11).
pub const UNANSWERED: usize = 64;

/// The stream parameter the instance reads its calls from.
const CALLS: &str = "calls";

/// The `type` of the record a rank yields when the method raised (the worker's
/// `fieldgraph.workers.inprocess:Raised`): `error_type`, `message`, `traceback` and the
/// pickled `exception`.
pub(crate) const RAISED: &str = "fieldgraph.workers.inprocess:Raised";

/// One call from a handle.
pub struct ActorCall {
    /// The handle that sent it (one driver at a time) and its client's host.
    pub handle: String,
    pub client: String,
    /// The call's index in the handle's sequence: its row in the log.
    pub index: u64,
    pub method: String,
    /// One row, column `args`: the bound arguments as a struct.
    pub args: RecordBatch,
    /// hash(method, args), compared with the logged row's.
    pub hash: Key,
    pub reply: oneshot::Sender<Result<Reply>>,
}

pub enum ActorMsg {
    Call(ActorCall),
    /// `t.stop()`: stop after the calls before it.
    Stop {
        handle: String,
        reply: oneshot::Sender<Result<()>>,
    },
    /// The handle's connection closed: another may drive.
    Detach {
        handle: String,
    },
    /// Commit the log now (the handle's kept calls are full): the rows committed.
    Flush {
        reply: oneshot::Sender<Result<u64>>,
    },
}

pub struct Reply {
    pub outcome: Outcome,
    /// Log rows committed: the client drops the calls it keeps below this index.
    pub committed: u64,
}

#[derive(Clone)]
pub enum Outcome {
    /// The reply record (`type` and the value's fields), one row.
    Value(RecordBatch),
    /// The method raised: the `RAISED` record, one row.
    Raised(RecordBatch),
    /// The call cannot be answered (its attempts died, or the logged call raised).
    Failed(String),
}

/// The actors running on a node, by name: where their calls go.
#[derive(Default)]
pub struct Actors {
    running: Mutex<HashMap<String, (String, mpsc::Sender<ActorMsg>)>>,
    changed: Notify,
}

impl Actors {
    /// The running actor `name`: its job and where its calls go.
    pub fn get(&self, name: &str) -> Option<(String, mpsc::Sender<ActorMsg>)> {
        self.running.lock().unwrap().get(name).cloned()
    }

    /// Wait until actor `name` runs in `job` (`None`: any job), at most `timeout`.
    pub async fn wait(
        &self,
        name: &str,
        job: Option<&str>,
        timeout: Duration,
    ) -> Option<mpsc::Sender<ActorMsg>> {
        let until = tokio::time::Instant::now() + timeout;
        loop {
            let changed = self.changed.notified();
            if let Some((j, tx)) = self.get(name)
                && job.is_none_or(|w| w == j)
            {
                return Some(tx);
            }
            if tokio::time::timeout_at(until, changed).await.is_err() {
                return None;
            }
        }
    }

    fn register(&self, name: &str, job: &str, tx: mpsc::Sender<ActorMsg>) {
        self.running
            .lock()
            .unwrap()
            .insert(name.to_string(), (job.to_string(), tx));
        self.changed.notify_waiters();
    }

    fn unregister(&self, name: &str, job: &str) {
        let mut r = self.running.lock().unwrap();
        if r.get(name).is_some_and(|(j, _)| j == job) {
            r.remove(name);
        }
    }
}

/// The calls the instance reads, shared by its ranks: each rank reads every row, and a row
/// all ranks have read is dropped.
struct CallRows {
    state: Mutex<RowsState>,
    grew: Notify,
    drained: Notify,
}

/// Rows `CallRows` holds: a call runs on every rank before the next is pushed, so only the
/// previous row can still wait for a rank to read past it.
const HELD_ROWS: usize = 2;

struct RowsState {
    rows: VecDeque<RecordBatch>,
    /// Offset of `rows[0]`.
    base: u64,
    /// Rows each rank has asked past.
    read: Vec<u64>,
    closed: bool,
}

impl CallRows {
    fn new(ranks: u32) -> Arc<CallRows> {
        Arc::new(CallRows {
            state: Mutex::new(RowsState {
                rows: VecDeque::new(),
                base: 0,
                read: vec![0; ranks as usize],
                closed: false,
            }),
            grew: Notify::new(),
            drained: Notify::new(),
        })
    }

    async fn push(&self, row: RecordBatch) {
        loop {
            let drained = self.drained.notified();
            {
                let mut st = self.state.lock().unwrap();
                if st.rows.len() < HELD_ROWS {
                    st.rows.push_back(row);
                    break;
                }
            }
            drained.await;
        }
        self.grew.notify_waiters();
    }

    fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.grew.notify_waiters();
    }

    async fn read(&self, rank: usize, offset: u64) -> Result<Option<RecordBatch>> {
        loop {
            let grew = self.grew.notified();
            {
                let mut st = self.state.lock().unwrap();
                st.read[rank] = offset;
                let low = st.read.iter().copied().min().unwrap_or(0);
                if st.base < low && !st.rows.is_empty() {
                    while st.base < low && !st.rows.is_empty() {
                        st.rows.pop_front();
                        st.base += 1;
                    }
                    self.drained.notify_waiters();
                }
                let end = st.base + st.rows.len() as u64;
                if offset < end {
                    let from = (offset - st.base) as usize;
                    let rows: Vec<RecordBatch> = st.rows.iter().skip(from).cloned().collect();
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

/// One rank's view of the calls.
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

/// The running instance: one stream call per rank, at log index `at`.
struct Group {
    /// Rank 0 (behind a lock only so the session can be shared across awaits).
    lead: tokio::sync::Mutex<Box<dyn StreamCall>>,
    rows: Arc<CallRows>,
    /// The log index of the next row pushed.
    at: u64,
    others: JoinSet<Box<dyn StreamCall>>,
    /// Ranks other than 0: one `Ok` per call they ran, or why one died.
    ranks: mpsc::Receiver<std::result::Result<(), String>>,
    /// Hands the other ranks' calls back to be aborted.
    abort: tokio::sync::watch::Sender<bool>,
}

impl Group {
    async fn stop(mut self, kill: bool) {
        // No rank waits to report to a group that stops.
        self.ranks.close();
        let lead = self.lead.get_mut();
        if kill {
            // Every rank's process ends: a rank blocked in a collective never returns.
            let _ = self.abort.send(true);
            lead.abort().await;
            while let Some(c) = self.others.join_next().await {
                if let Ok(mut c) = c {
                    c.abort().await;
                }
            }
            // Closed only now: a rank whose calls end first would keep its process.
            self.rows.close();
        } else {
            self.rows.close();
            lead.close().await;
            while self.others.join_next().await.is_some() {}
        }
    }
}

/// How a call ran on the group.
enum Ran {
    Reply(RecordBatch),
    Raised(RecordBatch),
    /// A process died, a rank failed or the call exceeded `timeout`: the group restarts.
    Died(String),
}

/// Rows of the committed log, read in index order with a window of prefetched rows.
struct LogRows {
    window: HashMap<u64, RecordBatch>,
}

const WINDOW: u64 = 256;

/// The handle driving the actor.
struct Driver {
    handle: String,
    client: String,
}

pub struct ActorStage {
    node: NodeSpec,
    op: OpSpec,
    plan: CallPlan,
    table: String,
    resume_type: Option<String>,
}

/// What the session knows about the log.
struct Log {
    /// Rows in the log: committed, written, and the call running.
    len: u64,
    /// Rows the client may forget (committed).
    committed: Arc<std::sync::atomic::AtomicU64>,
    /// Rows written to the sink.
    written: Arc<std::sync::atomic::AtomicU64>,
    /// The rows were logged under another op key: the first call rewinds to row 0.
    stale: bool,
    /// Calls whose attempts all died: catch-up skips them.
    skipped: BTreeSet<u64>,
    rows: LogRows,
    /// The types of `args` and `reply` in the log so far.
    types: HashMap<String, DataType>,
}

impl ActorStage {
    pub fn new(ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<ActorStage> {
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
        let table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("actor {} has no call log", node.id)))?
            .to_string();
        let resume_type = op.options.resume.as_ref().and_then(|r| {
            op.params
                .iter()
                .find(|p| &p.name == r)
                .and_then(|p| p.annotation.clone())
        });
        Ok(ActorStage {
            node: node.clone(),
            plan,
            table,
            resume_type,
            op,
        })
    }

    pub async fn run(self, ctx: Arc<Ctx>) -> Result<()> {
        let (tx, rx) = mpsc::channel(UNANSWERED);
        ctx.actors.register(&self.table, &ctx.job_id, tx);
        let r = self.serve(&ctx, rx).await;
        ctx.actors.unregister(&self.table, &ctx.job_id);
        r
    }

    async fn serve(&self, ctx: &Arc<Ctx>, mut rx: mpsc::Receiver<ActorMsg>) -> Result<()> {
        let call_id = new_call_id();
        let started = fg_catalog_now();
        let prev = ctx.control.latest_call(self.plan.base).await?;
        let stale = prev
            .as_ref()
            .is_some_and(|c| c.call_key != self.plan.call_key);
        let skipped: BTreeSet<u64> = match &prev {
            Some(c) if !stale => c
                .cursor
                .as_deref()
                .and_then(CallCursor::from_json)
                .map(|c| c.skipped.iter().filter_map(|s| s.parse().ok()).collect())
                .unwrap_or_default(),
            _ => BTreeSet::new(),
        };
        let (len, types) = match ctx.tables.latest(&self.table).await? {
            Some(ds) => {
                let schema = Schema::from(ds.schema());
                let types = ["args", "reply"]
                    .iter()
                    .filter_map(|c| {
                        let f = schema.field_with_name(c).ok()?;
                        Some((c.to_string(), f.data_type().clone()))
                    })
                    .collect();
                (
                    ds.count_rows(None).await.map_err(Error::storage)? as u64,
                    types,
                )
            }
            None => (0, HashMap::new()),
        };
        let mut log = Log {
            len,
            committed: Arc::new(len.into()),
            written: Arc::new(len.into()),
            stale,
            skipped,
            rows: LogRows {
                window: HashMap::new(),
            },
            types,
        };
        let call_args = match &self.node.kind {
            NodeKind::Call { args, .. } => super::args_text(ctx, args).await?,
            _ => Arc::default(),
        };
        let mut session = Session {
            stage: self,
            ctx,
            call_id: call_id.clone(),
            started,
            attempt: 1,
            group: None,
            driver: None,
            call_args,
        };
        session.record(&log, CallStatus::Running).await?;
        let flusher = tokio::spawn(flush_behind(
            ctx.clone(),
            self.table.clone(),
            log.written.clone(),
            log.committed.clone(),
        ));
        let idle = ctx.plan.idle_ms.map(Duration::from_millis);
        let outcome = loop {
            let msg = tokio::select! {
                m = rx.recv() => m,
                _ = tokio::time::sleep(idle.unwrap_or_default()), if idle.is_some() => None,
                _ = ctx.cancelled() => break Err(Error::Cancelled),
            };
            let Some(msg) = msg else { break Ok(None) };
            match msg {
                ActorMsg::Call(mut c) => {
                    let (tx, mut answer) = oneshot::channel();
                    let reply = std::mem::replace(&mut c.reply, tx);
                    let r = session.call(&mut log, c).await;
                    // A call the session ends on gets the error that ends it.
                    let _ = reply.send(match (answer.try_recv(), &r) {
                        (Ok(a), _) => a,
                        (Err(_), Err(e)) => Err(Error::from_wire(e.kind(), &e.text())),
                        (Err(_), Ok(())) => Err(gone(&self.table)),
                    });
                    if let Err(e) = r {
                        break Err(e);
                    }
                }
                ActorMsg::Flush { reply } => {
                    let r = ctx.sink(&self.table).flush().await;
                    log.committed
                        .fetch_max(log.len, std::sync::atomic::Ordering::SeqCst);
                    let _ = reply.send(r.map(|_| log.len));
                }
                ActorMsg::Stop { handle, reply } => {
                    if session.driver.as_ref().is_none_or(|d| d.handle == handle) {
                        break Ok(Some(reply));
                    }
                    let _ = reply.send(Ok(()));
                }
                ActorMsg::Detach { handle } => {
                    if session.driver.as_ref().is_some_and(|d| d.handle == handle) {
                        session.driver = None;
                    }
                }
            }
        };
        flusher.abort();
        ctx.actors.unregister(&self.table, &ctx.job_id);
        // Calls queued behind the end: after an idle stop or `stop()` their handle starts
        // the actor again; after a cancel or a failure they fail with it.
        rx.close();
        let ended = |table: &str| match &outcome {
            Ok(_) => gone(table),
            Err(e) => Error::from_wire(e.kind(), &e.text()),
        };
        while let Ok(m) = rx.try_recv() {
            match m {
                ActorMsg::Call(c) => {
                    let _ = c.reply.send(Err(ended(&self.table)));
                }
                ActorMsg::Stop { reply, .. } => {
                    let _ = reply.send(Ok(()));
                }
                ActorMsg::Flush { reply } => {
                    let _ = reply.send(Err(gone(&self.table)));
                }
                ActorMsg::Detach { .. } => {}
            }
        }
        if let Some(g) = session.group.take() {
            g.stop(outcome.is_err()).await;
        }
        let end = async {
            ctx.sink(&self.table).flush().await?;
            log.committed
                .store(log.len, std::sync::atomic::Ordering::SeqCst);
            let status = match &outcome {
                Ok(_) => CallStatus::Succeeded,
                Err(Error::Cancelled) => CallStatus::Cancelled,
                Err(_) => CallStatus::Failed,
            };
            session.record(&log, status).await?;
            ctx.system.settle().await
        };
        let ended = end.await;
        match outcome {
            Ok(stopped) => {
                ended?;
                if let Some(reply) = stopped {
                    let _ = reply.send(Ok(()));
                }
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
}

/// Commit the log behind the calls: the client learns which calls it may forget.
async fn flush_behind(
    ctx: Arc<Ctx>,
    table: String,
    written: Arc<std::sync::atomic::AtomicU64>,
    committed: Arc<std::sync::atomic::AtomicU64>,
) {
    use std::sync::atomic::Ordering;
    loop {
        tokio::time::sleep(ctx.config.commit_interval).await;
        let n = written.load(Ordering::SeqCst);
        if n == committed.load(Ordering::SeqCst) {
            continue;
        }
        if ctx.sink(&table).flush().await.is_err() || ctx.system.flush().await.is_err() {
            return;
        }
        committed.fetch_max(n, Ordering::SeqCst);
    }
}

fn gone(name: &str) -> Error {
    Error::NotFound(format!("actor {name:?} is not running"))
}

struct Session<'a> {
    stage: &'a ActorStage,
    ctx: &'a Arc<Ctx>,
    call_id: String,
    started: i64,
    /// Attempts of the session's call: a restart is a new attempt.
    attempt: u32,
    group: Option<Group>,
    driver: Option<Driver>,
    /// `fg.calls.args` of the actor's call site.
    call_args: Arc<fg_store::system::CallArgs>,
}

impl Session<'_> {
    fn op(&self) -> &OpSpec {
        &self.stage.op
    }

    async fn record(&self, log: &Log, status: CallStatus) -> Result<()> {
        let cursor = self.cursor(log).await?;
        self.ctx
            .control
            .record_call(CallRecord {
                id: self.call_id.clone(),
                job_id: self.ctx.job_id.clone(),
                op: self.op().name.clone(),
                call_key: self.stage.plan.call_key,
                table: Some(self.stage.table.clone()),
                status,
                rows_out: log.len,
                result_blob: None,
                cursor: Some(cursor.clone()),
                base: Some(self.stage.plan.base),
            })
            .await?;
        let status = match status {
            CallStatus::Running => return Ok(()),
            CallStatus::Succeeded => "succeeded",
            CallStatus::Cancelled => "cancelled",
            _ => "failed",
        };
        self.event(log, status, cursor);
        Ok(())
    }

    fn event(&self, log: &Log, status: &str, cursor: String) {
        self.ctx.system.call(CallEvent {
            id: self.call_id.clone(),
            job: self.ctx.job_id.clone(),
            op: self.op().name.clone(),
            op_key: fg_protocol::group_op_key(self.op().op_key, self.stage.plan.ranks).to_hex(),
            call_key: Some(self.stage.plan.call_key.to_hex()),
            partition: 0,
            worker: "default".into(),
            attempt: self.attempt,
            started: self.started,
            finished: Some(fg_catalog_now()),
            status: status.into(),
            rows_in: log.len,
            rows_out: log.len,
            rows_cached: 0,
            cursor: Some(cursor),
            gpu_seconds: 0.0,
            times: None,
            args: Some(self.call_args.clone()),
        });
    }

    /// `fg.calls.cursor`: the log position, and the calls catch-up skips.
    async fn cursor(&self, log: &Log) -> Result<String> {
        let version = self
            .ctx
            .tables
            .latest_version(&self.stage.table)
            .await?
            .unwrap_or(0);
        Ok(CallCursor {
            streams: vec![StreamRead {
                param: CALLS.into(),
                table: self.stage.table.clone(),
                passes: vec![PassRead {
                    version,
                    rows: log.len,
                    complete: false,
                    order: fg_graph::streaming::ReadOrder::Table,
                }],
            }],
            skipped: log.skipped.iter().map(u64::to_string).collect(),
        }
        .to_json())
    }

    async fn call(&mut self, log: &mut Log, c: ActorCall) -> Result<()> {
        if let Some(d) = &self.driver
            && d.handle != c.handle
        {
            let _ = c.reply.send(Err(Error::PermissionDenied(format!(
                "actor {:?} is driven by another handle, from client {}; one handle drives an actor at a time",
                self.stage.table, d.client
            ))));
            return Ok(());
        }
        if self.driver.is_none() {
            self.driver = Some(Driver {
                handle: c.handle.clone(),
                client: c.client.clone(),
            });
        }
        if log.stale && log.len > 0 {
            // A changed op key (code, packages, `init`, `count`): the log starts over.
            self.rewind(log, 0).await?;
        }
        log.stale = false;
        let k = c.index;
        if k > log.len {
            // An earlier call of the handle did not arrive (the actor was starting): the
            // handle sends its kept calls again, in order.
            let _ = c.reply.send(Err(Error::NotFound(format!(
                "call {k} of actor {:?} is past the end of its log ({} calls)",
                self.stage.table, log.len
            ))));
            return Ok(());
        }
        if k < log.len {
            let row = self.row(log, k).await?;
            if row_hash(&row) == Some(c.hash.stored()) {
                let outcome = match reply_record(&row)? {
                    Some(r) => Outcome::Value(r),
                    None => Outcome::Failed(format!(
                        "call {k} of actor {:?} ({}) raised or failed when it ran; fg.errors has why",
                        self.stage.table, c.method
                    )),
                };
                self.answer(log, c.reply, outcome);
                return Ok(());
            }
            self.rewind(log, k).await?;
        }
        self.run_new(log, c).await
    }

    fn answer(&self, log: &Log, reply: oneshot::Sender<Result<Reply>>, outcome: Outcome) {
        let committed = log.committed.load(std::sync::atomic::Ordering::SeqCst);
        let _ = reply.send(Ok(Reply { outcome, committed }));
    }

    /// Drop log rows from `k` on (a new version; the old one stays readable).
    async fn rewind(&mut self, log: &mut Log, k: u64) -> Result<()> {
        let sink = self.ctx.sink(&self.stage.table);
        let ids: Vec<String> = (k..log.len).map(|i| quote(&i.to_string())).collect();
        for chunk in ids.chunks(1000) {
            sink.write(Write::Delete(format!("_id IN ({})", chunk.join(","))))
                .await?;
        }
        sink.flush().await?;
        log.len = k;
        log.written.store(k, std::sync::atomic::Ordering::SeqCst);
        log.committed.store(k, std::sync::atomic::Ordering::SeqCst);
        log.skipped.retain(|i| *i < k);
        log.rows.window.clear();
        if self.group.as_ref().is_some_and(|g| g.at > k) {
            self.group.take().unwrap().stop(true).await;
        }
        Ok(())
    }

    /// Run call `c` at the end of the log, restarting the group when an attempt dies.
    async fn run_new(&mut self, log: &mut Log, c: ActorCall) -> Result<()> {
        let k = c.index;
        let row = call_row(k, &c.method, &c.args)?;
        let mut died = 0u32;
        loop {
            self.ctx.check_cancelled()?;
            self.at(log, k).await?;
            let ran = self.run_row(row.clone()).await?;
            let (outcome, reply) = match ran {
                Ran::Reply(r) => (Outcome::Value(r.clone()), Some(r)),
                Ran::Raised(r) => {
                    self.report_raised(k, &r);
                    (Outcome::Raised(r), None)
                }
                Ran::Died(why) => {
                    died += 1;
                    let spent = died >= self.op().options.retries;
                    self.failed_attempt(log, k, spent.then_some(died), &why)
                        .await?;
                    if !spent {
                        continue;
                    }
                    log.skipped.insert(k);
                    (
                        Outcome::Failed(format!(
                            "call {k} of actor {:?} ({}) failed {died} times: {why}",
                            self.stage.table, c.method
                        )),
                        None,
                    )
                }
            };
            let resume = reply.as_ref().is_some_and(|r| {
                self.stage.resume_type.is_some()
                    && strings(r, "type").first().cloned().flatten() == self.stage.resume_type
            });
            let files = reply
                .as_ref()
                .is_some_and(|r| r.schema().fields().iter().any(|f| holds_files(f)));
            self.write(log, k, &c, reply.as_ref()).await?;
            if resume || files || log.skipped.contains(&k) {
                // A `resume=` value commits before its Future resolves, and so do the
                // files of a reply, which the client reads from the store (design §3.11).
                self.ctx.sink(&self.stage.table).flush().await?;
                log.committed
                    .fetch_max(log.len, std::sync::atomic::Ordering::SeqCst);
                if log.skipped.contains(&k) {
                    self.record(log, CallStatus::Running).await?;
                }
            }
            self.answer(log, c.reply, outcome);
            return Ok(());
        }
    }

    /// An attempt of call `k` died: `fg.calls` records it and the group goes; `fg.errors`
    /// records the call once its attempts are `spent` (their number).
    async fn failed_attempt(
        &mut self,
        log: &Log,
        k: u64,
        spent: Option<u32>,
        why: &str,
    ) -> Result<()> {
        if let Some(attempts) = spent {
            report_errors(
                self.ctx,
                &self.op().name,
                Some(&self.call_id),
                &[Some(k.to_string())],
                &[RowError {
                    row: 0,
                    attempt: attempts,
                    error_type: "ProcessDied".into(),
                    message: why.to_string(),
                    traceback: String::new(),
                    out_of_memory: false,
                }],
            );
        }
        let cursor = self.cursor(log).await?;
        self.event(log, "failed", cursor);
        self.attempt += 1;
        if let Some(g) = self.group.take() {
            g.stop(true).await;
        }
        Ok(())
    }

    fn report_raised(&self, k: u64, raised: &RecordBatch) {
        let field = |n: &str| {
            strings(raised, n)
                .first()
                .cloned()
                .flatten()
                .unwrap_or_default()
        };
        report_errors(
            self.ctx,
            &self.op().name,
            Some(&self.call_id),
            &[Some(k.to_string())],
            &[RowError {
                row: 0,
                attempt: 1,
                error_type: field("error_type"),
                message: field("message"),
                traceback: field("traceback"),
                out_of_memory: false,
            }],
        );
    }

    /// Append call `k` with its reply (NULL when it raised or failed) to the log.
    async fn write(
        &self,
        log: &mut Log,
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
        let args = c
            .args
            .column_by_name("args")
            .ok_or_else(|| Error::Protocol("an actor call without args".into()))?;
        let args_field = c.args.schema().field_with_name("args").unwrap().clone();
        let (args_field, args) = fit(args_field, args.clone(), &mut log.types)?;
        let reply_field = Field::new("reply", reply.data_type().clone(), true);
        let (reply_field, reply) = fit(reply_field, reply, &mut log.types)?;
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
        let rows = with_system_columns(
            SystemColumns {
                ids: vec![k.to_string()],
                positions: vec![vec![k]],
                job: Some(self.ctx.job_id.clone()),
                parents: None,
                call: Some(self.call_id.clone()),
            },
            &user,
        )?;
        let rows = crate::execution::util::set_column(
            &rows,
            KEY_COLUMN,
            key_array([Some(c.hash)]),
            Default::default(),
        )?;
        self.ctx
            .sink(&self.stage.table)
            .write(Write::Upsert(rows))
            .await?;
        log.len = k + 1;
        log.written
            .fetch_max(log.len, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Log row `k` (committed first if it is not yet).
    async fn row(&self, log: &mut Log, k: u64) -> Result<RecordBatch> {
        if let Some(r) = log.rows.window.get(&k) {
            return Ok(r.clone());
        }
        let committed = log.committed.load(std::sync::atomic::Ordering::SeqCst);
        if k >= committed {
            self.ctx.sink(&self.stage.table).flush().await?;
            log.committed
                .fetch_max(log.len, std::sync::atomic::Ordering::SeqCst);
        }
        let ds = self
            .ctx
            .tables
            .latest(&self.stage.table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("the log of actor {:?}", self.stage.table)))?;
        let ids: Vec<String> = (k..(k + WINDOW).min(log.len))
            .map(|i| i.to_string())
            .collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        // A log whose calls all had no arguments has no `args` column.
        let columns: Vec<String> = ["_id", "method", "args", "reply", KEY_COLUMN]
            .iter()
            .filter(|c| ds.schema().field(c).is_some())
            .map(|s| s.to_string())
            .collect();
        let batch = self
            .ctx
            .tables
            .lookup_ids(&ds, &refs, &columns)
            .await?
            .ok_or_else(|| Error::NotFound(format!("row {k} of actor {:?}", self.stage.table)))?;
        log.rows.window.clear();
        for (i, id) in strings(&batch, "_id").into_iter().enumerate() {
            if let Some(i_k) = id.and_then(|s| s.parse::<u64>().ok()) {
                log.rows.window.insert(i_k, batch.slice(i, 1));
            }
        }
        log.rows
            .window
            .get(&k)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("row {k} of actor {:?}", self.stage.table)))
    }

    /// Bring the instance to log index `k`: start it from the last `resume=` value before
    /// `k` (or from `init`), then run the logged calls up to `k` again.
    async fn at(&mut self, log: &mut Log, k: u64) -> Result<()> {
        let mut deaths = 0u32;
        'start: loop {
            let from = match self.group.as_ref().map(|g| g.at) {
                Some(at) if at <= k => at,
                _ => {
                    if let Some(g) = self.group.take() {
                        g.stop(true).await;
                    }
                    let (from, resume) = self.resume_before(log, k).await?;
                    match self.start(resume).await {
                        Ok(mut g) => {
                            g.at = from;
                            self.group = Some(g);
                        }
                        Err(Error::Cancelled) => return Err(Error::Cancelled),
                        // A process is not back yet: wait for it as for a death.
                        Err(e) => {
                            deaths += 1;
                            self.check_deaths(deaths, &e.to_string())?;
                            tokio::time::sleep(Duration::from_millis(100 * deaths as u64)).await;
                            continue 'start;
                        }
                    }
                    from
                }
            };
            for i in from..k {
                if log.skipped.contains(&i) {
                    continue;
                }
                let row = self.row(log, i).await?;
                let Some(method) = strings(&row, "method").first().cloned().flatten() else {
                    continue;
                };
                let one = match row.schema().field_with_name("args") {
                    Ok(f) => {
                        let one = RecordBatch::try_new(
                            Arc::new(Schema::new(vec![f.clone()])),
                            vec![row.column_by_name("args").unwrap().clone()],
                        )
                        .map_err(Error::storage)?;
                        unpacked(&one, "args")?.unwrap_or(one)
                    }
                    Err(_) => RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("args", DataType::Null, true)])),
                        vec![arrow::array::new_null_array(&DataType::Null, 1)],
                    )
                    .map_err(Error::storage)?,
                };
                if let Ran::Died(why) = self.run_row(call_row(i, &method, &one)?).await? {
                    deaths += 1;
                    self.check_deaths(deaths, &why)?;
                    if let Some(g) = self.group.take() {
                        g.stop(true).await;
                    }
                    continue 'start;
                }
            }
            return Ok(());
        }
    }

    /// Catch-up gives up once the instance keeps dying before it reaches the new call.
    fn check_deaths(&self, deaths: u32, why: &str) -> Result<()> {
        if deaths >= self.op().options.retries.max(1) * 4 {
            return Err(Error::Worker(format!(
                "actor {:?}: its instance died {deaths} times before reaching the call: {why}",
                self.stage.table
            )));
        }
        Ok(())
    }

    /// The last reply of the `resume=` type before log index `k`: (the index after it, the
    /// value), or (0, None) to start from `init`.
    async fn resume_before(&self, log: &mut Log, k: u64) -> Result<(u64, Option<RecordBatch>)> {
        let Some(t) = &self.stage.resume_type else {
            return Ok((0, None));
        };
        if k == 0 {
            return Ok((0, None));
        }
        if log.committed.load(std::sync::atomic::Ordering::SeqCst) < log.len {
            self.ctx.sink(&self.stage.table).flush().await?;
            log.committed
                .fetch_max(log.len, std::sync::atomic::Ordering::SeqCst);
        }
        if self.ctx.tables.latest(&self.stage.table).await?.is_none() {
            return Ok((0, None));
        }
        let sql = format!(
            "SELECT _id, reply FROM \"{}\" WHERE get_field(reply, 'type') = {} AND array_element(_pos, 1) < {k} ORDER BY array_element(_pos, 1) DESC LIMIT 1",
            self.stage.table.replace('"', "\"\""),
            quote(t)
        );
        let batches: Vec<RecordBatch> = self
            .ctx
            .sql
            .query(&sql, &Params::None, &Snapshot::default())
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let Some(b) = batches.into_iter().find(|b| b.num_rows() > 0) else {
            return Ok((0, None));
        };
        let index: u64 = strings(&b, "_id")[0]
            .as_deref()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let value = reply_record(&b.slice(0, 1))?;
        Ok((index + 1, value))
    }

    /// Start one stream call per rank over fresh call rows.
    async fn start(&self, resume: Option<RecordBatch>) -> Result<Group> {
        let ranks = self.stage.plan.ranks.max(1);
        let rows = CallRows::new(ranks);
        // A new id per start: DDP ranks derive their rendezvous port from it.
        let start_id = new_call_id();
        let mut calls = Vec::new();
        for rank in 0..ranks {
            let started = self
                .ctx
                .workers
                .start_stream(StreamRequest {
                    job_id: self.ctx.job_id.clone(),
                    node: self.stage.node.id.clone(),
                    op: self.op().name.clone(),
                    call_id: start_id.clone(),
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
                    seed: fg_protocol::seed(&self.stage.plan.call_key),
                })
                .await;
            match started {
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
        let (ran, ranks) = mpsc::channel(ranks as usize);
        let (abort, aborted) = tokio::sync::watch::channel(false);
        let mut others = JoinSet::new();
        for mut c in calls {
            let ran = ran.clone();
            let mut aborted = aborted.clone();
            others.spawn(async move {
                loop {
                    let next = tokio::select! {
                        n = c.next() => n,
                        _ = aborted.changed() => break,
                    };
                    match next {
                        Ok(Some(_)) => {
                            let _ = ran.send(Ok(())).await;
                        }
                        Ok(None) => {
                            let _ = ran.send(Err("a rank's instance ended".into())).await;
                            break;
                        }
                        Err(e) => {
                            let _ = ran.send(Err(e.to_string())).await;
                            break;
                        }
                    }
                }
                c
            });
        }
        Ok(Group {
            lead: tokio::sync::Mutex::new(lead),
            rows,
            at: 0,
            others,
            ranks,
            abort,
        })
    }

    /// Run one call row on every rank; rank 0's yield is the reply.
    async fn run_row(&mut self, row: RecordBatch) -> Result<Ran> {
        let timeout = self.op().options.timeout.map(Duration::from_secs_f64);
        let op = self.op().name.clone();
        let ctx = self.ctx.clone();
        let others = self.stage.plan.ranks.max(1) - 1;
        let g = self.group.as_mut().expect("a running group");
        // A rank that died since the last call restarts the group before this one runs.
        while let Ok(r) = g.ranks.try_recv() {
            if let Err(why) = r {
                return Ok(Ran::Died(why));
            }
        }
        g.rows.push(row).await;
        g.at += 1;
        let lead = g.lead.get_mut();
        let ranks = &mut g.ranks;
        // A call is done when every rank ran it; rank 0's yield is the reply.
        let next = async {
            let mut acks = 0;
            let mut reply = None;
            // One pending `next` for the whole call: a dropped one would leave the rank's
            // read running.
            let mut lead_next = lead.next();
            while reply.is_none() || acks < others {
                tokio::select! {
                    c = &mut lead_next, if reply.is_none() => match c {
                        Ok(c) => reply = Some(c),
                        Err(e) => return Err(e),
                    },
                    Some(r) = ranks.recv() => match r {
                        Ok(()) => acks += 1,
                        Err(why) => return Err(Error::Worker(why)),
                    },
                    _ = ctx.cancelled() => return Ok(None),
                }
            }
            Ok(reply)
        };
        let next = match timeout {
            Some(t) => match tokio::time::timeout(t, next).await {
                Ok(r) => r,
                Err(_) => {
                    return Ok(Ran::Died(format!(
                        "the call exceeded timeout={}s",
                        t.as_secs_f64()
                    )));
                }
            },
            None => next.await,
        };
        let chunk: StreamChunk = match next {
            Ok(Some(Some(c))) => c,
            Ok(Some(None)) => return Ok(Ran::Died("the instance ended".into())),
            Ok(None) => return Err(Error::Cancelled),
            Err(Error::Cancelled) => return Err(Error::Cancelled),
            Err(e) => return Ok(Ran::Died(e.to_string())),
        };
        report_logs(&ctx, &op, "default", &chunk.chunk.logs);
        if let Some(e) = chunk.chunk.errors.first() {
            // The instance could not be built (`__init__` raised): the actor cannot run.
            return Err(Error::Worker(format!(
                "actor op {op}: {}: {}\n{}",
                e.error_type, e.message, e.traceback
            )));
        }
        let record = user_record(&chunk.chunk.rows)?;
        if strings(&record, "type")
            .first()
            .cloned()
            .flatten()
            .as_deref()
            == Some(RAISED)
        {
            return Ok(Ran::Raised(record));
        }
        Ok(Ran::Reply(record))
    }
}

/// The row the instance reads for call `k`: `_id`, `method`, `args`.
fn call_row(k: u64, method: &str, args: &RecordBatch) -> Result<RecordBatch> {
    let a = args
        .column_by_name("args")
        .ok_or_else(|| Error::Protocol("an actor call without args".into()))?;
    let f = args.schema().field_with_name("args").unwrap().clone();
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

/// A yielded record without the worker's bookkeeping columns: `type` and the fields.
fn user_record(rows: &RecordBatch) -> Result<RecordBatch> {
    let keep: Vec<usize> = (0..rows.num_columns())
        .filter(|i| {
            let n = rows.schema().field(*i).name().clone();
            n != ROW && n != INDEX && n != IDVAL && n != super::stream::CURSOR
        })
        .collect();
    rows.slice(0, 1.min(rows.num_rows()))
        .project(&keep)
        .map_err(Error::storage)
}

/// The logged reply of a row as a record (`type` and fields), `None` when it is NULL.
fn reply_record(row: &RecordBatch) -> Result<Option<RecordBatch>> {
    let Some(col) = row.column_by_name("reply") else {
        return Ok(None);
    };
    if col.is_null(0) {
        return Ok(None);
    }
    if let Some(packed) = unpacked(row, "reply")? {
        let s = packed.column(0).as_struct();
        return Ok(Some(RecordBatch::from(s.slice(0, 1))));
    }
    let Some(s) = col.as_struct_opt() else {
        return Ok(None);
    };
    Ok(Some(RecordBatch::from(s.slice(0, 1))))
}

/// Whether values of `f` hold blobs (`Path`s), in structs and lists too.
fn holds_files(f: &Field) -> bool {
    if f.metadata().contains_key("fg.blob") {
        return true;
    }
    match f.data_type() {
        DataType::Struct(fs) => fs.iter().any(|f| holds_files(f)),
        DataType::List(f) | DataType::LargeList(f) => holds_files(f),
        _ => false,
    }
}

/// The field of a struct column that holds a value as Arrow IPC (see `fit`).
const PACKED: &str = "__fg_ipc";

/// A value whose type does not unify with the log's column (a method that returns a str
/// where another returned an int) keeps its exact form: the column holds it as Arrow IPC
/// in `__fg_ipc` (with the reply's `type`), and SQL sees NULL fields for it.
fn fit(
    field: Field,
    array: ArrayRef,
    types: &mut HashMap<String, DataType>,
) -> Result<(Field, ArrayRef)> {
    let name = field.name().clone();
    let fits = types
        .get(&name)
        .is_none_or(|t| fg_store::tables::unify(t, field.data_type()).is_some());
    let (field, array) = if fits {
        (field, array)
    } else {
        let one = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field.clone()])),
            vec![array.clone()],
        )
        .map_err(Error::storage)?;
        let bytes = super::source::ipc_bytes(&one)?;
        let mut fields = Vec::new();
        let mut cols: Vec<ArrayRef> = Vec::new();
        if let Some(t) = array.as_struct_opt().and_then(|s| s.column_by_name("type")) {
            fields.push(Field::new("type", DataType::Utf8, true));
            cols.push(t.clone());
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
    };
    let unified = match types.get(&name) {
        Some(t) => fg_store::tables::unify(t, field.data_type())
            .unwrap_or_else(|| field.data_type().clone()),
        None => field.data_type().clone(),
    };
    types.insert(name, unified);
    Ok((field, array))
}

/// Column `name` of a one-row batch as it was before `fit` packed it, if it did.
fn unpacked(row: &RecordBatch, name: &str) -> Result<Option<RecordBatch>> {
    let Some(s) = row.column_by_name(name).and_then(|c| c.as_struct_opt()) else {
        return Ok(None);
    };
    let Some(b) = s.column_by_name(PACKED) else {
        return Ok(None);
    };
    let b = b.as_binary::<i32>();
    if b.is_null(0) {
        return Ok(None);
    }
    super::stream::decode_value(b.value(0)).map(Some)
}

fn row_hash(row: &RecordBatch) -> Option<StoredKey> {
    key_at(row.column_by_name(KEY_COLUMN)?.as_ref(), 0)
}

/// A reply as it travels between processes: `{kind, message, committed}` and the record.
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
    let committed = v["committed"].as_u64().unwrap_or(0);
    let outcome = match (v["kind"].as_str(), body) {
        (Some("value"), Some(b)) => Outcome::Value(b),
        (Some("raised"), Some(b)) => Outcome::Raised(b),
        (Some("failed"), _) => Outcome::Failed(v["message"].as_str().unwrap_or_default().into()),
        _ => return Err(Error::Protocol(format!("a bad actor reply: {v}"))),
    };
    Ok(Reply { outcome, committed })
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
}
