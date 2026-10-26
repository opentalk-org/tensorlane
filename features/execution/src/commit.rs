//! Commit sinks: one per stored output per job. Writes buffer here and become one Lance
//! commit every `commit_interval`, after the write that reaches `commit_bytes` (design §7:
//! ~10 s / 64 MB plus one batch), or soon after a slow op asks for it, without its batch
//! waiting for the commit. Writes go on buffering while a commit runs, up to `commit_bytes`,
//! so a store's latency slows commits, not writers. On a cluster each
//! write goes to the node's commit log at once, which batches them on its own tick. Commits
//! are idempotent by `_id` (upserts), so a retried batch never duplicates rows.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use fg_core::{Error, Result};
use fg_protocol::CommitRecord;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::runtime::Ctx;

pub use fg_partitions::Write;

/// Where a node runtime's commits go on a cluster: its per-machine commit log, from which
/// the coordinator builds the Lance versions (design §7). One per job (or partition lease).
pub trait CommitLog: Send + Sync {
    /// Queue a table's writes for the next log. Resolves once their Lance version exists
    /// (`None`: nothing changed); a stale lease generation resolves to an error.
    fn submit(
        &self,
        table: &str,
        writes: Vec<Write>,
        when: When,
    ) -> futures::future::BoxFuture<'_, oneshot::Receiver<Result<Option<u64>>>>;
}

/// When the log holding a commit is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    /// At the node's next tick.
    Tick,
    /// Now: someone waits for it (a flush).
    Now,
    /// The last writes of a stage or run: now, unless the node runs another partition
    /// lease of the job after this one, whose time the wait for the next tick overlaps.
    End,
}

enum Cmd {
    Write(Write),
    Flush(When, oneshot::Sender<Result<()>>),
    /// Queue the buffered writes for commit now, without waiting for it.
    Hand(oneshot::Sender<()>),
    /// Commit the buffered writes now, cache entries first; nobody waits for it.
    Soon,
}

pub struct CommitSink {
    table: String,
    tx: mpsc::Sender<Cmd>,
    handle: JoinHandle<Result<u64>>,
    /// Why the sink stopped (`Error::kind`, text), for the writers that find it gone.
    failure: Arc<std::sync::Mutex<Option<(&'static str, String)>>>,
}

impl CommitSink {
    /// `table` is a project table, `cache:<op>` or `fg.<system>`; only project tables are
    /// reported as commits to the coordinator.
    pub fn spawn(table: String, ctx: Arc<Ctx>) -> CommitSink {
        let (tx, rx) = mpsc::channel(64);
        let failure = Arc::new(std::sync::Mutex::new(None));
        let handle = {
            let (table, failure) = (table.clone(), failure.clone());
            tokio::spawn(async move {
                let r = run(table, ctx, rx).await;
                if let Err(e) = &r {
                    *failure.lock().unwrap() = Some((e.kind(), e.text()));
                }
                r
            })
        };
        CommitSink {
            table,
            tx,
            handle,
            failure,
        }
    }

    fn stopped(&self) -> Error {
        let (kind, why) = self
            .failure
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(("Storage", String::new()));
        Error::from_wire(kind, &format!("committing {} failed: {why}", self.table))
    }

    pub async fn write(&self, w: Write) -> Result<()> {
        self.tx
            .send(Cmd::Write(w))
            .await
            .map_err(|_| self.stopped())
    }

    /// Commit everything written so far.
    pub async fn flush(&self) -> Result<()> {
        self.flush_at(When::Now).await
    }

    /// Commit everything written so far, as a stage's last writes (`When::End`).
    pub async fn finish(&self) -> Result<()> {
        self.flush_at(When::End).await
    }

    async fn flush_at(&self, when: When) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Cmd::Flush(when, tx))
            .await
            .map_err(|_| self.stopped())?;
        rx.await.map_err(|_| self.stopped())?
    }

    /// Queue everything written so far for commit, ahead of whatever is queued after this
    /// returns (in the same commit log or an earlier one, or committed already).
    pub async fn hand(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Cmd::Hand(tx)).await.is_ok() {
            let _ = rx.await;
        }
    }

    /// Commit everything written so far (cache entries first) without waiting for it.
    pub async fn soon(&self) {
        let _ = self.tx.send(Cmd::Soon).await;
    }

    /// Final commit; returns the rows written.
    pub async fn close(self) -> Result<u64> {
        drop(self.tx);
        self.handle.await.map_err(Error::storage)?
    }
}

async fn run(table: String, ctx: Arc<Ctx>, mut rx: mpsc::Receiver<Cmd>) -> Result<u64> {
    let mut buf: Vec<Write> = Vec::new();
    let mut bytes = 0usize;
    let mut total = 0u64;
    // Log mode: commits queued in the node's log, not yet built into Lance versions.
    let mut pending: Vec<oneshot::Receiver<Result<Option<u64>>>> = Vec::new();
    // The commit of the interval or the bytes: writes go on into `buf` while it runs.
    let mut inflight: Option<JoinHandle<Result<u64>>> = None;
    let mut last = Instant::now();
    let interval = ctx.config.commit_interval;
    // A stored column's cache entries point at its cells: they are queued first, so a
    // node that dies after committing cells has their entries too (no recompute).
    let caches_first = !table.starts_with("cache:") && !table.starts_with("fg.");
    let hand_caches = || async {
        if caches_first {
            for c in ctx.sinks_of(|t| t.starts_with("cache:")) {
                c.hand().await;
            }
        }
    };
    let joined =
        |r: std::result::Result<Result<u64>, tokio::task::JoinError>| r.map_err(Error::storage)?;
    loop {
        if inflight.is_none()
            && !buf.is_empty()
            && (bytes >= ctx.config.commit_bytes || last.elapsed() >= interval)
        {
            hand_caches().await;
            let (writes, t, c) = (std::mem::take(&mut buf), table.clone(), ctx.clone());
            inflight = Some(tokio::spawn(async move {
                apply(&t, &c, writes, &mut Vec::new(), When::Tick).await
            }));
            bytes = 0;
            last = Instant::now();
        }
        let wait = interval.saturating_sub(last.elapsed());
        let cmd = tokio::select! {
            r = async { inflight.as_mut().unwrap().await }, if inflight.is_some() => {
                inflight = None;
                total += joined(r)?;
                continue;
            }
            // Past the bytes, writers wait for the commit running.
            c = rx.recv(), if bytes < ctx.config.commit_bytes => c,
            _ = tokio::time::sleep(wait), if !buf.is_empty() && inflight.is_none() => continue,
        };
        // Everything but a write follows the commit running.
        if !matches!(cmd, Some(Cmd::Write(_)))
            && let Some(h) = inflight.take()
        {
            total += joined(h.await)?;
        }
        match cmd {
            None => {
                hand_caches().await;
                total += apply(
                    &table,
                    &ctx,
                    std::mem::take(&mut buf),
                    &mut pending,
                    When::End,
                )
                .await?;
                settle(&mut pending).await?;
                return Ok(total);
            }
            // The node's commit log batches writes on its own tick: each goes at once.
            Some(Cmd::Write(w)) if ctx.log.is_some() => {
                hand_caches().await;
                total += apply(&table, &ctx, vec![w], &mut pending, When::Tick).await?;
            }
            Some(Cmd::Write(w)) => {
                if buf.is_empty() {
                    last = Instant::now();
                }
                bytes += w.bytes();
                buf.push(w);
            }
            Some(Cmd::Hand(done)) => {
                total += apply(
                    &table,
                    &ctx,
                    std::mem::take(&mut buf),
                    &mut pending,
                    When::Tick,
                )
                .await?;
                bytes = 0;
                last = Instant::now();
                let _ = done.send(());
            }
            Some(Cmd::Soon) => {
                hand_caches().await;
                total += apply(
                    &table,
                    &ctx,
                    std::mem::take(&mut buf),
                    &mut pending,
                    When::Tick,
                )
                .await?;
                bytes = 0;
                last = Instant::now();
            }
            Some(Cmd::Flush(when, done)) => {
                hand_caches().await;
                let r =
                    match apply(&table, &ctx, std::mem::take(&mut buf), &mut pending, when).await {
                        Ok(n) => settle(&mut pending).await.map(|()| n),
                        Err(e) => Err(e),
                    };
                bytes = 0;
                last = Instant::now();
                match r {
                    Ok(n) => {
                        total += n;
                        let _ = done.send(Ok(()));
                    }
                    Err(e) => {
                        let copy = Error::from_wire(e.kind(), &e.text());
                        let _ = done.send(Err(e));
                        return Err(copy);
                    }
                }
            }
        }
    }
}

/// Wait until every queued log commit has its Lance version.
async fn settle(pending: &mut Vec<oneshot::Receiver<Result<Option<u64>>>>) -> Result<()> {
    for rx in pending.drain(..) {
        rx.await
            .map_err(|_| Error::Storage("the commit log stopped".into()))??;
    }
    Ok(())
}

/// Drop the queued log commits that have their Lance version; the first error of one.
fn settled(pending: &mut Vec<oneshot::Receiver<Result<Option<u64>>>>) -> Result<()> {
    let mut failed = None;
    pending.retain_mut(|rx| match rx.try_recv() {
        Ok(r) => {
            if let Err(e) = r {
                failed.get_or_insert(e);
            }
            false
        }
        Err(oneshot::error::TryRecvError::Empty) => true,
        Err(oneshot::error::TryRecvError::Closed) => {
            failed.get_or_insert(Error::Storage("the commit log stopped".into()));
            false
        }
    });
    failed.map_or(Ok(()), Err)
}

/// Commit buffered writes: into the node's commit log on a cluster (the coordinator builds
/// the version and records the commit), else straight into Lance.
async fn apply(
    table: &str,
    ctx: &Ctx,
    writes: Vec<Write>,
    pending: &mut Vec<oneshot::Receiver<Result<Option<u64>>>>,
    when: When,
) -> Result<u64> {
    if let Some(log) = &ctx.log {
        settled(pending)?;
        // A flush of writes already queued writes their log now.
        if writes.is_empty() && (when == When::Tick || pending.is_empty()) {
            return Ok(0);
        }
        ctx.keep_blobs(table, &writes);
        let rows = writes.iter().map(Write::rows).sum();
        pending.push(log.submit(table, writes, when).await);
        ctx.system.flush().await?;
        return Ok(rows);
    }
    if writes.is_empty() {
        return Ok(0);
    }
    ctx.keep_blobs(table, &writes);
    // A commit is durable only after every blob it references is in the store (§7).
    let batches: Vec<&RecordBatch> = writes.iter().filter_map(Write::batch).collect();
    ctx.tables.settle_blobs(table, &batches).await?;
    let applied = fg_partitions::apply(
        &ctx.tables,
        table,
        writes,
        fg_partitions::Rows::MayExist,
        None,
    )
    .await?;
    if let Some(v) = applied.version
        && !table.starts_with("cache:")
        && !table.starts_with("fg.")
    {
        ctx.control
            .committed(CommitRecord {
                job_id: ctx.job_id.clone(),
                table: table.to_string(),
                lance_version: v,
                rows: applied.rows,
                columns: applied.columns,
            })
            .await?;
    }
    ctx.system.flush().await?;
    Ok(applied.rows)
}
