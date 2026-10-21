//! Commit sinks: one per stored output per job. Writes buffer here and become one Lance
//! commit every `commit_interval` or `commit_bytes` (design §7: ~10 s / 64 MB), or at once
//! when a slow op asks for it. Commits are idempotent by `_id` (upserts), so a retried
//! batch never duplicates rows.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use fg_core::{Error, Result};
use fg_protocol::CommitRecord;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::runtime::Ctx;

#[derive(Debug)]
pub enum Write {
    /// Rows with system columns, replacing rows with the same `_id`.
    Upsert(RecordBatch),
    /// Rows known to be new (cache entries, system records).
    Append(RecordBatch),
    /// Rows replacing rows with the same `_id` only where `__fg_hash` differs (views).
    Sync(RecordBatch),
    /// Computed cells of existing rows: `_id` plus column(s).
    Cells(RecordBatch),
    /// Rows to delete (a Lance predicate).
    Delete(String),
}

impl Write {
    fn bytes(&self) -> usize {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.get_array_memory_size()
            }
            Write::Delete(p) => p.len(),
        }
    }
    fn rows(&self) -> u64 {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.num_rows() as u64
            }
            Write::Delete(_) => 0,
        }
    }
}

enum Cmd {
    Write(Write),
    Flush(oneshot::Sender<Result<()>>),
}

pub struct CommitSink {
    table: String,
    tx: mpsc::Sender<Cmd>,
    handle: JoinHandle<Result<u64>>,
    /// Why the sink stopped, for the writers that find it gone.
    failure: Arc<std::sync::Mutex<Option<String>>>,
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
                    *failure.lock().unwrap() = Some(e.to_string());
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
        let why = self.failure.lock().unwrap().clone().unwrap_or_default();
        Error::Storage(format!("committing {} failed: {why}", self.table))
    }

    pub async fn write(&self, w: Write) -> Result<()> {
        self.tx
            .send(Cmd::Write(w))
            .await
            .map_err(|_| self.stopped())
    }

    /// Commit everything written so far.
    pub async fn flush(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Cmd::Flush(tx))
            .await
            .map_err(|_| self.stopped())?;
        rx.await.map_err(|_| self.stopped())?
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
    let mut last = Instant::now();
    let interval = ctx.config.commit_interval;
    loop {
        let wait = interval.saturating_sub(last.elapsed());
        let cmd = tokio::select! {
            c = rx.recv() => c,
            _ = tokio::time::sleep(wait), if !buf.is_empty() => {
                total += apply(&table, &ctx, std::mem::take(&mut buf)).await?;
                bytes = 0;
                last = Instant::now();
                continue;
            }
        };
        match cmd {
            None => {
                total += apply(&table, &ctx, std::mem::take(&mut buf)).await?;
                return Ok(total);
            }
            Some(Cmd::Write(w)) => {
                if buf.is_empty() {
                    last = Instant::now();
                }
                bytes += w.bytes();
                buf.push(w);
                if bytes >= ctx.config.commit_bytes {
                    total += apply(&table, &ctx, std::mem::take(&mut buf)).await?;
                    bytes = 0;
                    last = Instant::now();
                }
            }
            Some(Cmd::Flush(done)) => {
                let r = apply(&table, &ctx, std::mem::take(&mut buf)).await;
                bytes = 0;
                last = Instant::now();
                match r {
                    Ok(n) => {
                        total += n;
                        let _ = done.send(Ok(()));
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        let _ = done.send(Err(e));
                        return Err(Error::Storage(msg));
                    }
                }
            }
        }
    }
}

/// Coalesce consecutive writes of one kind and schema into one Lance write each.
async fn apply(table: &str, ctx: &Ctx, writes: Vec<Write>) -> Result<u64> {
    if writes.is_empty() {
        return Ok(0);
    }
    let rows: u64 = writes.iter().map(Write::rows).sum();
    // What the commit changed, for input identities (a job writing a listed column's cells
    // does not change what readers of the table's other columns read).
    let mut columns: Option<Vec<String>> = Some(Vec::new());
    for w in &writes {
        match (w, columns.as_mut()) {
            (Write::Cells(b), Some(cs)) => {
                for f in b.schema().fields() {
                    let n = f.name();
                    if !n.starts_with('_') && !cs.contains(n) {
                        cs.push(n.clone());
                    }
                }
            }
            _ => columns = None,
        }
    }
    let mut version = None;
    let mut groups: Vec<Write> = Vec::new();
    for w in writes {
        match (groups.last_mut(), w) {
            (Some(Write::Upsert(a)), Write::Upsert(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Append(a)), Write::Append(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Sync(a)), Write::Sync(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (Some(Write::Cells(a)), Write::Cells(b)) if a.schema() == b.schema() => {
                *a = concat_batches(&a.schema(), [&*a, &b]).map_err(Error::storage)?
            }
            (_, w) => groups.push(w),
        }
    }
    for g in groups {
        let v = match g {
            Write::Upsert(b) => ctx.tables.upsert_rows(table, vec![b]).await?,
            Write::Append(b) => ctx.tables.append_rows(table, vec![b]).await?,
            Write::Sync(b) => ctx.tables.sync_rows(table, vec![b]).await?,
            Write::Cells(b) => {
                ctx.tables
                    .write_cells(table, vec![fg_tables::CellWrite { batch: b }])
                    .await?
            }
            Write::Delete(p) => ctx.tables.delete(table, &p).await?,
        };
        if v.is_some() {
            version = v;
        }
    }
    if let Some(v) = version
        && !table.starts_with("cache:")
        && !table.starts_with("fg.")
    {
        ctx.control
            .committed(CommitRecord {
                job_id: ctx.job_id.clone(),
                table: table.to_string(),
                lance_version: v,
                rows,
                columns,
            })
            .await?;
    }
    ctx.system.flush().await?;
    Ok(rows)
}
