//! The node runtime's per-machine commit log (design §7): every commit of every job of a
//! project on this machine goes into one log per commit interval, written with one PUT.
//! Appends are written to the store as files first (`fg_partitions::prepare`), so their log
//! entries carry only file references. The coordinator registers the log under the lease
//! generations its entries carry and builds their Lance versions; a commit resolves once
//! that is done.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fg_core::{Error, PartitionRange, Result};
use fg_execution::{CommitLog, Write};
use fg_partitions::{LOG_DIR, LogEntry, LogFooter, write_log};
use fg_store::Store;
use fg_tables::Tables;
use futures::future::BoxFuture;
use serde_json::json;
use tokio::sync::{mpsc, oneshot};

use crate::node::{CoordLink, JobState};

/// Commits queued for the log task; a full queue makes submitters wait.
const QUEUE: usize = 256;

/// How long an urgent commit waits for others to share its log.
const URGENT_WINDOW: Duration = Duration::from_millis(20);

struct Pending {
    job: String,
    generation: u64,
    partitions: Option<PartitionRange>,
    table: String,
    writes: Vec<Write>,
    urgent: bool,
    /// What its writes built so far: the newest version, or the first refusal.
    result: Result<Option<u64>>,
    done: oneshot::Sender<Result<Option<u64>>>,
    _held: Held,
}

/// Bytes of the node's buffer budget a queued commit holds until its log is registered.
struct Held {
    holder: Arc<fg_core::Holder>,
    bytes: usize,
}

impl Drop for Held {
    fn drop(&mut self) {
        self.holder.release(self.bytes);
    }
}

/// The commit log of one project on this machine.
pub(crate) struct NodeLog {
    tx: mpsc::Sender<Pending>,
    /// Commits waiting for their log count against the node's buffers, and at most two
    /// logs' worth wait: when the coordinator builds logs slower than jobs write them,
    /// submitters wait.
    holder: Arc<fg_core::Holder>,
    cap: usize,
}

impl NodeLog {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        project: String,
        node: String,
        store: Store,
        tables: Arc<Tables>,
        coord: Arc<CoordLink>,
        interval: Duration,
        max_bytes: usize,
        memory: &fg_core::Budget,
    ) -> Arc<NodeLog> {
        let (tx, rx) = mpsc::channel(QUEUE);
        tokio::spawn(run(
            project, node, store, tables, coord, interval, max_bytes, rx,
        ));
        Arc::new(NodeLog {
            tx,
            holder: Arc::new(memory.holder()),
            cap: 2 * max_bytes,
        })
    }

    /// Hold `bytes` of the budget; the first queued commit always gets them.
    async fn hold(&self, bytes: usize) -> Held {
        loop {
            let room = self.holder.room();
            if self.holder.held() + bytes <= self.cap && self.holder.try_take(bytes) {
                break;
            }
            if self.holder.held() == 0 {
                self.holder.take_floor(bytes);
                break;
            }
            room.await;
        }
        Held {
            holder: self.holder.clone(),
            bytes,
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    project: String,
    node: String,
    store: Store,
    tables: Arc<Tables>,
    coord: Arc<CoordLink>,
    interval: Duration,
    max_bytes: usize,
    mut rx: mpsc::Receiver<Pending>,
) {
    let mut seq = fg_catalog::now_micros() as u64;
    // Logs go out on ticks one interval apart, at a phase of the node's own: nodes started
    // together do not build logs of the same fragments at the same moment.
    let phase = u64::from_le_bytes(
        blake3::hash(node.as_bytes()).as_bytes()[..8]
            .try_into()
            .unwrap(),
    );
    let every = interval.as_nanos().max(1);
    let origin = tokio::time::Instant::now() + Duration::from_nanos((phase as u128 % every) as u64);
    let next_tick = |now: tokio::time::Instant| match now.checked_duration_since(origin) {
        None => origin,
        Some(past) => origin + Duration::from_nanos(((past.as_nanos() / every + 1) * every) as u64),
    };
    // Pendings of the next log: first those with writes found stale in the last one.
    let mut batch: Vec<Pending> = Vec::new();
    let mut stale: Vec<Unit> = Vec::new();
    loop {
        if batch.is_empty() {
            match rx.recv().await {
                Some(p) => batch.push(p),
                None => return,
            }
        }
        let now = tokio::time::Instant::now();
        let mut bytes: usize = batch.iter().flat_map(|p| &p.writes).map(Write::bytes).sum();
        let mut deadline = if batch.iter().any(|p| p.urgent) {
            now + URGENT_WINDOW
        } else {
            next_tick(now)
        };
        while bytes < max_bytes {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(p)) => {
                    bytes += p.writes.iter().map(Write::bytes).sum::<usize>();
                    if p.urgent {
                        deadline = deadline.min(tokio::time::Instant::now() + URGENT_WINDOW);
                    }
                    batch.push(p);
                }
                Ok(None) | Err(_) => break,
            }
        }
        // An urgent commit with nothing queued (a run's last settle) writes no log.
        if stale.is_empty() && batch.iter().all(|p| p.writes.is_empty()) {
            for p in batch.drain(..) {
                let _ = p.done.send(p.result);
            }
            continue;
        }
        match flush(
            &project,
            &node,
            &store,
            &tables,
            &coord,
            &mut seq,
            &mut batch,
            std::mem::take(&mut stale),
        )
        .await
        {
            Ok(again) => {
                let (done, kept, again) = carry(std::mem::take(&mut batch), again);
                for p in done {
                    let _ = p.done.send(p.result);
                }
                (batch, stale) = (kept, again);
            }
            Err(e) => {
                let msg = e.to_string();
                for p in batch.drain(..) {
                    let _ = p.done.send(Err(Error::Storage(msg.clone())));
                }
            }
        }
    }
}

/// Writes of the pendings at these indices of a batch, in their order.
type Unit = (Vec<usize>, Vec<Write>);

/// Split a written log's batch: the pendings that are done, and those with a write in
/// `again` (stale), which stay for the next log, in order, with `again`'s indices into them.
fn carry<P>(batch: Vec<P>, again: Vec<Unit>) -> (Vec<P>, Vec<P>, Vec<Unit>) {
    let (mut done, mut kept) = (Vec::new(), Vec::new());
    let mut index = vec![usize::MAX; batch.len()];
    for (i, p) in batch.into_iter().enumerate() {
        if again.iter().any(|(members, _)| members.contains(&i)) {
            index[i] = kept.len();
            kept.push(p);
        } else {
            done.push(p);
        }
    }
    let again = again
        .into_iter()
        .map(|(members, w)| (members.into_iter().map(|i| index[i]).collect(), w))
        .collect();
    (done, kept, again)
}

/// Write one log and register it, adding each entry's result to its pendings. `stale`:
/// writes refused as stale in the last log, which go first. Returns the writes refused as
/// stale in this one: another commit rewrote their fragments since they were prepared, so
/// they were not applied, and they go in the node's next log, prepared again then on the
/// latest version.
#[allow(clippy::too_many_arguments)]
async fn flush(
    project: &str,
    node: &str,
    store: &Store,
    tables: &Tables,
    coord: &CoordLink,
    seq: &mut u64,
    batch: &mut [Pending],
    stale: Vec<Unit>,
) -> Result<Vec<Unit>> {
    // A log is the commit: every blob its rows name is in the object store first (§7).
    store.blobs().settle().await?;
    // Pendings of one job, lease and table that follow each other in a table's order are
    // prepared together: one entry and one manifest commit each, and none of them is stale
    // against another prepared on the same version.
    let mut groups: Vec<Unit> = stale;
    for i in 0..batch.len() {
        let same = |j: usize| {
            let (a, b) = (&batch[i], &batch[j]);
            (&a.job, a.generation, a.partitions) == (&b.job, b.generation, b.partitions)
        };
        let joins = groups
            .iter()
            .rposition(|(members, _)| batch[members[0]].table == batch[i].table)
            .filter(|&g| same(groups[g].0[0]));
        let writes = std::mem::take(&mut batch[i].writes);
        match joins {
            Some(g) => {
                if !groups[g].0.contains(&i) {
                    groups[g].0.push(i);
                }
                groups[g].1.extend(writes);
            }
            None => groups.push((vec![i], writes)),
        }
    }
    // (pendings, the write as logged, the write to prepare again if it is stale)
    let mut units: Vec<(Vec<usize>, Write, Option<Write>)> = Vec::new();
    for (members, writes) in groups {
        let table = &batch[members[0]].table;
        for (w, source) in fg_partitions::prepare(tables, table, writes).await? {
            units.push((members.clone(), w, source));
        }
    }
    *seq = (*seq).max(fg_catalog::now_micros() as u64);
    let path = format!("{LOG_DIR}/{node}/{:020}.fglog", *seq);
    *seq += 1;
    let mut writes = Vec::with_capacity(units.len());
    let mut sources = Vec::with_capacity(units.len());
    for (members, w, source) in units {
        let p = &batch[members[0]];
        writes.push((
            LogEntry {
                job: p.job.clone(),
                generation: p.generation,
                table: p.table.clone(),
                kind: String::new(),
                partitions: p.partitions,
                rows: 0,
                offset: 0,
                len: 0,
                predicate: None,
            },
            w,
        ));
        sources.push((members, source));
    }
    let footer = LogFooter {
        format: 1,
        project: project.to_string(),
        node: node.to_string(),
        seq: *seq,
        written: fg_catalog::now_micros(),
        entries: vec![],
        built: None,
    };
    write_log(store, &path, footer, writes).await?;
    let reply = coord
        .call("log", json!({"project": project, "path": path}))
        .await?;
    let entries = reply["entries"]
        .as_array()
        .ok_or_else(|| Error::Protocol("the coordinator's log reply has no entries".into()))?;
    let mut again = Vec::new();
    for (e, (members, source)) in entries.iter().zip(sources) {
        if let (Some(_), Some(source)) = (e["stale"].as_str(), source) {
            again.push((members, vec![source]));
            continue;
        }
        for i in members {
            let p = &mut batch[i];
            if let Some(err) = e["stale"].as_str() {
                p.result = Err(Error::Storage(format!(
                    "a write found stale has no source: {err}"
                )));
            } else if let Some(err) = e["error"].as_str() {
                // Refused for good: a stale lease, or a job outside the project.
                tracing::error!(%path, job = %p.job, table = %p.table, "the coordinator refused a commit: {err}");
                p.result = Err(Error::PermissionDenied(err.to_string()));
            } else if let (Ok(prev), Some(v)) = (&p.result, e["version"].as_u64()) {
                p.result = Ok(Some(prev.map_or(v, |p| p.max(v))));
            }
        }
    }
    Ok(again)
}

/// A job's (or a partition lease's) view of the machine's commit log.
pub(crate) struct JobLog {
    pub log: Arc<NodeLog>,
    pub job: Arc<JobState>,
    pub partitions: Option<PartitionRange>,
    /// The lease generation of a partition lease; `None`: the job's.
    pub generation: Option<u64>,
}

impl CommitLog for JobLog {
    // Queuing waits for room; the receiver it yields resolves once the log is built.
    #[allow(clippy::async_yields_async)]
    fn submit(
        &self,
        table: &str,
        writes: Vec<Write>,
        urgent: bool,
    ) -> BoxFuture<'_, oneshot::Receiver<Result<Option<u64>>>> {
        let (done, rx) = oneshot::channel();
        let bytes = writes.iter().map(Write::bytes).sum();
        let table = table.to_string();
        Box::pin(async move {
            let p = Pending {
                job: self.job.plan.job_id.clone(),
                generation: self
                    .generation
                    .unwrap_or_else(|| self.job.generation.load(Ordering::SeqCst)),
                partitions: self.partitions,
                table,
                writes,
                urgent,
                result: Ok(None),
                done,
                _held: self.log.hold(bytes).await,
            };
            if let Err(mpsc::error::SendError(p)) = self.log.tx.send(p).await {
                let _ = p
                    .done
                    .send(Err(Error::Storage("the commit log stopped".into())));
            }
            rx
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pendings_with_a_stale_write_stay_for_the_next_log() {
        let again = vec![(vec![1, 3], vec![]), (vec![3], vec![])];
        let (done, kept, again) = carry(vec!["a", "b", "c", "d"], again);
        assert_eq!(done, ["a", "c"]);
        assert_eq!(kept, ["b", "d"]);
        let members: Vec<Vec<usize>> = again.into_iter().map(|(m, _)| m).collect();
        assert_eq!(members, [vec![0, 1], vec![1]]);
    }

    #[tokio::test]
    async fn queued_commits_wait_past_two_logs_worth() {
        let budget = fg_core::Budget::new(1 << 30);
        let log = NodeLog {
            tx: mpsc::channel(1).0,
            holder: Arc::new(budget.holder()),
            cap: 200,
        };
        let a = log.hold(150).await;
        let b = log.hold(50).await;
        let more = log.hold(10);
        tokio::pin!(more);
        assert!(futures::poll!(more.as_mut()).is_pending(), "over the cap");
        drop(a);
        let _c = more.await;
        drop(b);
        // A commit larger than the cap goes when nothing else is queued.
        drop(_c);
        let _big = log.hold(500).await;
        assert_eq!(budget.used(), 500);
    }
}
