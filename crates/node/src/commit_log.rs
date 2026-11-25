//! The node runtime's per-machine commit log (design §7): every commit of every job of a
//! project on this machine goes into one log per commit interval, written with one PUT.
//! Appends are written to the store as files first (`fg_store::partitions::prepare`), so their log
//! entries carry only file references. The coordinator registers the log under the lease
//! generations its entries carry and builds their Lance versions; a commit resolves once
//! that is done.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::execution::{CommitLog, When, Write};
use arrow_array::RecordBatch;
use fg_core::{Error, PartitionRange, Result};
use fg_store::Store;
use fg_store::partitions::{LOG_DIR, LogEntry, LogFooter, encode_log};
use fg_store::tables::Tables;
use futures::FutureExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::node::{CoordLink, JobState};
use crate::wait::LongWait;

/// Commits queued for the log task; a full queue makes submitters wait.
const QUEUE: usize = 256;
/// Bytes of system rows (`fg.calls`, `fg.errors`, `fg.logs`, …) waiting for their log, apart
/// from the outputs' budget: history keeps flowing while outputs wait for room.
const SYSTEM_BYTES: usize = 8 << 20;

/// How long an urgent commit waits for others to share its log.
const URGENT_WINDOW: Duration = Duration::from_millis(20);
/// Logs up to this size also go in the `log` call, so the coordinator need not read them back.
const INLINE_LOG: usize = 64 << 20;
/// Writes found stale in this many logs in a row (and every this many after) warn.
const STALE_WARN: u32 = 10;

/// When a queued commit's log is due.
enum Due {
    Tick,
    Now,
    /// At the next tick while the flag holds (the node runs more leases of the job), else
    /// now. Read as the log task takes the commit, so a lease loop that clears the flag
    /// and then flushes leaves no such commit waiting for a tick.
    UnlessDone(Arc<AtomicBool>),
}

impl Due {
    fn urgent(&self) -> bool {
        match self {
            Due::Tick => false,
            Due::Now => true,
            Due::UnlessDone(more) => !more.load(Ordering::SeqCst),
        }
    }
}

struct Pending {
    job: String,
    /// The code keys of the job's parts of `table`, and whether it runs with `limit=`
    /// (`LogEntry::codes`, `LogEntry::limited`).
    codes: std::collections::BTreeMap<String, String>,
    limited: bool,
    generation: u64,
    partitions: Option<PartitionRange>,
    table: String,
    writes: Vec<Write>,
    due: Due,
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
        // Releasing nothing would wake the commits waiting for room, which send another
        // empty commit (`NodeLog::now`): a busy loop.
        if self.bytes > 0 {
            self.holder.release(self.bytes);
        }
    }
}

/// The commit log of one project on this machine.
pub(crate) struct NodeLog {
    tx: mpsc::Sender<Pending>,
    /// Commits waiting for their log count against the node's buffers, and at most two
    /// logs' worth wait: when the coordinator builds logs slower than jobs write them,
    /// submitters wait.
    outputs: Room,
    /// System rows wait in a budget of their own (`SYSTEM_BYTES`).
    system: Room,
}

/// A budget queued commits hold until their log is registered, `cap` bytes at most.
struct Room {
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
            outputs: Room {
                holder: Arc::new(memory.holder()),
                cap: 2 * max_bytes,
            },
            system: Room {
                holder: Arc::new(fg_core::Budget::new(SYSTEM_BYTES).holder()),
                cap: SYSTEM_BYTES,
            },
        })
    }

    /// Write the log now with every commit queued so far.
    pub async fn flush(&self) {
        if let Some(rx) = self.now(self.outputs.holder.clone()).await {
            let _ = rx.await;
        }
    }

    /// Make the log due now: an empty urgent commit.
    async fn now(
        &self,
        holder: Arc<fg_core::Holder>,
    ) -> Option<oneshot::Receiver<Result<Option<u64>>>> {
        let (done, rx) = oneshot::channel();
        let p = Pending {
            job: String::new(),
            codes: Default::default(),
            limited: false,
            generation: 0,
            partitions: None,
            table: String::new(),
            writes: Vec::new(),
            due: Due::Now,
            result: Ok(None),
            done,
            _held: Held { holder, bytes: 0 },
        };
        self.tx.send(p).await.ok().map(|_| rx)
    }

    /// Hold `bytes` of the budget for a commit of `job` to `table`; the first queued commit
    /// always gets them.
    async fn hold(&self, bytes: usize, job: &str, table: &str) -> Held {
        let Room { holder, cap } = match table.starts_with("fg.") {
            true => &self.system,
            false => &self.outputs,
        };
        let mut waiting = LongWait::start();
        loop {
            let room = holder.room();
            if holder.held() + bytes <= *cap && holder.try_take(bytes) {
                break;
            }
            if holder.held() == 0 {
                holder.take_floor(bytes);
                break;
            }
            // Room comes back once the queued commits are logged: log them now, not at the
            // next tick.
            self.now(holder.clone()).await;
            waiting.round(|| {
                format!(
                    "a commit of job {job} to {table} waits for {bytes} bytes of the commit log's {cap} ({} held by commits not yet logged)",
                    holder.held()
                )
            });
            let _ = tokio::time::timeout(crate::wait::LONG, room).await;
        }
        Held {
            holder: holder.clone(),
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
    let mut seq = fg_store::catalog::now_micros() as u64;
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
        let mut deadline = if batch.iter().any(|p| p.due.urgent()) {
            now + URGENT_WINDOW
        } else {
            next_tick(now)
        };
        while bytes < max_bytes {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(p)) => {
                    bytes += p.writes.iter().map(Write::bytes).sum::<usize>();
                    if p.due.urgent() {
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
                let (done, kept, again) =
                    carry(std::mem::take(&mut batch), again, |p| p.due.urgent());
                for p in done {
                    let _ = p.done.send(p.result);
                }
                (batch, stale) = (kept, again);
            }
            // Every commit of the log fails with its error, of its kind (a duplicate `_id`
            // is the job's error, not the store's).
            Err(e) => {
                let (kind, text) = (e.kind(), e.text());
                for p in batch.drain(..) {
                    let _ = p.done.send(Err(Error::from_wire(kind, &text)));
                }
            }
        }
    }
}

/// Writes of the pendings at these indices of a batch, in their order, logged together.
struct Unit {
    members: Vec<usize>,
    writes: Vec<Write>,
    /// Each member's own cells, while the unit holds cells of several of the job's leases:
    /// refused, they go again lease by lease.
    own: Vec<(usize, RecordBatch)>,
    /// Sent again apart from the leases it shared an entry with: it joins no other lease's.
    alone: bool,
    /// Logs in a row that found its writes stale.
    stale: u32,
}

impl Unit {
    fn new(members: Vec<usize>, writes: Vec<Write>, alone: bool) -> Unit {
        Unit {
            members,
            writes,
            own: Vec::new(),
            alone,
            stale: 0,
        }
    }
}

fn cells(writes: &[Write]) -> bool {
    !writes.is_empty() && writes.iter().all(|w| matches!(w, Write::Cells(_)))
}

/// Split a written log's batch: the pendings that are done, and those with a write in
/// `again` (stale), which stay for the next log, in order, with `again`'s indices into them.
/// An urgent pending queued after a stale one stays too: it waits for everything queued
/// before it, and the next log goes at once for it.
fn carry<P>(
    batch: Vec<P>,
    again: Vec<Unit>,
    urgent: impl Fn(&P) -> bool,
) -> (Vec<P>, Vec<P>, Vec<Unit>) {
    let (mut done, mut kept) = (Vec::new(), Vec::new());
    let mut index = vec![usize::MAX; batch.len()];
    for (i, p) in batch.into_iter().enumerate() {
        if again.iter().any(|u| u.members.contains(&i)) || (!kept.is_empty() && urgent(&p)) {
            index[i] = kept.len();
            kept.push(p);
        } else {
            done.push(p);
        }
    }
    let again = again
        .into_iter()
        .map(|mut u| {
            u.members = u.members.into_iter().map(|i| index[i]).collect();
            u.own = u.own.into_iter().map(|(i, b)| (index[i], b)).collect();
            u
        })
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
    // A log is the commit: every blob its rows name is in the object store first (§7),
    // in the store of the table naming it.
    let named: Vec<(String, Vec<RecordBatch>)> = batch
        .iter()
        .map(|p| {
            let rows = p.writes.iter().filter_map(Write::batch).cloned().collect();
            (p.table.clone(), rows)
        })
        .collect();
    let batches: Vec<Vec<&RecordBatch>> = named.iter().map(|(_, b)| b.iter().collect()).collect();
    let writes: Vec<(&str, &[&RecordBatch])> = named
        .iter()
        .zip(&batches)
        .map(|((t, _), b)| (t.as_str(), b.as_slice()))
        .collect();
    let mut groups = units(batch, stale);
    // Units are prepared on the latest versions at once: nothing commits in between.
    let prepares = groups.iter_mut().map(|u| {
        let table = batch[u.members[0]].table.as_str();
        fg_store::partitions::prepare(tables, table, std::mem::take(&mut u.writes))
    });
    let ((), prepared) = futures::future::try_join(
        tables.settle_blobs_of(&writes),
        futures::future::try_join_all(prepares),
    )
    .await?;
    // (its unit, the write as logged, the write to prepare again if it is stale)
    let logged: Vec<(usize, Write, Option<Write>)> = prepared
        .into_iter()
        .enumerate()
        .flat_map(|(g, ws)| ws.into_iter().map(move |(w, source)| (g, w, source)))
        .collect();
    let filled = written_here(tables, &logged, &groups, batch).await;
    *seq = (*seq).max(fg_store::catalog::now_micros() as u64);
    let path = format!("{LOG_DIR}/{node}/{:020}.fglog", *seq);
    *seq += 1;
    let mut writes = Vec::with_capacity(logged.len());
    let mut sources = Vec::with_capacity(logged.len());
    for (g, w, source) in logged {
        let members = &groups[g].members;
        let p = &batch[members[0]];
        let mut merged: Vec<u64> = members.iter().map(|&m| batch[m].generation).collect();
        merged.sort_unstable();
        merged.dedup();
        merged.retain(|&g| g != p.generation);
        writes.push((
            LogEntry {
                job: p.job.clone(),
                generation: p.generation,
                merged,
                table: p.table.clone(),
                partitions: p.partitions,
                codes: p.codes.clone(),
                limited: p.limited,
                ..LogEntry::default()
            },
            w,
        ));
        sources.push((g, source));
    }
    let footer = LogFooter {
        format: 1,
        project: project.to_string(),
        node: node.to_string(),
        seq: *seq,
        written: fg_store::catalog::now_micros(),
        entries: vec![],
        built: None,
    };
    let (written, bytes) = encode_log(footer, writes)?;
    // Each entry's table: the reply carries the manifests of the versions built from them.
    let names: Vec<&str> = written.entries.iter().map(|e| e.table.as_str()).collect();
    let args = json!({"project": project, "path": path, "tables": names});
    let reply = match bytes.len() <= INLINE_LOG {
        // The log goes to the store beside its inline copy to the coordinator, never over
        // its seal: a log stored is built, by this coordinator or after its restart.
        true => {
            let body = fg_protocol::transport::bytes_batch(&bytes);
            let stored = store
                .put_new_object(&path, bytes)
                .map(|r| r.map_err(|e| e.to_string()))
                .boxed()
                .shared();
            let durable = stored.clone().map(|r| r.map_err(Error::Storage));
            let (put, reply) =
                futures::join!(stored, coord.call_with_body("log", args, body, durable));
            put.map_err(Error::Storage)?;
            reply?
        }
        false => {
            store.put_object(&path, bytes).await?;
            coord.call("log", args).await?
        }
    };
    let entries = reply["entries"]
        .as_array()
        .ok_or_else(|| Error::Protocol("the coordinator's log reply has no entries".into()))?;
    // The versions built, opened later with no request.
    if let Some(m) = reply["manifests"].as_object() {
        for (table, vm) in m {
            if let (Some(v), Some(Ok(bytes))) = (
                vm[0].as_u64(),
                vm[1].as_str().map(fg_protocol::decode_file),
            ) {
                tables.know_manifest_bytes(table, v, bytes);
            }
        }
    }
    // What the next log prepares on (`Tables::for_writes`).
    for (e, w) in entries.iter().zip(&written.entries) {
        if let Some(v) = e["version"].as_u64() {
            tables.note_built(&w.table, v);
        }
        if e["stale"].is_string() {
            tables.forget_held(&w.table);
        }
    }
    for (table, before) in filled {
        let built = entries
            .iter()
            .zip(&written.entries)
            .filter(|(_, w)| w.table == table)
            .filter_map(|(e, _)| e["version"].as_u64())
            .max();
        if let Some(v) = built
            && let Err(e) = fill(tables, &table, v, &before).await
        {
            tracing::warn!(%table, "disk cache of the files built from {path}: {e}");
        }
    }
    let results = entries
        .iter()
        .zip(sources)
        .zip(&written.entries)
        .map(|((e, (g, source)), entry)| (e, g, source, !entry.merged.is_empty()))
        .collect();
    Ok(resolve(&path, batch, &groups, results))
}

/// The tables of a log whose written files this machine caches (`disk_cache=True`) and
/// that it writes rows of, which the coordinator writes as files (`fg_store::partitions::prepare`),
/// each with the data files of its latest version.
async fn written_here(
    tables: &Tables,
    logged: &[(usize, Write, Option<Write>)],
    groups: &[Unit],
    batch: &[Pending],
) -> Vec<(String, HashSet<String>)> {
    let mut out: Vec<(String, HashSet<String>)> = Vec::new();
    for (g, w, _) in logged {
        let table = &batch[groups[*g].members[0]].table;
        if matches!(w, Write::Prepared(_))
            || out.iter().any(|(t, _)| t == table)
            || !tables.store().caches_writes(&tables.uri(table))
        {
            continue;
        }
        let before = match tables.latest(table).await {
            Ok(Some(ds)) => tables.data_files(table, &ds, None).into_iter().collect(),
            Ok(None) => HashSet::new(),
            Err(e) => {
                tracing::warn!(%table, "disk cache of the files the coordinator builds: {e}");
                continue;
            }
        };
        out.push((table.clone(), before));
    }
    out
}

/// Read the data files that version `v` of `table` holds beyond `before` into the disk
/// cache: the coordinator wrote them from this machine's rows, which a later job here reads.
async fn fill(tables: &Tables, table: &str, v: u64, before: &HashSet<String>) -> Result<()> {
    let ds = tables.at(table, v).await?;
    let new = tables
        .data_files(table, &ds, None)
        .into_iter()
        .filter(|f| !before.contains(f));
    tables.store().cache_written(new).await
}

/// The units of a log: `stale` first, then the batch's writes joined into units.
fn units(batch: &mut [Pending], stale: Vec<Unit>) -> Vec<Unit> {
    // Pendings of one job, lease and table that follow each other in a table's order are
    // prepared together: one entry and one manifest commit each, and none of them is stale
    // against another prepared on the same version. Cells of the job's other leases on this
    // node join them too (a lease ending shares the log with the next one): one column file
    // per fragment and log, where one per lease would be stale against the first.
    // A commit with no writes (a flush) resolves with the log, in no entry.
    let mut groups: Vec<Unit> = Vec::new();
    for s in stale {
        let p = &batch[s.members[0]];
        let joins = groups.iter().rposition(|u| {
            let q = &batch[u.members[0]];
            (&q.table, &q.job) == (&p.table, &p.job)
                && !u.alone
                && !s.alone
                && cells(&u.writes)
                && cells(&s.writes)
        });
        match joins {
            Some(g) => {
                let u = &mut groups[g];
                let known = u.members.clone();
                u.own
                    .extend(s.own.into_iter().filter(|(m, _)| !known.contains(m)));
                u.members
                    .extend(s.members.into_iter().filter(|m| !known.contains(m)));
                u.writes.extend(s.writes);
                u.stale = u.stale.max(s.stale);
            }
            None => groups.push(s),
        }
    }
    for i in 0..batch.len() {
        let p = &batch[i];
        if p.writes.is_empty() {
            continue;
        }
        let joins = groups
            .iter()
            .rposition(|u| batch[u.members[0]].table == p.table)
            .filter(|&g| {
                let u = &groups[g];
                let q = &batch[u.members[0]];
                let leases = u
                    .members
                    .iter()
                    .any(|&m| batch[m].generation != q.generation);
                let same =
                    (&q.job, q.generation, q.partitions) == (&p.job, p.generation, p.partitions);
                (same && !leases)
                    || (q.job == p.job && !u.alone && cells(&u.writes) && cells(&p.writes))
            });
        let writes = std::mem::take(&mut batch[i].writes);
        let g = match joins {
            Some(g) => g,
            None => {
                groups.push(Unit::new(vec![], vec![], false));
                groups.len() - 1
            }
        };
        let u = &mut groups[g];
        if !u.members.contains(&i) {
            u.members.push(i);
        }
        for w in &writes {
            if let Write::Cells(b) = w {
                u.own.push((i, b.clone()));
            }
        }
        u.writes.extend(writes);
    }
    groups
}

/// Each entry's result in the coordinator's reply added to the pendings of its unit
/// (`results`: per entry, the reply, its unit, the write to prepare again if it is stale,
/// and whether it held several leases' cells). Returns the units that go again.
fn resolve(
    path: &str,
    batch: &mut [Pending],
    groups: &[Unit],
    results: Vec<(&Value, usize, Option<Write>, bool)>,
) -> Vec<Unit> {
    let mut again: Vec<(usize, Unit)> = Vec::new();
    // Units of several leases refused: each lease's cells go again alone, once per unit.
    let mut split: Vec<usize> = Vec::new();
    for (e, g, source, merged) in results {
        if e["error"].is_string() && merged {
            if !split.contains(&g) {
                split.push(g);
            }
            continue;
        }
        // A unit's stale writes go again as one unit: apart, each would be prepared on the
        // same version as the others' and the next log's cells of the same columns, and be
        // stale against them again.
        if let (Some(conflict), Some(source)) = (e["stale"].as_str(), source) {
            match again.iter_mut().find(|(h, _)| *h == g) {
                Some((_, u)) => u.writes.push(source),
                None => {
                    let u = &groups[g];
                    let stale = u.stale + 1;
                    if stale.is_multiple_of(STALE_WARN) {
                        let p = &batch[u.members[0]];
                        tracing::warn!(%path, job = %p.job, table = %p.table, "writes found stale in {stale} logs in a row: {conflict}");
                    }
                    again.push((
                        g,
                        Unit {
                            members: u.members.clone(),
                            writes: vec![source],
                            own: u.own.clone(),
                            alone: u.alone,
                            stale,
                        },
                    ));
                }
            }
            continue;
        }
        for &i in &groups[g].members {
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
    let mut again: Vec<Unit> = again
        .into_iter()
        .filter(|(g, _)| !split.contains(g))
        .map(|(_, u)| u)
        .collect();
    for g in split {
        for &m in &groups[g].members {
            let own = groups[g].own.iter().filter(|(i, _)| *i == m);
            let writes = own.map(|(_, b)| Write::Cells(b.clone())).collect();
            again.push(Unit::new(vec![m], writes, true));
        }
    }
    again
}

/// A job's (or a partition lease's) view of the machine's commit log.
pub(crate) struct JobLog {
    pub log: Arc<NodeLog>,
    pub job: Arc<JobState>,
    pub partitions: Option<PartitionRange>,
    /// The lease generation of a partition lease; `None`: the job's.
    pub generation: Option<u64>,
    /// A partition lease's: its end's writes wait for the node's next tick while the node
    /// runs its next lease.
    pub end: Option<LeaseEnd>,
}

pub(crate) struct LeaseEnd {
    /// The node runs more leases of the job after this one.
    pub more: Arc<AtomicBool>,
    /// Told when the lease's run hands over its last writes and waits for a tick.
    pub waiting: Arc<Notify>,
}

impl CommitLog for JobLog {
    // Queuing waits for room; the receiver it yields resolves once the log is built.
    #[allow(clippy::async_yields_async)]
    fn submit(
        &self,
        table: &str,
        writes: Vec<Write>,
        when: When,
    ) -> BoxFuture<'_, oneshot::Receiver<Result<Option<u64>>>> {
        let (done, rx) = oneshot::channel();
        let bytes = writes.iter().map(Write::bytes).sum();
        let table = table.to_string();
        let due = match (when, &self.end) {
            (When::Tick, _) => Due::Tick,
            (When::Now, _) | (When::End, None) => Due::Now,
            (When::End, Some(end)) => {
                end.waiting.notify_one();
                Due::UnlessDone(end.more.clone())
            }
        };
        Box::pin(async move {
            let generation = self
                .generation
                .unwrap_or_else(|| self.job.generation.load(Ordering::SeqCst));
            let held = self.log.hold(bytes, &self.job.plan.job_id, &table).await;
            let p = Pending {
                job: self.job.plan.job_id.clone(),
                codes: self.job.plan.codes.get(&table).cloned().unwrap_or_default(),
                limited: self.job.plan.limit.is_some(),
                generation,
                partitions: self.partitions,
                table,
                writes,
                due,
                result: Ok(None),
                done,
                _held: held,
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
        let again = vec![
            Unit::new(vec![1, 3], vec![], false),
            Unit::new(vec![3], vec![], false),
        ];
        let (done, kept, again) = carry(vec!["a", "b", "c", "d"], again, |_| false);
        assert_eq!(done, ["a", "c"]);
        assert_eq!(kept, ["b", "d"]);
        let members: Vec<Vec<usize>> = again.into_iter().map(|u| u.members).collect();
        assert_eq!(members, [vec![0, 1], vec![1]]);
    }

    #[test]
    fn an_urgent_pending_after_a_stale_one_stays_for_the_next_log() {
        // "b" is a tick commit found stale; "a" and "d" are flushes, "c" a tick commit.
        let again = vec![Unit::new(vec![1], vec![], false)];
        let (done, kept, again) = carry(vec!["a!", "b", "c", "d!"], again, |p: &&str| {
            p.ends_with('!')
        });
        assert_eq!(done, ["a!", "c"]);
        assert_eq!(kept, ["b", "d!"]);
        let members: Vec<Vec<usize>> = again.into_iter().map(|u| u.members).collect();
        assert_eq!(members, [vec![0]]);
    }

    #[test]
    fn a_refused_entry_of_two_leases_cells_goes_again_lease_by_lease() {
        let budget = fg_core::Budget::new(1 << 30);
        let cells = |id: &str| {
            RecordBatch::try_from_iter([(
                "_id",
                Arc::new(arrow_array::StringArray::from(vec![id])) as arrow_array::ArrayRef,
            )])
            .unwrap()
        };
        let pending = |generation, id: &str| {
            let (done, rx) = oneshot::channel();
            let p = Pending {
                job: "job-1".into(),
                codes: Default::default(),
                limited: false,
                generation,
                partitions: None,
                table: "t".into(),
                writes: vec![Write::Cells(cells(id))],
                due: Due::Tick,
                result: Ok(None),
                done,
                _held: Held {
                    holder: Arc::new(budget.holder()),
                    bytes: 0,
                },
            };
            (p, rx)
        };
        let ids = |u: &Unit| -> Vec<String> {
            u.writes
                .iter()
                .map(|w| match w {
                    Write::Cells(b) => b
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap()
                        .value(0)
                        .to_string(),
                    _ => panic!("cells only"),
                })
                .collect()
        };
        // A lease ending (generation 1) and the next one (2) share one entry.
        let (ended, mut ended_rx) = pending(1, "a");
        let (next, mut next_rx) = pending(2, "b");
        let mut batch = vec![ended, next];
        let groups = units(&mut batch, vec![]);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members, [0, 1]);
        let refused = json!({"error": "stale lease generation 1"});
        let again = resolve("log", &mut batch, &groups, vec![(&refused, 0, None, true)]);
        assert_eq!(again.len(), 2, "one unit per lease");
        assert!(again.iter().all(|u| u.alone));
        assert_eq!(again.iter().map(ids).collect::<Vec<_>>(), [["a"], ["b"]]);
        // The next log: the leases' cells in an entry each, and only lease 1 is refused.
        let (done, mut batch, stale) = carry(batch, again, |p| p.due.urgent());
        assert!(done.is_empty());
        let groups = units(&mut batch, stale);
        assert_eq!(groups.len(), 2, "never merged again");
        let (refused, applied) = (
            json!({"error": "stale lease generation 1"}),
            json!({"version": 7}),
        );
        let again = resolve(
            "log",
            &mut batch,
            &groups,
            vec![(&refused, 0, None, false), (&applied, 1, None, false)],
        );
        assert!(again.is_empty());
        for p in batch {
            let _ = p.done.send(p.result);
        }
        assert!(matches!(
            ended_rx.try_recv(),
            Ok(Err(Error::PermissionDenied(_)))
        ));
        assert!(matches!(next_rx.try_recv(), Ok(Ok(Some(7)))));
    }

    #[test]
    fn stale_writes_of_a_unit_go_again_as_one_unit_with_the_next_cells() {
        let budget = fg_core::Budget::new(1 << 30);
        let cells = |column: &str| {
            Write::Cells(
                RecordBatch::try_from_iter([
                    (
                        "_id",
                        Arc::new(arrow_array::StringArray::from(vec!["a"]))
                            as arrow_array::ArrayRef,
                    ),
                    (
                        column,
                        Arc::new(arrow_array::Int64Array::from(vec![1])) as arrow_array::ArrayRef,
                    ),
                ])
                .unwrap(),
            )
        };
        let pending = |writes| {
            let (done, _) = oneshot::channel();
            Pending {
                job: "job-1".into(),
                codes: Default::default(),
                limited: false,
                generation: 1,
                partitions: None,
                table: "clips".into(),
                writes,
                due: Due::Tick,
                result: Ok(None),
                done,
                _held: Held {
                    holder: Arc::new(budget.holder()),
                    bytes: 0,
                },
            }
        };
        let mut batch = vec![pending(vec![cells("x"), cells("y"), cells("z")])];
        let groups = units(&mut batch, vec![]);
        assert_eq!(groups.len(), 1);
        // One entry per column; the coordinator applied x, and y and z were stale.
        let (applied, stale) = (json!({"version": 7}), json!({"stale": "conflict"}));
        let results = vec![
            (&applied, 0, Some(cells("x")), false),
            (&stale, 0, Some(cells("y")), false),
            (&stale, 0, Some(cells("z")), false),
        ];
        let again = resolve("log", &mut batch, &groups, results);
        assert_eq!(again.len(), 1, "one unit for the stale writes of one unit");
        assert_eq!(again[0].writes.len(), 2);
        let (done, mut batch, stale) = carry(batch, again, |p| p.due.urgent());
        assert!(done.is_empty());
        batch.push(pending(vec![cells("y"), cells("x")]));
        let groups = units(&mut batch, stale);
        assert_eq!(groups.len(), 1, "the next cells join the stale writes");
        assert_eq!(groups[0].members, [0, 1]);
        assert_eq!(groups[0].writes.len(), 4);
    }

    #[test]
    fn writes_found_stale_again_count_the_logs_in_a_row() {
        let budget = fg_core::Budget::new(1 << 30);
        let cells = || {
            Write::Cells(
                RecordBatch::try_from_iter([(
                    "_id",
                    Arc::new(arrow_array::StringArray::from(vec!["a"])) as arrow_array::ArrayRef,
                )])
                .unwrap(),
            )
        };
        let (done, _) = oneshot::channel();
        let mut batch = vec![Pending {
            job: "job-1".into(),
            codes: Default::default(),
            limited: false,
            generation: 1,
            partitions: None,
            table: "clips".into(),
            writes: vec![cells()],
            due: Due::Tick,
            result: Ok(None),
            done,
            _held: Held {
                holder: Arc::new(budget.holder()),
                bytes: 0,
            },
        }];
        let mut stale = Vec::new();
        for round in 1..=STALE_WARN {
            let groups = units(&mut batch, stale);
            let conflict = json!({"stale": "conflict"});
            stale = resolve(
                "log",
                &mut batch,
                &groups,
                vec![(&conflict, 0, Some(cells()), false)],
            );
            assert_eq!(stale.len(), 1);
            assert_eq!(
                stale[0].stale, round,
                "the logs in a row that found it stale"
            );
        }
    }

    #[tokio::test]
    async fn queued_commits_wait_past_two_logs_worth() {
        let budget = fg_core::Budget::new(1 << 30);
        let log = test_log(&budget, 200);
        let a = log.hold(150, "job-1", "t").await;
        let b = log.hold(50, "job-1", "t").await;
        let more = log.hold(10, "job-1", "t");
        tokio::pin!(more);
        assert!(futures::poll!(more.as_mut()).is_pending(), "over the cap");
        drop(a);
        let _c = more.await;
        drop(b);
        // A commit larger than the cap goes when nothing else is queued.
        drop(_c);
        let _big = log.hold(500, "job-1", "t").await;
        assert_eq!(budget.used(), 500);
    }

    #[tokio::test]
    async fn system_rows_do_not_wait_behind_outputs() {
        let budget = fg_core::Budget::new(1 << 30);
        let log = test_log(&budget, 200);
        let _outputs = log.hold(200, "job-1", "t").await;
        let output = log.hold(10, "job-1", "t");
        tokio::pin!(output);
        assert!(
            futures::poll!(output.as_mut()).is_pending(),
            "outputs are full"
        );
        let errors = log.hold(10, "job-1", "fg.errors");
        tokio::pin!(errors);
        assert!(
            futures::poll!(errors.as_mut()).is_ready(),
            "an error row goes while outputs wait"
        );
    }

    #[tokio::test]
    async fn a_commit_waiting_for_room_makes_the_log_due_now() {
        let budget = fg_core::Budget::new(1 << 30);
        let (tx, mut rx) = mpsc::channel(1);
        let log = NodeLog {
            tx,
            ..test_log(&budget, 200)
        };
        let _queued = log.hold(200, "job-1", "t").await;
        let more = log.hold(10, "job-1", "t");
        tokio::pin!(more);
        assert!(futures::poll!(more.as_mut()).is_pending(), "over the cap");
        assert!(
            rx.try_recv().is_ok_and(|p| p.due.urgent()),
            "the queued commits are logged now, not at the next tick"
        );
    }

    fn test_log(budget: &fg_core::Budget, cap: usize) -> NodeLog {
        NodeLog {
            tx: mpsc::channel(1).0,
            outputs: Room {
                holder: Arc::new(budget.holder()),
                cap,
            },
            system: Room {
                holder: Arc::new(fg_core::Budget::new(SYSTEM_BYTES).holder()),
                cap: SYSTEM_BYTES,
            },
        }
    }
}
