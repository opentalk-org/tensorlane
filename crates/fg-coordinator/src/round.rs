//! Commit rounds. A round runs at most once per commit interval, and at once when a job's lease
//! ends, a part asks for `now`, or a generation's pending bytes fill an outbox window.
//!
//! 1. Closure: each stream's longest seq prefix whose deps are committed or provided by taken
//!    parts (`fg_logic::commit::closure`, a greatest fixed point, so cycles commit together).
//! 2. Validation before any PUT: a column typed two ways, or an `_id` one job writes twice, fails
//!    the job of the later part (never a fence or relet), and the closure is recomputed without
//!    it. The parts' sorted `_id` hashes are merge-joined (`fg_logic::commit::join`) against each
//!    other and against the `_id` runs of the last `RECENT` rounds, kept in memory: another job's
//!    committed id is an upsert, whose old row this round deletes; another job's id in this round
//!    leaves the later part and its stream's rest for the next round.
//! 3. One `fg_store` commit: manifests in parallel, then one catalog transaction moves every head.
//!    A round whose PUTs do not all land is never visible. Store faults are retried below the
//!    round, so a commit error is permanent: it fails the round's jobs.
//! 4. Cumulative acks, with id refills.
//!
//! A second round runs alongside one in flight only over other tables and with no dep on a file
//! in flight: streams of in-flight tables are skipped and in-flight files count as uncommitted.

use crate::intake::{Intake, StreamId};
use crate::jobs::Count;
use crate::{Out, Shared};
use arrow_schema::{DataType, Field, Schema};
use fg_logic::commit::{self, Fail, Side, Verdict};
use fg_model::formats::Row;
use fg_model::ids::{FileId, GenId, JobId, Key, Pos, RowAddr, TableId};
use fg_model::wire::{Part, Round};
use fg_model::{Error, Result};
use fg_store::tables::{self, Change, FileKind, FileRef};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Trigger {
    Interval,
    JobEnd,
    Now,
    OutboxFull,
}

/// What a newly received part asks of the round loop, given its generation's pending bytes.
pub fn trigger(part: &Part, pending: u64, window: u64) -> Option<Trigger> {
    match part.round {
        Round::Now => Some(Trigger::Now),
        Round::Interval if pending >= window => Some(Trigger::OutboxFull),
        Round::Interval => None,
    }
}

/// Why a round runs now: what was asked, or the interval since the last round.
pub fn due(asked: Option<Trigger>, since_last: Duration, interval: Duration) -> Option<Trigger> {
    asked.or((since_last >= interval).then_some(Trigger::Interval))
}

/// The tables and files of rounds in flight.
#[derive(Default)]
pub struct Flight {
    pub tables: BTreeSet<TableId>,
    pub files: BTreeSet<FileId>,
}

/// Rounds whose `_id` runs stay in memory.
pub const RECENT: usize = 8;

/// Where an `_id` row is: its position (evidence) and its address (an upsert deletes it).
pub type At = (Pos, Row);
type IdRun = (JobId, Vec<(Key, At)>);

/// The `_id` runs of the last `RECENT` rounds per table, oldest first: one per committed part.
#[derive(Default)]
pub struct Recent(HashMap<TableId, VecDeque<Vec<IdRun>>>);

/// The files a part writes.
fn provides(p: &Part) -> impl Iterator<Item = FileId> + '_ {
    p.cells.iter().map(|c| c.id).chain(p.files.iter().map(|f| f.id))
}

/// The parts to take from each stream: `(stream, count)`, in stream order, taking no more than
/// `limits` from a stream.
pub fn closure(
    intake: &Intake,
    limits: &BTreeMap<StreamId, usize>,
    flight: &Flight,
) -> Vec<(StreamId, usize)> {
    let mut streams: Vec<(StreamId, Vec<commit::Part<FileId>>)> = intake
        .streams()
        .filter(|(id, _)| !flight.tables.contains(&id.1))
        .map(|(id, s)| {
            let part = |p: &Part| commit::Part { deps: p.deps.clone(), provides: provides(p).collect() };
            let n = limits.get(&id).map_or(s.pending.len(), |l| s.pending.len().min(*l));
            (id, s.pending[..n].iter().map(part).collect())
        })
        .collect();
    streams.sort_by_key(|s| s.0);
    let slices: Vec<&[commit::Part<FileId>]> = streams.iter().map(|s| &s.1[..]).collect();
    let met = |d: &FileId| !flight.files.contains(d) && intake.is_committed(*d);
    let take = commit::closure(&slices, met);
    streams.into_iter().zip(take).filter(|(_, n)| *n > 0).map(|((id, _), n)| (id, n)).collect()
}

/// What the `_id` join of one table's parts decides.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Ids {
    /// Old rows that upserts replace.
    pub deletes: Vec<RowAddr>,
    pub failed: Vec<(JobId, String)>,
    /// The parts, by index, that wait for the next round.
    pub defer: BTreeSet<usize>,
}

/// Joins a table's parts, in stream and seq order, with its recent committed runs.
pub fn ids(recent: &[(JobId, &[(Key, At)])], parts: &[(JobId, &Part)]) -> Ids {
    let committed = recent.iter().map(|(_, ids)| ids.iter().map(|(k, at)| (*k, at.clone())).collect());
    let mine = parts.iter().map(|(_, p)| p.ids.iter().map(|r| (r.id, (r.pos.clone(), r.at))).collect());
    let tagged: Vec<Vec<(Key, (usize, At))>> = committed
        .chain(mine)
        .enumerate()
        .map(|(i, ids): (usize, Vec<(Key, At)>)| ids.into_iter().map(|(k, at)| (k, (i, at))).collect())
        .collect();
    let jobs: Vec<JobId> = recent.iter().map(|r| r.0).chain(parts.iter().map(|p| p.0)).collect();
    let sides: Vec<Side<_>> = tagged.iter().zip(&jobs).map(|(ids, job)| Side { job: *job, ids }).collect();
    let (mut out, committed) = (Ids::default(), recent.len());
    let pos = |at: &(usize, At)| format!("{:?}", at.1.0.0);
    // Verdicts between committed runs were acted on in their own round.
    let parts_only = |v: &Verdict<(usize, At)>| match v {
        Verdict::Upsert { new: at, .. } | Verdict::Drop(at) => at.0 >= committed,
        Verdict::Fail(Fail::Duplicate { second: at, .. }) => at.0 >= committed,
        Verdict::Fail(Fail::Type { .. }) => unreachable!("the join compares ids only"),
    };
    for v in commit::join(&sides).into_iter().filter(parts_only) {
        match v {
            Verdict::Upsert { old, .. } if old.0 < committed => {
                out.deletes.push(RowAddr::new(old.1.1.file, old.1.1.row));
            }
            Verdict::Upsert { new, .. } => _ = out.defer.insert(new.0 - committed),
            Verdict::Drop(at) => {
                out.failed.push((jobs[at.0], format!("_id twice in a part at {}", pos(&at))))
            }
            Verdict::Fail(Fail::Duplicate { id, first, second }) => {
                let why = format!("_id {id} written twice, at {} and {}", pos(&first), pos(&second));
                out.failed.push((jobs[second.0], why));
            }
            Verdict::Fail(Fail::Type { .. }) => unreachable!("filtered"),
        }
    }
    out
}

/// The jobs failed by validation, with the evidence.
fn validate(parts: &[(JobId, &Part)]) -> Vec<(JobId, String)> {
    let mut seen: BTreeMap<TableId, Schema> = BTreeMap::new();
    let mut failed = vec![];
    for (job, p) in parts {
        let cells = p.cells.iter().map(|c| (&c.column, &c.value_type));
        let columns = cells.chain(p.files.iter().flat_map(|f| f.columns.iter().map(|(n, t)| (n, t))));
        let fields: Result<Vec<Field>> =
            columns.map(|(n, t)| Ok(Field::new(n, value_type(t)?, true))).collect();
        let schema = match fields {
            Ok(f) => Schema::new(f),
            Err(e) => {
                failed.push((*job, e.to_string()));
                continue;
            }
        };
        let before = seen.entry(p.table).or_insert_with(Schema::empty);
        match commit::types(&[(before, Pos::default()), (&schema, Pos::default())]) {
            Some(Fail::Type { column, first, second }) => {
                failed.push((*job, format!("column {column} is {} and {}", first.0, second.0)))
            }
            _ => *before = Schema::try_merge([before.clone(), schema]).expect("types agree"),
        }
    }
    failed
}

fn value_type(t: &str) -> Result<DataType> {
    t.parse().map_err(|e| Error::Corrupt(format!("column type {t}: {e}")))
}

/// The parts a round takes, the jobs validation fails and the rows upserts delete: the closure,
/// recomputed without each failed job, and without each deferred part and its stream's rest.
#[allow(clippy::type_complexity)]
fn plan(
    intake: &Intake,
    flight: &Flight,
    recent: &Recent,
) -> (Vec<(StreamId, usize)>, Vec<(JobId, String)>, BTreeMap<TableId, Vec<RowAddr>>) {
    let (mut limits, mut failed) = (BTreeMap::new(), vec![]);
    loop {
        let take = closure(intake, &limits, flight);
        let pending: BTreeMap<StreamId, &[Part]> =
            intake.streams().map(|(id, s)| (id, &s.pending[..])).collect();
        let mut parts: BTreeMap<TableId, Vec<(StreamId, usize, JobId, &Part)>> = BTreeMap::new();
        for &(id, n) in &take {
            for (i, p) in pending[&id][..n].iter().enumerate() {
                let Some(job) = intake.job(id.0) else { continue };
                parts.entry(id.1).or_default().push((id, i, job, p));
            }
        }
        let all: Vec<(JobId, &Part)> = parts.values().flatten().map(|p| (p.2, p.3)).collect();
        let (mut fail, mut defer, mut deletes) = (validate(&all), vec![], BTreeMap::new());
        for (t, ps) in &parts {
            let rounds = recent.0.get(t).into_iter().flatten().flatten();
            let committed: Vec<(JobId, &[(Key, At)])> = rounds.map(|(j, ids)| (*j, &ids[..])).collect();
            let v = ids(&committed, &ps.iter().map(|p| (p.2, p.3)).collect::<Vec<_>>());
            fail.extend(v.failed);
            defer.extend(v.defer.iter().map(|&k| (ps[k].0, ps[k].1)));
            deletes.insert(*t, v.deletes);
        }
        if fail.is_empty() && defer.is_empty() {
            return (take, failed, deletes);
        }
        for (job, why) in fail {
            for g in intake.gens_of(job) {
                limits.extend(intake.streams().filter(|(id, _)| id.0 == g).map(|(id, _)| (id, 0)));
            }
            if !failed.iter().any(|(j, _)| *j == job) {
                failed.push((job, why));
            }
        }
        for (id, i) in defer {
            let l = limits.entry(id).or_insert(i);
            *l = (*l).min(i);
        }
    }
}

impl Recent {
    /// Keeps the `_id` runs of a committed round.
    fn push(&mut self, parts: &[(JobId, &Part)]) {
        let mut by_table: BTreeMap<TableId, Vec<IdRun>> = BTreeMap::new();
        for (job, p) in parts.iter().filter(|(_, p)| !p.ids.is_empty()) {
            let ids = p.ids.iter().map(|r| (r.id, (r.pos.clone(), r.at))).collect();
            by_table.entry(p.table).or_default().push((*job, ids));
        }
        for (t, runs) in by_table {
            let rounds = self.0.entry(t).or_default();
            rounds.push_back(runs);
            if rounds.len() > RECENT {
                rounds.pop_front();
            }
        }
    }
}

/// One table's change from its parts, with the old rows its upserts delete.
fn change(s: &Shared, table: TableId, parts: &[(JobId, &Part)], upserts: &[RowAddr]) -> Result<Change> {
    let (files, deletes) = (vec![], upserts.to_vec());
    let mut change = Change { table, files, deletes, job: Some(parts[0].0) };
    let path = |name: String| tables::file_path(&s.store, table, &name);
    for (job, p) in parts {
        change.job = change.job.filter(|j| j == job);
        for f in &p.files {
            let fields = f.columns.iter().map(|(n, t)| Ok(Field::new(n, value_type(t)?, true)));
            let schema = Arc::new(Schema::new(fields.collect::<Result<Vec<_>>>()?));
            let (id, kind, path, tail) =
                (f.id, FileKind::Fragment, path(format!("f{}", f.id.0)), f.tail.clone());
            change.files.push(FileRef { id, kind, path, tail, rows: f.rows, size: f.size, schema });
        }
        for c in &p.cells {
            let kind = FileKind::Cells {
                fragment: c.fragment,
                column: c.column.clone(),
                op_key: c.op_key,
                failed: c.failed,
            };
            let schema = Arc::new(Schema::new(vec![Field::new(&c.column, value_type(&c.value_type)?, true)]));
            let (tail, rows, size) = (c.tail.clone(), c.rows, c.size);
            change.files.push(FileRef {
                id: c.id,
                kind,
                path: path(format!("c{}", c.id.0)),
                tail,
                rows,
                size,
                schema,
            });
        }
        for (fragment, offsets) in &p.voids {
            change.deletes.extend(offsets.iter().map(|o| RowAddr::new(*fragment, *o)));
        }
    }
    Ok(change)
}

/// Locks tables for commits: one committer per table, rounds and edits alike.
#[derive(Default)]
pub struct Locks(std::sync::Mutex<HashMap<TableId, Arc<Mutex<()>>>>);

impl Locks {
    pub async fn lock(&self, tables: impl IntoIterator<Item = TableId>) -> Vec<OwnedMutexGuard<()>> {
        let tables: BTreeSet<TableId> = tables.into_iter().collect();
        let mut guards = vec![];
        for t in tables {
            let lock = self.0.lock().unwrap().entry(t).or_default().clone();
            guards.push(lock.lock_owned().await);
        }
        guards
    }
}

/// Takes a closure from intake, marks it in flight and commits it.
pub(crate) async fn run(s: &Shared) {
    let (taken, failed, upserts) = {
        let mut intake = s.intake.lock().unwrap();
        let mut flight = s.flight.lock().unwrap();
        let (take, failed, upserts) = plan(&intake, &flight, &s.recent.lock().unwrap());
        let taken: Vec<(StreamId, Vec<Part>)> =
            take.into_iter().map(|(id, n)| (id, intake.take(id, n))).collect();
        for (id, parts) in &taken {
            flight.tables.insert(id.1);
            flight.files.extend(parts.iter().flat_map(provides));
        }
        (taken, failed, upserts)
    };
    for (job, why) in failed {
        s.fail(job, format!("validation: {why}")).await;
    }
    if taken.is_empty() {
        return s.end_drained().await;
    }
    let job_of = |g: GenId| s.intake.lock().unwrap().job(g);
    let parts: Vec<(JobId, &Part)> =
        taken.iter().flat_map(|(_, ps)| ps).filter_map(|p| Some((job_of(p.generation)?, p))).collect();
    let mut by_table: BTreeMap<TableId, Vec<(JobId, &Part)>> = BTreeMap::new();
    for (job, p) in &parts {
        by_table.entry(p.table).or_default().push((*job, p));
    }
    let change = |(t, ps): (&TableId, &Vec<_>)| change(s, *t, ps, upserts.get(t).map_or(&[], |u| &u[..]));
    let changes: Result<Vec<Change>> = by_table.iter().map(change).collect();
    let result = match changes {
        Ok(changes) => {
            let _guards = s.locks.lock(by_table.keys().copied()).await;
            tables::commit(&s.store, &s.catalog, &changes).await
        }
        Err(e) => Err(e),
    };
    {
        let mut flight = s.flight.lock().unwrap();
        for (id, ps) in &taken {
            flight.tables.remove(&id.1);
            ps.iter().flat_map(provides).for_each(|f| {
                flight.files.remove(&f);
            });
        }
    }
    match result {
        Ok(()) => {
            s.recent.lock().unwrap().push(&parts);
            committed(s, &taken).await;
            // Streams skipped while their tables were in flight, and deferred parts, get the next round.
            if s.intake.lock().unwrap().streams().next().is_some() {
                s.kick(Trigger::Now);
            }
        }
        // Store faults were retried below; what reaches here is permanent.
        Err(e) => {
            let jobs: BTreeSet<JobId> = taken.iter().filter_map(|((g, _), _)| job_of(*g)).collect();
            for job in jobs {
                s.fail(job, format!("commit: {e}")).await;
            }
        }
    }
}

/// Acks the committed streams, counts each job's cells, and ends drained jobs.
async fn committed(s: &Shared, taken: &[(StreamId, Vec<Part>)]) {
    let mut acks = vec![];
    {
        let mut intake = s.intake.lock().unwrap();
        let mut runs = s.runs.lock().unwrap();
        for ((g, t), parts) in taken {
            let Some(job) = intake.job(*g) else { continue };
            let files: Vec<FileId> = parts.iter().flat_map(provides).collect();
            let seq = parts.last().expect("taken parts").seq;
            acks.push(((*g, *t), intake.committed(*g, *t, seq, &files)));
            let Some(run) = runs.get_mut(&job) else { continue };
            for c in parts.iter().flat_map(|p| &p.cells) {
                let count = run.counts.entry(c.column.clone()).or_insert(Count::default());
                count.done += c.rows - c.failed;
                count.failed += c.failed;
            }
        }
    }
    for ((g, t), ack) in acks {
        let ids = match ack.refill {
            true => s.refill(g).await,
            false => 0..0,
        };
        // A node gone before its ack learns the committed seq on resend.
        let _ = s.out.send(Out::Ack { generation: g, table: t, seq: ack.seq, ids }).await;
    }
    s.end_drained().await;
}

#[cfg(test)]
#[path = "tests/round.rs"]
mod tests;
