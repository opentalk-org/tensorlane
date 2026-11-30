//! Commit rounds. A round runs at most once per commit interval, and at once when a job's lease
//! ends, a part asks for `now`, or a generation's pending bytes fill an outbox window.
//!
//! 1. Closure: each stream's longest seq prefix whose deps are committed or provided by taken
//!    parts (`fg_logic::commit::closure`, a greatest fixed point, so cycles commit together).
//! 2. Validation before any PUT: a column typed two ways fails the job of the later part (never a
//!    fence or relet); its parts leave the round.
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
use fg_logic::commit::{self, Fail};
use fg_model::ids::{FileId, GenId, JobId, Pos, RowAddr, TableId};
use fg_model::wire::{CellFile, Part, Round};
use fg_model::{Error, Result};
use fg_store::tables::{self, Change, FileKind, FileRef};
use std::collections::{BTreeMap, BTreeSet, HashMap};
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

/// The parts to take from each stream: `(stream, count)`, in stream order.
pub fn closure(intake: &Intake, flight: &Flight) -> Vec<(StreamId, usize)> {
    let mut streams: Vec<(StreamId, Vec<commit::Part<FileId>>)> = intake
        .streams()
        .filter(|(id, _)| !flight.tables.contains(&id.1))
        .map(|(id, s)| {
            let part = |p: &Part| commit::Part {
                deps: p.deps.clone(),
                provides: p.cells.iter().map(|c| c.id).collect(),
            };
            (id, s.pending.iter().map(part).collect())
        })
        .collect();
    streams.sort_by_key(|s| s.0);
    let slices: Vec<&[commit::Part<FileId>]> = streams.iter().map(|s| &s.1[..]).collect();
    let met = |d: &FileId| !flight.files.contains(d) && intake.is_committed(*d);
    let take = commit::closure(&slices, met);
    streams.into_iter().zip(take).filter(|(_, n)| *n > 0).map(|((id, _), n)| (id, n)).collect()
}

/// The jobs failed by validation, with the evidence.
fn validate(parts: &[(JobId, &Part)]) -> Vec<(JobId, String)> {
    let mut seen: BTreeMap<TableId, Schema> = BTreeMap::new();
    let mut failed = vec![];
    for (job, p) in parts {
        let fields: Result<Vec<Field>> =
            p.cells.iter().map(|c| Ok(Field::new(&c.column, value_type(c)?, true))).collect();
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

fn value_type(c: &CellFile) -> Result<DataType> {
    c.value_type.parse().map_err(|e| Error::Corrupt(format!("cell type {}: {e}", c.value_type)))
}

/// One table's change from its parts.
fn change(s: &Shared, table: TableId, parts: &[(JobId, &Part)]) -> Result<Change> {
    let mut change = Change { table, files: vec![], deletes: vec![], job: Some(parts[0].0) };
    for (job, p) in parts {
        change.job = change.job.filter(|j| j == job);
        for c in &p.cells {
            let kind = FileKind::Cells {
                fragment: c.fragment,
                column: c.column.clone(),
                op_key: c.op_key,
                failed: c.failed,
            };
            let schema = Arc::new(Schema::new(vec![Field::new(&c.column, value_type(c)?, true)]));
            let path = tables::file_path(&s.store, table, &format!("c{}", c.id.0));
            let (tail, rows, size) = (c.tail.clone(), c.rows, c.size);
            change.files.push(FileRef { id: c.id, kind, path, tail, rows, size, schema });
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
    let taken: Vec<(StreamId, Vec<Part>)> = {
        let mut intake = s.intake.lock().unwrap();
        let mut flight = s.flight.lock().unwrap();
        let taken: Vec<_> =
            closure(&intake, &flight).into_iter().map(|(id, n)| (id, intake.take(id, n))).collect();
        for (id, parts) in &taken {
            flight.tables.insert(id.1);
            flight.files.extend(parts.iter().flat_map(|p| p.cells.iter().map(|c| c.id)));
        }
        taken
    };
    if taken.is_empty() {
        return s.end_drained().await;
    }
    let job_of = |g: GenId| s.intake.lock().unwrap().job(g);
    let parts: Vec<(JobId, &Part)> =
        taken.iter().flat_map(|(_, ps)| ps).filter_map(|p| Some((job_of(p.generation)?, p))).collect();
    let failed = validate(&parts);
    let bad: BTreeSet<JobId> = failed.iter().map(|f| f.0).collect();
    let parts: Vec<(JobId, &Part)> = parts.into_iter().filter(|(j, _)| !bad.contains(j)).collect();
    let mut by_table: BTreeMap<TableId, Vec<(JobId, &Part)>> = BTreeMap::new();
    for (job, p) in &parts {
        by_table.entry(p.table).or_default().push((*job, p));
    }
    let changes: Result<Vec<Change>> = by_table.iter().map(|(t, ps)| change(s, *t, ps)).collect();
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
            ps.iter().flat_map(|p| &p.cells).for_each(|c| {
                flight.files.remove(&c.id);
            });
        }
    }
    for (job, why) in failed {
        s.fail(job, format!("validation: {why}")).await;
    }
    match result {
        Ok(()) => {
            committed(s, &taken, &bad).await;
            // Streams skipped while their tables were in flight get the next round.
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
async fn committed(s: &Shared, taken: &[(StreamId, Vec<Part>)], bad: &BTreeSet<JobId>) {
    let mut acks = vec![];
    {
        let mut intake = s.intake.lock().unwrap();
        let mut runs = s.runs.lock().unwrap();
        for ((g, t), parts) in taken {
            let Some(job) = intake.job(*g).filter(|j| !bad.contains(j)) else { continue };
            let files: Vec<FileId> = parts.iter().flat_map(|p| p.cells.iter().map(|c| c.id)).collect();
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
