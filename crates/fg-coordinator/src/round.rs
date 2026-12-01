//! Commit rounds. A round runs at most once per commit interval, and at once when a job's lease
//! ends, a part asks for `now` (every gen's first part does, O-D4), or a generation's pending
//! bytes fill an outbox window.
//!
//! 1. Take: each stream's longest seq prefix whose deps are committed or provided by taken parts
//!    (`commit::closure`, a greatest fixed point, so cycles commit together). The taken
//!    tables and files are in flight until the round ends.
//! 2. Validate before any PUT (`validate`). Parts of failed jobs are dropped; deferred parts go
//!    back to the front of their streams.
//! 3. One `fg_store` commit: manifests in parallel, then one catalog transaction moves every head.
//!    The parts' `fg.errors` fragments are one more change of it, visible with the data or not at
//!    all; a round whose PUTs do not all land is never visible. Store faults are retried below the
//!    round, so a commit error is permanent: it fails the round's jobs.
//! 4. Cumulative acks, with id refills, then one notice.
//!
//! A second round runs alongside one in flight only over other tables and with no dep on a file
//! in flight: streams of in-flight tables are skipped and in-flight files count as uncommitted.

use crate::Shared;
use crate::intake::{Intake, Pending, StreamId};
use crate::validate::{self, landed, provides, value_type};
use arrow_schema::Schema;
use fg_logic::commit;
use fg_model::Result;
use fg_model::ids::{FileId, JobId, RowAddr, TableId};
use fg_model::wire::{DataFile, Part, Round};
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
    /// Each table's rounds in flight.
    pub tables: BTreeMap<TableId, usize>,
    pub files: BTreeSet<FileId>,
    /// The tables in flight a round may still take (`pipeline::Links::open`).
    pub open: BTreeSet<TableId>,
}

/// The parts to take from each stream: `(stream, count)`, in stream order.
pub fn closure(intake: &Intake, flight: &Flight) -> Vec<(StreamId, usize)> {
    let mut streams: Vec<(StreamId, Vec<commit::Part<FileId>>)> = intake
        .streams()
        .filter(|(id, _)| {
            (!flight.tables.contains_key(&id.1) || flight.open.contains(&id.1)) && !intake.holds(*id)
        })
        .map(|(id, s)| {
            // O-R9: a file whose PUT has not landed is an unmet dep of its own part, provided by none.
            let part = |p: &Pending| commit::Part {
                deps: p.part.deps.iter().chain(&p.part.pending).copied().collect(),
                provides: provides(&p.part).chain(landed(&p.part)).collect(),
            };
            (id, s.pending.iter().map(part).collect())
        })
        .collect();
    streams.sort_by_key(|s| s.0);
    let slices: Vec<&[commit::Part<FileId>]> = streams.iter().map(|s| &s.1[..]).collect();
    let uploading: BTreeSet<FileId> = intake
        .streams()
        .flat_map(|(_, s)| s.pending.iter().flat_map(|p| p.part.pending.iter().copied()))
        .collect();
    let met = |d: &FileId| !flight.files.contains(d) && !uploading.contains(d) && intake.is_committed(*d);
    let take = commit::closure(&slices, met);
    streams.into_iter().zip(take).filter(|(_, n)| *n > 0).map(|((id, _), n)| (id, n)).collect()
}

/// One table's change from its parts, with the old rows its upserts delete.
fn change(s: &Shared, table: TableId, parts: &[(JobId, &Part)], upserts: &[RowAddr]) -> Result<Change> {
    let (files, deletes) = (vec![], upserts.to_vec());
    let mut change = Change { table, files, deletes, job: Some(parts[0].0) };
    let path = |name: String| tables::file_path(&s.store, table, &name);
    for (job, p) in parts {
        change.job = change.job.filter(|j| j == job);
        for f in &p.files {
            change.files.push(fragment(s, table, f)?);
        }
        for c in &p.cells {
            let (fragment, column, op_key, failed) = (c.fragment, c.column.clone(), c.op_key, c.failed);
            let kind = FileKind::Cells { fragment, column, op_key, failed, whole: c.whole };
            let schema = Arc::new(Schema::new(vec![value_type(&c.column, &c.value_type)?]));
            let (id, path, tail, rows, size) =
                (c.id, path(format!("c{}", c.id.0)), c.tail.clone(), c.rows, c.size);
            let extra = c.extra.clone();
            change.files.push(FileRef { id, kind, path, tail, extra, rows, size, schema });
        }
        for (fragment, offsets) in &p.voids {
            change.deletes.extend(offsets.iter().map(|o| RowAddr::new(*fragment, *o)));
        }
    }
    Ok(change)
}

/// The commit entry of fragment `f` of `table`.
pub(crate) fn fragment(s: &Shared, table: TableId, f: &DataFile) -> Result<FileRef> {
    let fields = f.columns.iter().map(|(n, t)| value_type(n, t));
    let schema = Arc::new(Schema::new(fields.collect::<Result<Vec<_>>>()?));
    let (id, kind, path, tail) = (
        f.id,
        FileKind::Fragment,
        tables::file_path(&s.store, table, &format!("f{}", f.id.0)),
        f.tail.clone(),
    );
    let (extra, rows, size) = (f.extra.clone(), f.rows, f.size);
    Ok(FileRef { id, kind, path, tail, extra, rows, size, schema })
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
    /// The references to `t`'s lock: the map's, plus one per holder or waiter.
    pub fn holders(&self, t: TableId) -> usize {
        self.0.lock().unwrap().get(&t).map_or(0, Arc::strong_count)
    }
}

/// Takes the closure from the intake and marks it in flight, with its tickets on the chains of
/// the tables it takes in flight.
fn take(s: &Shared) -> (Vec<(StreamId, Vec<Pending>)>, crate::pipeline::Tickets) {
    let mut intake = s.intake.lock().unwrap();
    let mut flight = s.flight.lock().unwrap();
    flight.open = s.links.open(&s.locks);
    let take = closure(&intake, &flight);
    let taken: Vec<(StreamId, Vec<Pending>)> =
        take.into_iter().map(|(id, n)| (id, intake.take(id, n))).collect();
    let tables: BTreeSet<TableId> = taken.iter().map(|(id, _)| id.1).collect();
    let tickets =
        s.links.reserve(&tables.iter().copied().filter(|t| flight.tables.contains_key(t)).collect());
    tables.iter().for_each(|t| *flight.tables.entry(*t).or_default() += 1);
    flight.files.extend(taken.iter().flat_map(|(_, ps)| ps.iter().flat_map(|p| provides(&p.part))));
    (taken, tickets)
}

/// Takes a closure from the intake, validates it and commits it.
pub(crate) async fn run(s: &Arc<Shared>) {
    let n = s.started.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    let (taken, mut tickets) = take(s);
    if taken.is_empty() {
        s.end_drained().await;
        s.maintain(s.due()).await; // a table whose lease ended may now be compacted
        return s.relet_ready(n).await;
    }
    let settle: Vec<StreamId> = taken.iter().map(|(id, _)| *id).collect();
    let in_flight: Vec<(TableId, Vec<FileId>)> =
        taken.iter().map(|(id, ps)| (id.1, ps.iter().flat_map(|p| provides(&p.part)).collect())).collect();
    let jobs: HashMap<StreamId, JobId> = {
        let intake = s.intake.lock().unwrap();
        taken.iter().map(|(id, _)| (*id, intake.job(id.0).unwrap_or(JobId(0)))).collect()
    };
    // Validate and commit under the tables' locks, so no edit commits between the checks and the
    // commit; a round adds only `fg.errors` at commit, always last, so lock order cannot cycle.
    // A table on a chain is locked by its chain (`pipeline`); the round builds on its last round.
    let held: BTreeSet<TableId> = taken.iter().map(|(id, _)| id.1).collect();
    let own: Vec<TableId> = held.iter().copied().filter(|t| !tickets.has(*t)).collect();
    let mut guards: BTreeMap<TableId, _> = own.iter().copied().zip(s.locks.lock(own.clone()).await).collect();
    let facts = async {
        Ok::<_, fg_model::Error>((
            validate::hits(&s.store, &s.catalog, &taken).await?.0,
            validate::stored(s, &taken).await?,
        ))
    };
    let mut bases = fg_store::tables::Bases::new();
    let mut plan = match facts.await {
        Ok((mut hits, mut stored)) => {
            bases = s.links.context(&tickets, &mut hits, &mut stored);
            validate::plan(&taken, |id| jobs[&id], &hits, &stored)
        }
        Err(e) => {
            let failed = jobs.values().map(|j| (*j, format!("validation: {e}"))).collect();
            validate::Plan { keep: vec![0; taken.len()], failed, ..Default::default() }
        }
    };
    let unindexable = s.unindexable(&taken, &jobs).await;
    let yielding = s.yields(&taken.iter().map(|(id, _)| *id).collect::<Vec<_>>()).await;
    for (i, (id, _)) in taken.iter().enumerate() {
        if unindexable.iter().any(|u| u.0 == jobs[id]) || yielding.contains(&jobs[id]) {
            plan.keep[i] = 0;
        }
    }
    plan.failed.extend(unindexable);
    let failed: BTreeSet<JobId> = plan.failed.iter().map(|f| f.0).collect();
    let mut kept = vec![];
    for ((id, mut parts), n) in taken.into_iter().zip(&plan.keep) {
        let rest = parts.split_off(*n);
        if !rest.is_empty() && !failed.contains(&jobs[&id]) && !yielding.contains(&jobs[&id]) {
            s.intake.lock().unwrap().untake(id, rest);
        }
        if !parts.is_empty() {
            kept.push((id, parts));
        }
    }
    for (k, seq, cast) in plan.recast.iter().filter(|r| !failed.contains(&jobs[&settle[r.0]])) {
        let why = "a column is narrower than the stored one".to_string();
        let seqs = s.intake.lock().unwrap().rewind(settle[*k], *seq);
        refuse(s, settle[*k], seqs, &why, cast).await;
    }
    for (job, why) in plan.failed {
        s.fail(job, format!("validation: {why}")).await;
    }
    for job in yielding {
        s.stop(job, crate::jobs::Event::Cancel).await;
    }
    let result = match kept.is_empty() {
        true => Ok(BTreeMap::new()),
        false => {
            let chain = (&mut tickets, &bases, &mut guards, plan.widen.is_empty());
            commit_parts(s, &kept, &jobs, &plan.deletes, chain).await
        }
    };
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    for (job, t, f) in &plan.widen {
        if let Err(e) =
            crate::literal::rewrite(&cx, *t, &fg_store::tables::Reshape::Cast(f.name(), f.data_type())).await
        {
            s.fail(*job, format!("widen {}: {e}", f.name())).await;
        }
        s.facts.forget(*t);
    }
    drop(guards);
    {
        let mut flight = s.flight.lock().unwrap();
        for t in &held {
            match flight.tables.get_mut(t) {
                Some(n) if *n > 1 => *n -= 1,
                _ => _ = flight.tables.remove(t),
            }
        }
        for (_, files) in in_flight {
            files.iter().for_each(|f| _ = flight.files.remove(f));
        }
    }
    if result.is_err() {
        s.links.finish(std::mem::take(&mut tickets), false); // the rounds after it on its chains refuse
    }
    match result {
        Ok(heads) => {
            let advanced: BTreeSet<TableId> = heads.keys().copied().collect();
            committed(s, &kept, &jobs, heads).await;
            s.links.finish(std::mem::take(&mut tickets), true);
            s.maintain(advanced.into_iter().chain(s.due()).collect()).await;
            // Streams skipped while their tables were in flight, and deferred parts, get the next round.
            if s.intake.lock().unwrap().streams().next().is_some() {
                s.kick(crate::round::Trigger::Now);
            }
        }
        // A pack GC retired since the writer used it: the writer writes those parts again.
        Err(fg_model::Error::Transient(why)) => {
            for (id, parts) in &kept {
                let from = parts.iter().map(|p| p.part.seq).min().unwrap_or(1);
                let later = s.intake.lock().unwrap().rewind(*id, from);
                refuse(s, *id, parts.iter().map(|p| p.part.seq).chain(later).collect(), &why, &vec![]).await;
            }
        }
        // Store faults were retried below; what reaches here is permanent.
        Err(e) => {
            let failed: BTreeSet<JobId> = kept.iter().map(|(id, _)| jobs[id]).collect();
            for job in failed {
                s.fail(job, format!("commit: {e}")).await;
            }
        }
    }
    {
        let mut intake = s.intake.lock().unwrap();
        settle.into_iter().for_each(|id| intake.settle(id));
    }
    s.end_drained().await;
    s.relet_ready(n).await;
}

/// Refuses parts `seqs` of stream `id` as transient: the writer sends them again, its narrower
/// columns cast up to `cast` (`Refused::cast`).
async fn refuse(s: &Shared, id: StreamId, seqs: Vec<u64>, why: &str, cast: &validate::Cast) {
    let Some(stream) = s.fleet.lock().unwrap().publish_stream(id) else { return };
    for seq in seqs {
        let (kind, why, cast) = (fg_model::wire::ErrorKind::Transient, why.to_owned(), cast.clone());
        let _ =
            stream.send(fg_model::wire::Msg::Refused(fg_model::wire::Refused { seq, kind, why, cast })).await;
    }
}

/// A round's place on its tables' chains: its tickets, the bases it builds on, the locks it took
/// itself (a chain it starts keeps them), and whether a later round may build on it.
type Chain<'a> = (
    &'a mut crate::pipeline::Tickets,
    &'a fg_store::tables::Bases,
    &'a mut BTreeMap<TableId, tokio::sync::OwnedMutexGuard<()>>,
    bool,
);

/// Commits the kept parts and the round's failure records in one commit; returns the tables.
async fn commit_parts(
    s: &Shared,
    kept: &[(StreamId, Vec<Pending>)],
    jobs: &HashMap<StreamId, JobId>,
    deletes: &BTreeMap<TableId, Vec<RowAddr>>,
    (tickets, bases, guards, open): Chain<'_>,
) -> Result<BTreeMap<TableId, u64>> {
    let (mut by_table, (retired, deletes, links)) =
        (BTreeMap::<TableId, Vec<(JobId, &Part)>>::new(), s.compactions(kept, deletes).await?);
    for (id, parts) in kept {
        by_table.entry(id.1).or_default().extend(parts.iter().map(|p| (jobs[id], &p.part)));
    }
    let mut changes = vec![];
    for (t, parts) in &by_table {
        let c = change(s, *t, parts, deletes.get(t).map_or(&[], |d| &d[..]))?;
        // An empty part (a gen's first, asking for a round) commits nothing to its table.
        if !c.files.is_empty() || !c.deletes.is_empty() {
            changes.push(c);
        }
    }
    let errors: Vec<(JobId, &DataFile)> =
        by_table.values().flatten().flat_map(|(j, p)| p.errors.iter().map(move |f| (*j, f))).collect();
    if let Some((job, _)) = errors.first() {
        let t = fg_store::system::errors_table(&s.catalog).await?;
        let files = errors.iter().map(|(_, f)| fragment(s, t, f)).collect::<Result<_>>()?;
        changes.push(Change { table: t, files, deletes: vec![], job: Some(*job) });
    }
    let tables: Vec<TableId> = changes.iter().map(|c| c.table).collect();
    // The blob packs the parts name (new or reused): the round pins them against GC.
    let packs = kept
        .iter()
        .flat_map(|(id, ps)| ps.iter().flat_map(move |p| p.part.packs.iter().map(move |f| (id.1, p, f))));
    // A run's bundle is a client pack (no table): reruns find it, and no table's GC takes it.
    let packs = packs.map(|(t, p, f)| crate::rows::pack_row((p.part.bundle != Some(f.id)).then_some(t), f));
    let packs = packs.collect();
    let mut record = fg_store::catalog::RoundRecord { packs, retired, links, ..Default::default() };
    for (id, ps) in kept {
        for p in ps {
            let (chains, links) = crate::chains::rows(id.1, jobs[id], &p.part, crate::jobs::now())?;
            record.chains.extend(chains);
            record.links.extend(links);
            record.values.extend(p.part.values.iter().map(|v| crate::options::value_row(v, jobs[id])));
        }
    }
    // What 1→N ops expanded whole: coverage of their inputs, recorded once their children commit.
    let expanded = kept.iter().flat_map(|(_, ps)| ps.iter().flat_map(|p| &p.part.expanded));
    let coverage: Vec<fg_model::record::Coverage> = expanded.flat_map(crate::options::expanded).collect();
    let no_records = record.chains.is_empty() && record.links.is_empty() && record.values.is_empty();
    if changes.is_empty() && record.packs.is_empty() && no_records {
        s.catalog.put(&coverage).await?;
        return Ok(BTreeMap::new());
    }
    let ending = if changes.is_empty() { vec![] } else { s.ending(kept, jobs) }; // rides a manifest
    record.edits.extend(s.round_edits(kept, jobs, &ending));
    let _guards =
        s.locks.lock(tables.iter().copied().filter(|t| !guards.contains_key(t) && !tickets.has(*t))).await;
    let job = |id: &StreamId| jobs[id];
    let staged =
        |next| crate::pipeline::Staged { next, kept, job: &job, deletes: &deletes, changes: &changes, open };
    let set: crate::blocks::Set = tables.iter().copied().collect();
    let round = (&changes[..], record, &set);
    let round = crate::pipeline::commit(s, round, staged, (tickets, bases), guards).await?;
    s.recorded(ending);
    kept.iter()
        .filter(|(_, ps)| ps.iter().any(|p| p.part.bundle.is_some()))
        .for_each(|(id, _)| s.bundle_stored(id.0));
    s.catalog.put(&coverage).await?;
    s.round.fetch_max(round, std::sync::atomic::Ordering::Relaxed);
    let mut heads = BTreeMap::new();
    for t in tables {
        heads.extend(s.catalog.head(t).await?.map(|v| (t, v)));
    }
    s.facts.committed(&changes, &heads);
    Ok(heads)
}

/// Acks the committed streams, counts each job's cells, notifies, and ends drained jobs.
async fn committed(
    s: &Arc<Shared>,
    kept: &[(StreamId, Vec<Pending>)],
    jobs: &HashMap<StreamId, JobId>,
    heads: BTreeMap<TableId, u64>,
) {
    let system = crate::metrics::system_tables(s, kept.iter().map(|((g, _), _)| g));
    let (mut acks, mut streams) = (vec![], vec![]);
    {
        let mut intake = s.intake.lock().unwrap();
        let mut runs = s.runs.lock().unwrap();
        for ((g, t), parts) in kept {
            let files: Vec<FileId> =
                parts.iter().flat_map(|p| provides(&p.part).chain(landed(&p.part))).collect();
            let seq = parts.last().expect("kept parts").part.seq;
            acks.push(((*g, *t), intake.committed(*g, *t, seq, &files)));
            streams.push(intake.state(*g, *t));
            let Some(run) = runs.get_mut(&jobs[&(*g, *t)]) else { continue };
            run.tally(parts.iter().map(|p| &p.part), *t, &system);
        }
    }
    for ((g, t), ack) in acks {
        let ids = match ack.refill {
            true => s.refill(g).await,
            false => 0..0,
        };
        // A node gone before its ack learns the committed seq on resend.
        s.ack(g, t, ack.seq, ids).await;
    }
    s.notify_round(heads, streams.into_iter().flatten().collect()).await;
    s.end_drained().await;
}

#[cfg(test)]
#[path = "tests/round.rs"]
mod tests;
