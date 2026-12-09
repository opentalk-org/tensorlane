//! Commit rounds: closure selection, validation, pipelined manifest/catalog commits, acks, and notices.

use crate::Shared;
use crate::catalog::RoundRecord;
use crate::gc::compact;
use crate::intake::{Intake, Pending, StreamId};
pub use crate::pipeline::Flight;
use crate::tables::{self as tables, Bases, Change, ERRORS, FileKind, FileRef};
use crate::validate::{self, Cast, landed, provides, value_type};
use arrow_schema::Schema;
use fg_logic::commit;
use fg_model::Result;
use fg_model::ids::{FileId, JobId, Key, RowAddr, TableId};
use fg_model::wire::{DataFile, ErrorKind, Part, Round};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Trigger {
    Interval,
    JobEnd,
    Now,
    OutboxFull,
}

pub fn trigger(part: &Part, pending: u64, window: u64) -> Option<Trigger> {
    match part.round {
        Round::Now => Some(Trigger::Now),
        Round::Interval if pending >= window => Some(Trigger::OutboxFull),
        Round::Interval => None,
    }
}

pub fn due(asked: Option<Trigger>, since_last: Duration, interval: Duration) -> Option<Trigger> {
    asked.or((since_last >= interval).then_some(Trigger::Interval))
}

/// The parts to take from each stream: `(stream, count)`, in stream order.
pub fn closure(intake: &Intake, flight: &Flight) -> Vec<(StreamId, usize)> {
    let ok = |(id, _): &(StreamId, _)| {
        (!flight.tables.contains_key(&id.1) || flight.open.contains(&id.1)) && !intake.holds(*id)
    };
    let part = |p: &Pending| commit::Part {
        deps: p.part.deps.iter().chain(&p.part.pending).copied().collect(),
        provides: provides(&p.part).chain(landed(&p.part)).collect(),
    };
    let mut streams: Vec<_> = intake
        .streams()
        .filter(ok)
        .map(|(id, s)| (id, s.pending.iter().map(part).collect::<Vec<_>>()))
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

fn change(s: &Shared, table: TableId, parts: &[(JobId, &Part)], upserts: &[RowAddr]) -> Result<Change> {
    let mut change = Change { table, files: vec![], deletes: upserts.to_vec(), job: Some(parts[0].0) };
    let fallback = |name: String| tables::file_path(&s.store, table, &name);
    for (job, p) in parts {
        change.job = change.job.filter(|j| j == job);
        for f in &p.files {
            change.files.push(fragment(s, table, f)?);
        }
        for c in &p.cells {
            let (fragment, column, op_key, failed) = (c.fragment, c.column.clone(), c.op_key, c.failed);
            let recipe = Some(c.recipe).filter(|k| *k != Key::default());
            let kind = FileKind::Cells { fragment, column, op_key, failed, whole: c.whole, recipe };
            let schema = Arc::new(Schema::new(vec![value_type(&c.column, &c.value_type)?]));
            let ep = |tr: &fg_model::part::TailRun| match tr.map {
                fg_model::part::MapKind::Edge { edge, group } => {
                    Some(object_store::path::Path::from(fg_model::edge::edge_path(edge, group)))
                }
                _ => None,
            };
            let path = c.extra.iter().find_map(ep).unwrap_or_else(|| fallback(format!("c{}", c.id.0)));
            let stats =
                c.stats.iter().map(|(k, l, h)| (k.clone(), f64::from_bits(*l), f64::from_bits(*h))).collect();
            let (id, tail, extra, rows, size) = (c.id, c.tail.clone(), c.extra.clone(), c.rows, c.size);
            change.files.push(FileRef { id, kind, path, tail, extra, rows, size, schema, span: None, stats });
        }
        for (fragment, offsets) in &p.voids {
            change.deletes.extend(offsets.iter().map(|o| RowAddr::new(*fragment, *o)));
        }
    }
    Ok(change)
}

pub(crate) fn fragment(_s: &Shared, table: TableId, f: &DataFile) -> Result<FileRef> {
    let schema =
        Arc::new(Schema::new(f.columns.iter().map(|(n, t)| value_type(n, t)).collect::<Result<Vec<_>>>()?));
    let gh = f
        .extra
        .iter()
        .find_map(|tr| match tr.map {
            fg_model::part::MapKind::Group(k) => Some(k),
            _ => None,
        })
        .unwrap_or_else(|| tables::group_key(table, f.id));
    let path = object_store::path::Path::from(fg_model::edge::group_path(gh));
    let stats =
        f.stats.iter().map(|(col, lo, hi)| (col.clone(), f64::from_bits(*lo), f64::from_bits(*hi))).collect();
    let (id, kind, tail, extra, rows, size) =
        (f.id, FileKind::Fragment, f.tail.clone(), f.extra.clone(), f.rows, f.size);
    Ok(FileRef { id, kind, path, tail, extra, rows, size, schema, span: f.span.clone(), stats })
}

fn take(s: &Shared) -> (Vec<(StreamId, Vec<Pending>)>, crate::pipeline::Tickets) {
    let (mut intake, mut flight) = (s.intake.lock().unwrap(), s.flight.lock().unwrap());
    flight.open = s.links.open(&s.locks);
    let taken: Vec<_> =
        closure(&intake, &flight).into_iter().map(|(id, n)| (id, intake.take(id, n))).collect();
    let tables: BTreeSet<TableId> = taken.iter().map(|(id, _)| id.1).collect();
    let chained = tables.iter().copied().filter(|t| flight.tables.contains_key(t)).collect();
    let tickets = s.links.reserve(&chained);
    tables.iter().for_each(|t| *flight.tables.entry(*t).or_default() += 1);
    flight.files.extend(taken.iter().flat_map(|(_, ps)| ps.iter().flat_map(|p| provides(&p.part))));
    (taken, tickets)
}

/// Takes a closure from the intake, validates it, and commits it.
pub(crate) async fn run(s: &Arc<Shared>) {
    let n = s.started.fetch_add(1, Relaxed) + 1;
    let (taken, mut tickets) = take(s);
    if taken.is_empty() {
        s.end_drained().await;
        s.maintain(s.due()).await;
        return s.relet_ready(n).await;
    }
    let settle: Vec<StreamId> = taken.iter().map(|(id, _)| *id).collect();
    let in_flight: Vec<_> = taken
        .iter()
        .map(|(id, ps)| (id.1, ps.iter().flat_map(|p| provides(&p.part)).collect::<Vec<_>>()))
        .collect();
    let jobs: HashMap<StreamId, JobId> = {
        let intake = s.intake.lock().unwrap();
        taken.iter().map(|(id, _)| (*id, intake.job(id.0).unwrap_or(JobId(0)))).collect()
    };
    let mut pre_moves = s.compaction_moves(&taken).await;
    let held: BTreeSet<TableId> = taken.iter().map(|(id, _)| id.1).collect();
    let own: Vec<TableId> = held.iter().copied().filter(|t| !tickets.has(*t)).collect();
    let mut guards: BTreeMap<TableId, _> = own.iter().copied().zip(s.locks.lock(own.clone()).await).collect();
    let (kept, mut bases) = (crate::resume::kept(s, &taken), Bases::new());
    let (hits, stored, unindexable, (yielding, mut compact_files)) = tokio::join!(
        validate::hits(&s.store, &s.catalog, &taken, &kept),
        validate::stored(s, &taken),
        s.unindexable(&taken, &jobs),
        s.yields_with(&settle),
    );
    let mut plan = match (hits, stored) {
        (Ok((mut hits, _)), Ok(mut stored)) => {
            bases = s.links.context(&tickets, &mut hits, &mut stored);
            validate::plan(&taken, |id| jobs[&id], &hits, &stored, &kept)
        }
        (Err(e), _) | (_, Err(e)) => {
            let failed = jobs.values().map(|j| (*j, format!("validation: {e}"))).collect();
            validate::Plan { keep: vec![0; taken.len()], failed, ..Default::default() }
        }
    };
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
        let seqs = s.intake.lock().unwrap().rewind(settle[*k], *seq);
        refuse(s, settle[*k], seqs, (ErrorKind::Transient, "a column is narrower than the stored one"), cast)
            .await;
    }
    for (job, why) in plan.failed {
        s.fail(job, format!("validation: {why}")).await;
    }
    for job in yielding {
        s.stop(job, crate::jobs::Event::Cancel).await;
    }
    let result = if kept.is_empty() {
        Ok(BTreeMap::new())
    } else {
        let chain = (&mut tickets, &bases, &mut guards, plan.widen.is_empty());
        commit_parts(s, &kept, &jobs, &plan.deletes, (&mut pre_moves, &mut compact_files), chain).await
    };
    let cx = crate::edits::Ctx { store: &s.store, catalog: &s.catalog, blocks: &s.blocks };
    for (job, t, f) in &plan.widen {
        if let Err(e) =
            crate::literal::rewrite(&cx, *t, &tables::Reshape::Cast(f.name(), f.data_type())).await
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
        in_flight.iter().flat_map(|f| &f.1).for_each(|f| _ = flight.files.remove(f));
    }
    if result.is_err() {
        s.links.finish(std::mem::take(&mut tickets), false);
    }
    match result {
        Ok(heads) => {
            let advanced: BTreeSet<TableId> = heads.keys().copied().collect();
            committed(s, &kept, &jobs, heads).await;
            s.links.finish(std::mem::take(&mut tickets), true);
            s.maintain(advanced.into_iter().chain(s.due()).collect()).await;
            if s.intake.lock().unwrap().streams().next().is_some() {
                s.kick(Trigger::Now);
            }
        }
        Err(fg_model::Error::Transient(why)) => {
            for (id, parts) in &kept {
                let from = parts.iter().map(|p| p.part.seq).min().unwrap_or(1);
                let later = s.intake.lock().unwrap().rewind(*id, from);
                let seqs = parts.iter().map(|p| p.part.seq).chain(later).collect();
                refuse(s, *id, seqs, (ErrorKind::Transient, &why), &vec![]).await;
            }
        }
        Err(e) => {
            for job in kept.iter().map(|(id, _)| jobs[id]).collect::<BTreeSet<_>>() {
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

pub(crate) async fn refuse(
    s: &Shared,
    id: StreamId,
    seqs: Vec<u64>,
    (kind, why): (ErrorKind, &str),
    cast: &Cast,
) {
    let Some(stream) = s.fleet.lock().unwrap().publish.get(&id).cloned() else { return };
    for seq in seqs {
        let msg = fg_model::wire::Refused { seq, kind, why: why.to_owned(), cast: cast.clone() };
        let _ = stream.send(fg_model::wire::Msg::Refused(msg)).await;
    }
}

async fn commit_parts(
    s: &Shared,
    kept: &[(StreamId, Vec<Pending>)],
    jobs: &HashMap<StreamId, JobId>,
    deletes: &BTreeMap<TableId, Vec<RowAddr>>,
    (pre_moves, compact_files): (
        &mut BTreeMap<TableId, compact::Moves>,
        &mut BTreeMap<TableId, Vec<fg_model::record::File>>,
    ),
    (tickets, bases, guards, open): crate::pipeline::Chain<'_>,
) -> Result<BTreeMap<TableId, u64>> {
    let (mut by_table, (retired, deletes, links)) = (
        BTreeMap::<TableId, Vec<(JobId, &Part)>>::new(),
        s.compactions(kept, deletes, pre_moves, compact_files).await?,
    );
    for (id, parts) in kept {
        by_table.entry(id.1).or_default().extend(parts.iter().map(|p| (jobs[id], &p.part)));
    }
    let mut changes = vec![];
    for (t, parts) in &by_table {
        let c = change(s, *t, parts, deletes.get(t).map_or(&[], |d| &d[..]))?;
        if !c.files.is_empty() || !c.deletes.is_empty() {
            changes.push(c);
        }
    }
    let errors: Vec<_> =
        by_table.values().flatten().flat_map(|(j, p)| p.errors.iter().map(move |f| (*j, f))).collect();
    if let Some((job, _)) = errors.first() {
        let t = tables::system_table(&s.catalog, ERRORS).await?;
        let files = errors.iter().map(|(_, f)| fragment(s, t, f)).collect::<Result<_>>()?;
        changes.push(Change { table: t, files, deletes: vec![], job: Some(*job) });
    }
    let tables: Vec<TableId> = changes.iter().map(|c| c.table).collect();
    let packs = kept
        .iter()
        .flat_map(|(id, ps)| ps.iter().flat_map(move |p| p.part.packs.iter().map(move |f| (id.1, p, f))))
        .map(|(t, p, f)| crate::rows::pack_row((p.part.bundle != Some(f.id)).then_some(t), f))
        .collect();
    let mut record = RoundRecord { packs, retired, links, ..Default::default() };
    for (id, ps) in kept {
        for p in ps {
            let (chains, links) = crate::chains::rows(id.1, jobs[id], &p.part, crate::jobs::now())?;
            record.chains.extend(chains);
            record.links.extend(links);
            record.values.extend(p.part.values.iter().map(|v| crate::values::value_row(v, jobs[id])));
        }
    }
    let each = kept
        .iter()
        .flat_map(|(id, ps)| ps.iter().flat_map(move |p| p.part.expanded.iter().map(move |e| (jobs[id], e))));
    let (after, rides): (Vec<_>, Vec<_>) = each.partition(|e| tables.contains(&e.1.table));
    record.coverage = crate::resume::expanded(&s.catalog, &rides).await?;
    for (id, ps) in kept {
        for pr in ps.iter().flat_map(|p| &p.part.parents) {
            if pr.status == fg_model::wire::ParentStatus::Done(0) {
                record.coverage.push(fg_model::record::Coverage {
                    table_id: id.1,
                    fragment: FileId(0),
                    column_name: format!("__fg_0:{}", pr.call_key),
                    op_key: pr.call_key,
                    files_read: String::new(),
                    sample: None,
                    recipe: pr.call_key,
                });
            }
        }
    }
    let no_rec = record.chains.is_empty() && record.links.is_empty() && record.values.is_empty();
    if changes.is_empty() && record.packs.is_empty() && no_rec {
        return s.catalog.put(&record.coverage).await.map(|()| BTreeMap::new());
    }
    let (ending, edits) = s.round_edits(kept, jobs, !changes.is_empty());
    record.edits.extend(edits);
    let _guards =
        s.locks.lock(tables.iter().copied().filter(|t| !guards.contains_key(t) && !tickets.has(*t))).await;
    let job = |id: &StreamId| jobs[id];
    let staged =
        |next| crate::pipeline::Staged { next, kept, job: &job, deletes: &deletes, changes: &changes, open };
    let set: crate::blocks::Set = tables.iter().copied().collect();
    let round =
        crate::pipeline::commit(s, (&changes[..], record, &set), staged, (tickets, bases), guards).await?;
    s.recorded(ending);
    kept.iter()
        .flat_map(|(id, ps)| ps.iter().filter_map(|p| Some((id.0, p.part.bundle?))))
        .for_each(|(g, pack)| s.bundle_stored(g, pack));
    s.catalog.put(&crate::resume::expanded(&s.catalog, &after).await?).await?;
    s.round.fetch_max(round, Relaxed);
    let mut heads = BTreeMap::new();
    for t in tables {
        heads.extend(s.catalog.head(t).await?.map(|v| (t, v)));
    }
    s.facts.committed(&changes, &heads);
    Ok(heads)
}

async fn committed(
    s: &Arc<Shared>,
    kept: &[(StreamId, Vec<Pending>)],
    jobs: &HashMap<StreamId, JobId>,
    heads: BTreeMap<TableId, u64>,
) {
    let system = crate::metrics::system_tables(s, kept.iter().map(|((g, _), _)| g));
    let (mut acks, mut streams) = (BTreeMap::<_, (Vec<(TableId, u64)>, bool)>::new(), vec![]);
    {
        let (mut intake, mut runs) = (s.intake.lock().unwrap(), s.runs.lock().unwrap());
        for ((g, t), parts) in kept {
            let files: Vec<_> = parts.iter().flat_map(|p| provides(&p.part).chain(landed(&p.part))).collect();
            let seq = parts.last().expect("kept parts").part.seq;
            let (ack, gen_ack) = (intake.committed(*g, *t, seq, &files), acks.entry(*g).or_default());
            gen_ack.0.push((*t, ack.seq));
            gen_ack.1 |= ack.refill;
            streams.push(intake.state(*g, *t));
            if let Some(run) = runs.get_mut(&jobs[&(*g, *t)]) {
                run.tally(parts.iter().map(|p| &p.part), *t, &system);
            }
        }
    }
    for (g, (mut seqs, refill)) in acks {
        let ids = if refill { s.refill(g).await } else { 0..0 };
        let (t, seq) = seqs.remove(0);
        s.ack(g, t, seq, ids, seqs).await;
    }
    s.notify_round(heads, streams.into_iter().flatten().collect()).await;
    s.end_drained().await;
}

#[cfg(test)]
#[path = "tests/round.rs"]
mod tests;
