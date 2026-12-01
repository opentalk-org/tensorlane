//! Round pipelining. A round over a table whose previous round is staged (its manifest built, not
//! yet recorded) builds on that round's heads (`tables::Bases`) and validates against its parts, so
//! its manifest PUT overlaps the previous one's. Each table's rounds hold tickets in take order and
//! record in that order: a round waits for the rounds before it, and when one of them failed it
//! records nothing; its parts are refused for their writers to send again (`Error::Transient`).
//! Its manifest is then a Lance version past the catalog head, which the next round overwrites.
//!
//! The link keeps the table's lock from the first round of a chain to the last, so no edit commits
//! between them; a table an edit waits for, or with `DEPTH` rounds in flight, gets no new round.

use crate::Shared;
use crate::blocks::{Blocks, CHUNK, Counter, Edits, Set};
use crate::intake::Pending;
use crate::validate::{At, Hits, Stored};
use fg_model::ids::{JobId, Key, RowAddr, TableId};
use fg_model::{Error, Result};
use fg_store::catalog::{Catalog, RoundRecord as Record};
use fg_store::tables::{Bases, Change};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use tokio::sync::{OwnedMutexGuard, watch};

/// Rounds in flight per table.
const DEPTH: usize = 2;

/// One table's chain of rounds in flight.
#[derive(Default)]
struct Link {
    /// The newest staged round's ticket and heads, its parts' `_id` sides, the rows they delete,
    /// and the schemas of its files: what the next round builds on and validates against.
    base: Option<(u64, fg_store::tables::Base)>,
    sides: Vec<(JobId, Vec<(Key, At)>)>,
    gone: BTreeSet<RowAddr>,
    schemas: Vec<arrow_schema::Schema>,
    /// Tickets issued; rounds finished (by ticket), each in order; the first that failed.
    issued: u64,
    finished: BTreeSet<u64>,
    through: watch::Sender<u64>,
    failed: Option<u64>,
    /// No round joins it (a round that widens columns closes it).
    closed: bool,
    _lock: Option<OwnedMutexGuard<()>>,
}

/// The chains of rounds in flight, by table.
#[derive(Default)]
pub struct Links(Mutex<BTreeMap<TableId, Link>>);

/// A round's place in its tables' chains.
#[derive(Default)]
pub struct Tickets(Vec<(TableId, u64)>);

impl Tickets {
    pub fn has(&self, t: TableId) -> bool {
        self.0.iter().any(|x| x.0 == t)
    }
}

impl Links {
    /// The tables in flight that a new round may take: chained, staged by their newest unfinished
    /// round (else a base that round moves), open, under `DEPTH`, and with no edit waiting for their lock.
    pub fn open(&self, locks: &Locks) -> BTreeSet<TableId> {
        let links = self.0.lock().unwrap();
        let open = |(t, l): (&TableId, &Link)| {
            let staged =
                l.base.as_ref().is_some_and(|b| (b.0 + 1..l.issued).all(|i| l.finished.contains(&i)));
            let waiting = locks.holders(*t) > 2; // the map's and the link's guard
            let room = (l.issued as usize - l.finished.len()) < DEPTH;
            (staged && room && l.failed.is_none() && !l.closed && !waiting).then_some(*t)
        };
        links.iter().filter_map(open).collect()
    }

    /// Takes a ticket on each chained table of `tables`; the others are locked by the round.
    pub fn reserve(&self, tables: &BTreeSet<TableId>) -> Tickets {
        let mut links = self.0.lock().unwrap();
        let ticket = |t: &TableId| links.get_mut(t).map(|l| (l.issued += 1, (*t, l.issued - 1)).1);
        Tickets(tables.iter().filter_map(ticket).collect())
    }

    /// What a round with `tickets` builds on, and its validation: committed sides and schemas.
    pub fn context(&self, tickets: &Tickets, hits: &mut Hits, stored: &mut Stored) -> Bases {
        let links = self.0.lock().unwrap();
        let mut bases = Bases::new();
        for (t, l) in tickets.0.iter().filter_map(|(t, _)| Some((*t, links.get(t)?))) {
            // What the round before deleted is gone, its own parts' rows too (a restart's void); if
            // it recorded before the probe, its rows are in `hits` already.
            let gone = |(_, (_, r)): &(Key, At)| l.gone.contains(&RowAddr::new(r.file, r.row));
            let sides = hits.entry(t).or_default();
            sides.iter_mut().for_each(|(_, ids)| ids.retain(|x| !gone(x)));
            let row = |(k, (p, r)): &(Key, At)| (*k, p.clone(), r.file, r.row);
            let probed: BTreeSet<_> = sides.iter().flat_map(|(_, ids)| ids.iter().map(row)).collect();
            let new = |x: &&(Key, At)| !probed.contains(&row(x)) && !gone(x);
            for (job, ids) in &l.sides {
                let ids: Vec<_> = ids.iter().filter(new).cloned().collect();
                sides.extend((!ids.is_empty()).then_some((*job, ids)));
            }
            let schemas = stored.get(&t).map(|s| s.as_ref().clone()).into_iter().chain(l.schemas.clone());
            if let Ok(merged) = arrow_schema::Schema::try_merge(schemas) {
                stored.insert(t, std::sync::Arc::new(merged));
            }
            bases.extend(l.base.clone().map(|b| (t, b.1)));
        }
        bases
    }

    /// A round with `tickets` staged `next` over its tables: it becomes their chains' base, with the
    /// round's parts. A table it locked itself starts a chain holding that lock (`guards`), as
    /// ticket 0 (`started`).
    pub fn staged(&self, staged: Staged<'_>, tickets: &Tickets, guards: &mut Guards) {
        let mut links = self.0.lock().unwrap();
        // A table the round locked itself starts a chain; one locked below it (`fg.errors`) does not.
        let next = staged.next.into_iter().filter(|(t, _)| guards.contains_key(t) || links.contains_key(t));
        let next: Vec<_> = next.collect();
        for (t, base) in next {
            let new = || Link { issued: 1, _lock: guards.remove(&t), ..Default::default() };
            let link = links.entry(t).or_insert_with(new);
            let mine = staged.kept.iter().filter(|(id, _)| id.1 == t);
            let parts: Vec<_> = mine.flat_map(|(id, ps)| ps.iter().map(move |p| (id, p))).collect();
            link.sides = parts.iter().map(|(id, p)| ((staged.job)(id), p.ids.clone())).collect();
            let voids = parts.iter().flat_map(|(_, p)| &p.part.voids);
            let voids = voids.flat_map(|(f, rows)| rows.iter().map(|r| RowAddr::new(*f, *r)));
            link.gone = staged.deletes.get(&t).into_iter().flatten().copied().chain(voids).collect();
            let files = staged.changes.iter().filter(|c| c.table == t).flat_map(|c| &c.files);
            link.schemas = files.map(|f| f.schema.as_ref().clone()).collect();
            link.closed |= !staged.open;
            link.base = Some((tickets.0.iter().find(|x| x.0 == t).map_or(0, |x| x.1), base));
        }
    }

    /// The tickets of a round that started its tables' chains (ticket 0 of each new link).
    pub fn started(&self, tickets: &mut Tickets, tables: impl IntoIterator<Item = TableId>) {
        let links = self.0.lock().unwrap();
        for t in tables {
            if !tickets.0.iter().any(|(x, _)| *x == t) && links.contains_key(&t) {
                tickets.0.push((t, 0));
            }
        }
    }

    /// Waits until every round before `tickets` finished; an error when one of them failed (a later
    /// round's failure leaves it be).
    pub async fn turn(&self, tickets: &Tickets) -> Result<()> {
        for &(t, k) in &tickets.0 {
            let Some(mut through) = self.0.lock().unwrap().get(&t).map(|l| l.through.subscribe()) else {
                continue;
            };
            let closed = |_| Error::Failed("round chain closed".into());
            through.wait_for(|done| *done >= k).await.map_err(closed)?;
            if self.0.lock().unwrap().get(&t).is_some_and(|l| l.failed.is_some_and(|f| f < k)) {
                return Err(Error::Transient(format!("the round before it on table {} failed", t.0)));
            }
        }
        Ok(())
    }

    /// The round with `tickets` ended (`ok`: recorded, or committed nothing); a chain whose rounds
    /// all ended releases its table's lock.
    pub fn finish(&self, tickets: Tickets, ok: bool) {
        let mut links = self.0.lock().unwrap();
        for (t, k) in tickets.0 {
            let Some(l) = links.get_mut(&t) else { continue };
            l.failed = l.failed.into_iter().chain((!ok).then_some(k)).min();
            l.finished.insert(k);
            let through = (0..).find(|i| !l.finished.contains(i)).unwrap_or(0);
            l.through.send_replace(through);
            if l.finished.len() as u64 == l.issued {
                links.remove(&t);
            }
        }
    }
}

/// A staged round, as `Links::staged` takes it.
pub struct Staged<'a> {
    pub next: Bases,
    pub kept: &'a [(crate::intake::StreamId, Vec<Pending>)],
    pub job: &'a dyn Fn(&crate::intake::StreamId) -> JobId,
    pub deletes: &'a BTreeMap<TableId, Vec<RowAddr>>,
    pub changes: &'a [Change],
    /// Whether a later round may build on it.
    pub open: bool,
}

/// Commits a round's `changes` on its tables' chains: stages it over their bases, hands its heads
/// to the next round, writes its manifests, then records once every round before it did.
pub(crate) async fn commit<'a>(
    s: &Shared,
    (changes, record, tables): (&[Change], fg_store::catalog::RoundRecord, &crate::blocks::Set),
    staged: impl FnOnce(Bases) -> Staged<'a>,
    (tickets, bases): (&mut Tickets, &Bases),
    guards: &mut Guards,
) -> Result<u64> {
    let (workers, shown) = crate::metrics::changed_workers(s, |_| true); // the round carries them
    let record = fg_store::catalog::RoundRecord { workers, ..record };
    let (round, edited, mine, mut stage) =
        stage_round(&s.store, &s.catalog, &s.blocks, changes, record, tables, bases).await?;
    let done = async {
        let next = stage.bases(&s.catalog, bases).await?;
        let chained: Vec<TableId> = next.keys().copied().collect();
        s.links.staged(staged(next), tickets, guards);
        s.links.started(tickets, chained);
        stage.land(&s.store).await?;
        s.links.turn(tickets).await?;
        stage.record(&s.store, &s.catalog).await
    };
    match done.await {
        Ok(()) => {
            edited.into_iter().for_each(|t| s.facts.forget(t)); // a new metadata version
            crate::metrics::shown(s, shown);
            Ok(round)
        }
        Err(e) => Err(unstage(&s.blocks, mine, e).await),
    }
}

/// The tables and files of rounds in flight.
#[derive(Default)]
pub struct Flight {
    /// Each table's rounds in flight.
    pub tables: BTreeMap<TableId, usize>,
    pub files: BTreeSet<fg_model::ids::FileId>,
    /// The tables in flight a round may still take (`pipeline::Links::open`).
    pub open: BTreeSet<TableId>,
}

/// Locks tables for commits: one committer per table, rounds and edits alike.
#[derive(Default)]
pub struct Locks(Mutex<std::collections::HashMap<TableId, std::sync::Arc<tokio::sync::Mutex<()>>>>);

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
        self.0.lock().unwrap().get(&t).map_or(0, std::sync::Arc::strong_count)
    }
}

/// A round's place on its tables' chains: its tickets, the bases it builds on, the locks it took
/// itself (a chain it starts keeps them), and whether a later round may build on it.
pub(crate) type Chain<'a> = (&'a mut Tickets, &'a fg_store::tables::Bases, &'a mut Guards, bool);

/// The table locks a round took itself.
pub(crate) type Guards = BTreeMap<TableId, OwnedMutexGuard<()>>;

/// Commits a round of `tables` (locked by the caller) with their unrecorded edits first, and the
/// project's (jobs, ops, tokens) in its first written table's manifest. They apply again in order
/// (row upserts, so idempotent).
pub(crate) async fn commit_tables(
    s: &crate::Shared,
    changes: &[Change],
    record: Record,
    tables: &Set,
) -> Result<u64> {
    let (round, edited) = commit_round(&s.store, &s.catalog, &s.blocks, changes, record, tables).await?;
    edited.into_iter().for_each(|t| s.facts.forget(t)); // a new metadata version
    Ok(round)
}

/// `commit` once the uploads in flight land, for any caller (an edit, a sweep): returns the round
/// and the tables whose catalog edits it holds.
pub(crate) async fn commit_round(
    store: &fg_store::objstore::Store,
    catalog: &Catalog,
    blocks: &Blocks,
    changes: &[Change],
    record: Record,
    tables: &Set,
) -> Result<(u64, Set)> {
    let none = fg_store::tables::Bases::new();
    let (round, edited, mine, mut staged) =
        stage_round(store, catalog, blocks, changes, record, tables, &none).await?;
    let done = async {
        futures::try_join!(staged.land(store), fg_store::objstore::landed())?; // an edit's files ‖ manifests
        staged.record(store, catalog).await
    };
    match done.await {
        Ok(()) => {
            blocks.unrecorded.lock().await.made.retain(|t, _| !changes.iter().any(|c| c.table == *t));
            Ok((round, edited))
        }
        Err(e) => Err(unstage(blocks, mine, e).await),
    }
}

/// `commit_round` up to its manifests, built over `bases`: the round, the tables whose catalog
/// edits it holds, those edits (`unstage` puts them back if it fails), and the staged round.
pub(crate) async fn stage_round(
    store: &fg_store::objstore::Store,
    catalog: &Catalog,
    blocks: &Blocks,
    changes: &[Change],
    mut record: Record,
    tables: &Set,
    bases: &fg_store::tables::Bases,
) -> Result<(u64, Set, Edits, fg_store::tables::Staged)> {
    let carrier = changes.first().map(|c| c.table);
    let (round, mine) = {
        let mut q = blocks.unrecorded.lock().await; // the round's number orders it among the log's
        let rides =
            |t: &TableId| tables.contains(t) || (carrier.is_some() && *t == fg_store::reconcile::PROJECT);
        let (mine, rest): (Edits, Edits) =
            std::mem::take(&mut q.edits).into_iter().partition(|e| rides(&e.0));
        if rest.is_empty() {
            q.since = None;
        }
        q.edits = rest;
        for t in changes.iter().filter_map(|c| q.made.get(&c.table)) {
            record.edits.push((t.id, fg_store::reconcile::CatalogEdit::Table(t.clone())));
            record.counters.push((Counter::Block(t.id).name(), CHUNK + 1));
        }
        (blocks.round().await?, mine)
    };
    let edited: Set = mine.iter().chain(&record.edits).map(|e| e.0).collect();
    let carried =
        |(t, e): (TableId, _)| (if t == fg_store::reconcile::PROJECT { carrier.unwrap_or(t) } else { t }, e);
    record.edits = mine.iter().cloned().chain(std::mem::take(&mut record.edits)).map(carried).collect();
    let record = Record { round, ..record };
    match fg_store::tables::stage(store, catalog, changes, record, bases).await {
        Ok(staged) => Ok((round, edited, mine, staged)),
        Err(e) => Err(unstage(blocks, mine, e).await),
    }
}

/// A staged round failed with `e`: its unrecorded edits go back to the log, for the next round.
pub(crate) async fn unstage(blocks: &Blocks, mine: Edits, e: fg_model::Error) -> fg_model::Error {
    let mut q = blocks.unrecorded.lock().await;
    q.since.get_or_insert_with(std::time::Instant::now);
    q.edits.splice(0..0, mine);
    e
}

#[cfg(test)]
#[path = "tests/pipeline.rs"]
mod tests;
