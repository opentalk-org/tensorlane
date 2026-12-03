//! Round pipelining: overlapping manifest PUTs per table under ordered commit tickets (`DEPTH`).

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

const DEPTH: usize = 2;

#[derive(Default)]
struct Link {
    base: Option<(u64, fg_store::tables::Base)>,
    sides: Vec<(JobId, Vec<(Key, At)>)>,
    gone: BTreeSet<RowAddr>,
    schemas: Vec<arrow_schema::Schema>,
    issued: u64,
    finished: BTreeSet<u64>,
    through: watch::Sender<u64>,
    failed: Option<u64>,
    closed: bool,
    _lock: Option<OwnedMutexGuard<()>>,
}

#[derive(Default)]
pub struct Links(Mutex<BTreeMap<TableId, Link>>);

#[derive(Default)]
pub struct Tickets(Vec<(TableId, u64)>);

impl Tickets {
    pub fn has(&self, t: TableId) -> bool {
        self.0.iter().any(|x| x.0 == t)
    }
}

impl Links {
    /// Tables in flight a new round may pipeline onto (staged, open, under `DEPTH`, no waiting edit).
    pub fn open(&self, locks: &Locks) -> BTreeSet<TableId> {
        let links = self.0.lock().unwrap();
        let open = |(t, l): (&TableId, &Link)| {
            let staged =
                l.base.as_ref().is_some_and(|b| (b.0 + 1..l.issued).all(|i| l.finished.contains(&i)));
            let room = (l.issued as usize - l.finished.len()) < DEPTH;
            (staged && room && l.failed.is_none() && !l.closed && locks.holders(*t) <= 2).then_some(*t)
        };
        links.iter().filter_map(open).collect()
    }

    pub fn reserve(&self, tables: &BTreeSet<TableId>) -> Tickets {
        let mut links = self.0.lock().unwrap();
        let ticket = |t: &TableId| links.get_mut(t).map(|l| (l.issued += 1, (*t, l.issued - 1)).1);
        Tickets(tables.iter().filter_map(ticket).collect())
    }

    pub fn context(&self, tickets: &Tickets, hits: &mut Hits, stored: &mut Stored) -> Bases {
        let (links, mut bases) = (self.0.lock().unwrap(), Bases::new());
        for (t, l) in tickets.0.iter().filter_map(|(t, _)| Some((*t, links.get(t)?))) {
            let gone = |(_, (_, r)): &(Key, At)| l.gone.contains(&RowAddr::new(r.file, r.row));
            let sides = hits.entry(t).or_default();
            sides.iter_mut().for_each(|(_, ids)| ids.retain(|x| !gone(x)));
            let row = |(k, (p, r)): &(Key, At)| (*k, p.clone(), r.file, r.row);
            let probed: BTreeSet<_> = sides.iter().flat_map(|(_, ids)| ids.iter().map(row)).collect();
            for (job, ids) in &l.sides {
                let ids: Vec<_> =
                    ids.iter().filter(|x| !probed.contains(&row(x)) && !gone(x)).cloned().collect();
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

    pub fn staged(&self, staged: Staged<'_>, tickets: &Tickets, guards: &mut Guards) {
        let mut links = self.0.lock().unwrap();
        let next: Vec<_> = staged
            .next
            .into_iter()
            .filter(|(t, _)| guards.contains_key(t) || links.contains_key(t))
            .collect();
        for (t, base) in next {
            let link = links.entry(t).or_insert_with(|| Link {
                issued: 1,
                _lock: guards.remove(&t),
                ..Default::default()
            });
            let parts: Vec<_> = staged
                .kept
                .iter()
                .filter(|(id, _)| id.1 == t)
                .flat_map(|(id, ps)| ps.iter().map(move |p| (id, p)))
                .collect();
            link.sides = parts.iter().map(|(id, p)| ((staged.job)(id), p.ids.clone())).collect();
            let voids = parts
                .iter()
                .flat_map(|(_, p)| &p.part.voids)
                .flat_map(|(f, rows)| rows.iter().map(|r| RowAddr::new(*f, *r)));
            link.gone = staged.deletes.get(&t).into_iter().flatten().copied().chain(voids).collect();
            let files = staged.changes.iter().filter(|c| c.table == t).flat_map(|c| &c.files);
            link.schemas = files.map(|f| f.schema.as_ref().clone()).collect();
            link.closed |= !staged.open;
            link.base = Some((tickets.0.iter().find(|x| x.0 == t).map_or(0, |x| x.1), base));
        }
    }

    pub fn started(&self, tickets: &mut Tickets, tables: impl IntoIterator<Item = TableId>) {
        let links = self.0.lock().unwrap();
        for t in tables {
            if !tickets.has(t) && links.contains_key(&t) {
                tickets.0.push((t, 0));
            }
        }
    }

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

    pub fn finish(&self, tickets: Tickets, ok: bool) {
        let mut links = self.0.lock().unwrap();
        for (t, k) in tickets.0 {
            let Some(l) = links.get_mut(&t) else { continue };
            l.failed = l.failed.into_iter().chain((!ok).then_some(k)).min();
            l.finished.insert(k);
            l.through.send_replace((0..).find(|i| !l.finished.contains(i)).unwrap_or(0));
            if l.finished.len() as u64 == l.issued {
                links.remove(&t);
            }
        }
    }
}

pub struct Staged<'a> {
    pub next: Bases,
    pub kept: &'a [(crate::intake::StreamId, Vec<Pending>)],
    pub job: &'a dyn Fn(&crate::intake::StreamId) -> JobId,
    pub deletes: &'a BTreeMap<TableId, Vec<RowAddr>>,
    pub changes: &'a [Change],
    pub open: bool,
}

pub(crate) async fn commit<'a>(
    s: &Shared,
    (changes, record, tables): (&[Change], Record, &Set),
    staged: impl FnOnce(Bases) -> Staged<'a>,
    (tickets, bases): (&mut Tickets, &Bases),
    guards: &mut Guards,
) -> Result<u64> {
    let (workers, shown) = crate::metrics::changed_workers(s, |_| true);
    let (round, edited, mine, mut stage) =
        stage_round(&s.store, &s.catalog, &s.blocks, changes, Record { workers, ..record }, tables, bases)
            .await?;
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
            edited.into_iter().for_each(|t| s.facts.forget(t));
            crate::metrics::shown(s, shown);
            Ok(round)
        }
        Err(e) => Err(unstage(&s.blocks, mine, e).await),
    }
}

#[derive(Default)]
pub struct Flight {
    pub tables: BTreeMap<TableId, usize>,
    pub files: BTreeSet<fg_model::ids::FileId>,
    pub open: BTreeSet<TableId>,
}

#[derive(Default)]
pub struct Locks(Mutex<std::collections::HashMap<TableId, std::sync::Arc<tokio::sync::Mutex<()>>>>);

impl Locks {
    pub async fn lock(&self, tables: impl IntoIterator<Item = TableId>) -> Vec<OwnedMutexGuard<()>> {
        let mut guards = vec![];
        for t in tables.into_iter().collect::<BTreeSet<_>>() {
            let lock = self.0.lock().unwrap().entry(t).or_default().clone();
            guards.push(lock.lock_owned().await);
        }
        guards
    }

    pub fn holders(&self, t: TableId) -> usize {
        self.0.lock().unwrap().get(&t).map_or(0, std::sync::Arc::strong_count)
    }
}

pub(crate) type Chain<'a> = (&'a mut Tickets, &'a Bases, &'a mut Guards, bool);
pub(crate) type Guards = BTreeMap<TableId, OwnedMutexGuard<()>>;

pub(crate) async fn commit_tables(
    s: &Shared,
    changes: &[Change],
    record: Record,
    tables: &Set,
) -> Result<u64> {
    let (round, edited) = commit_round(&s.store, &s.catalog, &s.blocks, changes, record, tables).await?;
    edited.into_iter().for_each(|t| s.facts.forget(t));
    Ok(round)
}

pub(crate) async fn commit_round(
    store: &fg_store::objstore::Store,
    catalog: &Catalog,
    blocks: &Blocks,
    changes: &[Change],
    record: Record,
    tables: &Set,
) -> Result<(u64, Set)> {
    let (round, edited, mine, mut staged) =
        stage_round(store, catalog, blocks, changes, record, tables, &Bases::new()).await?;
    let done = async {
        futures::try_join!(staged.land(store), fg_store::objstore::landed())?;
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

pub(crate) async fn stage_round(
    store: &fg_store::objstore::Store,
    catalog: &Catalog,
    blocks: &Blocks,
    changes: &[Change],
    mut record: Record,
    tables: &Set,
    bases: &Bases,
) -> Result<(u64, Set, Edits, fg_store::tables::Staged)> {
    let carrier = changes.first().map(|c| c.table);
    let (round, mine) = {
        let mut q = blocks.unrecorded.lock().await;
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
    match fg_store::tables::stage(store, catalog, changes, Record { round, ..record }, bases).await {
        Ok(staged) => Ok((round, edited, mine, staged)),
        Err(e) => Err(unstage(blocks, mine, e).await),
    }
}

pub(crate) async fn unstage(blocks: &Blocks, mine: Edits, e: Error) -> Error {
    let mut q = blocks.unrecorded.lock().await;
    q.since.get_or_insert_with(std::time::Instant::now);
    q.edits.splice(0..0, mine);
    e
}

#[cfg(test)]
#[path = "tests/pipeline.rs"]
mod tests;
