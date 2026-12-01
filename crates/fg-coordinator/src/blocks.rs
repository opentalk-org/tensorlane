//! Counters that are persisted before anything they hand out is granted: job and generation ids,
//! position blocks and file ids. A crash loses at most an unused reservation, so no value is ever
//! reused, and later runs get higher values (new `[block, i]` output sorts after old output).
//!
//! - Jobs, generations, rounds, blocks and file ids come from chunks reserved in the catalog, so
//!   most grants cost no catalog write; a miss refills every empty shared counter (`SHARED`) in the
//!   same transaction. Blocks count per table.
//! - File ids are one id space for fragments, cell runs and packs. Each generation gets id blocks
//!   of 16, doubling up to 1,024, refilled once half of the latest block is used, from chunks of
//!   `FILES` ids. Counters start at 1, so no id is 0 (Lance's to assign).

use fg_model::Result;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{Table, TableKind};
use fg_store::catalog::Catalog;
use std::collections::HashMap;
use std::ops::Range;
use tokio::sync::Mutex;

/// Values reserved per catalog write for jobs, generations, rounds and blocks, and file ids.
pub(crate) const CHUNK: u64 = 64;
pub(crate) const FILES: u64 = 4096;
/// The counters every submit and commit draws from: refilled together.
const SHARED: [Counter; 5] = [Counter::Job, Counter::Gen, Counter::Round, Counter::Files, Counter::Table];
/// The first and the largest id block of a generation.
pub const FIRST_IDS: u64 = 16;
pub const MAX_IDS: u64 = 1024;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Counter {
    Job,
    Gen,
    /// `[block, i]` position blocks of one table.
    Block(TableId),
    /// Commit rounds, for notices.
    Round,
    /// File ids.
    Files,
    /// Table ids.
    Table,
}

impl Counter {
    pub(crate) fn name(self) -> String {
        match self {
            Counter::Job => "jobs".into(),
            Counter::Gen => "gens".into(),
            Counter::Block(t) => fg_store::tables::block_counter(t),
            Counter::Round => "rounds".into(),
            Counter::Files => "files".into(),
            Counter::Table => "tables".into(),
        }
    }

    fn chunk(self) -> u64 {
        if self == Counter::Files { FILES } else { CHUNK }
    }
}

/// The file-id blocks granted to one generation, oldest first.
#[derive(Clone, Debug, Default)]
pub struct IdGrant {
    blocks: Vec<Range<u64>>,
}

impl IdGrant {
    /// Records a granted block.
    pub fn push(&mut self, ids: Range<u64>) {
        self.blocks.push(ids);
    }

    /// The latest block (empty before the first).
    pub fn latest(&self) -> Range<u64> {
        self.blocks.last().cloned().unwrap_or(0..0)
    }

    /// Whether `used`, the highest id the generation has published, is past half of its latest
    /// block, so the next ack carries a new block.
    pub fn refill_due(&self, used: FileId) -> bool {
        let b = self.latest();
        used.0 >= b.start + (b.end - b.start) / 2
    }

    /// Whether `id` was granted to this generation.
    pub fn holds(&self, id: FileId) -> bool {
        self.blocks.iter().any(|b| b.contains(&id.0))
    }

    /// The id after `id` in grant order: ids are used in grant order, block after block.
    pub fn after(&self, id: u64) -> Option<u64> {
        let i = self.blocks.iter().position(|b| b.contains(&id))?;
        match id + 1 < self.blocks[i].end {
            true => Some(id + 1),
            false => self.blocks.get(i + 1).map(|b| b.start),
        }
    }

    /// The first id granted.
    pub fn first(&self) -> Option<u64> {
        self.blocks.first().map(|b| b.start)
    }
}

/// The coordinator's counters over the catalog.
pub struct Blocks {
    catalog: Catalog,
    /// Reserved, not yet granted values per counter name; one entry per table at most.
    chunks: Mutex<HashMap<String, Range<u64>>>,
    pub(crate) unrecorded: Mutex<Unrecorded>,
}

impl Blocks {
    pub fn new(catalog: Catalog) -> Blocks {
        Blocks { catalog, chunks: Mutex::default(), unrecorded: Mutex::default() }
    }

    /// The next value of `counter`, from a reservation made durable before it is granted.
    pub async fn next(&self, counter: Counter) -> Result<u64> {
        Ok(self.take(counter, 1).await?.start)
    }

    /// `n` consecutive values of `counter`; a chunk too short for them is left unused.
    async fn take(&self, counter: Counter, n: u64) -> Result<Range<u64>> {
        Ok(self.take_all(&[(counter, n)]).await?.remove(0))
    }

    /// `n` consecutive values of each counter: the chunks short of them, and every empty shared
    /// counter's, are refilled in one transaction.
    pub(crate) async fn take_all(&self, wanted: &[(Counter, u64)]) -> Result<Vec<Range<u64>>> {
        let mut chunks = self.chunks.lock().await;
        let short = |(c, n): &(Counter, u64), chunks: &HashMap<String, Range<u64>>| {
            chunks.get(&c.name()).is_none_or(|r| r.end - r.start < *n)
        };
        let shared = SHARED.iter().filter(|c| !wanted.iter().any(|w| w.0 == **c)).map(|c| (*c, 1));
        let refill: Vec<(String, u64)> = wanted
            .iter()
            .copied()
            .chain(shared)
            .filter(|w| short(w, &chunks))
            .map(|(c, n)| (c.name(), c.chunk().max(n)))
            .collect();
        if refill.iter().any(|r| wanted.iter().any(|w| w.0.name() == r.0)) {
            let ranges = self.catalog.reserve_many(&refill).await?;
            chunks.extend(refill.into_iter().map(|r| r.0).zip(ranges));
        }
        let mut out = vec![];
        for (counter, n) in wanted {
            let chunk = chunks.get_mut(&counter.name()).expect("refilled");
            out.push(chunk.start..chunk.start + n);
            chunk.start += n;
        }
        Ok(out)
    }

    /// Table `name` of `kind`: one made now gets its first position chunk in the same transaction.
    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        Ok(self.tables(&[name], kind).await?[0])
    }

    /// `table` of each of `names`, the missing ones made in one transaction.
    pub async fn tables(&self, names: &[&str], kind: TableKind) -> Result<Vec<TableId>> {
        let made = self.catalog.tables_of(names, kind, CHUNK).await?;
        let mut chunks = self.chunks.lock().await;
        for (t, first) in &made {
            first.iter().for_each(|f| _ = chunks.insert(Counter::Block(*t).name(), f.clone()));
        }
        Ok(made.into_iter().map(|m| m.0).collect())
    }

    /// Table `name` of `kind`; a new one's row and first position chunk ride its first round
    /// (`stage_round`) or, an op output, its submit (`system_rows`): no transaction of its own.
    pub(crate) async fn defined(&self, name: &str, kind: TableKind) -> Result<TableId> {
        let mut q = self.unrecorded.lock().await;
        if let Some(t) = q.made.values().find(|r| r.name == name) {
            return Ok(t.id);
        }
        if self.catalog.table_id(name).await?.is_some() {
            return self.table(name, kind).await;
        }
        let (t, _) = self.make(name, kind).await?;
        q.made.insert(t.id, t.clone());
        Ok(t.id)
    }

    /// A new table's row, with an id and a first position chunk taken from chunks: its maker
    /// commits the row and `Counter::Block` raised past the chunk (the second value).
    async fn make(&self, name: &str, kind: TableKind) -> Result<(Table, (String, u64))> {
        let id = TableId(self.next(Counter::Table).await?);
        self.chunks.lock().await.insert(Counter::Block(id).name(), 1..CHUNK + 1);
        let (name, defined, index_cols) = (name.into(), crate::jobs::now(), "[]".into());
        let row = Table { id, name, kind, defined, project_id: 1, index_cols, ..Default::default() };
        Ok((row, (Counter::Block(id).name(), CHUNK + 1)))
    }

    /// The rows of the op output tables not made yet, to ride a submit's transaction, and (not
    /// logged) the system tables' and every counter, applied with it (`defer_with`): a table's first
    /// manifest carries its row, and one never written is not logged (contracts.md §8.16).
    pub(crate) async fn system_rows(&self) -> Result<(Edits, Record)> {
        let (mut edits, mut unlogged) = (vec![], Record::default());
        let mut q = self.unrecorded.lock().await;
        let ops: Vec<TableId> = q.made.iter().filter(|r| r.1.kind == TableKind::Op).map(|r| *r.0).collect();
        for (t, row) in ops.into_iter().filter_map(|t| q.made.remove_entry(&t)) {
            (
                edits.push((t, fg_store::reconcile::CatalogEdit::Table(row))),
                unlogged.counters.push((Counter::Block(t).name(), CHUNK + 1)),
            );
        }
        drop(q);
        for name in [fg_store::system::ERRORS, fg_store::system::CALLS, fg_store::system::LOGS] {
            if self.catalog.table_id(name).await?.is_none() {
                let (row, counter) = self.make(name, TableKind::System).await?;
                unlogged.edits.push((row.id, fg_store::reconcile::CatalogEdit::Table(row)));
                unlogged.counters.push(counter);
            }
        }
        Ok((edits, unlogged))
    }

    pub async fn job(&self) -> Result<JobId> {
        Ok(JobId(self.next(Counter::Job).await?))
    }

    /// The next commit round: every commit, a round of parts or an edit, has its own.
    pub async fn round(&self) -> Result<u64> {
        self.next(Counter::Round).await
    }

    pub async fn generation(&self) -> Result<GenId> {
        Ok(GenId(self.next(Counter::Gen).await?))
    }

    /// A position block of table `t`; positions are `i64`.
    pub async fn block(&self, t: TableId) -> Result<i64> {
        let b = self.next(Counter::Block(t)).await?;
        Ok(i64::try_from(b).expect("blocks stay below i64::MAX"))
    }

    /// The next id block of a generation, recorded in `grant`.
    pub async fn ids(&self, grant: &mut IdGrant) -> Result<Range<u64>> {
        // The next block's size: 16, doubling up to 1,024.
        let last = grant.blocks.last().map_or(FIRST_IDS / 2, |b| b.end - b.start);
        let ids = self.files((last * 2).min(MAX_IDS)).await?;
        grant.push(ids.clone());
        Ok(ids)
    }

    /// `n` file ids for the coordinator's own writes (edits).
    pub async fn files(&self, n: u64) -> Result<Range<u64>> {
        self.take(Counter::Files, n).await
    }
}

impl crate::Shared {
    /// `lease` under a new gen: its first ids, a block of its table and the system blocks; returns
    /// the gen's id grant.
    pub(crate) async fn regen(&self, lease: &mut fg_model::wire::Lease) -> Result<IdGrant> {
        let mut ids = IdGrant::default();
        (lease.generation, lease.ids) = (self.blocks.generation().await?, self.blocks.ids(&mut ids).await?);
        // A rows rank group's lease keeps a block per rank (`groups::world`).
        let n = crate::groups::world(lease);
        let b = self.blocks.take(Counter::Block(lease.table), n as u64).await?;
        let block = i64::try_from(b.start).expect("blocks stay below i64::MAX");
        (lease.blocks, lease.system) = (block..block + n as i64, self.system_blocks().await?);
        Ok(ids)
    }

    /// `fg.errors`, `fg.calls` and `fg.logs`, each with a fresh block, for a gen's records (`Lease::system`).
    pub(crate) async fn system_blocks(&self) -> Result<Vec<(String, TableId, i64)>> {
        let names = [fg_store::system::ERRORS, fg_store::system::CALLS, fg_store::system::LOGS];
        let tables: Vec<_> =
            names.into_iter().zip(self.blocks.tables(&names, TableKind::System).await?).collect();
        let wanted: Vec<(Counter, u64)> = tables.iter().map(|t| (Counter::Block(t.1), 1)).collect();
        let blocks = self.blocks.take_all(&wanted).await?;
        Ok(tables.into_iter().zip(blocks).map(|((n, t), b)| (n.to_owned(), t, b.start as i64)).collect())
    }
}

pub(crate) type Edits = Vec<(TableId, fg_store::reconcile::CatalogEdit)>;
pub(crate) type Set = std::collections::BTreeSet<TableId>;
use fg_store::catalog::RoundRecord as Record;

/// Catalog edits applied but not in the store yet, oldest first, and since when.
#[derive(Default)]
pub(crate) struct Unrecorded {
    pub(crate) since: Option<std::time::Instant>,
    pub(crate) edits: Edits,
    /// Tables `Blocks::defined` made, with no catalog row before their first round.
    pub(crate) made: std::collections::BTreeMap<TableId, Table>,
}

/// Unrecorded edits held at most, and for at most: past either, the edit log records them.
const UNRECORDED: usize = 256;
pub(crate) const UNRECORDED_FOR: std::time::Duration = std::time::Duration::from_secs(1);
const UNRECORDED_MAX: std::time::Duration = std::time::Duration::from_secs(2);

/// Commits catalog-only `edits` (an admin call) and returns once the store holds them: those of
/// a table with data in a metadata-only version's manifest, the rest in the edit log.
pub(crate) async fn edit(s: &crate::Shared, edits: Edits) -> Result<()> {
    let mut headed = std::collections::BTreeSet::new();
    for t in edits.iter().map(|e| e.0).collect::<std::collections::BTreeSet<_>>() {
        if t != fg_store::reconcile::PROJECT && s.catalog.head_row(t).await?.is_some() {
            headed.insert(t);
        }
    }
    let (versioned, logged): (Edits, Edits) = edits.into_iter().partition(|e| headed.contains(&e.0));
    if !logged.is_empty() {
        flush_with(s, logged).await?;
    }
    if versioned.is_empty() {
        return Ok(());
    }
    let _lock = s.locks.lock(headed.iter().copied()).await;
    let record = Record { edits: versioned, ..Default::default() };
    crate::pipeline::commit_tables(s, &[], record, &headed).await.map(drop)
}

/// Applies `edits` (a submit's rows and recipes) to the catalog now, with no store request:
/// the next round records them in its manifests, else the edit log within `UNRECORDED_FOR`.
pub(crate) async fn defer(s: &crate::Shared, edits: Edits) -> Result<()> {
    defer_with(s, edits, Record::default()).await
}

/// `defer`, applying `unlogged` (counters, rows of tables made with the edits) in the same transaction.
pub(crate) async fn defer_with(s: &crate::Shared, edits: Edits, unlogged: Record) -> Result<()> {
    queue(s, edits, unlogged, Some(std::time::Instant::now())).await
}

/// `defer` with no deadline, for a job that ran nothing (requests.md `run.warm`: no PUT): the next
/// round, log flush or snapshot records its rows, which the catalog holds meanwhile.
pub(crate) async fn hold(s: &crate::Shared, edits: Edits) -> Result<()> {
    queue(s, edits, Record::default(), None).await
}

async fn queue(
    s: &crate::Shared,
    edits: Edits,
    mut applied: Record,
    due: Option<std::time::Instant>,
) -> Result<()> {
    let full = {
        let mut q = s.blocks.unrecorded.lock().await; // applied and queued in one order
        applied.edits.extend(edits.iter().cloned());
        s.catalog.commit(&applied).await?;
        q.since = q.since.or(due);
        q.edits.extend(edits);
        q.edits.len() > UNRECORDED
    };
    if full { flush(s).await } else { Ok(()) }
}

/// Makes table `t` now if `Blocks::defined` made it and no round carried it (a define of no rows).
pub(crate) async fn make(s: &crate::Shared, t: TableId) -> Result<()> {
    let Some(row) = s.blocks.unrecorded.lock().await.made.remove(&t) else { return Ok(()) };
    let counters = Record { counters: vec![(Counter::Block(t).name(), CHUNK + 1)], ..Default::default() };
    defer_with(s, vec![(t, fg_store::reconcile::CatalogEdit::Table(row))], counters).await
}

/// Records every unrecorded edit as the next round of the edit log (one PUT).
pub(crate) async fn flush(s: &crate::Shared) -> Result<()> {
    flush_with(s, vec![]).await
}

/// Records the unrecorded edits and then `edits` as the next round of the edit log (one PUT),
/// then applies `edits` and the catalog's high-water in one transaction.
async fn flush_with(s: &crate::Shared, edits: Edits) -> Result<()> {
    let mut q = s.blocks.unrecorded.lock().await;
    if q.edits.is_empty() && edits.is_empty() {
        return Ok(());
    }
    let round = s.blocks.round().await?;
    let all = [&q.edits[..], &edits[..]].concat();
    fg_store::snapshot::log(&s.store, round, &all).await?;
    let record = Record { edits, logged: Some(round), ..Default::default() };
    s.catalog.commit(&record).await?;
    q.edits.clear();
    q.since = None;
    Ok(())
}

/// How long catalog rows wait for a round to carry them: `UNRECORDED_FOR`, or one commit interval
/// more (at most `UNRECORDED_MAX` in all) while leases run or parts wait for a round.
pub(crate) fn unrecorded_wait(s: &crate::Shared) -> std::time::Duration {
    let leased = !s.fleet.lock().unwrap().leases.is_empty();
    let due = leased || s.intake.lock().unwrap().streams().next().is_some();
    if due { (UNRECORDED_FOR + s.config.commit_interval).min(UNRECORDED_MAX) } else { UNRECORDED_FOR }
}

/// Flushes edits unrecorded for `unrecorded_wait`.
pub(crate) async fn flush_old(s: &crate::Shared) -> Result<()> {
    let wait = unrecorded_wait(s);
    let old = s.blocks.unrecorded.lock().await.since.is_some_and(|t| t.elapsed() >= wait);
    if old { flush(s).await } else { Ok(()) }
}

#[cfg(test)]
#[path = "tests/blocks.rs"]
mod tests;
