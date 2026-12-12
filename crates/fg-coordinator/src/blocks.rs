//! Persisted monotonic counters (jobs, gens, position blocks, rounds, file/table ids) and deferred catalog edits.

use crate::{
    catalog::{Catalog, RoundRecord as Record},
    catalog_put::{CatalogEdit, PROJECT},
    tables::{CALLS, ERRORS, LOGS},
};
use fg_model::{
    Result,
    ids::{FileId, GenId, JobId, TableId},
    record::{Table, TableKind},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Range,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, OnceCell};

pub(crate) const CHUNK: u64 = 1024;
pub(crate) const FILES: u64 = 4096;
const SHARED: [Counter; 5] = [Counter::Job, Counter::Gen, Counter::Round, Counter::Files, Counter::Table];
pub const FIRST_IDS: u64 = 16;
pub const MAX_IDS: u64 = 1024;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Counter {
    Job,
    Gen,
    Block(TableId),
    Round,
    Files,
    Table,
}

impl Counter {
    pub(crate) fn name(self) -> String {
        match self {
            Counter::Job => "jobs".into(),
            Counter::Gen => "gens".into(),
            Counter::Block(t) => crate::tables::block_counter(t),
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
    pub fn push(&mut self, ids: Range<u64>) {
        self.blocks.push(ids);
    }

    pub fn latest(&self) -> Range<u64> {
        self.blocks.last().cloned().unwrap_or(0..0)
    }

    pub fn refill_due(&self, used: FileId) -> bool {
        let b = self.latest();
        used.0 >= b.start + (b.end - b.start) / 2
    }

    pub fn holds(&self, id: FileId) -> bool {
        self.blocks.iter().any(|b| b.contains(&id.0))
    }

    pub fn after(&self, id: u64) -> Option<u64> {
        let i = self.blocks.iter().position(|b| b.contains(&id))?;
        if id + 1 < self.blocks[i].end { Some(id + 1) } else { self.blocks.get(i + 1).map(|b| b.start) }
    }

    pub fn first(&self) -> Option<u64> {
        self.blocks.first().map(|b| b.start)
    }
}

/// The coordinator's counters over the catalog.
pub struct Blocks {
    catalog: Catalog,
    chunks: Mutex<HashMap<String, Range<u64>>>,
    pub(crate) unrecorded: Mutex<Unrecorded>,
    system: OnceCell<[TableId; 3]>,
}

impl Blocks {
    pub fn new(catalog: Catalog) -> Blocks {
        Blocks { catalog, chunks: Mutex::default(), unrecorded: Mutex::default(), system: OnceCell::new() }
    }

    pub async fn next(&self, counter: Counter) -> Result<u64> {
        Ok(self.take(counter, 1).await?.start)
    }

    async fn take(&self, counter: Counter, n: u64) -> Result<Range<u64>> {
        Ok(self.take_all(&[(counter, n)]).await?.remove(0))
    }

    /// `n` consecutive values of each counter; short chunks and empty shared ones refill in one tx.
    pub(crate) async fn take_all(&self, wanted: &[(Counter, u64)]) -> Result<Vec<Range<u64>>> {
        let mut chunks = self.chunks.lock().await;
        let short = |(c, n): &(Counter, u64), cs: &HashMap<String, Range<u64>>| {
            cs.get(&c.name()).is_none_or(|r| r.end - r.start < *n)
        };
        let shared = SHARED.iter().filter(|c| !wanted.iter().any(|w| w.0 == **c)).map(|c| (*c, 1));
        let refill: Vec<_> = wanted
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

    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        Ok(self.tables(&[name], kind).await?[0])
    }

    pub async fn tables(&self, names: &[&str], kind: TableKind) -> Result<Vec<TableId>> {
        let made = self.catalog.tables_of(names, kind, CHUNK).await?;
        let mut chunks = self.chunks.lock().await;
        for (t, first) in &made {
            first.iter().for_each(|f| _ = chunks.insert(Counter::Block(*t).name(), f.clone()));
        }
        Ok(made.into_iter().map(|m| m.0).collect())
    }

    /// Table `name` of `kind`; a new one's row rides its first round or submit (`system_rows`).
    pub(crate) async fn defined(&self, name: &str, kind: TableKind) -> Result<TableId> {
        let mut q = self.unrecorded.lock().await;
        if let Some(t) = q.made.values().find(|r| r.name == name) {
            return Ok(t.id);
        }
        if self.catalog.table_id(name).await?.is_some() {
            return self.table(name, kind).await;
        }
        let (t, _) = self.make(name, kind).await?;
        self.catalog.mem.write().unwrap().source_names.insert(t.id, t.name.clone());
        q.made.insert(t.id, t.clone());
        Ok(t.id)
    }

    async fn make(&self, name: &str, kind: TableKind) -> Result<(Table, (String, u64))> {
        let id = TableId(self.next(Counter::Table).await?);
        self.chunks.lock().await.insert(Counter::Block(id).name(), 1..CHUNK + 1);
        let row = Table {
            id,
            name: name.into(),
            kind,
            defined: crate::jobs::now(),
            project_id: 1,
            index_cols: "[]".into(),
            ..Default::default()
        };
        Ok((row, (Counter::Block(id).name(), CHUNK + 1)))
    }

    /// Op output tables not made yet, and unlogged system tables/counters to ride a submit tx.
    pub(crate) async fn system_rows(&self) -> Result<(Edits, Record)> {
        let (mut edits, mut unlogged) = (vec![], Record::default());
        {
            let mut q = self.unrecorded.lock().await;
            let ops: Vec<_> = q.made.iter().filter(|r| r.1.kind == TableKind::Op).map(|r| *r.0).collect();
            for (t, row) in ops.into_iter().filter_map(|t| q.made.remove_entry(&t)) {
                edits.push((t, CatalogEdit::Table(row)));
                unlogged.counters.push((Counter::Block(t).name(), CHUNK + 1));
            }
        }
        if self.system.get().is_none() {
            let mut ids = [TableId(0); 3];
            for (slot, name) in ids.iter_mut().zip([ERRORS, CALLS, LOGS]) {
                if let Some(id) = self.catalog.table_id(name).await? {
                    *slot = id;
                } else {
                    let (row, counter) = self.make(name, TableKind::System).await?;
                    *slot = row.id;
                    unlogged.edits.push((row.id, CatalogEdit::Table(row)));
                    unlogged.counters.push(counter);
                }
            }
            if unlogged.edits.is_empty() {
                let _ = self.system.set(ids);
            }
        }
        Ok((edits, unlogged))
    }

    pub async fn job(&self) -> Result<JobId> {
        Ok(JobId(self.next(Counter::Job).await?))
    }

    pub async fn round(&self) -> Result<u64> {
        self.next(Counter::Round).await
    }

    pub async fn generation(&self) -> Result<GenId> {
        Ok(GenId(self.next(Counter::Gen).await?))
    }

    pub async fn block(&self, t: TableId) -> Result<i64> {
        Ok(i64::try_from(self.next(Counter::Block(t)).await?).expect("blocks stay below i64::MAX"))
    }

    pub async fn ids(&self, grant: &mut IdGrant) -> Result<Range<u64>> {
        let last = grant.blocks.last().map_or(FIRST_IDS / 2, |b| b.end - b.start);
        let ids = self.files((last * 2).min(MAX_IDS)).await?;
        grant.push(ids.clone());
        Ok(ids)
    }

    pub async fn files(&self, n: u64) -> Result<Range<u64>> {
        self.take(Counter::Files, n).await
    }
}

impl crate::Shared {
    /// `lease` under a new gen: its first ids, a block of its table and the system blocks.
    pub(crate) async fn regen(&self, lease: &mut fg_model::wire::Lease) -> Result<IdGrant> {
        let mut ids = IdGrant::default();
        (lease.generation, lease.ids) = (self.blocks.generation().await?, self.blocks.ids(&mut ids).await?);
        let n = crate::groups::world(lease);
        let b = self.blocks.take(Counter::Block(lease.table), n as u64).await?;
        let block = i64::try_from(b.start).expect("blocks stay below i64::MAX");
        (lease.blocks, lease.system) = (block..block + n as i64, self.system_blocks().await?);
        Ok(ids)
    }

    /// `fg.errors`, `fg.calls` and `fg.logs`, each with a fresh block, for a gen's records.
    pub(crate) async fn system_blocks(&self) -> Result<Vec<(String, TableId, i64)>> {
        let names = [ERRORS, CALLS, LOGS];
        let ids = match self.blocks.system.get() {
            Some(ids) => ids.to_vec(),
            None => {
                let made = self.blocks.tables(&names, TableKind::System).await?;
                if let Ok(arr) = <[TableId; 3]>::try_from(made.clone()) {
                    let _ = self.blocks.system.set(arr);
                }
                made
            }
        };
        let tables: Vec<_> = names.into_iter().zip(ids).collect();
        let wanted: Vec<_> = tables.iter().map(|t| (Counter::Block(t.1), 1)).collect();
        let blocks = self.blocks.take_all(&wanted).await?;
        Ok(tables.into_iter().zip(blocks).map(|((n, t), b)| (n.to_owned(), t, b.start as i64)).collect())
    }
}

pub(crate) type Edits = Vec<(TableId, CatalogEdit)>;
pub(crate) type Set = BTreeSet<TableId>;

#[derive(Default)]
pub(crate) struct Unrecorded {
    pub(crate) since: Option<Instant>,
    pub(crate) edits: Edits,
    pub(crate) made: BTreeMap<TableId, Table>,
}

const UNRECORDED: usize = 1024;
pub(crate) const UNRECORDED_FOR: Duration = Duration::from_secs(1);
const UNRECORDED_MAX: Duration = Duration::from_secs(2);

/// Commits catalog-only `edits` and returns once the store holds them.
pub(crate) async fn edit(s: &crate::Shared, edits: Edits) -> Result<()> {
    let mut headed = BTreeSet::new();
    for t in edits.iter().map(|e| e.0).collect::<BTreeSet<_>>() {
        if t != PROJECT && s.catalog.head_row(t).await?.is_some() {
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

pub(crate) async fn defer(s: &crate::Shared, edits: Edits) -> Result<()> {
    defer_with(s, edits, Record::default()).await
}

pub(crate) async fn defer_with(s: &crate::Shared, edits: Edits, unlogged: Record) -> Result<()> {
    queue(s, edits, unlogged, Some(Instant::now())).await
}

pub(crate) async fn hold(s: &crate::Shared, edits: Edits) -> Result<()> {
    queue(s, edits, Record::default(), None).await
}

async fn queue(s: &crate::Shared, edits: Edits, mut applied: Record, due: Option<Instant>) -> Result<()> {
    let full = {
        let mut q = s.blocks.unrecorded.lock().await;
        applied.edits.extend(edits.iter().cloned());
        s.catalog.commit(&applied).await?;
        q.since = q.since.or(due);
        q.edits.extend(edits);
        q.edits.len() > UNRECORDED
    };
    if full { flush(s).await } else { Ok(()) }
}

pub(crate) async fn make(s: &crate::Shared, t: TableId) -> Result<()> {
    let Some(row) = s.blocks.unrecorded.lock().await.made.remove(&t) else { return Ok(()) };
    let counters = Record { counters: vec![(Counter::Block(t).name(), CHUNK + 1)], ..Default::default() };
    defer_with(s, vec![(t, CatalogEdit::Table(row))], counters).await
}

pub(crate) async fn flush(s: &crate::Shared) -> Result<()> {
    flush_with(s, vec![]).await
}

async fn flush_with(s: &crate::Shared, edits: Edits) -> Result<()> {
    let mut q = s.blocks.unrecorded.lock().await;
    if q.edits.is_empty() && edits.is_empty() {
        return Ok(());
    }
    let round = s.blocks.round().await?;
    let all = [&q.edits[..], &edits[..]].concat();
    crate::gc::snapshot::log(&s.store, round, &all).await?;
    s.catalog.commit(&Record { edits, logged: Some(round), ..Default::default() }).await?;
    q.edits.clear();
    q.since = None;
    Ok(())
}

pub(crate) fn unrecorded_wait(s: &crate::Shared) -> Duration {
    let due =
        !s.fleet.lock().unwrap().leases.is_empty() || s.intake.lock().unwrap().streams().next().is_some();
    if due { (UNRECORDED_FOR + s.config.commit_interval).min(UNRECORDED_MAX) } else { UNRECORDED_FOR }
}

pub(crate) async fn flush_old(s: &crate::Shared) -> Result<()> {
    let wait = unrecorded_wait(s);
    if s.blocks.unrecorded.lock().await.since.is_some_and(|t| t.elapsed() >= wait) {
        flush(s).await
    } else {
        Ok(())
    }
}

pub(crate) async fn register_ref_schemas(
    ctx: &lance::deps::datafusion::prelude::SessionContext,
    store: &fg_store::objstore::Store,
    catalog: &Catalog,
    want: Option<&std::collections::BTreeSet<String>>,
) -> Result<()> {
    use lance::deps::datafusion as df;
    let refs = catalog.ve().list_refs(None).await?;
    let Some(cat_p) = (!refs.is_empty()).then(|| ctx.catalog("datafusion")).flatten() else { return Ok(()) };
    let tables = catalog.tables().await?;
    for r in refs {
        let short = r
            .name
            .strip_prefix("refs/heads/")
            .or_else(|| r.name.strip_prefix("refs/tags/"))
            .unwrap_or(&r.name);
        let (pfx, low) = (format!("{short}."), format!("{}.", short.to_ascii_lowercase()));
        if want.is_some_and(|w| {
            !w.iter().any(|n| n.starts_with(&pfx) || n.to_ascii_lowercase().starts_with(&low))
        }) {
            continue;
        }
        if cat_p.schema(short).is_none() {
            let _ =
                cat_p.register_schema(short, std::sync::Arc::new(df::catalog::MemorySchemaProvider::new()));
        }
        let job_id = r.run_id.parse::<fg_model::ids::JobId>().ok();
        for t in tables.iter().filter(|t| t.kind != TableKind::System) {
            if let Some((v, pin)) = crate::sys_tbl::ref_table_pins(catalog, t.id, job_id).await?
                && let Ok(p) = crate::sql_tbl::table_provider(store, catalog, t.id, v, &pin).await
            {
                let reg = |n: &str, prov| {
                    let _ = ctx.register_table(df::common::TableReference::partial(short, n), prov);
                };
                reg(t.name.as_str(), p.clone());
                if let Some((_, leaf)) = t.name.rsplit_once('.') {
                    reg(leaf, p);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/blocks.rs"]
mod tests;
