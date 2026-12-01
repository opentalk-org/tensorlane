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
use fg_store::catalog::Catalog;
use futures::future::{BoxFuture, Shared};
use std::collections::HashMap;
use std::ops::Range;
use tokio::sync::Mutex;

/// Values reserved per catalog write for jobs, generations, rounds and blocks, and file ids.
const CHUNK: u64 = 64;
pub(crate) const FILES: u64 = 4096;
/// The counters every submit and commit draws from: refilled together.
const SHARED: [Counter; 4] = [Counter::Job, Counter::Gen, Counter::Round, Counter::Files];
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
}

impl Counter {
    fn name(self) -> String {
        match self {
            Counter::Job => "jobs".into(),
            Counter::Gen => "gens".into(),
            Counter::Block(t) => format!("blocks/{}", t.0),
            Counter::Round => "rounds".into(),
            Counter::Files => "files".into(),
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
    /// The size of the next block: 16, doubling up to 1,024.
    pub fn next_size(&self) -> u64 {
        let last = self.blocks.last().map_or(FIRST_IDS / 2, |b| b.end - b.start);
        (last * 2).min(MAX_IDS)
    }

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
    /// Pack uploads in flight (`Shared::put_bundle`): no commit starts before they land.
    uploads: std::sync::Mutex<Vec<Upload>>,
}

pub(crate) type Upload = Shared<BoxFuture<'static, std::result::Result<(), String>>>;

impl Blocks {
    pub fn new(catalog: Catalog) -> Blocks {
        Blocks { catalog, chunks: Mutex::default(), uploads: Default::default() }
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

    pub async fn job(&self) -> Result<JobId> {
        Ok(JobId(self.next(Counter::Job).await?))
    }

    /// The next commit round: every commit, a round of parts or an edit, has its own.
    pub async fn round(&self) -> Result<u64> {
        self.next(Counter::Round).await
    }

    /// Waits for the pack uploads in flight, so no commit names a pack before it lands (O-R9).
    pub(crate) async fn landed(&self) -> Result<()> {
        let uploads = self.uploads.lock().unwrap().clone();
        let failed = futures::future::join_all(uploads).await.into_iter().find_map(|r| r.err());
        self.uploads.lock().unwrap().retain(|u| u.peek().is_none());
        failed.map_or(Ok(()), |e| Err(fg_model::Error::Transient(e)))
    }

    pub(crate) fn uploading(&self, upload: Upload) {
        self.uploads.lock().unwrap().push(upload);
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
        let ids = self.files(grant.next_size()).await?;
        grant.push(ids.clone());
        Ok(ids)
    }

    /// `n` file ids for the coordinator's own writes (edits).
    pub async fn files(&self, n: u64) -> Result<Range<u64>> {
        self.take(Counter::Files, n).await
    }
}

/// Records writer `source` of `table` (its name is its source's) at its rank, fixed per
/// name; the table is created on first use. Literal rows never take a writer.
pub(crate) async fn define_writer(
    catalog: &fg_store::catalog::Catalog,
    table: &str,
    source: String,
    column: Option<String>,
) -> Result<()> {
    if source == table {
        return Err(fg_model::Error::Invalid(format!("table {table} copies itself through its writers")));
    }
    let t = match catalog.tables().await?.into_iter().find(|x| x.name == table) {
        Some(x) if x.kind == fg_model::record::TableKind::Editable && catalog.head(x.id).await?.is_some() => {
            return Err(fg_model::Error::Invalid(format!(
                "table {table} holds literal rows; it takes no writer"
            )));
        }
        Some(x) => x.id,
        None => catalog.table(table, fg_model::record::TableKind::Op).await?,
    };
    let rank = catalog.rank(t, &source).await?;
    let (name, defined) = (source.clone(), crate::jobs::now());
    let w = fg_model::fleet::Writer {
        table_id: t,
        name,
        rank,
        source,
        column_name: column,
        defined,
        dropped: None,
    };
    catalog.put(&[w]).await
}

/// Removes what table `source` wrote as a writer: the rows under each such writer's rank, and
/// its writer rows (its rank is never reused).
pub(crate) async fn drop_writers(cx: &crate::edits::Ctx<'_>, source: &str) -> Result<()> {
    use futures::TryStreamExt;
    let q = fg_model::record::Query {
        filter: Some("source = $1 AND dropped IS NULL".into()),
        binds: vec![source.into()],
        ..Default::default()
    };
    for mut w in cx.catalog.rows::<fg_model::fleet::Writer>(q).await? {
        let mut deletes = vec![];
        let mut rows = fg_store::tables::addressed(cx.store, cx.catalog, w.table_id).await?;
        while let Some(b) = rows.try_next().await? {
            let (Some(a), Some(p)) = (b.column_by_name("_rowaddr"), b.column_by_name("_pos")) else {
                continue;
            };
            let pos = fg_model::ids::Pos::from_arrow(arrow_array::cast::AsArray::as_list::<i32>(p))?;
            let a = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::UInt64Type>(a);
            let ours = pos.iter().zip(a.values()).filter(|(p, _)| p.0.first() == Some(&w.rank));
            deletes.extend(ours.map(|(_, a)| fg_model::ids::RowAddr::new(FileId(a >> 32), *a as u32)));
        }
        let change = fg_store::tables::Change { table: w.table_id, files: vec![], deletes, job: None };
        crate::round::commit_round(cx.store, cx.catalog, cx.blocks, &[change], Default::default()).await?;
        w.dropped = Some(crate::jobs::now());
        cx.catalog.put(&[w]).await?;
    }
    Ok(())
}

impl crate::Shared {
    /// `fg.errors`, `fg.calls` and `fg.logs`, each with a fresh block, for a gen's records (`Lease::system`).
    pub(crate) async fn system_blocks(&self) -> Result<Vec<(String, TableId, i64)>> {
        let names = [fg_store::system::ERRORS, fg_store::system::CALLS, fg_store::system::LOGS];
        let tables: Vec<_> =
            names.into_iter().zip(fg_store::system::system_tables(&self.catalog, &names).await?).collect();
        let wanted: Vec<(Counter, u64)> = tables.iter().map(|t| (Counter::Block(t.1), 1)).collect();
        let blocks = self.blocks.take_all(&wanted).await?;
        Ok(tables.into_iter().zip(blocks).map(|((n, t), b)| (n.to_owned(), t, b.start as i64)).collect())
    }
}

type Edits = Vec<(TableId, fg_store::reconcile::CatalogEdit)>;

/// Catalog edits applied but not in the store yet, oldest first, and since when.
#[derive(Default)]
pub(crate) struct Unrecorded {
    since: Option<std::time::Instant>,
    edits: Edits,
}

/// Unrecorded edits held at most, and for at most: past either, the edit log records them.
const UNRECORDED: usize = 256;
pub(crate) const UNRECORDED_FOR: std::time::Duration = std::time::Duration::from_secs(1);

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
    let record = fg_store::catalog::RoundRecord { edits: versioned, ..Default::default() };
    commit(s, &[], record, &headed).await.map(drop)
}

/// Applies `edits` (a submit's rows and recipes) to the catalog now, with no store request:
/// the next round records them in its manifests, else the edit log within `UNRECORDED_FOR`.
pub(crate) async fn defer(s: &crate::Shared, edits: Edits) -> Result<()> {
    let full = {
        let mut q = s.unrecorded.lock().await; // applied and queued in one order
        s.catalog
            .commit(&fg_store::catalog::RoundRecord { edits: edits.clone(), ..Default::default() })
            .await?;
        q.since.get_or_insert_with(std::time::Instant::now);
        q.edits.extend(edits);
        q.edits.len() > UNRECORDED
    };
    if full { flush(s).await } else { Ok(()) }
}

/// Records every unrecorded edit as the next round of the edit log (one PUT).
pub(crate) async fn flush(s: &crate::Shared) -> Result<()> {
    flush_with(s, vec![]).await
}

/// Records the unrecorded edits and then `edits` as the next round of the edit log (one PUT),
/// then applies `edits` and the catalog's high-water in one transaction.
async fn flush_with(s: &crate::Shared, edits: Edits) -> Result<()> {
    let mut q = s.unrecorded.lock().await;
    if q.edits.is_empty() && edits.is_empty() {
        return Ok(());
    }
    let round = s.blocks.round().await?;
    let all = [&q.edits[..], &edits[..]].concat();
    fg_store::snapshot::log(&s.store, round, &all).await?;
    let record = fg_store::catalog::RoundRecord { edits, logged: Some(round), ..Default::default() };
    s.catalog.commit(&record).await?;
    q.edits.clear();
    q.since = None;
    Ok(())
}

/// Flushes edits unrecorded for `UNRECORDED_FOR`.
pub(crate) async fn flush_old(s: &crate::Shared) -> Result<()> {
    let old = s.unrecorded.lock().await.since.is_some_and(|t| t.elapsed() >= UNRECORDED_FOR);
    if old { flush(s).await } else { Ok(()) }
}

/// Commits a round of `tables` (locked by the caller) with their unrecorded edits first, and the
/// project's (jobs, ops, tokens) in its first written table's manifest. They apply again in order
/// (row upserts, so idempotent).
pub(crate) async fn commit(
    s: &crate::Shared,
    changes: &[fg_store::tables::Change],
    mut record: fg_store::catalog::RoundRecord,
    tables: &std::collections::BTreeSet<TableId>,
) -> Result<u64> {
    let carrier = changes.first().map(|c| c.table);
    let (round, mine) = {
        let mut q = s.unrecorded.lock().await; // the round's number orders it among the log's
        let rides =
            |t: &TableId| tables.contains(t) || (carrier.is_some() && *t == fg_store::reconcile::PROJECT);
        let (mine, rest): (Edits, Edits) =
            std::mem::take(&mut q.edits).into_iter().partition(|e| rides(&e.0));
        if rest.is_empty() {
            q.since = None;
        }
        q.edits = rest;
        (s.blocks.round().await?, mine)
    };
    let edited: std::collections::BTreeSet<TableId> = mine.iter().chain(&record.edits).map(|e| e.0).collect();
    let carried =
        |(t, e): (TableId, _)| (if t == fg_store::reconcile::PROJECT { carrier.unwrap_or(t) } else { t }, e);
    record.edits = mine.iter().cloned().chain(std::mem::take(&mut record.edits)).map(carried).collect();
    let record = fg_store::catalog::RoundRecord { round, ..record };
    match fg_store::tables::commit_with(&s.store, &s.catalog, changes, record).await {
        Ok(()) => {
            edited.into_iter().for_each(|t| s.facts.forget(t)); // a new metadata version
            Ok(round)
        }
        Err(e) => {
            let mut q = s.unrecorded.lock().await;
            q.since.get_or_insert_with(std::time::Instant::now);
            q.edits.splice(0..0, mine);
            Err(e)
        }
    }
}

#[cfg(test)]
#[path = "tests/blocks.rs"]
mod tests;
