//! Counters that are persisted before anything they hand out is granted: job and generation ids,
//! position blocks and file ids. A crash loses at most an unused reservation, so no value is ever
//! reused, and later runs get higher values (new `[block, i]` output sorts after old output).
//!
//! - Jobs, generations and blocks come from chunks of `CHUNK` values reserved in the catalog, so
//!   most grants cost no catalog write. Blocks count per table.
//! - File ids are one id space for fragments, cell runs and packs. Each generation gets id blocks
//!   of 16, doubling up to 1,024, refilled once half of the latest block is used. Every block is
//!   reserved in the catalog when granted. Counters start at 1, so no id is 0 (Lance's to assign).

use fg_model::Result;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_store::catalog::Catalog;
use std::collections::HashMap;
use std::ops::Range;
use tokio::sync::Mutex;

/// Values reserved per catalog write for jobs, generations and blocks.
const CHUNK: u64 = 64;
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
}

impl Counter {
    fn name(self) -> String {
        match self {
            Counter::Job => "jobs".into(),
            Counter::Gen => "gens".into(),
            Counter::Block(t) => format!("blocks/{}", t.0),
            Counter::Round => "rounds".into(),
        }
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
}

impl Blocks {
    pub fn new(catalog: Catalog) -> Blocks {
        Blocks { catalog, chunks: Mutex::default() }
    }

    /// The next value of `counter`, from a reservation made durable before it is granted.
    pub async fn next(&self, counter: Counter) -> Result<u64> {
        let mut chunks = self.chunks.lock().await;
        let chunk = chunks.entry(counter.name()).or_insert(0..0);
        if chunk.is_empty() {
            *chunk = self.catalog.reserve(&counter.name(), CHUNK).await?;
        }
        let value = chunk.start;
        chunk.start += 1;
        Ok(value)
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

    /// The block of a lease of `t` running `run`: a writer's rank, fixed per writer and never
    /// reused, so its rows sit at `[rank] ++ source _pos` on every run; otherwise a fresh block.
    pub async fn lease_block(&self, t: TableId, run: &[fg_logic::ir::Name]) -> Result<i64> {
        match run.iter().find_map(|n| match n {
            fg_logic::ir::Name::Writer { source, .. } => Some(source),
            _ => None,
        }) {
            Some(writer) => self.catalog.rank(t, writer).await,
            None => self.block(t).await,
        }
    }

    /// The next id block of a generation, recorded in `grant`.
    pub async fn ids(&self, grant: &mut IdGrant) -> Result<Range<u64>> {
        let ids = self.files(grant.next_size()).await?;
        grant.push(ids.clone());
        Ok(ids)
    }

    /// `n` file ids for the coordinator's own writes (edits).
    pub async fn files(&self, n: u64) -> Result<Range<u64>> {
        self.catalog.reserve("files", n).await
    }
}

#[cfg(test)]
#[path = "tests/blocks.rs"]
mod tests;
