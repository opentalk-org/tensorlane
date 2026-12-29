//! What a call left that failed, without its rows. A retry in another process has to repeat it.
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use tl_columns::{column_id, concat_pages};
use tl_core::{Hash, Map, Result, digest, runtime};
use tl_exec::IteratorPositions;
use tl_types::Emitted;

/// The evidence of earlier runs before a call, and with its own afterwards.
pub type UnitEvidence = Arc<Mutex<Emitted>>;

/// Rows that are hashed together.
const ROWS: usize = 1024;

/// A digest of all rows so far that does not depend on how frames cut them.
#[derive(Default)]
pub(super) struct Chain {
    rows: u64,
    /// Covers everything but `open`.
    full: Hash,
    open: Vec<RecordBatch>,
    held: usize,
}

fn port(page: &RecordBatch) -> Option<&String> {
    page.schema_ref().metadata().get("tl.port")
}

impl Chain {
    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn digest(&self) -> Result<Hash> {
        let Some(first) = self.open.first() else { return Ok(self.full.clone()) };
        let page = concat_pages(&self.open)?;
        let mut parts = vec![self.full.clone(), port(first).cloned().unwrap_or_default()];
        for column in page.columns() {
            parts.push(column_id(column)?.0);
        }
        Ok(digest("emitted-v1", parts))
    }

    pub fn push(&mut self, page: &RecordBatch) -> Result<()> {
        // Alternatives have other columns, and their turns belong to the output.
        if self.open.first().is_some_and(|open| port(open) != port(page)) {
            self.close()?;
        }
        let mut start = 0;
        while start < page.num_rows() {
            let rows = (ROWS - self.held).min(page.num_rows() - start);
            self.open.push(page.slice(start, rows));
            (start, self.held, self.rows) = (start + rows, self.held + rows, self.rows + rows as u64);
            if self.held == ROWS {
                self.close()?;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.full = self.digest()?;
        self.open.clear();
        self.held = 0;
        Ok(())
    }
}

/// Follows one call beside what earlier runs left of it.
pub(super) struct Evidence {
    kept: UnitEvidence,
    earlier: Emitted,
    streams: Map<String, Chain>,
}

impl Evidence {
    pub fn new(kept: UnitEvidence) -> Self {
        let earlier = kept.lock().unwrap_or_else(PoisonError::into_inner).clone();
        Self { kept, earlier, streams: Map::new() }
    }

    /// How far earlier runs read an iterator.
    pub fn reached(&self, slot: &str) -> (u64, bool) {
        self.earlier.positions.get(slot).copied().unwrap_or_default()
    }

    /// Follow new rows of the output `stream`.
    pub fn add(&mut self, stream: &str, page: &RecordBatch) -> Result<()> {
        let chain = self.streams.entry(stream.to_owned()).or_default();
        let earlier = self.earlier.streams.get(stream);
        let left = earlier.map_or(0, |(rows, _)| rows.saturating_sub(chain.rows()));
        let first = usize::try_from(left).unwrap_or(usize::MAX).min(page.num_rows());
        chain.push(&page.slice(0, first))?;
        if let Some((rows, digest)) = earlier
            && first > 0
            && chain.rows() == *rows
            && chain.digest()? != *digest
        {
            return Err(runtime("the worker replay changed an emitted prefix"));
        }
        chain.push(&page.slice(first, page.num_rows() - first))
    }

    /// Whether the call has delivered everything that earlier ones had.
    pub fn repeated(&self) -> bool {
        let rows = |stream| self.streams.get(stream).map_or(0, Chain::rows);
        self.earlier.streams.iter().all(|(stream, (earlier, _))| rows(stream) >= *earlier)
    }

    /// Keep the most that any of the failed calls did.
    pub fn save(&self, positions: IteratorPositions) -> Result<()> {
        let mut most = self.earlier.clone();
        for (slot, position) in positions {
            let known = most.positions.entry(slot).or_default();
            *known = position.max(*known);
        }
        for (stream, chain) in &self.streams {
            if self.earlier.streams.get(stream).is_none_or(|(rows, _)| chain.rows() > *rows) {
                most.streams.insert(stream.clone(), (chain.rows(), chain.digest()?));
            }
        }
        *self.kept.lock().unwrap_or_else(PoisonError::into_inner) = most;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    fn page(port: &str, values: std::ops::Range<i64>) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
        let mut page = RecordBatch::try_from_iter([("value", column)]).unwrap();
        page.schema_metadata_mut().insert("tl.port".into(), port.into());
        page
    }

    fn chain(pages: &[RecordBatch]) -> (u64, Hash) {
        let mut chain = Chain::default();
        pages.iter().for_each(|page| chain.push(page).unwrap());
        (chain.rows(), chain.digest().unwrap())
    }

    #[test]
    fn only_the_rows_and_their_order_count() {
        let whole = chain(&[page("A", 0..3000)]);
        assert_eq!(chain(&[page("A", 0..1), page("A", 1..1500), page("A", 1500..3000)]), whole);
        assert_ne!(chain(&[page("A", 0..2999), page("A", 0..1)]), whole);
        assert_ne!(
            chain(&[page("A", 0..2), page("B", 0..1)]),
            chain(&[page("A", 0..1), page("B", 0..1), page("A", 1..2)])
        );
    }
}
