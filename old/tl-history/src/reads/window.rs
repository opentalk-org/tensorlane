//! Compose authorized roots before selecting immutable scan blocks.
use crate::reads::{Arc, Error, Map, NodeId, ReadTable, Result, query::QueryAccess};
impl<S> QueryAccess<S> {
    /// The reader lock protects the whole store. Retain one guard and union
    /// only the approved roots. A node ID can have different data per version.
    pub fn include(&mut self, other: Self) -> Result<()> {
        if !Arc::ptr_eq(self.store.readers(), other.store.readers())
            || self.inspection.is_some()
            || other.inspection.is_some()
            || self.window.is_some()
            || other.window.is_some()
            || self.remote.is_some()
            || other.remote.is_some()
            || self._snapshot.base.authorization != other._snapshot.base.authorization
        {
            return Err(Error::PermissionDenied("incompatible SQL grants".into()));
        }
        self.roots.extend(other.roots);
        Ok(())
    }

    /// Only an independently filtered query over one table may narrow its
    /// scans; the result says whether it did. `sources` lists every physical
    /// root of that table. Extended tables skip identical block indices in
    /// all of them. Keep inspection, origin and catalog rights unchanged.
    pub fn prune(
        &mut self,
        root: &str,
        column: Option<usize>,
        range: std::ops::RangeInclusive<i64>,
        sources: &[tl_core::Hash],
    ) -> Result<bool> {
        let blocks: tl_core::Set<u64> = self
            .tables
            .values()
            .filter(|t| sources.contains(&t.root.content))
            .map(|t| t.root.blocks)
            .collect();
        if self.inspection.is_none()
            && self.remote.is_none()
            && self.roots.len() == sources.len()
            && sources.iter().all(|s| self.roots.contains(s))
            && self.roots.contains(root)
            && blocks.len() == 1
            && !root.starts_with("catalog/")
        {
            use tl_table::Pruning;
            self.window = if let Some(column) = column {
                Some(Pruning::Integer { root: root.to_owned(), column, values: range })
            } else if *range.end() < 0 || range.is_empty() {
                Some(Pruning::Blocks(0..0))
            } else {
                let positions = (*range.start()).max(0) as u64..=*range.end() as u64;
                tl_table::tables(&self.store).sql_window(root, positions)?.map(Pruning::Blocks)
            };
        }
        Ok(self.window.is_some())
    }

    /// Only the SQL assignment is affected. Runtime readers are unchanged.
    pub fn bound_reads(&mut self, blocks: Option<std::ops::Range<u64>>) {
        self.inspection = Some(tl_pack::InspectionBudget::new(blocks));
    }
    pub fn tables(&self) -> &Map<(NodeId, String), ReadTable> {
        &self.tables
    }
    pub fn unmaterialized(&self, key: &(NodeId, String)) -> bool {
        matches!(self.unmaterialized.get(key), Some(Unavailable::Transient))
    }
    /// The commit only holds a result of older inputs.
    pub fn outdated(&self, key: &(NodeId, String)) -> bool {
        matches!(self.unmaterialized.get(key), Some(Unavailable::Stale))
    }
    /// The selected port collection withdrew, with its note when recorded.
    pub fn evicted(&self, key: &(NodeId, String)) -> Option<Option<&crate::evictions::EvictionNote>> {
        match self.unmaterialized.get(key) {
            Some(Unavailable::Evicted(note)) => Some(note.as_ref()),
            _ => None,
        }
    }
}

/// Why a selected port of the commit has no readable table.
pub(crate) enum Unavailable {
    /// An auto-dropped intermediate that was never stored.
    Transient,
    /// Its inputs changed after it was computed.
    Stale,
    /// Collection withdrew it; the note says when and why.
    Evicted(Option<crate::evictions::EvictionNote>),
}
