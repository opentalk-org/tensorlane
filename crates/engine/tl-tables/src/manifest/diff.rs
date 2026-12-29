//! What changed between two versions of a table, from their indexes.
use std::pin::Pin;

use bytes::Bytes;
use futures_util::future::try_join;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Result, Set};
use tl_storage::{Storage, TreeDiffItem, TreeDiffStream};
use tl_types::{OverlaySlice, PagePtr, RawHash, TableRoot, VisibilityMask};

use super::entry::{ColBlock, RowBlock, decode};
use super::visible::positions;
use super::{Index, Manifest, rebase, tree};
use crate::TableDiffSummary;
use crate::store::TableStore;

const COLUMNS: usize = 16;
/// Blocks whose overlays are compared together.
const BLOCKS: usize = 256;

impl Manifest {
    /// Entries of `index` that differ between two tables, each in the origin table of `store`.
    pub async fn diff(&self, other: &Self, store: &TableStore, index: Index) -> Result<TreeDiffStream> {
        if let (Self::Trees(a), Self::Trees(b)) = (self, other) {
            let (a, b) = (tree(a, index).copied(), tree(b, index).copied());
            let changes = store.storage.tree_diff(a.as_ref(), b.as_ref());
            let origin = |tree: Option<PagePtr>| tree.map_or(0, |tree| tree.origin_idx);
            if (origin(a), origin(b)) == (0, 0) {
                return Ok(changes);
            }
            let store = store.clone();
            // The same bytes can name different stores, and different bytes the same one.
            let changes = changes.try_filter_map(move |TreeDiffItem { key, left, right }| {
                let place = |root: Option<PagePtr>, value: Option<Bytes>| match root.zip(value) {
                    Some((root, value)) => rebase(&store, &root, index, &key, value).map(Some),
                    None => Ok(None),
                };
                let sides = place(a, left).and_then(|left| Ok((left, place(b, right)?)));
                std::future::ready(sides.map(|(left, right)| {
                    (left != right).then(|| TreeDiffItem { key: key.clone(), left, right })
                }))
            });
            return Ok(Box::pin(changes));
        }
        // An inline side has few entries. Merge the two scans, which are sorted by key.
        let scan = |side: &Self| side.scan(store, index, Vec::new()..Vec::new()).peekable();
        let merged = stream::try_unfold((scan(self), scan(other)), |(mut a, mut b)| async move {
            loop {
                let next = |entry: Option<&Result<(Bytes, Bytes)>>| match entry {
                    Some(Ok((key, _))) => Some(Some(key.clone())),
                    Some(Err(_)) => None,
                    None => Some(None),
                };
                let left = next(Pin::new(&mut a).peek().await);
                let right = next(Pin::new(&mut b).peek().await);
                // Take the smaller key from the sides that have it, and any error first.
                let (from_a, from_b) = match (left, right) {
                    (None, _) => (true, false),
                    (_, None) => (false, true),
                    (Some(None), Some(None)) => return Ok(None),
                    (Some(Some(_)), Some(None)) => (true, false),
                    (Some(None), Some(Some(_))) => (false, true),
                    (Some(Some(x)), Some(Some(y))) => (x <= y, y <= x),
                };
                let left = if from_a { a.try_next().await? } else { None };
                let right = if from_b { b.try_next().await? } else { None };
                let key = left.as_ref().or(right.as_ref()).map(|(key, _)| key.clone());
                let (left, right) = (left.map(|(_, value)| value), right.map(|(_, value)| value));
                if let Some(key) = key.filter(|_| left != right) {
                    return Ok(Some((TreeDiffItem { key, left, right }, (a, b))));
                }
            }
        });
        Ok(Box::pin(merged))
    }
}

/// What the overlays of a block draw over the chunk with this tag. Where a slice is stored does not matter.
fn drawn(slices: &[OverlaySlice], tag: u64) -> Vec<(u64, u64, &VisibilityMask, Option<RawHash>)> {
    let shapes = slices.iter().filter(|slice| slice.replacement.is_none() || slice.columns.contains(&tag));
    // Showing the base again means nothing before the first replacement.
    let shapes = shapes.skip_while(|slice| slice.replacement.is_none());
    shapes.map(|s| (s.start_row, s.len, &s.rows, s.replacement.as_ref().map(|extent| extent.hash))).collect()
}

/// A block of both tables that has other overlays now.
struct Overlaid {
    key: Vec<u8>,
    left: Vec<OverlaySlice>,
    right: Vec<OverlaySlice>,
}

impl TableStore {
    pub(crate) async fn diff(&self, a: &TableRoot, b: &TableRoot) -> Result<TableDiffSummary> {
        let (a, b) = (Manifest::open(a)?, Manifest::open(b)?);
        let columns: Set<usize> = a.columns().into_iter().chain(b.columns()).collect();
        let mut summary = TableDiffSummary::default();
        let mut changed = Set::new();
        let mut overlaid = Vec::new();
        let mut rows = a.diff(&b, self, Index::Rows).await?;
        while let Some(item) = rows.try_next().await? {
            if item.key.is_empty() {
                continue;
            }
            let side = |data: &Option<Bytes>| data.as_ref().map(|data| decode::<RowBlock>(data)).transpose();
            let (left, right) = (side(&item.left)?, side(&item.right)?);
            let shown = |side: &Option<RowBlock>| match side {
                Some(row) => positions(&row.visibility, row.rows)
                    .map(|rows| rows.unwrap_or_else(|| (0..row.rows).collect())),
                None => Ok(Vec::new()),
            };
            if left.as_ref().map(|row| &row.visibility) != right.as_ref().map(|row| &row.visibility) {
                let (left, right) = (shown(&left)?, shown(&right)?);
                let only = |a: &[u64], b: &[u64]| {
                    a.iter().filter(|row| b.binary_search(row).is_err()).count() as u64
                };
                summary.added_rows += only(&right, &left);
                summary.removed_rows += only(&left, &right);
            }
            let (left, right) = match (left, right) {
                (Some(left), Some(right)) => (left, right),
                (left, right) => {
                    summary.added_blocks += u64::from(left.is_none());
                    summary.removed_blocks += u64::from(right.is_none());
                    continue;
                }
            };
            summary.redrawn_blocks += u64::from(left.overlays != right.overlays);
            if left.visibility != right.visibility || left.rows != right.rows {
                // Rows left or came back, which every column shows.
                changed.extend(&columns);
            } else if left.overlays != right.overlays && changed.len() < columns.len() {
                let key = item.key.to_vec();
                overlaid.push(Overlaid { key, left: left.overlays, right: right.overlays });
            }
            if overlaid.len() == BLOCKS {
                self.redrawn(&a, &b, &columns, std::mem::take(&mut overlaid), &mut changed).await?;
            }
        }
        self.redrawn(&a, &b, &columns, overlaid, &mut changed).await?;
        let columns = columns.into_iter().filter(|i| !changed.contains(i)).collect::<Vec<_>>();
        let compare = columns.into_iter().map(|i| {
            let (a, b) = (&a, &b);
            async move { Ok::<_, tl_core::Error>((i, self.column_changed(a, b, i).await?)) }
        });
        let compare: Vec<_> = compare.collect();
        let mut compare = stream::iter(compare).buffer_unordered(COLUMNS);
        while let Some((i, differs)) = compare.try_next().await? {
            if differs {
                changed.insert(i);
            }
        }
        drop(compare);
        summary.changed_columns = changed.into_iter().collect();
        Ok(summary)
    }

    /// Whether a block of both tables has different values in the column. A moved chunk does not count.
    async fn column_changed(&self, a: &Manifest, b: &Manifest, column: usize) -> Result<bool> {
        let index = Index::Column(column);
        if a.contains(index) != b.contains(index) {
            return Ok(true);
        }
        let mut entries = a.diff(b, self, index).await?;
        while let Some(item) = entries.try_next().await? {
            let (Some(left), Some(right)) = (item.left, item.right) else { continue };
            if decode::<ColBlock>(&left)?.col_id != decode::<ColBlock>(&right)?.col_id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Add the columns that overlays show differently in some of `blocks`. Each side has its own chunks.
    async fn redrawn(
        &self,
        a: &Manifest,
        b: &Manifest,
        columns: &Set<usize>,
        blocks: Vec<Overlaid>,
        changed: &mut Set<usize>,
    ) -> Result<()> {
        let open: Vec<_> = columns.difference(changed).copied().collect();
        let lookups = blocks
            .iter()
            .flat_map(|block| open.iter().map(|&column| (Index::Column(column), block.key.clone())));
        let lookups: Vec<_> = lookups.collect();
        let (left, right) = try_join(a.get_all(self, &lookups), b.get_all(self, &lookups)).await?;
        let sides = blocks.iter().flat_map(|block| open.iter().map(move |&column| (block, column)));
        for (((block, column), left), right) in sides.zip(left).zip(right) {
            // A column that only one side has is found when the columns are compared.
            let (Some(left), Some(right)) = (left, right) else { continue };
            let (left, right) = (decode::<ColBlock>(&left)?.tag, decode::<ColBlock>(&right)?.tag);
            if drawn(&block.left, left) != drawn(&block.right, right) {
                changed.insert(column);
            }
        }
        Ok(())
    }
}
