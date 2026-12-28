//! Original inputs derive IDs from their allocation positions. Variable
//! outputs need the parent and emission identity, which can survive a
//! change in the length of an earlier parent. Store only those exceptions
//! as contiguous pages. Aligned maps and filters share the immutable tree.
mod rebind;
use crate::{
    table::{BLOCK_ROWS, Table},
    tables::Tables,
};
use arrow_array::ArrayRef;
use tl_catalog::TableRoot;
use tl_columns::{RowId, dense_ids, render_ids};
use tl_core::{Error, Map, Result};
use tl_db::Transaction;
use tl_graph::LineageId;
use tl_owner::{Owner, Tree, ordinal_key};

impl<S> Tables<'_, S> {
    /// Compare logical rows, ignoring the physical slices that happen to
    /// store a column. Tuple lineage can change without any value change.
    pub fn changed_chunks(
        self,
        roots: &[Option<String>; 2],
        mut emit: impl FnMut(u64, [Option<String>; 2]) -> Result<()>,
    ) -> Result<()> {
        let tables = self.owner.read(|tx, _| {
            let load = |i: usize| roots[i].as_deref().map(|root| Table::open(tx, root)).transpose();
            Ok([load(0)?, load(1)?])
        })?;
        let blocks = tables.each_ref().map(|t| t.as_ref().map(|t| t.blocks.clone()).unwrap_or_default());
        let identities =
            tables.each_ref().map(|t| t.as_ref().and_then(|t| t.identities.clone()).unwrap_or_default());
        for (i, trees) in [blocks, identities].into_iter().enumerate() {
            if i == 1 && tables.iter().any(Option::is_none) {
                break;
            }
            self.owner.differences(trees, |key, _| {
                let index = u64::from_str_radix(&key, 16).map_err(|_| Error::PlanStale)?;
                let hashes = self.owner.read(|tx, _| {
                    if i == 1
                        && let [Some(a), Some(b)] = &tables
                        && a.blocks.get(tx, &key)? != b.blocks.get(tx, &key)?
                    {
                        // Already emitted by the block frontier.
                        return Ok([None, None]);
                    }
                    let hash = |t: &Option<Table>| -> Result<Option<String>> {
                        let Some(t) = t.as_ref().filter(|t| index < t.root.blocks) else { return Ok(None) };
                        let block = t.block(tx, index)?;
                        let row_ids = if t.identities.is_some() {
                            read_ids(tx, t, &block.row_ids(tx)?)?
                        } else {
                            Vec::new()
                        };
                        let data = tl_db::encode(&(
                            &t.namespace,
                            block.start,
                            block.rows,
                            block.ids,
                            block.columns,
                        ))?;
                        Ok(Some(tl_core::digest(
                            "effective-block",
                            [data.as_slice(), row_ids.as_flattened()],
                        )))
                    };
                    Ok([hash(&tables[0])?, hash(&tables[1])?])
                })?;
                if hashes[0] != hashes[1] {
                    emit(index, hashes)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

fn short(hash: blake3::Hash) -> RowId {
    let mut id = [0; 16];
    id.copy_from_slice(&hash.as_bytes()[..16]);
    id
}

pub fn read_ids(tx: &dyn Transaction, t: &Table, positions: &[u64]) -> Result<Vec<RowId>> {
    if let Some(tree) = &t.identities {
        let mut result = Vec::with_capacity(positions.len());
        let index = |position: &u64| *position / BLOCK_ROWS as u64;
        for chunk in positions.chunk_by(|a, b| index(a) == index(b)) {
            let bytes = tl_owner::load_page_bytes(tx, &tree.at(tx, index(&chunk[0]))?)?;
            for position in chunk {
                let base = (*position % BLOCK_ROWS as u64) as usize * 16;
                let id = bytes.get(base..base + 16).ok_or(Error::PlanStale)?;
                result.push(id.try_into().map_err(|_| Error::PlanStale)?);
            }
        }
        Ok(result)
    } else {
        Ok(dense_ids(&t.namespace, positions))
    }
}
/// Reserve `rows` positions from the root's single counter, shared by every
/// branch, so two branches never give one position to different rows.
pub fn allocate_ids(tx: &dyn Transaction, namespace: &LineageId, floor: u64, rows: u64) -> Result<u64> {
    let key = tl_core::digest("row-allocation-v1", [&namespace.0]);
    let next: u64 = tx.get(tl_db::Relation::Authority, &key)?.unwrap_or_default();
    let start = next.max(floor);
    tx.put(tl_db::Relation::Authority, &key, &start.checked_add(rows).ok_or(Error::PlanStale)?)?;
    Ok(start)
}
pub fn display_ids(tx: &dyn Transaction, t: &Table, positions: &[u64]) -> Result<ArrayRef> {
    Ok(render_ids(read_ids(tx, t, positions)?))
}

impl Table {
    // Per-parent offsets give tuple pairs their positions. The keys on
    // either leg can change without altering positions on the other leg.
    pub(super) fn tuple_domain(&self, ranges: &tl_core::Hash) -> tl_core::Hash {
        tl_core::digest("tuple-positions-v1", [&self.namespace.0, &self.membership.0, ranges])
    }

    pub fn inherits_ids(&self, parent: &Self) -> bool {
        self.namespace == parent.namespace
            && self.identities.as_ref().map(|t| &t.0) == parent.identities.as_ref().map(|t| &t.0)
    }

    /// Collect a bounded parent descriptor from whole identity pages. An
    /// explicit parent projection must never cause a transaction per row.
    pub fn parent_ids(&self, tx: &dyn Transaction, output: &mut Vec<String>) -> Result<()> {
        if self.root.rows > 4096 - output.len() as u64 || self.root.blocks > 4096 {
            return Err(tl_core::invalid("SQL parent metadata exceeds 4096 rows"));
        }
        let start = output.len();
        for index in 0..self.root.blocks {
            let positions = self.block(tx, index)?.row_ids(tx)?;
            let values = render_ids(read_ids(tx, self, &positions)?);
            let labels =
                values.as_any().downcast_ref::<arrow_array::StringArray>().ok_or(Error::PlanStale)?;
            output.extend(labels.iter().flatten().map(str::to_owned));
        }
        if output.len() - start != self.root.rows as usize {
            return Err(Error::PlanStale);
        }
        Ok(())
    }

    pub fn dense(&self) -> bool {
        self.root.rows == self.next_id
    }

    pub fn contains_at(&self, tx: &dyn Transaction, block: u64, position: u64) -> Result<bool> {
        Ok(block < self.root.blocks && self.block(tx, block)?.row_ids(tx)?.binary_search(&position).is_ok())
    }

    /// Resolve a live ordinal in an immutable input. Dense tables need no
    /// seek. A sparse table has no rank index, so bound the metadata probes.
    pub fn position_at(&self, tx: &dyn Transaction, mut index: u64) -> Result<Option<u64>> {
        if index >= self.root.rows {
            return Err(Error::PlanStale);
        }
        if self.dense() {
            return Ok(Some(index));
        }
        for i in 0..self.root.blocks.min(32) {
            let block = self.block(tx, i)?;
            if index < block.rows {
                let values = block.row_ids(tx)?;
                if values.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                return Ok(Some(values[index as usize]));
            }
            index -= block.rows;
        }
        Ok(None)
    }

    pub fn inspected_id(&self, tx: &dyn Transaction, position: u64) -> Result<String> {
        if position >= self.next_id {
            return Err(Error::PlanStale);
        }
        let mut bytes = [0; 32];
        bytes[..16].copy_from_slice(&read_ids(tx, self, &[position])?[0]);
        Ok(blake3::Hash::from_bytes(bytes).to_hex().as_str()[..32].to_owned())
    }
}

pub(super) struct Driver {
    source: Table,
    block: u64,
    current: std::vec::IntoIter<RowId>,
}

impl Driver {
    pub(crate) fn open<S>(store: &Owner<S>, root: &TableRoot) -> Result<Self> {
        let source = store.read(|tx, _| Table::open(tx, &root.content))?;
        if source.root != *root {
            return Err(Error::PlanStale);
        }
        Ok(Self { source, block: 0, current: Default::default() })
    }
    pub(crate) fn next<S>(&mut self, store: &Owner<S>) -> Result<RowId> {
        if let Some(id) = self.current.next() {
            return Ok(id);
        }
        store.read(|tx, _| {
            while self.block < self.source.root.blocks {
                let block = self.source.block(tx, self.block)?;
                self.block += 1;
                let positions = block.row_ids(tx)?;
                if positions.len() as u64 != block.rows {
                    return Err(Error::PlanStale);
                }
                self.current = read_ids(tx, &self.source, &positions)?.into_iter();
                if let Some(id) = self.current.next() {
                    return Ok(id);
                }
            }
            Err(Error::PlanStale)
        })
    }
}

pub(super) struct Children {
    prefix: blake3::Hasher,
    previous: u64,
    tree: Tree,
    next: u64,
    bytes: Vec<u8>,
}
impl Children {
    pub(crate) fn new(namespace: &LineageId) -> Self {
        let mut prefix = blake3::Hasher::new_derive_key("org.tensorlane.child.v1");
        prefix.update(namespace.0.as_bytes());
        Self { prefix, previous: 0, tree: Tree::default(), next: 0, bytes: Vec::new() }
    }
    pub(crate) fn seed(&mut self, tree: Tree, blocks: u64) {
        self.tree = tree;
        self.previous = blocks;
    }
    pub(crate) fn skip(&mut self, blocks: u64) -> Result<()> {
        self.next = self.next.checked_add(blocks).ok_or(Error::PlanStale)?;
        if !self.bytes.is_empty() || self.next > self.previous {
            return Err(Error::PlanStale);
        }
        Ok(())
    }
    /// Non-contiguous upstream positions can span very large holes.
    /// Omit untouched pages and pad only inside an occupied page.
    pub(crate) fn seek<S>(&mut self, store: &Owner<S>, position: u64) -> Result<()> {
        let page = position / BLOCK_ROWS as u64;
        let offset = (position % BLOCK_ROWS as u64) as usize * 16;
        if page < self.next || (page == self.next && offset < self.bytes.len()) {
            return Err(Error::PlanStale);
        }
        if page != self.next {
            if !self.bytes.is_empty() {
                self.bytes.resize(BLOCK_ROWS * 16, 0);
                store.write(|tx, _| self.flush(tx))?;
            }
            self.next = page;
        }
        self.bytes.resize(offset, 0);
        Ok(())
    }

    pub(crate) fn copy<S>(&mut self, store: &Owner<S>, mut bytes: &[u8]) -> Result<()> {
        while !bytes.is_empty() {
            let n = (BLOCK_ROWS * 16 - self.bytes.len()).min(bytes.len());
            self.bytes.extend(&bytes[..n]);
            bytes = &bytes[n..];
            if self.bytes.len() == BLOCK_ROWS * 16 {
                store.write(|tx, _| self.flush(tx))?;
            }
        }
        Ok(())
    }
    pub(crate) fn append<S>(&mut self, store: &Owner<S>, scope: &[u8], emission: &[u8]) -> Result<()> {
        let id = short(self.prefix.clone().update(scope).update(emission).finalize());
        self.bytes.extend(id);
        if self.bytes.len() == BLOCK_ROWS * 16 {
            store.write(|tx, _| self.flush(tx))?;
        }
        Ok(())
    }
    fn flush(&mut self, tx: &dyn Transaction) -> Result<()> {
        if self.bytes.is_empty() {
            return Ok(());
        }
        let hash = tl_owner::save_page_bytes(tx, &self.bytes)?;
        self.tree.update(tx, Map::from([(ordinal_key(self.next), hash)]))?;
        self.next += 1;
        self.bytes.clear();
        Ok(())
    }
    pub(crate) fn finish(mut self, tx: &dyn Transaction, table: &mut Table) -> Result<()> {
        self.flush(tx)?;
        if self.previous > self.next {
            self.tree.trim_ordinals(tx, self.next..self.previous, false)?;
        }
        table.identities = Some(self.tree);
        Ok(())
    }
}
