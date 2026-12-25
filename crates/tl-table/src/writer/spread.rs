//! A spread's rows keep the identity their writer gave them. A row ID is a
//! hash of the writer's row namespace, its occurrence among equal writers and
//! the source row, so it survives adding, removing and reordering other
//! writers, and a repeated table still contributes distinct rows. Spreads
//! over aligned writers, such as a table and a column computed per writer,
//! get the same row domain and can be read together.
//!
//! That domain is a table of its own without columns: one block per
//! non-empty writer block, in spread order. A spread is aligned to it, so its
//! cuts never depend on how its rows arrived. When every writer block holds
//! exactly its live rows, the spread references those blocks and no payload
//! is read or written.
use crate::{
    identity::read_ids,
    packs::Alignment,
    table::{BLOCK_ROWS, Block, ColumnBounds, Table},
    tables::{Tables, tables},
    writer::{Layout, Parent, WriteUnit, live},
};
use tl_catalog::TableRoot;
use tl_core::{Digest, Error, Map, Result};
use tl_db::Transaction;
use tl_graph::{LineageId, OpNode, Schema};
use tl_owner::{Owner, Tree, ordinal_key};
use tl_storage::ObjectStore;
use tokio::sync::watch::Receiver;

impl Layout {
    /// Every writer's row root in spread order: sealed, or still open.
    /// A union that names no row writer keeps positional identity.
    pub fn spread(
        node: &OpNode,
        closed: impl Fn(&str) -> Option<TableRoot>,
        open: impl Fn(&str) -> Option<Receiver<Option<TableRoot>>>,
    ) -> Result<Self> {
        let writers = node.inputs.values().filter(|input| input.column.is_none()).count();
        // Without a writer's row domain there is no identity to derive.
        if writers == 0 {
            return Ok(Self::New);
        }
        let root = |i: usize| {
            let slot = i.to_string();
            let closed = closed(&slot).map(Parent::Closed);
            closed.or_else(|| open(&slot).map(Parent::Stream)).ok_or(Error::PlanStale)
        };
        Ok(Self::Spread((0..writers).map(root).collect::<Result<_>>()?, Default::default()))
    }
}

/// Blocks handled in one catalog transaction.
const BATCH: usize = 256;

/// Every writer's sealed root, or `None` while one of them is open.
fn closed(writers: &[Parent]) -> Option<Vec<TableRoot>> {
    let root = |writer: &Parent| match writer {
        Parent::Closed(root) => Some(root.clone()),
        Parent::Stream(root) => root.borrow().clone(),
        Parent::Selected(..) => None,
    };
    writers.iter().map(root).collect()
}

impl WriteUnit {
    /// `Layout::cuts`, and those of a spread over sealed writers. A live
    /// reader takes them, since a temporary one cannot be cut again later.
    /// The first answer stands: a writer that seals later changes no cuts.
    pub fn cuts<S>(&self, store: &Owner<S>) -> Result<Option<TableRoot>> {
        let Layout::Spread(writers, rows) = &self.layout else { return Ok(self.layout.cuts().cloned()) };
        if let Some(rows) = rows.get() {
            return Ok(rows.clone());
        }
        let known = closed(writers).map(|roots| tables(store).spread_rows(&roots)).transpose()?;
        Ok(rows.get_or_init(|| known.map(|(root, _)| root)).clone())
    }

    /// Sealed writers fix every cut before the first row arrives.
    pub fn spread_alignment<S>(&self, store: &Owner<S>, table: &mut Table) -> Result<Option<Alignment>> {
        if !matches!(self.layout, Layout::Spread(..)) {
            return Ok(None);
        }
        self.cuts(store)?.map(|rows| Alignment::open(store, table, &rows, false)).transpose()
    }

    /// A spread that streamed from an open writer was cut before that
    /// writer's blocks were known. Bind it to the spread's rows now.
    pub async fn bind_spread<S: ObjectStore>(&self, store: &Owner<S>, table: Table) -> Result<Table> {
        let Layout::Spread(writers, rows) = &self.layout else { return Ok(table) };
        if matches!(rows.get(), Some(Some(_))) {
            return Ok(table);
        }
        let mut roots = Vec::with_capacity(writers.len());
        for writer in writers {
            roots.push(match writer {
                Parent::Closed(root) => root.clone(),
                // The producer seals its root after its feed drained.
                Parent::Stream(root) => {
                    let mut root = root.clone();
                    let sealed = root.wait_for(Option::is_some).await.map_err(|_| Error::PlanStale)?;
                    sealed.clone().ok_or(Error::PlanStale)?
                }
                Parent::Selected(..) => return Err(Error::PlanStale),
            });
        }
        let (rows, _) = tables(store).spread_rows(&roots)?;
        match live::splice(self, store, &table, &rows).await? {
            Some(spliced) => Ok(spliced),
            None => live::relayout(self, store, &table, &rows).await,
        }
    }
}

impl<S> Tables<'_, S> {
    /// The rows of a spread over `writers` as a table without columns, and
    /// whether every writer block stores exactly its live rows in order.
    pub fn spread_rows(self, writers: &[TableRoot]) -> Result<(TableRoot, bool)> {
        let sources = self.owner.read(|tx, _| {
            writers.iter().map(|root| Table::open(tx, &root.content)).collect::<Result<Vec<_>>>()
        })?;
        let mut namespace = Digest::new("spread-rows-v1");
        let mut occurrences: Map<LineageId, u64> = Map::new();
        let mut keys = Vec::with_capacity(sources.len());
        for source in &sources {
            let occurrence = occurrences.entry(source.namespace.clone()).or_default();
            // One keyed hash per row: the key names this writer occurrence.
            let mut hasher = blake3::Hasher::new_derive_key("org.tensorlane.spread.v1");
            hasher.update(source.namespace.0.as_bytes()).update(&occurrence.to_le_bytes());
            keys.push(*hasher.finalize().as_bytes());
            namespace.add(source.namespace.0.as_bytes());
            namespace.add(&occurrence.to_le_bytes());
            *occurrence += 1;
        }
        let mut rows = Table::new(&LineageId(namespace.finish()), &Schema::new())?;
        // Row IDs in position order, one page per `BLOCK` positions.
        let mut identities = Tree::default();
        let mut pending = Vec::new();
        let mut page = 0;
        let mut stored = true;
        for (source, key) in sources.iter().zip(keys) {
            for start in (0..source.root.blocks).step_by(BATCH) {
                let end = source.root.blocks.min(start + BATCH as u64);
                // One transaction per batch of blocks, never one per block.
                self.owner.write(|tx, _| {
                    let mut cuts = Vec::new();
                    let mut saved = Map::new();
                    let mut total = rows.root.rows;
                    for index in start..end {
                        let block = source.block(tx, index)?;
                        let positions = block.row_ids(tx)?;
                        let live = positions.len() as u64;
                        if live == 0 {
                            continue;
                        }
                        stored &= block.ids.is_none() && block.visibility.is_none() && block.rows == live;
                        let mut push = |row: &[u8]| {
                            pending.extend(&blake3::keyed_hash(&key, row).as_bytes()[..16]);
                        };
                        // A dense row ID is a permutation of its position, so the
                        // position names the same row without deriving the ID.
                        if source.identities.is_some() {
                            read_ids(tx, source, &positions)?.iter().for_each(|id| push(id));
                        } else {
                            positions.iter().for_each(|position| push(&position.to_le_bytes()));
                        }
                        while pending.len() >= BLOCK_ROWS * 16 {
                            let rest = pending.split_off(BLOCK_ROWS * 16);
                            saved.insert(ordinal_key(page), tl_owner::save_page_bytes(tx, &pending)?);
                            page += 1;
                            pending = rest;
                        }
                        cuts.push(Block { start: total, rows: live, ..Block::default() });
                        total += live;
                    }
                    if !cuts.is_empty() {
                        rows.replace_blocks(tx, rows.root.blocks, &cuts)?;
                    }
                    identities.update(tx, saved)?;
                    rows.root.blocks += cuts.len() as u64;
                    rows.root.rows = total;
                    Ok(())
                })?;
            }
        }
        rows.next_id = rows.root.rows;
        let root = self.owner.write(|tx, _| {
            if !pending.is_empty() {
                identities
                    .update(tx, Map::from([(ordinal_key(page), tl_owner::save_page_bytes(tx, &pending)?)]))?;
            }
            rows.identities = Some(identities);
            rows.save(tx, None)
        })?;
        Ok((root, stored))
    }

    /// A spread whose blocks are its writers' stored blocks. `columns[j]` of a
    /// writer names its column stored as output column `j`. `None` when a
    /// column changes type or a writer block holds more than its live rows.
    pub fn concat_spread(
        self,
        schema: &Schema,
        writers: &[(TableRoot, Vec<usize>)],
    ) -> Result<Option<Table>> {
        let sources = self.owner.read(|tx, _| {
            writers.iter().map(|(root, _)| Table::open(tx, &root.content)).collect::<Result<Vec<_>>>()
        })?;
        let same = |source: &Table, columns: &[usize]| {
            columns.len() == schema.len()
                && columns
                    .iter()
                    .zip(schema)
                    .all(|(c, to)| source.schema.get(*c).is_some_and(|f| f.ty == to.ty))
        };
        if schema.iter().any(|field| field.key)
            || !sources.iter().zip(writers).all(|(source, (_, columns))| same(source, columns))
        {
            return Ok(None);
        }
        let roots: Vec<TableRoot> = writers.iter().map(|(root, _)| root.clone()).collect();
        let (rows, stored) = self.spread_rows(&roots)?;
        if !stored {
            return Ok(None);
        }
        let domain = self.owner.read(|tx, _| Table::open(tx, &rows.content))?;
        let mut result = Table::new(&domain.namespace, schema)?;
        result.identities = domain.identities.clone();
        result.next_id = domain.next_id;
        for (source, (_, columns)) in sources.iter().zip(writers) {
            for start in (0..source.root.blocks).step_by(BATCH) {
                let end = source.root.blocks.min(start + BATCH as u64);
                self.owner.write(|tx, _| {
                    let mut blocks = Vec::new();
                    for index in start..end {
                        let from = source.block(tx, index)?;
                        if from.rows == 0 {
                            continue;
                        }
                        let mut block = domain.block(tx, result.root.blocks + blocks.len() as u64)?;
                        if block.rows != from.rows {
                            return Err(Error::PlanStale);
                        }
                        block.columns = columns.iter().map(|c| from.columns[*c].clone()).collect();
                        block.slices = columns
                            .iter()
                            .enumerate()
                            .filter_map(|(j, c)| Some((j, from.slices.get(c)?.clone())))
                            .collect();
                        block.bounds = columns
                            .iter()
                            .enumerate()
                            .filter_map(|(j, c)| {
                                let bound = from.bounds.iter().find(|bound| bound.0 == *c)?;
                                Some(ColumnBounds(j, bound.1.clone(), bound.2, bound.3))
                            })
                            .take(ColumnBounds::WIDTH)
                            .collect();
                        result.root.rows += block.rows;
                        blocks.push(block);
                    }
                    if !blocks.is_empty() {
                        result.replace_blocks(tx, result.root.blocks, &blocks)?;
                    }
                    result.root.blocks += blocks.len() as u64;
                    Ok(())
                })?;
            }
            for (j, c) in columns.iter().enumerate() {
                if let Some(inline) = source.inline_rows.get(c) {
                    *result.inline_rows.entry(j).or_default() += inline;
                }
            }
        }
        if result.root.blocks != rows.blocks || result.root.rows != rows.rows {
            return Err(Error::PlanStale);
        }
        Ok(Some(result))
    }
}

impl Table {
    /// Name and store a spread built by `concat_spread`.
    pub fn seal_spread(&mut self, tx: &dyn Transaction) -> Result<TableRoot> {
        self.save(tx, None)
    }
}
