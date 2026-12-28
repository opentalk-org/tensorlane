//! One table: its root, its blocks and the indexes that find rows in them.
pub(crate) use crate::{overlay::ColumnBounds, tables::Tables};
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
pub(crate) use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_db::{Relation, Transaction, encode};
use tl_graph::{LineageId, Schema};
use tl_owner::{Tree, ordinal_key};
pub(crate) use tl_pack::MIB;
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
pub const BLOCK_ROWS: usize = TableRoot::BLOCK_ROWS;
/// A physical column can span many immutable slices inside one logical block.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Extents {
    Block(u64),
    Within { block: u64, skip: usize },
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Table {
    pub root: TableRoot,
    pub schema: Schema,
    pub namespace: LineageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identities: Option<Tree>,
    pub(crate) blocks: Tree,
    pub(crate) columns: Vec<Tree>,
    pub(crate) membership: Tree,
    pub keys: Tree,
    pub next_id: u64,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub inline_rows: Map<usize, u64>,
    #[serde(default)]
    checksum: Hash,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Block {
    pub start: u64,
    pub rows: u64,
    pub ids: Option<Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<Hash>,
    pub columns: Vec<ArtifactId>,
    #[serde(
        default,
        skip_serializing_if = "Map::is_empty",
        serialize_with = "tl_pack::serialize_overlay",
        deserialize_with = "tl_pack::deserialize_overlay"
    )]
    pub slices: tl_pack::OverlayColumns,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bounds: Vec<tl_pack::ColumnBounds>,
}

#[derive(Clone)]
pub enum Pruning {
    Blocks(std::ops::Range<u64>),
    /// Inclusive bounds on a column of `root`. Extended tables share block
    /// membership, so every source consults `root` at the same block index
    /// and all of them skip exactly the same blocks.
    Integer {
        root: Hash,
        column: usize,
        values: std::ops::RangeInclusive<i64>,
    },
}

impl Pruning {
    /// The table that decides for `scanned`, when that is another source.
    pub(crate) fn key(&self, tx: &dyn Transaction, scanned: &Table) -> Result<Option<Table>> {
        match self {
            Self::Integer { root, .. } if *root != scanned.root.content => Table::open(tx, root).map(Some),
            _ => Ok(None),
        }
    }

    pub(crate) fn excludes(
        &self,
        tx: &dyn Transaction,
        key: Option<&Table>,
        index: u64,
        block: &Block,
    ) -> Result<bool> {
        let Self::Integer { column, values, .. } = self else { return Ok(false) };
        let decisive;
        let block = match key {
            None => block,
            Some(key) => {
                decisive = key.block(tx, index)?;
                if decisive.rows != block.rows {
                    return Err(Error::PlanStale);
                }
                &decisive
            }
        };
        Ok(block
            .extrema(*column)
            .is_some_and(|(lo, hi)| lo > *values.end() || hi < *values.start() || values.is_empty()))
    }
}

impl Table {
    pub fn open(tx: &dyn Transaction, root: &str) -> Result<Self> {
        let bytes = tx
            .lookup(Relation::Table, root)?
            .ok_or_else(|| Error::VersionGone("unknown table root".into()))?;
        Self::load(&bytes, root)
    }

    // Bind the index roots to the table without including storage details in
    // projections. Validate before following even an individually valid page.
    fn index_checksum(&self) -> Result<Hash> {
        let Self {
            root,
            schema,
            namespace,
            identities,
            blocks,
            columns,
            membership,
            keys,
            next_id,
            inline_rows,
            checksum: _,
        } = self;
        let encoded =
            encode(&(root, schema, namespace, blocks, columns, membership, keys, next_id, inline_rows))?;
        Ok(match identities {
            Some(tree) => digest("table-index-v3", [encoded.as_slice(), tree.0.as_bytes()]),
            None => digest("table-index-v2", [encoded]),
        })
    }

    fn load(bytes: &[u8], root: &str) -> Result<Self> {
        let table: Self = tl_db::decode(bytes)?;
        if table.root.content != root || table.checksum != table.index_checksum()? {
            return Err(Error::PlanStale);
        }
        Ok(table)
    }

    pub fn new(id: &LineageId, schema: &Schema) -> Result<Self> {
        if id.0.is_empty() {
            return Err(invalid("empty lineage"));
        }
        Ok(Self {
            root: TableRoot::default(),
            schema: schema.clone(),
            namespace: id.clone(),
            identities: None,
            blocks: Tree::default(),
            membership: Tree::default(),
            keys: Tree::default(),
            columns: vec![Tree::default(); schema.len()],
            next_id: 0,
            inline_rows: Map::new(),
            checksum: Hash::new(),
        })
    }

    pub fn trim_blocks(&mut self, tx: &dyn Transaction, suffix: std::ops::Range<u64>) -> Result<()> {
        self.blocks.trim_ordinals(tx, suffix.clone(), true)?;
        self.membership.trim_ordinals(tx, suffix.clone(), false)?;
        self.columns.iter_mut().try_for_each(|tree| tree.trim_ordinals(tx, suffix.clone(), false))
    }

    pub fn direct_artifacts(
        &self,
        tx: &dyn Transaction,
        cursor: Extents,
    ) -> Result<(tl_core::Set<ArtifactId>, Option<Extents>)> {
        let (start, mut skip) = match cursor {
            Extents::Block(i) => (i, 0),
            Extents::Within { block, skip } => (block, skip),
        };
        let mut ids = tl_core::Set::new();
        // A block of external descriptors may add one extent per row.
        let max = if self.schema.iter().any(|field| field.ty.holds_descriptors()) { 1 } else { 128 };
        let width = (2048 / self.schema.len().max(1)).clamp(1, max) as u64;
        let stop = self.root.blocks.min(start.saturating_add(width));
        for i in start..stop {
            let block = self.block(tx, i)?;
            // Traverse the exact same edges as Block::save. A logical hash
            // for a sliced column need not correspond to any stored object.
            for (offset, id) in block.artifacts().enumerate().skip(skip) {
                if ids.len() == 2048 {
                    return Ok((ids, Some(Extents::Within { block: i, skip: offset })));
                }
                if !id.0.is_empty() {
                    ids.insert(id.clone());
                }
            }
            skip = 0;
        }
        Ok((ids, (stop < self.root.blocks).then_some(Extents::Block(stop))))
    }
    /// Encoded bytes of one column. `None` if they exceed `limit`, or if some
    /// of them were evicted.
    pub fn stored_bytes(&self, tx: &dyn Transaction, column: usize, limit: u64) -> Result<Option<u64>> {
        let mut bytes = 0u64;
        for i in 0..self.root.blocks {
            for id in self.block(tx, i)?.sources(column) {
                match tl_owner::payload_location(tx, id) {
                    Err(Error::VersionGone(_)) => return Ok(None),
                    location => bytes = bytes.saturating_add(location?.len),
                }
            }
            if bytes > limit {
                return Ok(None);
            }
        }
        Ok(Some(bytes))
    }
    pub fn block(&self, tx: &dyn Transaction, i: u64) -> Result<Block> {
        tl_owner::load_record(tx, &self.blocks.at(tx, i)?)
    }
    pub fn create_empty(tx: &dyn Transaction, id: &LineageId, schema: &Schema) -> Result<TableRoot> {
        Self::new(id, schema)?.save(tx, None)
    }

    pub fn empty(id: &LineageId, schema: &Schema) -> Result<TableRoot> {
        let mut table = Self::new(id, schema)?;
        table.identify(None)?;
        Ok(table.root)
    }
    pub fn identify(&mut self, aligned: Option<&Hash>) -> Result<()> {
        let domain = digest(
            "membership",
            [&self.namespace.0, &self.membership.0].into_iter().chain(self.identities.iter().map(|t| &t.0)),
        );
        self.root.row_ids = if let Some(shared) = aligned {
            self.root.domain.clone_from(shared);
            (self.identities.is_some() && shared != &domain).then_some(domain)
        } else {
            self.root.domain = domain;
            None
        };
        let mut cols = Vec::new();
        for (field, tree) in self.schema.iter().zip(&self.columns) {
            cols.push(digest(
                "logical-column",
                [encode(&(&field.ty, field.key))?, tree.0.as_bytes().to_vec()],
            ));
        }
        self.root.columns = cols;
        // Block starts, row counts and live positions, never row IDs: equal
        // shapes with equal columns are equal values under any upstream lineage.
        self.root.shape = digest("shape-v1", [self.membership.0.as_bytes(), &self.root.rows.to_le_bytes()]);
        let content = encode(&(&self.root.domain, &self.root.columns, self.root.rows))?;
        // Equal survivors can have different high-water marks. Keep allocation
        // history out of the membership projection, but bind it to this table.
        self.root.content = if let Some(domain) = &self.root.row_ids {
            // Equal-valued maps on different tuple legs may have distinct row IDs.
            digest("aligned-table-v1", [content.as_slice(), domain.as_bytes(), &self.next_id.to_le_bytes()])
        } else if self.next_id == self.root.rows {
            digest("logical-table", [content])
        } else {
            digest("logical-table", [content.as_slice(), &self.next_id.to_le_bytes()])
        };
        Ok(())
    }
    pub fn save(&mut self, tx: &dyn Transaction, aligned: Option<&TableRoot>) -> Result<TableRoot> {
        if aligned.is_some_and(|parent| parent.rows != self.root.rows || parent.blocks != self.root.blocks) {
            return Err(invalid("unaligned result"));
        }
        self.identify(aligned.map(|parent| &parent.domain))?;
        self.save_root(tx)
    }
    pub fn save_root(&mut self, tx: &dyn Transaction) -> Result<TableRoot> {
        // Equivalent layouts can share a logical root. Track availability
        // only through the layout actually retained under this immutable key.
        if let Some(bytes) = tx.lookup(Relation::Table, &self.root.content)? {
            let stored = Self::load(&bytes, &self.root.content)?;
            tl_owner::link_parent(tx, &stored.blocks.0, &self.root.content)?;
        } else {
            tl_owner::link_parent(tx, &self.blocks.0, &self.root.content)?;
            self.checksum = self.index_checksum()?;
            tx.put(Relation::Table, &self.root.content, self)?;
        }
        Ok(self.root.clone())
    }
    pub fn set_block(&mut self, tx: &dyn Transaction, i: u64, b: &Block) -> Result<()> {
        self.replace_blocks(tx, i, std::slice::from_ref(b))
    }
    pub fn replace_blocks(&mut self, tx: &dyn Transaction, start: u64, blocks: &[Block]) -> Result<()> {
        let mut pages = Map::new();
        let mut members = Map::new();
        let mut columns = vec![Map::new(); self.columns.len()];
        for (i, b) in blocks.iter().enumerate() {
            let slot = ordinal_key(start + i as u64);
            pages.insert(slot.clone(), b.save(tx)?);
            // An empty block has no members; its start only orders lookups.
            let first = if b.rows == 0 { 0 } else { b.start };
            members.insert(slot.clone(), digest("members", [encode(&(first, b.rows, &b.ids))?]));
            for (changes, id) in columns.iter_mut().zip(&b.columns) {
                changes.insert(slot.clone(), id.0.clone());
            }
        }
        // While appending, a superseded block index can have no parent at
        // all. Distinguish that case from an incomplete reachability proof.
        if self.root.content.is_empty() && !self.blocks.0.is_empty() && start == self.root.blocks {
            tx.save(Relation::Authority, &format!("prefix/{}", self.blocks.0), &[])?;
        }
        self.blocks.update_blocks(tx, pages)?;
        self.membership.update(tx, members)?;
        for (tree, changes) in self.columns.iter_mut().zip(columns) {
            tree.update(tx, changes)?;
        }
        Ok(())
    }
}

impl Block {
    pub fn row_ids(&self, tx: &dyn Transaction) -> Result<Vec<u64>> {
        if let Some(mask) = &self.visibility {
            return self.visible(tx, mask);
        }
        match &self.ids {
            Some(page) => tl_owner::load_page(tx, page),
            None => Ok((self.start..self.start + self.rows).collect()),
        }
    }

    fn save(&self, tx: &dyn Transaction) -> Result<Hash> {
        let page = tl_owner::save_record(tx, &encode(self)?)?;
        let refs = self.artifacts().filter(|id| !id.0.is_empty()).map(|id| id.0.as_str()).collect::<Vec<_>>();
        tx.attach(&page, &refs)?;
        Ok(page)
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub async fn ingest(self, id: &LineageId, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot> {
        self.build(id, schema, batch, None).await
    }
    pub async fn aligned(
        self,
        parent: &TableRoot,
        schema: &Schema,
        batch: &RecordBatch,
    ) -> Result<TableRoot> {
        self.build(&LineageId(parent.domain.clone()), schema, batch, Some(parent)).await
    }
    async fn build(
        self,
        id: &LineageId,
        schema: &Schema,
        batch: &RecordBatch,
        parent: Option<&TableRoot>,
    ) -> Result<TableRoot> {
        let mut table = Table::new(id, schema)?;
        if let Some(parent) = parent {
            tl_columns::validate_batch(schema, batch)?;
            self.align_blocks(&mut table, parent, batch).await?;
        } else {
            self.append_blocks(&mut table, batch).await?;
        }
        self.owner.write(|tx, _| table.save(tx, parent))
    }
}

#[cfg(test)]
#[path = "tests/allocation.rs"]
mod allocation;
