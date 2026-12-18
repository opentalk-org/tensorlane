mod codec;
mod edits;
mod reader;
use crate::{
    Store,
    db::{Relation, Transaction, encode},
    pages::{self, Tree, ordinal},
    payload::MIB,
};
use arrow_array::{ArrayRef, RecordBatch};
use serde::{Deserialize, Serialize};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
const BLOCK: usize = 2048;
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Table {
    pub root: TableRoot,
    pub schema: Schema,
    namespace: LineageId,
    blocks: Tree,
    columns: Vec<Tree>,
    membership: Tree,
    keys: Tree,
    next_id: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Block {
    start: u64,
    rows: u64,
    ids: Option<Hash>,
    columns: Vec<ArtifactId>,
}

pub(crate) fn table(tx: &dyn Transaction, root: &str) -> Result<Table> {
    let table: Table =
        tx.get(Relation::Table, root)?.ok_or_else(|| Error::VersionGone("unknown table root".into()))?;
    if table.root.content != root {
        return Err(Error::PlanStale);
    }
    Ok(table)
}
impl Table {
    fn new(id: &LineageId, schema: &Schema) -> Result<Self> {
        if id.0.is_empty() {
            return Err(invalid("empty lineage"));
        }
        Ok(Self {
            root: TableRoot::default(),
            schema: schema.clone(),
            namespace: id.clone(),
            blocks: Tree::default(),
            membership: Tree::default(),
            keys: Tree::default(),
            columns: vec![Tree::default(); schema.len()],
            next_id: 0,
        })
    }

    fn block(&self, tx: &dyn Transaction, i: u64) -> Result<Block> {
        pages::load(tx, &self.blocks.at(tx, i)?)
    }
    fn keys(&self, batch: &RecordBatch) -> Result<Vec<Hash>> {
        codec::keys(
            &self
                .schema
                .iter()
                .zip(batch.columns())
                .filter(|(f, _)| f.key)
                .map(|(_, a)| a.clone())
                .collect::<Vec<_>>(),
        )
    }
    pub(crate) fn empty(id: &LineageId, schema: &Schema) -> Result<TableRoot> {
        let mut table = Self::new(id, schema)?;
        table.identify(None)?;
        Ok(table.root)
    }
    fn identify(&mut self, aligned: Option<&TableRoot>) -> Result<()> {
        let domain = digest("membership", [&self.namespace.0, &self.membership.0]);
        self.root.domain = domain;
        if let Some(parent) = aligned {
            if parent.rows != self.root.rows || parent.blocks != self.root.blocks {
                return Err(invalid("unaligned result"));
            }
            self.root.domain = parent.domain.clone();
        }
        let mut cols = Vec::new();
        for (field, tree) in self.schema.iter().zip(&self.columns) {
            cols.push(digest(
                "logical-column",
                [encode(&(&field.ty, field.key))?, tree.0.as_bytes().to_vec()],
            ));
        }
        self.root.columns = cols;
        self.root.content =
            digest("logical-table", [encode(&(&self.root.domain, &self.root.columns, self.root.rows))?]);
        Ok(())
    }
    fn save(&mut self, tx: &dyn Transaction, aligned: Option<&TableRoot>) -> Result<TableRoot> {
        self.identify(aligned)?;
        crate::availability::link(tx, &self.blocks.0, &self.root.content)?;
        if tx.lookup(Relation::Table, &self.root.content)?.is_none() {
            tx.put(Relation::Table, &self.root.content, self)?;
        }
        Ok(self.root.clone())
    }
    fn set_block(&mut self, tx: &dyn Transaction, i: u64, b: &Block) -> Result<()> {
        self.replace_blocks(tx, i, std::slice::from_ref(b))
    }
    fn replace_blocks(&mut self, tx: &dyn Transaction, start: u64, blocks: &[Block]) -> Result<()> {
        let mut pages = Map::new();
        let mut members = Map::new();
        let mut columns = vec![Map::new(); self.columns.len()];
        for (i, b) in blocks.iter().enumerate() {
            let slot = ordinal(start + i as u64);
            let page = pages::save(tx, b)?;
            let refs =
                b.columns.iter().filter(|id| !id.0.is_empty()).map(|id| id.0.as_str()).collect::<Vec<_>>();
            tx.attach(&page, &refs)?;
            pages.insert(slot.clone(), page);
            members.insert(slot.clone(), digest("members", [encode(&(b.start, b.rows, &b.ids))?]));
            for (changes, id) in columns.iter_mut().zip(&b.columns) {
                changes.insert(slot.clone(), id.0.clone());
            }
        }
        self.blocks.update_blocks(tx, pages)?;
        self.membership.update(tx, members)?;
        for (tree, changes) in self.columns.iter_mut().zip(columns) {
            tree.update(tx, changes)?;
        }
        Ok(())
    }
}

impl<S: ObjectStore> Store<S> {
    async fn persist_columns(&self, cols: &[ArrayRef]) -> Result<Vec<ArtifactId>> {
        let ids: Vec<_> = cols.iter().map(codec::column).collect::<Result<_>>()?;
        let missing = self.read(|tx, _| {
            let mut missing = Map::new();
            for (i, id) in ids.iter().enumerate() {
                if tx.lookup(Relation::Location, &id.0)?.is_none() {
                    missing.insert(id.clone(), i);
                }
            }
            Ok(missing)
        })?;
        let mut pack = Vec::new();
        let mut size = 0;
        for (i, id) in ids.iter().enumerate() {
            if missing.get(id) == Some(&i) {
                let bytes = codec::encode(cols[i].clone()).await?;
                if size + bytes.len() > 64 * MIB || pack.len() == 2048 {
                    self.upload("tables", &pack, false).await?;
                    pack.clear();
                    size = 0;
                }
                size += bytes.len();
                pack.push((id.clone(), bytes))
            }
        }
        self.upload("tables", &pack, false).await?;
        for (arr, column) in cols.iter().zip(&ids) {
            if let Some(descriptors) = arr.as_any().downcast_ref::<arrow_array::FixedSizeBinaryArray>()
                && descriptors.value_length() == 52
            {
                self.write(|tx, _| {
                    for data in descriptors.iter().flatten() {
                        let hash =
                            blake3::Hash::from_bytes(data[..32].try_into().unwrap()).to_hex().to_string();
                        let loc = crate::payload::location(tx, &ArtifactId(hash.clone()))?;
                        if loc.checksum != hash || loc.len.to_le_bytes() != data[44..] {
                            return Err(Error::PlanStale);
                        }
                        crate::availability::link(tx, &hash, &column.0)?;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(ids)
    }
    pub async fn ingest(&self, id: &LineageId, schema: &Schema, batch: &RecordBatch) -> Result<TableRoot> {
        self.build(id, schema, batch, None).await
    }
    pub async fn aligned(
        &self,
        parent: &TableRoot,
        schema: &Schema,
        batch: &RecordBatch,
    ) -> Result<TableRoot> {
        self.build(&LineageId(parent.domain.clone()), schema, batch, Some(parent)).await
    }
    async fn build(
        &self,
        id: &LineageId,
        schema: &Schema,
        batch: &RecordBatch,
        parent: Option<&TableRoot>,
    ) -> Result<TableRoot> {
        let mut table = Table::new(id, schema)?;
        if let Some(parent) = parent {
            self.align_blocks(&mut table, parent, batch).await?;
        } else {
            self.append_blocks(&mut table, batch).await?;
        }
        self.write(|tx, _| table.save(tx, parent))
    }
}
mod packs;
mod writer;
pub use writer::DenseWriter;
