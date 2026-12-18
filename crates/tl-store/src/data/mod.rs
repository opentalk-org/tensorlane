mod step;
pub use step::{MapPrefix, MapStep};
mod assignment;
pub use assignment::{JobAccess, JobBase, JobGrant};
mod codec;
mod descriptors;
mod edits;
pub use edits::StagedEdit;
mod filter;
mod gather;
mod identity;
mod layout;
mod literal;
mod patch;
mod positions;
mod reader;
use crate::{
    Store,
    db::{Relation, Transaction, encode},
    pages::{self, Tree, ordinal},
    payload::MIB,
};
use arrow_array::{ArrayRef, RecordBatch};
pub(crate) use reader::InspectionBudget;
use serde::{Deserialize, Serialize};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_graph::{LineageId, Schema};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
const BLOCK: usize = TableRoot::BLOCK_ROWS;
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Table {
    pub root: TableRoot,
    pub schema: Schema,
    namespace: LineageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identities: Option<Tree>,
    blocks: Tree,
    columns: Vec<Tree>,
    membership: Tree,
    keys: Tree,
    next_id: u64,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) inline_rows: Map<usize, u64>,
    #[serde(default)]
    checksum: Hash,
}
#[derive(Clone, Serialize, Deserialize)]
struct Block {
    start: u64,
    rows: u64,
    ids: Option<Hash>,
    columns: Vec<ArtifactId>,
}

pub(crate) fn table(tx: &dyn Transaction, root: &str) -> Result<Table> {
    let bytes =
        tx.lookup(Relation::Table, root)?.ok_or_else(|| Error::VersionGone("unknown table root".into()))?;
    Table::load(&bytes, root)
}
impl Table {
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
        let table: Self = crate::db::decode(bytes)?;
        if table.root.content != root || table.checksum != table.index_checksum()? {
            return Err(Error::PlanStale);
        }
        Ok(table)
    }

    fn new(id: &LineageId, schema: &Schema) -> Result<Self> {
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

    fn block(&self, tx: &dyn Transaction, i: u64) -> Result<Block> {
        pages::load_record(tx, &self.blocks.at(tx, i)?)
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
        let domain = digest(
            "membership",
            [&self.namespace.0, &self.membership.0].into_iter().chain(self.identities.iter().map(|t| &t.0)),
        );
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
        let content = encode(&(&self.root.domain, &self.root.columns, self.root.rows))?;
        // Equal survivors can have different high-water marks. Keep allocation
        // history out of the membership projection, but bind it to this table.
        self.root.content = if self.next_id == self.root.rows {
            digest("logical-table", [content])
        } else {
            digest("logical-table", [content.as_slice(), &self.next_id.to_le_bytes()])
        };
        Ok(())
    }
    fn save(&mut self, tx: &dyn Transaction, aligned: Option<&TableRoot>) -> Result<TableRoot> {
        self.identify(aligned)?;
        self.save_root(tx)
    }
    fn save_root(&mut self, tx: &dyn Transaction) -> Result<TableRoot> {
        crate::availability::link(tx, &self.blocks.0, &self.root.content)?;
        if let Some(bytes) = tx.lookup(Relation::Table, &self.root.content)? {
            Self::load(&bytes, &self.root.content)?;
        } else {
            self.checksum = self.index_checksum()?;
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
            let page = pages::save_record(tx, &encode(b)?)?;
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
            if let Some(desc) = descriptors::Descriptors::from(arr) {
                self.attach_blobs(column, desc.visible())?;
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
            codec::validate(schema, batch)?;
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
pub(crate) use writer::Writers;

#[cfg(test)]
#[path = "../tests/allocation.rs"]
mod allocation;
