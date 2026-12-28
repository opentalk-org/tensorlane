//! A trusted joined node evaluates a hosted SQL slice over signed source
//! reads and streams dense blocks. The destination owner reserves every key,
//! checks the installed generation and appends the block before granting more.
use crate::assignment::block::received::ReceivedBlock;
use tl_columns::index_block_keys;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::{LineageId, Schema};
use tl_owner::{Owner, Reservation};
use tl_pack::WriteGrant;
use tl_storage::ObjectStore;
use tl_table::{Block, Table};

pub struct SliceWriter<S> {
    store: Owner<S>,
    namespace: Hash,
    table: Option<Table>,
    pending: Option<(Reservation, ReceivedBlock)>,
}

impl<S> SliceWriter<S> {
    pub fn new(store: Owner<S>, namespace: Hash) -> Self {
        Self { store, namespace, table: None, pending: None }
    }

    /// The trusted node reports the planned output schema before any rows.
    /// Blob descriptors in a slice would reference the source store. Copying
    /// them needs scoped blob grants, so such a slice must use a full pull.
    pub fn open(&mut self, schema: Schema) -> Result<()> {
        if self.table.is_some() || schema.is_empty() || schema.len() > 2048 {
            return Err(invalid("invalid slice schema"));
        }
        if let Some(field) = schema.iter().find(|f| f.ty.contains_blob()) {
            return Err(invalid(format!(
                "hosted slice column {} holds blobs; pull the complete snapshot instead",
                field.name
            )));
        }
        self.table = Some(Table::new(&LineageId(self.namespace.clone()), &schema)?);
        Ok(())
    }

    /// Seal the table only after the node reported a complete stream.
    pub fn finish(mut self) -> Result<Hash> {
        if self.pending.is_some() {
            return Err(Error::PlanStale);
        }
        let table = self.table.as_mut().ok_or(Error::PlanStale)?;
        self.store.write(|tx, _| Ok(table.save(tx, None)?.content))
    }
}

impl<S: ObjectStore> SliceWriter<S> {
    pub fn reserve(&mut self, info: ReceivedBlock) -> Result<WriteGrant> {
        if self.pending.is_some() || !info.block.keys.is_empty() {
            return Err(Error::PlanStale);
        }
        let table = self.table.as_ref().ok_or(Error::PlanStale)?;
        let len = info.validate(&table.schema, false)?;
        let pending = self.store.reserve_payload("tables")?;
        let grant = WriteGrant::issue(self.store.payloads().objects(), pending.key(), len)?;
        self.pending = Some((pending, info));
        Ok(grant)
    }

    pub async fn accept(&mut self, etag: String) -> Result<()> {
        let (pending, info) = self.pending.take().ok_or(Error::PlanStale)?;
        let meta = self.store.payloads().objects().head(pending.key()).await?;
        if meta.etag != etag {
            return Err(Error::PlanStale);
        }
        let t = self.table.as_mut().ok_or(Error::PlanStale)?;
        let index = t.root.blocks;
        self.store.write(|tx, f| {
            let entries =
                info.block.columns.iter().map(|(id, n, sum)| (id, *n, (*sum).into())).collect::<Vec<_>>();
            pending.attach(tx, f, meta, &entries, false)?;
            let rows = info.block.rows;
            for &i in &info.block.inline {
                *t.inline_rows.entry(i).or_default() += rows;
            }
            let mut block = Block { start: t.next_id, rows, bounds: info.block.bounds, ..Default::default() };
            block.columns = info.block.columns.into_iter().map(|(id, ..)| id).collect();
            let mut keys = Map::new();
            index_block_keys(&mut keys, index, info.block.keys)?;
            t.keys.insert_unique(tx, keys)?;
            t.root.blocks += 1;
            t.next_id = t.next_id.checked_add(rows).ok_or(Error::PlanStale)?;
            t.root.rows = t.root.rows.checked_add(rows).ok_or(Error::PlanStale)?;
            t.set_block(tx, index, &block)
        })
    }
}
