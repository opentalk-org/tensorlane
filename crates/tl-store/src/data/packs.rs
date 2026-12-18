use super::{BLOCK, Block, MIB, Store, Table, codec, table};
use arrow_array::RecordBatch;
use tl_catalog::TableRoot;
use tl_core::{Map, Result, invalid};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;
const PACK_BLOCKS: usize = 64;

fn weight(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|a| a.to_data().get_slice_memory_size().unwrap_or(usize::MAX))
        .fold(0, usize::saturating_add)
}
impl<S: ObjectStore> Store<S> {
    pub(super) async fn align_blocks(
        &self,
        result: &mut Table,
        parent: &TableRoot,
        batch: &RecordBatch,
    ) -> Result<()> {
        codec::validate(&result.schema, batch)?;
        let source = self.read(|tx, _| table(tx, &parent.content))?;
        if source.root != *parent || parent.rows != batch.num_rows() as u64 {
            return Err(invalid("unaligned result"));
        }
        result.namespace = source.namespace.clone();
        self.pack(result, batch, Some(&source)).await?;
        result.next_id = source.next_id;
        Ok(())
    }
    pub(super) async fn append_blocks(&self, table: &mut Table, batch: &RecordBatch) -> Result<()> {
        codec::validate(&table.schema, batch)?;
        self.pack(table, batch, None).await
    }
    async fn pack(&self, t: &mut Table, batch: &RecordBatch, source: Option<&Table>) -> Result<()> {
        let mut offset = 0;
        let mut index = 0;
        let mut parts = Vec::new();
        let mut blocks = Vec::new();
        let mut bytes = 0;
        while offset < batch.num_rows() || source.is_some_and(|s| index < s.root.blocks) {
            let mut block = if let Some(source) = source {
                self.read(|tx, _| source.block(tx, index))?
            } else {
                let rows = BLOCK.min(batch.num_rows() - offset);
                Block { start: t.next_id + offset as u64, rows: rows as u64, ids: None, columns: Vec::new() }
            };
            let part = batch.slice(offset, block.rows as usize);
            let size = weight(&part);
            if size > 64 * MIB {
                return Err(invalid("use external blobs for oversized blocks"));
            }
            if bytes + size > 64 * MIB || blocks.len() == PACK_BLOCKS {
                self.flush_blocks(t, &mut blocks, &mut parts).await?;
                bytes = 0;
            }
            bytes += size;
            offset += part.num_rows();
            index += 1;
            block.columns.clear();
            parts.push(part);
            blocks.push(block);
        }
        self.flush_blocks(t, &mut blocks, &mut parts).await?;
        t.next_id += batch.num_rows() as u64;
        Ok(())
    }
    async fn flush_blocks(
        &self,
        t: &mut Table,
        blocks: &mut Vec<Block>,
        parts: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        if blocks.is_empty() {
            return Ok(());
        }
        // Place all ranges of a projected column next to each other.
        let mut cols = Vec::new();
        for column in 0..t.schema.len() {
            for part in parts.iter().filter(|part| part.num_rows() > 0) {
                cols.push(part.column(column).clone());
            }
        }
        let mut ids = self.persist_columns(&cols).await?.into_iter();
        for _ in 0..t.schema.len() {
            for b in blocks.iter_mut() {
                b.columns.push(if b.rows > 0 { ids.next().unwrap() } else { ArtifactId::default() });
            }
        }
        let mut keys = Map::new();
        for (i, part) in parts.iter().enumerate() {
            let index = t.root.blocks + i as u64;
            for (pos, key) in t.keys(part)?.into_iter().enumerate() {
                if keys.insert(key, format!("{index}:{pos}")).is_some() {
                    return Err(invalid("duplicate primary key"));
                }
            }
        }
        self.write(|tx, _| {
            t.keys.insert_unique(tx, keys)?;
            t.replace_blocks(tx, t.root.blocks, blocks)
        })?;
        t.root.rows += blocks.iter().map(|b| b.rows).sum::<u64>();
        t.root.blocks += blocks.len() as u64;
        blocks.clear();
        parts.clear();
        Ok(())
    }
}
