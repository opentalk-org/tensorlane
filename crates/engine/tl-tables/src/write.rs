//! New tables, and the append half of edits.
use arrow_array::RecordBatch;
use futures_util::future::try_join;
use tl_columns::has_blob_descriptors;
use tl_core::{Map, Result};
use tl_graph::Field;
use tl_types::{TableRoot, VisibilityMask};

use crate::WriteRequest;
use crate::blobs::BlobRefs;
use crate::blocks::{Uploads, check_schema, split, write_blocks};
use crate::edit::keys::{key_column, key_places};
use crate::manifest::entry::{ColBlock, Header, RowBlock, blob_key, block_key};
use crate::manifest::{Edits, Index, Manifest, put};
use crate::store::TableStore;

/// What the writer knows about its rows beyond their values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteContext {
    /// Producer of the rows, shown as their `_source`.
    pub writer_lineage: String,
    /// Locations of the blobs in each column. Every descriptor needs one.
    pub blobs: Map<usize, BlobRefs>,
}

/// Rows to add to a table.
pub(crate) struct Append<'a> {
    pub schema: &'a [Field],
    pub blocks: Vec<RecordBatch>,
    pub context: &'a WriteContext,
}

impl TableStore {
    /// `write_table` for rows with stored blobs or a known producer.
    pub async fn write_table_with(&self, req: WriteRequest, context: &WriteContext) -> Result<TableRoot> {
        // Persistence decides how a table is read and kept, not how it is stored.
        let WriteRequest { scope, schema, persist: _, batches } = req;
        for batch in &batches {
            check_schema(&schema, batch)?;
        }
        let rows = batches.iter().map(|batch| batch.num_rows() as u64).sum();
        let blocks = split(batches)?;
        let mut edits: Edits = (0..schema.len()).map(|i| (Index::Column(i), Vec::new())).collect();
        edits.insert(Index::Rows, Vec::new());
        if let Some(column) = key_column(&schema) {
            let places = key_places(&blocks, column, 0)?;
            let keys = places.into_iter().map(|(key, place)| put(key, &place));
            edits.insert(Index::Keys(column), keys.collect::<Result<_>>()?);
        }
        let empty = Manifest::open(&TableRoot::default())?;
        let append = Append { schema: &schema, blocks, context };
        let mut header = Header { scope_id: scope, ..Header::default() };
        let mut uploads = Uploads::default();
        self.append(&empty, &mut header, append, &mut edits, &mut uploads).await?;
        let index = async { empty.edit(self, edits).await?.seal(self, rows).await };
        Ok(try_join(index, uploads.finish()).await?.0)
    }

    /// Store blocks after `header`, which moves past them, and add their entries to `edits`.
    pub(crate) async fn append(
        &self,
        manifest: &Manifest,
        header: &mut Header,
        append: Append<'_>,
        edits: &mut Edits,
        uploads: &mut Uploads,
    ) -> Result<()> {
        let Append { schema, blocks, context } = append;
        for column in 0..schema.len() {
            if !blocks.iter().any(|block| has_blob_descriptors(block.column(column).data_type())) {
                continue;
            }
            let none = BlobRefs::new();
            let given = context.blobs.get(&column).unwrap_or(&none);
            let index = edits.entry(Index::Blobs(column)).or_default();
            for batch in &blocks {
                for (key, extent) in self.lookup(manifest, column, given, batch.column(column)).await? {
                    index.push(put(blob_key(&key), &extent)?);
                }
            }
        }
        let counts: Vec<_> = blocks.iter().map(|block| block.num_rows() as u64).collect();
        let placed = write_blocks(self, &header.scope_id, blocks, uploads).await?;
        for (rows, columns) in counts.into_iter().zip(placed) {
            add_block(header, rows, &context.writer_lineage, &columns, edits)?;
        }
        edits.entry(Index::Rows).or_default().push(put(Vec::new(), header)?);
        Ok(())
    }
}

/// Add the entries of one stored block and advance the header past it.
pub(crate) fn add_block(
    header: &mut Header,
    rows: u64,
    writer_lineage: &str,
    columns: &[ColBlock],
    edits: &mut Edits,
) -> Result<()> {
    let key = block_key(header.next_block);
    let row = RowBlock {
        start_row_id: header.next_row_id,
        rows,
        visibility: VisibilityMask::Dense,
        overlays: Vec::new(),
        writer_lineage: writer_lineage.to_owned(),
    };
    edits.entry(Index::Rows).or_default().push(put(key.clone(), &row)?);
    for (i, entry) in columns.iter().enumerate() {
        edits.entry(Index::Column(i)).or_default().push(put(key.clone(), entry)?);
    }
    header.next_block += 1;
    header.next_row_id += rows;
    Ok(())
}
