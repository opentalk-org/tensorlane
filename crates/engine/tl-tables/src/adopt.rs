//! Tables over blocks that a worker has stored already.
use tl_core::{Result, invalid};
use tl_graph::Field;
use tl_types::{BlockMeta, Extent, TableRoot};

use crate::blobs::BlobRefs;
use crate::blocks::placed;
use crate::edit::keys::key_column;
use crate::manifest::entry::{Header, blob_key, parse_pack_key};
use crate::manifest::{Edits, Index, Manifest, put};
use crate::store::TableStore;
use crate::write::add_block;

/// Consecutive blocks of the writer `lineage`. The extents list them block by block with their columns in order.
#[derive(Clone, Copy, Debug)]
pub struct StoredBlocks<'a> {
    pub extents: &'a [Extent],
    pub blocks: &'a [BlockMeta],
    pub lineage: &'a str,
}

/// A new table over stored blocks.
#[derive(Clone, Debug)]
pub struct AdoptRequest<'a> {
    /// Scope of the packs, which becomes that of the table.
    pub scope: &'a str,
    pub schema: &'a [Field],
    pub parts: &'a [StoredBlocks<'a>],
    /// Locations of all blobs in the rows.
    pub blobs: &'a BlobRefs,
}

impl TableStore {
    /// Whether `adopt_blocks` can make a table with these columns. An index of primary keys needs their values.
    pub fn adopts(schema: &[Field]) -> bool {
        key_column(schema).is_none() && !schema.is_empty()
    }

    /// Seal stored blocks into a table without reading or writing any of their data. Every pack has to be
    /// durable already.
    pub async fn adopt_blocks(&self, req: AdoptRequest<'_>) -> Result<TableRoot> {
        let AdoptRequest { scope, schema, parts, blobs } = req;
        if !Self::adopts(schema) {
            return Err(invalid("a table with a primary key has to be written from its rows"));
        }
        let mut edits: Edits = (0..schema.len()).map(|i| (Index::Column(i), Vec::new())).collect();
        let mut header = Header { scope_id: scope.to_owned(), ..Header::default() };
        for StoredBlocks { extents, blocks, lineage } in parts {
            if extents.len() != blocks.len() * schema.len() {
                return Err(invalid("a writer describes other blocks than it stored"));
            }
            for (block, extents) in blocks.iter().zip(extents.chunks(schema.len())) {
                if block.rows == 0 || block.columns.len() != schema.len() {
                    return Err(invalid("a stored block does not have the columns of its table"));
                }
                let columns = extents.iter().zip(&block.columns).map(|(extent, meta)| {
                    let pack = parse_pack_key(&extent.key).filter(|(owner, _)| *owner == scope);
                    let (_, pack) = pack.filter(|_| extent.origin == 0).ok_or_else(|| {
                        invalid(format!("{} is not a pack of scope {scope} in this store", extent.key))
                    })?;
                    Ok(placed(scope, pack, extent, meta))
                });
                let columns = columns.collect::<Result<Vec<_>>>()?;
                add_block(&mut header, block.rows, lineage, &columns, &mut edits)?;
            }
        }
        let described = |i: &usize| !blobs.is_empty() && schema[*i].ty.holds_descriptors();
        for column in (0..schema.len()).filter(described) {
            let entries = blobs.iter().map(|(key, extent)| put(blob_key(key), extent));
            edits.insert(Index::Blobs(column), entries.collect::<Result<_>>()?);
        }
        edits.entry(Index::Rows).or_default().push(put(Vec::new(), &header)?);
        Manifest::open(&TableRoot::default())?.edit(self, edits).await?.seal(self, header.next_row_id).await
    }
}
