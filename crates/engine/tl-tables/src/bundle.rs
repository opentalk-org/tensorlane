//! Several small tables and values in one pack.
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Result, invalid, raw_hash, runtime};
use tl_types::{Extent, TableRoot};

use crate::WriteRequest;
use crate::blocks::{Chunk, check_schema, encode_chunk, pack_bytes, placed, split, threads};
use crate::edit::keys::key_column;
use crate::manifest::entry::Header;
use crate::manifest::{Edits, Index, Manifest, put};
use crate::store::{TableStore, spawned};
use crate::write::add_block;

/// A table whose chunks have no place yet.
struct Waiting {
    width: usize,
    /// Rows of each block.
    blocks: Vec<u64>,
}

impl TableStore {
    /// Write tables without blobs and primary keys, and byte strings, with a single upload unless they exceed
    /// the size of a pack. Returns the tables and the places of the values, in order.
    pub async fn write_bundle(
        &self,
        scope: &str,
        tables: Vec<WriteRequest>,
        values: Vec<Bytes>,
    ) -> Result<(Vec<TableRoot>, Vec<Extent>)> {
        let (mut waiting, mut columns) = (Vec::with_capacity(tables.len()), Vec::new());
        for WriteRequest { schema, batches, .. } in tables {
            if key_column(&schema).is_some() || schema.iter().any(|field| field.ty.contains_blob()) {
                return Err(invalid("only tables without blobs and primary keys can share a pack"));
            }
            batches.iter().try_for_each(|batch| check_schema(&schema, batch))?;
            let blocks = split(batches)?;
            columns.extend(blocks.iter().flat_map(|block| block.columns().to_vec()));
            let rows = blocks.iter().map(|block| block.num_rows() as u64).collect();
            waiting.push(Waiting { width: schema.len(), blocks: rows });
        }
        let encoding: Vec<_> = columns.into_iter().map(|array| spawned(encode_chunk(array))).collect();
        let chunks: Vec<Chunk> = stream::iter(encoding).buffered(threads()).try_collect().await?;
        let bodies = chunks.iter().map(|chunk| (chunk.data.clone(), chunk.hash));
        let bodies: Vec<_> =
            bodies.chain(values.into_iter().map(|data| (data.clone(), raw_hash(&data)))).collect();
        let mut places = pack_bytes(self, scope, bodies).await?.into_iter();
        let mut chunks = chunks.into_iter();
        let mut roots = Vec::with_capacity(waiting.len());
        for Waiting { width, blocks } in waiting {
            let mut edits: Edits = (0..width).map(|i| (Index::Column(i), Vec::new())).collect();
            let mut header = Header { scope_id: scope.to_owned(), ..Header::default() };
            for rows in blocks {
                let columns = chunks.by_ref().take(width).zip(places.by_ref());
                let columns =
                    columns.map(|(chunk, (pack, extent))| placed(scope, pack, &extent, &chunk.meta));
                add_block(&mut header, rows, "", &columns.collect::<Vec<_>>(), &mut edits)?;
            }
            edits.entry(Index::Rows).or_default().push(put(Vec::new(), &header)?);
            let table = Manifest::open(&TableRoot::default())?.edit(self, edits).await?;
            roots.push(table.seal(self, header.next_row_id).await?);
        }
        if chunks.next().is_some() {
            return Err(runtime("a chunk belongs to no table"));
        }
        Ok((roots, places.map(|(_, extent)| extent).collect()))
    }
}
