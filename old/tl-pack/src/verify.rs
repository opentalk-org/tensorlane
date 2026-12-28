//! A joined worker checks the exact decoded columns before import.
use crate::{PART_BYTES, ReadGrant};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_columns::index_block_keys;
use tl_core::{Error, Hash, Map, Result, invalid, runtime};
use tl_graph::Schema;
use tl_run::ArtifactId;

/// Blob sizes by digest, for each column that links them.
pub type BlobLinks = Map<Hash, Map<Hash, u64>>;

type Layout = (Schema, Vec<u64>, Hash, Map<usize, u64>, Option<Arc<Vec<Vec<String>>>>);

#[derive(Serialize, Deserialize)]
pub struct VerifyPack {
    pub tables: Vec<Layout>,
    pub links: BlobLinks,
    pub reads: Vec<(ArtifactId, ReadGrant)>,
}

/// The digest of a source table's whole primary-key index.
pub fn primary_key_root(keys: &Map<Hash, String>) -> Result<Hash> {
    Ok(tl_core::digest("push-key-index", [serde_json::to_vec(keys).map_err(runtime)?]))
}

impl VerifyPack {
    pub async fn verify(self) -> Result<()> {
        let mut reads = self.reads.into_iter();
        let mut links = BlobLinks::new();
        let mut size = 0;
        for (schema, blocks, expected, inline, literal) in self.tables {
            let mut physical = Map::new();
            let mut keys = Map::new();
            for (index, rows) in blocks.into_iter().enumerate() {
                if rows == 0 {
                    continue;
                }
                let literal = literal
                    .as_ref()
                    .map(|cells| {
                        let page = cells.chunks(TableRoot::BLOCK_ROWS).nth(index).ok_or(Error::PlanStale)?;
                        tl_columns::decode_literal(&schema, page)
                    })
                    .transpose()?;
                let mut key_columns = Vec::new();
                for (i, field) in schema.iter().enumerate() {
                    let (id, read) = reads.next().ok_or(Error::PlanStale)?;
                    let array = tl_columns::decode_column(read.download().await?).await?;
                    tl_columns::validate_values(&field.ty, &array)?;
                    if array.len() as u64 != rows || tl_columns::column_id(&array)? != id {
                        return Err(invalid("uploaded column differs from source"));
                    }
                    if let Some(data) = &literal
                        && tl_columns::column_id(data.column(i))? != id
                    {
                        return Err(invalid("uploaded literal differs from the pinned source"));
                    }
                    if field.ty.holds_descriptors() {
                        if tl_columns::has_inline_blobs(&field.ty, array.data_type()) {
                            *physical.entry(i).or_insert(0u64) += rows;
                        }
                        for d in tl_columns::visible_blobs(&array) {
                            let hash =
                                blake3::Hash::from_bytes(d[..32].try_into().unwrap()).to_hex().to_string();
                            let len = u64::from_le_bytes(d[44..].try_into().unwrap());
                            if self.links.get(&id.0).and_then(|l| l.get(&hash)) != Some(&len) {
                                return Err(invalid("blob outside approved closure"));
                            }
                            if links.entry(id.0.clone()).or_default().insert(hash, len).is_none() {
                                size += 1;
                                if size > 4096 {
                                    return Err(Error::PlanStale);
                                }
                            }
                        }
                    }
                    if field.key {
                        key_columns.push(array);
                    }
                }
                index_block_keys(&mut keys, index as u64, tl_columns::hash_rows(&key_columns)?)?;
            }
            if primary_key_root(&keys)? != expected || physical != inline {
                return Err(invalid("inconsistent source index or layout"));
            }
        }
        if links != self.links {
            return Err(invalid("unexpected blob references"));
        }
        for (blob, len, _) in linked_artifacts(&links)? {
            if len == 0 {
                continue;
            }
            let (id, read) = reads.next().ok_or(Error::PlanStale)?;
            if id != blob || read.bytes() != len || *read.checksum() != id.0 {
                return Err(invalid("invalid uploaded blob"));
            }
            read.verify().await?;
        }
        if reads.next().is_some() {
            return Err(invalid("extra uploaded column"));
        }
        Ok(())
    }
}

/// Every linked blob once, within the transfer budget.
pub fn linked_artifacts(links: &BlobLinks) -> Result<Vec<(ArtifactId, u64, Hash)>> {
    let mut sizes = Map::new();
    if links.values().map(Map::len).sum::<usize>() > 4096 {
        return Err(invalid("too many blob references in push"));
    }
    for (id, size) in links.values().flatten() {
        if blake3::Hash::from_hex(id).is_err()
            || (*size == 0 && id != blake3::hash(&[]).to_hex().as_str())
            || sizes.insert(id, *size).is_some_and(|prev| prev != *size)
        {
            return Err(invalid("inconsistent blob inventory"));
        }
    }
    if sizes.len() > 256
        || sizes.values().map(|n| n.div_ceil(PART_BYTES)).fold(0u64, u64::saturating_add) > 512
    {
        return Err(invalid("push exceeds transfer budget"));
    }
    Ok(sizes.into_iter().map(|(id, size)| (ArtifactId(id.clone()), size, id.clone())).collect())
}
