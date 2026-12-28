//! Background compaction for fragmented `external` tables.
//! Consolidates small micro-batch blocks into target-sized Lance blocks while
//! preserving permanent row IDs, ordering, primary keys, and high-water marks.
use crate::collector::Collector;
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, cast::AsArray, types::Float64Type};
use arrow_row::{RowConverter, SortField};
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_db::{Relation, Transaction, decode, encode};
use tl_graph::{LineageId, Schema, TargetPort, TypeSpec};
use tl_owner::{Tree, ordinal_key};
use tl_run::{ArtifactId, CommitId};
use tl_storage::ObjectStore;
use tl_table::Pruning;
use tl_work::Scan;

const BLOCK_ROWS: usize = TableRoot::BLOCK_ROWS;
const MAX_BLOCK_BYTES: usize = 64 * 1024 * 1024;
const BOUNDS_WIDTH: usize = 32;

/// Wire-compatible mirror of `tl_table::Table` verified via `data::table`
/// round-trip immediately on write.
#[derive(Serialize, Deserialize)]
struct StoredTable {
    root: TableRoot,
    schema: Schema,
    namespace: LineageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identities: Option<Tree>,
    blocks: Tree,
    columns: Vec<Tree>,
    membership: Tree,
    keys: Tree,
    next_id: u64,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    inline_rows: Map<usize, u64>,
    #[serde(default)]
    checksum: Hash,
}

#[derive(Clone, Serialize, Deserialize)]
struct CompactBounds(usize, ArtifactId, i64, i64);

#[derive(Default, Serialize, Deserialize)]
struct StoredBlock {
    start: u64,
    rows: u64,
    ids: Option<Hash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    visibility: Option<Hash>,
    columns: Vec<ArtifactId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bounds: Vec<CompactBounds>,
}

fn is_inline_blob(ty: &TypeSpec, actual: &DataType) -> bool {
    match (ty, actual) {
        (TypeSpec::Nullable(inner), _) => is_inline_blob(inner, actual),
        (TypeSpec::List(inner), DataType::List(item)) => is_inline_blob(inner, item.data_type()),
        (TypeSpec::Record(_, fields), DataType::Struct(parts)) => {
            fields.iter().zip(parts).any(|(f, p)| is_inline_blob(&f.ty, p.data_type()))
        }
        (TypeSpec::Blob, DataType::Binary) => true,
        _ => false,
    }
}

fn collect_bounds(page: &RecordBatch, ids: &[ArtifactId]) -> Vec<CompactBounds> {
    page.columns()
        .iter()
        .zip(ids)
        .take(BOUNDS_WIDTH)
        .enumerate()
        .filter_map(|(i, (col, id))| {
            let mut vals: Box<dyn Iterator<Item = i64>> = match col.data_type() {
                DataType::Int64 => {
                    Box::new(col.as_any().downcast_ref::<arrow_array::Int64Array>()?.iter().flatten())
                }
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => Box::new(
                    col.as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>()?.iter().flatten(),
                ),
                _ => return None,
            };
            let first = vals.next()?;
            let (lo, hi) = vals.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
            Some(CompactBounds(i, id.clone(), lo, hi))
        })
        .collect()
}

fn hash_keys(schema: &Schema, batch: &RecordBatch) -> Result<Vec<Hash>> {
    let raw: Vec<ArrayRef> =
        schema.iter().zip(batch.columns()).filter(|(f, _)| f.key).map(|(_, a)| a.clone()).collect();
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(raw.len());
    for a in raw {
        if a.null_count() > 0 {
            return Err(invalid("null key"));
        }
        if a.data_type() == &DataType::Float64 {
            let vals = a.as_primitive::<Float64Type>().values();
            if vals.iter().any(|v| !v.is_finite()) {
                return Err(invalid("non-finite key"));
            }
            cols.push(Arc::new(Float64Array::from_iter_values(
                vals.iter().map(|&v| if v == 0.0 { 0.0 } else { v }),
            )));
        } else {
            cols.push(a);
        }
    }
    let fields = cols.iter().map(|a| SortField::new(a.data_type().clone())).collect();
    let converter = RowConverter::new(fields).map_err(|e| Error::Runtime(e.to_string()))?;
    let rows = converter.convert_columns(&cols).map_err(|e| Error::Runtime(e.to_string()))?;
    let mut prefix = String::new();
    for c in cols {
        prefix.push_str(&format!("{:?};", c.data_type()));
    }
    Ok(rows.iter().map(|r| digest("key-arrow-row-59", [prefix.as_bytes(), r.as_ref()])).collect())
}

fn encode_block_ids(tx: &dyn Transaction, live: &[u64]) -> Result<(u64, Option<Hash>, Option<Hash>)> {
    if live.len() > BLOCK_ROWS || live.windows(2).any(|p| p[0] >= p[1]) {
        return Err(Error::PlanStale);
    }
    let start = live.first().copied().unwrap_or(0);
    if live.windows(2).all(|pair| pair[0].checked_add(1) == Some(pair[1])) {
        return Ok((start, None, None));
    }
    let span = live
        .last()
        .ok_or(Error::PlanStale)?
        .checked_sub(start)
        .and_then(|n| n.checked_add(1))
        .ok_or(Error::PlanStale)?;
    if span <= live.len() as u64 * 20 {
        let mut bits = vec![0u8; span.div_ceil(8) as usize];
        for &position in live {
            let offset = (position - start) as usize;
            bits[offset / 8] |= 1 << (offset % 8);
        }
        let visibility = Some(tl_owner::save_page_bytes(tx, &bits)?);
        let ids = Some(tl_owner::page_address(&encode(&live)?));
        Ok((start, ids, visibility))
    } else {
        Ok((start, Some(tl_owner::save_page(tx, &live)?), None))
    }
}

fn identify_table(table: &mut StoredTable) -> Result<()> {
    table.root.domain = digest(
        "membership",
        [&table.namespace.0, &table.membership.0].into_iter().chain(table.identities.iter().map(|t| &t.0)),
    );
    table.root.row_ids = None;
    table.root.columns = table
        .schema
        .iter()
        .zip(&table.columns)
        .map(|(f, tree)| Ok(digest("logical-column", [encode(&(&f.ty, f.key))?, tree.0.as_bytes().to_vec()])))
        .collect::<Result<_>>()?;
    table.root.shape = digest("shape-v1", [table.membership.0.as_bytes(), &table.root.rows.to_le_bytes()]);
    let content = encode(&(&table.root.domain, &table.root.columns, table.root.rows))?;
    table.root.content = if table.next_id == table.root.rows {
        digest("logical-table", [content])
    } else {
        digest("logical-table", [content.as_slice(), &table.next_id.to_le_bytes()])
    };
    let encoded = encode(&(
        &table.root,
        &table.schema,
        &table.namespace,
        &table.blocks,
        &table.columns,
        &table.membership,
        &table.keys,
        &table.next_id,
        &table.inline_rows,
    ))?;
    table.checksum = match &table.identities {
        Some(tree) => digest("table-index-v3", [encoded.as_slice(), tree.0.as_bytes()]),
        None => digest("table-index-v2", [encoded]),
    };
    Ok(())
}

fn merge_chunks(batches: Vec<RecordBatch>, ids: Vec<Vec<u64>>) -> Result<Vec<(RecordBatch, Vec<u64>)>> {
    let mut out = Vec::new();
    let (mut pb, mut pi, mut pr, mut pbytes) = (Vec::<RecordBatch>::new(), Vec::new(), 0usize, 0usize);
    let flush = |pb: &mut Vec<RecordBatch>,
                 pi: &mut Vec<u64>,
                 pr: &mut usize,
                 pbytes: &mut usize,
                 out: &mut Vec<(RecordBatch, Vec<u64>)>|
     -> Result<()> {
        if pb.is_empty() {
            return Ok(());
        }
        let schema = pb[0].schema();
        let merged = if pb.len() == 1 {
            pb.pop().unwrap()
        } else {
            let batch = concat_batches(&schema, pb.iter()).map_err(|e| Error::Schema(e.to_string()))?;
            pb.clear();
            batch
        };
        out.push((merged, std::mem::take(pi)));
        (*pr, *pbytes) = (0, 0);
        Ok(())
    };
    for (batch, mut block_ids) in batches.into_iter().zip(ids) {
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            let space = BLOCK_ROWS.saturating_sub(pr);
            if space == 0 {
                flush(&mut pb, &mut pi, &mut pr, &mut pbytes, &mut out)?;
                continue;
            }
            let take_n = space.min(batch.num_rows() - offset);
            let slice = batch.slice(offset, take_n);
            let bytes = tl_pack::visible_bytes(&slice);
            if !pb.is_empty() && pbytes + bytes > MAX_BLOCK_BYTES {
                flush(&mut pb, &mut pi, &mut pr, &mut pbytes, &mut out)?;
                continue;
            }
            pb.push(slice);
            let tail = block_ids.split_off(take_n);
            pi.extend(block_ids);
            block_ids = tail;
            pr += take_n;
            pbytes += bytes;
            offset += take_n;
        }
    }
    flush(&mut pb, &mut pi, &mut pr, &mut pbytes, &mut out)?;
    Ok(out)
}

impl<S: ObjectStore + Clone + 'static> Collector<'_, S> {
    /// Merge fragmented small blocks of an `external` table into consolidated
    /// Lance blocks while preserving permanent row IDs, ordering, primary keys,
    /// and high-water marks. Publishes a data-only commit reusing parent `git_sha`.
    pub async fn compact_external(
        self,
        branch: &str,
        target: TargetPort,
        min_blocks: usize,
    ) -> Result<Option<CommitId>> {
        self.owner.check_grants()?;
        if target.port.is_some() {
            return Err(invalid("compaction requires an editable source table"));
        }
        let head = self.owner.head(branch)?;
        let Some((prior_root, names)) = tl_history::history(self.owner).source(&head, &target.node)? else {
            return Ok(None);
        };
        let threshold = min_blocks.max(2) as u64;
        let ideal = if prior_root.rows == 0 { 0 } else { prior_root.rows.div_ceil(BLOCK_ROWS as u64) };
        if prior_root.blocks < threshold || prior_root.blocks <= ideal {
            return Ok(None);
        }
        let mut old: StoredTable = self.owner.read(|tx, _| {
            let bytes = tx
                .lookup(Relation::Table, &prior_root.content)?
                .ok_or_else(|| Error::VersionGone("unknown table root".into()))?;
            decode(&bytes)
        })?;
        old.schema = names;
        let projection: Vec<usize> = (0..old.schema.len()).collect();
        let (mut raw_batches, mut raw_ids) = (Vec::new(), Vec::new());
        for idx in 0..prior_root.blocks {
            let ids = tl_table::tables(self.owner).row_ids(&prior_root.content, idx)?;
            if ids.is_empty() {
                continue;
            }
            let parts: Vec<RecordBatch> = tl_table::tables(self.owner)
                .scan_window(
                    Scan { root: &prior_root.content, schema: &old.schema, projection: &projection },
                    Some(Pruning::Blocks(idx..idx + 1)),
                    None,
                )
                .try_collect()
                .await?;
            if parts.is_empty() {
                continue;
            }
            let arrow_schema = parts[0].schema();
            let batch = if parts.len() == 1 {
                parts.into_iter().next().unwrap()
            } else {
                concat_batches(&arrow_schema, parts.iter()).map_err(|e| Error::Schema(e.to_string()))?
            };
            if batch.num_rows() != ids.len() {
                return Err(Error::PlanStale);
            }
            raw_batches.push(batch);
            raw_ids.push(ids);
        }
        let chunks = merge_chunks(raw_batches, raw_ids)?;
        if chunks.len() as u64 >= prior_root.blocks {
            return Ok(None);
        }
        let mut persisted_cols = Vec::with_capacity(chunks.len());
        let mut inline_rows = Map::<usize, u64>::new();
        for (batch, _) in &chunks {
            for (i, (field, arr)) in old.schema.iter().zip(batch.columns()).enumerate() {
                if is_inline_blob(&field.ty, arr.data_type()) {
                    *inline_rows.entry(i).or_default() += batch.num_rows() as u64;
                }
            }
            persisted_cols.push(tl_table::tables(self.owner).persist_columns(batch.columns()).await?);
        }
        let new_root = self.owner.write(|tx, _| {
            let (mut blocks_tree, mut membership, mut keys_tree) =
                (Tree::default(), Tree::default(), Tree::default());
            let mut col_trees = vec![Tree::default(); old.schema.len()];
            let (mut page_updates, mut member_updates, mut key_updates) =
                (Map::new(), Map::new(), Map::new());
            let mut col_updates = vec![Map::new(); old.schema.len()];
            let mut total_rows = 0u64;
            for (idx, ((batch, live_ids), col_ids)) in chunks.iter().zip(persisted_cols).enumerate() {
                let (start, ids, visibility) = encode_block_ids(tx, live_ids)?;
                let rows = batch.num_rows() as u64;
                total_rows += rows;
                let block = StoredBlock {
                    start,
                    rows,
                    ids: ids.clone(),
                    visibility,
                    columns: col_ids.clone(),
                    bounds: collect_bounds(batch, &col_ids),
                };
                let page_hash = tl_owner::save_record(tx, &encode(&block)?)?;
                let refs: Vec<&str> =
                    col_ids.iter().filter(|id| !id.0.is_empty()).map(|id| id.0.as_str()).collect();
                tx.attach(&page_hash, &refs)?;
                let slot = ordinal_key(idx as u64);
                page_updates.insert(slot.clone(), page_hash);
                member_updates.insert(
                    slot.clone(),
                    digest("members", [encode(&(if rows == 0 { 0 } else { start }, rows, &ids))?]),
                );
                for (col_map, id) in col_updates.iter_mut().zip(&col_ids) {
                    col_map.insert(slot.clone(), id.0.clone());
                }
                for (pos, key) in hash_keys(&old.schema, batch)?.into_iter().enumerate() {
                    if key_updates.insert(key, format!("{idx}:{pos}")).is_some() {
                        return Err(invalid("duplicate primary key during compaction"));
                    }
                }
            }
            blocks_tree.update_blocks(tx, page_updates)?;
            membership.update(tx, member_updates)?;
            for (tree, changes) in col_trees.iter_mut().zip(col_updates) {
                tree.update(tx, changes)?;
            }
            keys_tree.insert_unique(tx, key_updates)?;
            let mut next = StoredTable {
                root: TableRoot { rows: total_rows, blocks: chunks.len() as u64, ..Default::default() },
                schema: old.schema.clone(),
                namespace: old.namespace.clone(),
                identities: old.identities.clone(),
                blocks: blocks_tree,
                columns: col_trees,
                membership,
                keys: keys_tree,
                next_id: old.next_id,
                inline_rows,
                checksum: Hash::new(),
            };
            identify_table(&mut next)?;
            if tx.lookup(Relation::Table, &next.root.content)?.is_none() {
                tl_owner::link_parent(tx, &next.blocks.0, &next.root.content)?;
                tx.put(Relation::Table, &next.root.content, &next)?;
            }
            let verified = tl_table::Table::open(tx, &next.root.content)?;
            if verified.root != next.root {
                return Err(Error::PlanStale);
            }
            Ok(next.root)
        })?;
        Ok(Some(tl_history::history(self.owner).commit_source(
            &head,
            &target.node,
            &new_root,
            None,
            None,
            &[],
        )?))
    }
}
