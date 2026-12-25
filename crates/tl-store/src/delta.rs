//! Block-level commit delta reader for cursor-based table changefeeds.
//! Walks commits from `since` (exclusive) to branch head (inclusive), diffing
//! consecutive commit manifests via the radix block frontier so unchanged
//! blocks are never read from payload storage.
use crate::Store;
use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_select::take::take_record_batch;
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use tl_catalog::{ResolvedTable, TableRoot};
use tl_core::{Error, Map, Result};
use tl_graph::{Schema, TargetPort};
use tl_owner::CommitManifest;
use tl_run::CommitId;
use tl_storage::ObjectStore;
use tl_table::Pruning;
use tl_work::Scan;

const MAX_COMMIT_WALK: usize = 16_384;

/// Store-level delta summary for one commit on a target table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreCommitDelta {
    pub commit_id: CommitId,
    pub parent_commit_id: Option<CommitId>,
    pub rows_added: u64,
    pub rows_updated: u64,
    pub rows_deleted: u64,
}

fn resolve_table<'a>(manifest: &'a CommitManifest, target: &TargetPort) -> Option<&'a ResolvedTable> {
    let port = target.port.as_deref().unwrap_or("");
    manifest.nodes.get(&target.node)?.tables.get(port)
}

fn rows_equal(old: &RecordBatch, old_row: usize, new: &RecordBatch, new_row: usize) -> bool {
    if old.num_columns() != new.num_columns() {
        return false;
    }
    for col in 0..old.num_columns() {
        let a = old.column(col).slice(old_row, 1);
        let b = new.column(col).slice(new_row, 1);
        if a.as_ref() != b.as_ref() {
            return false;
        }
    }
    true
}

impl<S: ObjectStore + Clone + 'static> Store<S> {
    /// Walk commits on `branch` from `since` (exclusive) to the current branch
    /// head (inclusive) and return exact added/updated/deleted counts plus
    /// Arrow `RecordBatch` deltas for `table_port`.
    pub async fn commit_deltas(
        &self,
        branch: &str,
        table_port: TargetPort,
        since: Option<&CommitId>,
    ) -> Result<Vec<(StoreCommitDelta, Vec<RecordBatch>)>> {
        self.owner.check_grants()?;
        let head = self.head(branch)?;
        let Some(tip) = head.expected else {
            return if since.is_some() {
                Err(Error::VersionGone(format!("branch {branch} has no commits")))
            } else {
                Ok(Vec::new())
            };
        };
        if since == Some(&tip) {
            return Ok(Vec::new());
        }
        let chain = self.walk_commits(&tip, since)?;
        let mut prev_manifest = match since {
            Some(id) => Some(self.history().snapshot(id)?),
            None => None,
        };
        let mut out = Vec::new();
        for current in chain {
            let delta = self.diff_commit(prev_manifest.as_ref(), &current, &table_port).await?;
            if let Some(item) = delta {
                out.push(item);
            }
            prev_manifest = Some(current);
        }
        Ok(out)
    }

    fn walk_commits(&self, tip: &CommitId, since: Option<&CommitId>) -> Result<Vec<CommitManifest>> {
        let mut chain = Vec::new();
        let mut cursor = Some(tip.clone());
        while let Some(id) = cursor {
            if since == Some(&id) {
                chain.reverse();
                return Ok(chain);
            }
            if chain.len() >= MAX_COMMIT_WALK {
                return Err(Error::VersionGone("commit delta cursor exceeds walk bound".into()));
            }
            let manifest = self.history().snapshot(&id)?;
            cursor = manifest.parent.clone();
            chain.push(manifest);
        }
        if let Some(expected) = since {
            return Err(Error::VersionGone(format!("cursor commit {expected} is not an ancestor of {tip}")));
        }
        chain.reverse();
        Ok(chain)
    }

    async fn read_single_block(
        &self,
        root: &TableRoot,
        schema: &Schema,
        block: u64,
    ) -> Result<Option<RecordBatch>> {
        let projection: Vec<usize> = (0..schema.len()).collect();
        let mut batches: Vec<RecordBatch> = self
            .tables()
            .scan_window(
                Scan { root: &root.content, schema, projection: &projection },
                Some(Pruning::Blocks(block..block + 1)),
                None,
            )
            .try_collect()
            .await?;
        if batches.is_empty() {
            return Ok(None);
        }
        if batches.len() == 1 {
            return Ok(batches.pop());
        }
        let arrow_schema = batches[0].schema();
        let merged = arrow_select::concat::concat_batches(&arrow_schema, &batches)
            .map_err(|e| Error::Schema(e.to_string()))?;
        Ok(Some(merged))
    }

    async fn diff_commit(
        &self,
        before: Option<&CommitManifest>,
        after: &CommitManifest,
        target: &TargetPort,
    ) -> Result<Option<(StoreCommitDelta, Vec<RecordBatch>)>> {
        let old_tbl = before.and_then(|m| resolve_table(m, target));
        let new_tbl = resolve_table(after, target);
        let old_root = old_tbl.and_then(|t| t.root.as_ref());
        let new_root = new_tbl.and_then(|t| t.root.as_ref());
        if old_root.map(|r| &r.content) == new_root.map(|r| &r.content) {
            return Ok(None);
        }
        let mut changed = Vec::new();
        self.tables().changed_chunks(
            &[old_root.map(|r| r.content.clone()), new_root.map(|r| r.content.clone())],
            |block, hashes| {
                changed.push((block, hashes));
                Ok(())
            },
        )?;
        if changed.is_empty() {
            return Ok(None);
        }
        // Detect cross-block row relocation (e.g., compaction) where old blocks
        // disappear while earlier blocks grow with the same permanent row IDs.
        let relocated = changed.iter().any(|(_, [old, new])| old.is_some() && new.is_none())
            && changed.iter().any(|(_, [old, new])| old.is_some() && new.is_some());
        let (rows_added, rows_updated, rows_deleted, batches) = if relocated {
            self.diff_relocated(old_tbl, new_tbl, &changed).await?
        } else {
            self.diff_blocks(old_tbl, new_tbl, &changed).await?
        };
        if rows_added == 0 && rows_updated == 0 && rows_deleted == 0 && batches.is_empty() {
            return Ok(None);
        }
        Ok(Some((
            StoreCommitDelta {
                commit_id: after.id.clone(),
                parent_commit_id: after.parent.clone(),
                rows_added,
                rows_updated,
                rows_deleted,
            },
            batches,
        )))
    }

    async fn diff_blocks(
        &self,
        old_tbl: Option<&ResolvedTable>,
        new_tbl: Option<&ResolvedTable>,
        changed: &[(u64, [Option<String>; 2])],
    ) -> Result<(u64, u64, u64, Vec<RecordBatch>)> {
        let mut added = 0u64;
        let mut updated = 0u64;
        let mut deleted = 0u64;
        let mut batches = Vec::new();
        for &(block, ref hashes) in changed {
            match hashes {
                [None, Some(_)] => {
                    let tbl = new_tbl.ok_or(Error::PlanStale)?;
                    let root = tbl.root.as_ref().ok_or(Error::PlanStale)?;
                    if let Some(batch) = self.read_single_block(root, &tbl.schema, block).await?
                        && batch.num_rows() > 0
                    {
                        added += batch.num_rows() as u64;
                        batches.push(batch);
                    }
                }
                [Some(_), None] => {
                    let tbl = old_tbl.ok_or(Error::PlanStale)?;
                    let root = tbl.root.as_ref().ok_or(Error::PlanStale)?;
                    deleted += self.tables().row_ids(&root.content, block)?.len() as u64;
                }
                [Some(_), Some(_)] => {
                    let ot = old_tbl.ok_or(Error::PlanStale)?;
                    let nt = new_tbl.ok_or(Error::PlanStale)?;
                    let oroot = ot.root.as_ref().ok_or(Error::PlanStale)?;
                    let nroot = nt.root.as_ref().ok_or(Error::PlanStale)?;
                    let old_ids = self.tables().row_ids(&oroot.content, block)?;
                    let new_ids = self.tables().row_ids(&nroot.content, block)?;
                    if new_ids.is_empty() {
                        deleted += old_ids.len() as u64;
                        continue;
                    }
                    if old_ids.is_empty() {
                        if let Some(nb) = self.read_single_block(nroot, &nt.schema, block).await?
                            && nb.num_rows() > 0
                        {
                            added += nb.num_rows() as u64;
                            batches.push(nb);
                        }
                        continue;
                    }
                    let old_batch = self.read_single_block(oroot, &ot.schema, block).await?;
                    let new_batch = self.read_single_block(nroot, &nt.schema, block).await?;
                    let (Some(ob), Some(nb)) = (old_batch, new_batch) else {
                        continue;
                    };
                    let mut emit_positions = Vec::new();
                    let (mut i, mut j) = (0usize, 0usize);
                    while i < old_ids.len() && j < new_ids.len() {
                        if old_ids[i] == new_ids[j] {
                            if !rows_equal(&ob, i, &nb, j) {
                                updated += 1;
                                emit_positions.push(j as u64);
                            }
                            i += 1;
                            j += 1;
                        } else if old_ids[i] < new_ids[j] {
                            deleted += 1;
                            i += 1;
                        } else {
                            added += 1;
                            emit_positions.push(j as u64);
                            j += 1;
                        }
                    }
                    deleted += (old_ids.len() - i) as u64;
                    while j < new_ids.len() {
                        added += 1;
                        emit_positions.push(j as u64);
                        j += 1;
                    }
                    if !emit_positions.is_empty() {
                        let idx = UInt64Array::from(emit_positions);
                        let delta_batch =
                            take_record_batch(&nb, &idx).map_err(|e| Error::Schema(e.to_string()))?;
                        batches.push(delta_batch);
                    }
                }
                [None, None] => {}
            }
        }
        Ok((added, updated, deleted, batches))
    }

    /// Match rows across relocated blocks by permanent row ID so compaction
    /// commits produce zero spurious deletes or additions.
    async fn diff_relocated(
        &self,
        old_tbl: Option<&ResolvedTable>,
        new_tbl: Option<&ResolvedTable>,
        changed: &[(u64, [Option<String>; 2])],
    ) -> Result<(u64, u64, u64, Vec<RecordBatch>)> {
        let ot = old_tbl.ok_or(Error::PlanStale)?;
        let nt = new_tbl.ok_or(Error::PlanStale)?;
        let oroot = ot.root.as_ref().ok_or(Error::PlanStale)?;
        let nroot = nt.root.as_ref().ok_or(Error::PlanStale)?;
        let mut old_batches = Vec::new();
        let mut old_index = Map::<u64, (usize, usize)>::new();
        for &(block, ref hashes) in changed {
            if hashes[0].is_none() {
                continue;
            }
            let ids = self.tables().row_ids(&oroot.content, block)?;
            if ids.is_empty() {
                continue;
            }
            if let Some(b) = self.read_single_block(oroot, &ot.schema, block).await? {
                let slot = old_batches.len();
                for (pos, id) in ids.into_iter().enumerate() {
                    old_index.insert(id, (slot, pos));
                }
                old_batches.push(b);
            }
        }
        let mut added = 0u64;
        let mut updated = 0u64;
        let mut batches = Vec::new();
        for &(block, ref hashes) in changed {
            if hashes[1].is_none() {
                continue;
            }
            let ids = self.tables().row_ids(&nroot.content, block)?;
            if ids.is_empty() {
                continue;
            }
            let Some(nb) = self.read_single_block(nroot, &nt.schema, block).await? else {
                continue;
            };
            let mut emit = Vec::new();
            for (pos, id) in ids.into_iter().enumerate() {
                match old_index.remove(&id) {
                    Some((slot, old_pos)) => {
                        if !rows_equal(&old_batches[slot], old_pos, &nb, pos) {
                            updated += 1;
                            emit.push(pos as u64);
                        }
                    }
                    None => {
                        added += 1;
                        emit.push(pos as u64);
                    }
                }
            }
            if !emit.is_empty() {
                let idx = UInt64Array::from(emit);
                batches.push(take_record_batch(&nb, &idx).map_err(|e| Error::Schema(e.to_string()))?);
            }
        }
        let deleted = old_index.len() as u64;
        Ok((added, updated, deleted, batches))
    }
}
