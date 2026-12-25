//! Streams stage immutable blocks. Only the owner can publish their final
//! root, under the same authorization, branch, generation, epoch and term.
use crate::{
    edits::{EditBatch, Groups, Head, Table, TargetPort},
    jobs::Jobs,
};
use arrow_array::RecordBatch;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Schema;
use tl_owner::{Edit, ordinal_key};
use tl_pack::ReadGrant;
use tl_run::{CommitId, GitRevision, GitRun, Once};
use tl_storage::ObjectStore;
use tl_table::{Affected, GroupDelta, IssuedGrants};
use tl_work::UnitKey;

pub struct StagedEdit {
    pub(super) head: Head,
    pub(super) target: TargetPort,
    pub(super) root: TableRoot,
    pub(super) delta: Option<GroupDelta>,
    /// Accepted input rows.
    pub rows: u64,
    /// The requests this edit answers, each with its own rows.
    pub answers: Vec<(Once, u64)>,
}

/// A staged edit's table and accounting, before the owner publishes its root.
pub(super) struct Progress {
    pub(super) prior: Option<TableRoot>,
    pub(super) table: Table,
    pub(super) affected: Affected,
    pub(super) batches: u64,
    pub(super) rows: u64,
}

impl<S: ObjectStore> Jobs<'_, S> {
    pub fn blob_grants(self, source: &IssuedGrants, hashes: &[String]) -> Result<Vec<Option<ReadGrant>>> {
        tl_owner::blob_read_grants(self.owner, &source.approved, &Default::default(), hashes)
    }

    /// The source grants only descriptors linked to the protected table. Check
    /// identity and length before resolving any advisory location in this store.
    pub async fn materialize(
        self,
        namespace: tl_core::Hash,
        dependency: Option<(tl_run::Origin, String)>,
        schema: Schema,
        input: impl Stream<Item = Result<RecordBatch>> + Send,
        request: &mut crate::edits::BlobRequest<'_>,
    ) -> Result<tl_core::Hash> {
        let mut input = std::pin::pin!(input);
        let mut table = Table::new(&tl_graph::LineageId(namespace), &schema)?;
        let mut projection = dependency
            .map(|(origin, path)| {
                let derived = tl_history::history(self.owner).derived_namespace(&origin, &path)?;
                tl_table::Projection::new(&table, derived)
            })
            .transpose()?;
        while let Some(mut batch) = input.try_next().await? {
            self.owner.check_grants()?;
            let mut refs = tl_pack::References::default();
            for desc in batch.columns().iter().flat_map(tl_columns::visible_blobs) {
                if refs.insert_descriptor(desc)? >= 65536 {
                    return Err(invalid("blob transfer page too large"));
                }
            }
            if !refs.entries.is_empty() {
                let known = self.owner.read(|tx, f| tl_owner::blob_hints(&refs, tx, f.id()))?;
                let mut pending = refs.entries.as_slice();
                while !pending.is_empty() {
                    let mut size = 0;
                    let count = pending
                        .iter()
                        .take(128)
                        .take_while(|(_, len)| {
                            size = u64::saturating_add(size, *len);
                            size <= 64 << 20
                        })
                        .count()
                        .max(1);
                    let (page, rest) = pending.split_at(count);
                    let grants = request(page.iter().map(|(id, _)| id.0.clone()).collect()).await?;
                    if grants.len() != count {
                        return Err(Error::PlanStale);
                    }
                    let mut downloads = Vec::new();
                    let start = known.len() - pending.len();
                    for (i, (g, (id, len))) in grants.into_iter().zip(page).enumerate() {
                        match &g {
                            Some(g) if *g.checksum() == id.0 && g.bytes() == *len => (),
                            None if *len == 0 && id.0 == blake3::hash(&[]).to_hex().as_str() => (),
                            _ => return Err(Error::PlanStale),
                        }
                        if known[start + i].is_some() {
                            continue;
                        }
                        if *len > tl_pack::PART_BYTES {
                            self.owner.download_blob(g.ok_or(Error::PlanStale)?).await?;
                            continue;
                        }
                        downloads.push(async move {
                            match g {
                                Some(g) => g.download().await,
                                None => Ok(bytes::Bytes::new()),
                            }
                        });
                    }
                    let values = stream::iter(downloads).buffered(4).try_collect::<Vec<_>>().await?;
                    self.owner.pack_blobs(&values, false).await?;
                    pending = rest;
                }
                let mut columns = batch.columns().to_vec();
                tl_table::refresh_descriptors(self.owner, &mut columns)?;
                batch = RecordBatch::try_new(batch.schema(), columns).map_err(tl_core::runtime)?;
            }
            tl_table::tables(self.owner).append_blocks(&mut table, &batch).await?;
            if let Some(copy) = &mut projection
                && !copy.append(self.owner, &table, &batch)?
            {
                projection = None;
            }
        }
        self.owner.write(|tx, _| {
            let root = table.save(tx, None)?;
            if let Some(copy) = projection {
                copy.finish(tx, &table)?;
            }
            Ok(root.content)
        })
    }

    pub async fn edit(self, head: Head, target: TargetPort, change: Edit<RecordBatch>) -> Result<CommitId> {
        let one = |batch| stream::iter([Ok(batch)]);
        let change = match change {
            Edit::Append(b) => Edit::Append(one(b)),
            Edit::Upsert(b) => Edit::Upsert(one(b)),
            Edit::DeleteKeys(b) => Edit::DeleteKeys(one(b)),
            Edit::ById { delete, input } => Edit::ById { delete, input: one(input) },
            Edit::Replace { block, column, positions, values } => {
                Edit::Replace { block, column, positions, values: one(values) }
            }
        };
        let staged = self.stage(head, target, None, change).await?;
        tl_history::history(self.owner).commit_source(
            &staged.head,
            &staged.target.node,
            &staged.root,
            staged.delta,
            None,
            &[],
        )
    }

    pub async fn stage_edit<T: Into<EditBatch> + Send>(
        self,
        head: Head,
        target: TargetPort,
        schema: Schema,
        change: Edit<impl Stream<Item = Result<T>> + Send>,
    ) -> Result<StagedEdit> {
        self.stage(head, target, Some(schema), change).await
    }

    pub fn publish_edit(self, edit: StagedEdit, source: GitRun) -> Result<CommitId> {
        GitRevision::parse(&source.git_sha)?;
        if let Some(base) = &source.base_git_sha {
            GitRevision::parse(base)?;
        }
        if !source.run_id.is_empty() || !source.run_message.is_empty() || source.deps_overridden {
            return Err(invalid("expected a pinned edit source without a run"));
        }
        tl_history::history(self.owner).commit_source(
            &edit.head,
            &edit.target.node,
            &edit.root,
            edit.delta,
            Some(source),
            &edit.answers,
        )
    }
}

impl<S: ObjectStore> Jobs<'_, S> {
    pub(super) fn edit_table(
        self,
        head: &Head,
        target: &TargetPort,
        schema: Option<&Schema>,
    ) -> Result<(Option<TableRoot>, Table)> {
        if target.port.is_some() {
            return Err(invalid("source port required"));
        }
        let prior = tl_history::history(self.owner).source(head, &target.node)?;
        let (prior, t) = if let Some((root, names)) = prior {
            let mut t = self.owner.read(|tx, _| Table::open(tx, &root.content))?;
            if t.root != root || schema.is_some() && t.namespace != target.node {
                return Err(invalid("editable source lineage mismatch"));
            }
            if let Some(fields) = schema {
                tl_graph::check_stored(&names, fields)?;
            }
            t.schema = schema.cloned().unwrap_or(names);
            (Some(root), t)
        } else {
            let fields = schema.ok_or_else(|| invalid("missing editable source"))?;
            (None, Table::new(&target.node, fields)?)
        };
        Ok((prior, t))
    }

    async fn stage<T: Into<EditBatch> + Send>(
        self,
        head: Head,
        target: TargetPort,
        schema: Option<Schema>,
        change: Edit<impl Stream<Item = Result<T>> + Send>,
    ) -> Result<StagedEdit> {
        let (prior, mut t) = self.edit_table(&head, &target, schema.as_ref())?;
        let patch = !change.deleting() && !matches!(change, Edit::Append(_));
        let groups = self.owner.read(|tx, _| Groups::load(tx, &target.node, patch))?;
        let mut affected = Affected { groups, ..Default::default() };
        let append = matches!(change, Edit::Append(_));
        let delete = change.deleting();
        let by_id = change.by_id();
        let (mut batches, mut rows) = (0u64, 0u64);
        match change {
            Edit::Append(input)
            | Edit::Upsert(input)
            | Edit::DeleteKeys(input)
            | Edit::ById { input, .. } => {
                let mut input = std::pin::pin!(input);
                while let Some(batch) = input.try_next().await? {
                    self.owner.check_grants()?;
                    let mut batch: EditBatch = batch.into();
                    let ids = by_id
                        .then(|| tl_stream::take_row_selectors(&mut batch.rows, &t.schema, delete))
                        .transpose()?;
                    let batch = batch.stage(self.owner, &t.schema, !delete && schema.is_some()).await?;
                    if batch.num_rows() == 0 {
                        let fields = if delete && by_id {
                            tl_stream::edit_fields(&t.schema, true)
                        } else if delete {
                            t.schema.iter().filter(|f| f.key).cloned().collect()
                        } else {
                            t.schema.clone()
                        };
                        tl_columns::validate_batch(&fields, &batch)?;
                        continue;
                    }
                    batches += 1;
                    rows += batch.num_rows() as u64;
                    let batch = if !delete && schema.is_some() {
                        tl_pack::upload_blobs(self.owner, &t.schema, batch, false).await?
                    } else {
                        batch
                    };
                    if append {
                        affected.inserted(&batch)?;
                        tl_table::tables(self.owner).append_blocks(&mut t, &batch).await?;
                    } else {
                        self.keyed(&mut t, batch, ids, delete, &mut affected).await?;
                    }
                }
                if batches == 0 {
                    return Err(invalid("empty edit"));
                }
            }
            Edit::Replace { block, column, positions, values } => {
                let mut input = std::pin::pin!(values);
                let values = input.try_next().await?.ok_or_else(|| invalid("missing replacement"))?;
                let values = EditBatch::stage(values.into(), self.owner, &t.schema, false).await?;
                if values.num_columns() != 1 || input.try_next().await?.is_some() {
                    return Err(invalid("replacement requires one column"));
                }
                tl_table::tables(self.owner)
                    .replace(&mut t, block, column, &positions, values.column(0), Some(&mut affected))
                    .await?;
            }
        }
        self.finish_edit(head, target, Progress { prior, table: t, affected, batches, rows }, delete)
    }

    pub(super) fn finish_edit(
        self,
        head: Head,
        target: TargetPort,
        progress: Progress,
        delete: bool,
    ) -> Result<StagedEdit> {
        let Progress { prior, table: mut t, affected, batches, rows: input } = progress;
        let root = self.owner.write(|tx, _| t.save(tx, None))?;
        let Some(before) = prior else {
            return Ok(StagedEdit { head, target, root, delta: None, rows: input, answers: Vec::new() });
        };
        let growth = root.rows > before.rows;
        let start = before.blocks;
        let prefix = before.rows;
        let suffix = |tx: &dyn tl_db::Transaction, epoch| {
            // A stream can have several short tails. Use the actual size
            // of each logical block in that case, never the frame width.
            let rows = root.rows - prefix;
            let width = tl_table::BLOCK_ROWS as u64;
            let units = (start..root.blocks).map(|block| {
                let count = if batches == 1 {
                    (rows - (block - start) * width).min(width)
                } else {
                    t.block(tx, block)?.rows
                };
                Ok((UnitKey::Chunk(ordinal_key(block)), (0..count).collect()))
            });
            let selection = tl_owner::try_save_selection(tx, units, epoch)?;
            if selection.rows != rows {
                return Err(Error::PlanStale);
            }
            Ok(selection)
        };
        let delta = if growth && affected.rows.is_empty() {
            Some(self.owner.write(|tx, f| {
                let selection = suffix(tx, f.epoch())?;
                let mut delta = GroupDelta {
                    before,
                    selection,
                    tail: None,
                    groups: Vec::new(),
                    projected_groups: Vec::new(),
                    patch: None,
                    columns: Vec::new(),
                    append: true,
                };
                affected.groups.save(tx, f.epoch(), &mut delta)?;
                Ok(delta)
            })?)
        } else if root.content != before.content
            && !affected.rows.is_empty()
            && (delete || growth || root.domain == before.domain)
        {
            Some(self.owner.write(|tx, f| {
                let index = |rows: Map<u64, Vec<u64>>| {
                    let units = rows.into_iter().map(|(b, p)| (UnitKey::Chunk(ordinal_key(b)), p));
                    tl_owner::save_selection(tx, units, f.epoch())
                };
                let mut columns = Vec::new();
                let sets = tl_table::field_sets(tx, &target.node, affected.columns.len(), |column| {
                    affected.columns.contains_key(column)
                })?;
                for fields in sets {
                    let mut union = Map::<u64, Vec<u64>>::new();
                    for c in &fields {
                        for (block, rows) in &affected.columns[c] {
                            union.entry(*block).or_default().extend(rows);
                        }
                    }
                    for rows in union.values_mut() {
                        rows.sort_unstable();
                        rows.dedup();
                    }
                    if union != affected.rows {
                        columns.push((fields, index(union)?));
                    }
                }
                let tail = if growth {
                    // Single-value-column edits need no separate column mask.
                    let fields = if affected.columns.is_empty() {
                        t.schema.iter().enumerate().filter_map(|(i, f)| (!f.key).then_some(i)).collect()
                    } else {
                        affected.columns.keys().copied().collect()
                    };
                    Some((fields, suffix(tx, f.epoch())?))
                } else {
                    None
                };
                for (column, rows) in affected.columns {
                    if rows != affected.rows {
                        columns.push((vec![column], index(rows)?));
                    }
                }
                let mut delta = GroupDelta {
                    before,
                    selection: index(affected.rows)?,
                    columns,
                    groups: Vec::new(),
                    projected_groups: Vec::new(),
                    patch: None,
                    append: false,
                    tail,
                };
                affected.groups.save(tx, f.epoch(), &mut delta)?;
                Ok(delta)
            })?)
        } else {
            None
        };
        Ok(StagedEdit { head, target, root, delta, rows: input, answers: Vec::new() })
    }
}
