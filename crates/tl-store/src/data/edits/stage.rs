//! Streams stage immutable blocks. Only the owner can publish their final
//! root, under the same authorization, branch, generation, epoch and term.
use super::{Affected, Groups, Head, Store, Table, TargetPort, table};
use crate::{Edit, Editable, history::Delta, pages::ordinal};
use arrow_array::RecordBatch;
use futures::{Stream, TryStreamExt, stream};
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Schema;
use tl_run::{CommitId, GitRevision, GitRun};
use tl_storage::ObjectStore;
use tl_work::UnitKey;

pub struct StagedEdit {
    head: Head,
    target: TargetPort,
    root: TableRoot,
    delta: Option<Delta>,
}

impl<S: ObjectStore> Editable for Store<S> {
    async fn edit(&self, head: Head, target: TargetPort, change: Edit<RecordBatch>) -> Result<CommitId> {
        let one = |batch| stream::iter([Ok(batch)]);
        let change = match change {
            Edit::Append(b) => Edit::Append(one(b)),
            Edit::Upsert(b) => Edit::Upsert(one(b)),
            Edit::DeleteKeys(b) => Edit::DeleteKeys(one(b)),
            Edit::Replace { block, column, positions, values } => {
                Edit::Replace { block, column, positions, values: one(values) }
            }
        };
        let staged = self.stage(head, target, None, change).await?;
        self.commit_source(&staged.head, &staged.target.node, &staged.root, staged.delta, None)
    }

    async fn stage_edit(
        &self,
        head: Head,
        target: TargetPort,
        schema: Schema,
        change: Edit<impl Stream<Item = Result<RecordBatch>> + Send>,
    ) -> Result<StagedEdit> {
        self.stage(head, target, Some(schema), change).await
    }

    fn publish_edit(&self, edit: StagedEdit, source: GitRun) -> Result<CommitId> {
        GitRevision::parse(&source.git_sha)?;
        if let Some(base) = &source.base_git_sha {
            GitRevision::parse(base)?;
        }
        if !source.run_id.is_empty() || !source.run_message.is_empty() || source.deps_overridden {
            return Err(invalid("expected a pinned edit source without a run"));
        }
        self.commit_source(&edit.head, &edit.target.node, &edit.root, edit.delta, Some(source))
    }
}

impl<S: ObjectStore> Store<S> {
    async fn stage(
        &self,
        head: Head,
        target: TargetPort,
        schema: Option<Schema>,
        change: Edit<impl Stream<Item = Result<RecordBatch>> + Send>,
    ) -> Result<StagedEdit> {
        if target.port.is_some() {
            return Err(invalid("source port required"));
        }
        let prior = self.source(&head, &target.node)?;
        let mut t = if let Some(root) = &prior {
            let t = self.read(|tx, _| table(tx, &root.content))?;
            if t.root != *root
                || schema.as_ref().is_some_and(|s| *s != t.schema || t.namespace != target.node)
            {
                return Err(invalid("editable source schema or lineage mismatch"));
            }
            t
        } else {
            let fields = schema.as_ref().ok_or_else(|| invalid("missing editable source"))?;
            Table::new(&target.node, fields)?
        };
        let patch = matches!(change, Edit::Upsert(_) | Edit::Replace { .. });
        let groups = self.read(|tx, _| Groups::load(tx, &target.node, patch))?;
        let mut affected = Affected { groups, ..Default::default() };
        let append = matches!(change, Edit::Append(_));
        let delete = matches!(change, Edit::DeleteKeys(_));
        let mut batches = 0u64;
        match change {
            Edit::Append(input) | Edit::Upsert(input) | Edit::DeleteKeys(input) => {
                let mut input = std::pin::pin!(input);
                while let Some(batch) = input.try_next().await? {
                    self.check_grants()?;
                    if batch.num_rows() == 0 {
                        let fields = if delete {
                            t.schema.iter().filter(|f| f.key).cloned().collect()
                        } else {
                            t.schema.clone()
                        };
                        crate::data::codec::validate(&fields, &batch)?;
                        continue;
                    }
                    batches += 1;
                    if append {
                        self.append_blocks(&mut t, &batch).await?;
                    } else {
                        self.keyed(&mut t, batch, delete, &mut affected).await?;
                    }
                }
                if batches == 0 {
                    return Err(invalid("empty edit"));
                }
            }
            Edit::Replace { block, column, positions, values } => {
                let mut input = std::pin::pin!(values);
                let values = input.try_next().await?.ok_or_else(|| invalid("missing replacement"))?;
                if values.num_columns() != 1 || input.try_next().await?.is_some() {
                    return Err(invalid("replacement requires one column"));
                }
                self.replace(&mut t, block, column, &positions, values.column(0), Some(&mut affected))
                    .await?;
            }
        }
        let root = self.write(|tx, _| t.save(tx, None))?;
        let Some(before) = prior else {
            return Ok(StagedEdit { head, target, root, delta: None });
        };
        let growth = root.rows > before.rows;
        let start = before.blocks;
        let prefix = before.rows;
        let suffix = |tx: &dyn crate::db::Transaction, epoch| {
            // A stream can have several short tails. Use the actual size
            // of each logical block in that case, never the frame width.
            let rows = root.rows - prefix;
            let width = crate::data::BLOCK as u64;
            let units = (start..root.blocks).map(|block| {
                let count = if batches == 1 {
                    (rows - (block - start) * width).min(width)
                } else {
                    t.block(tx, block)?.rows
                };
                Ok((UnitKey::Chunk(ordinal(block)), (0..count).collect()))
            });
            let selection = crate::selections::try_selection(tx, units, epoch)?;
            if selection.rows != rows {
                return Err(Error::PlanStale);
            }
            Ok(selection)
        };
        let delta = if growth && affected.rows.is_empty() {
            let selection = self.write(|tx, f| suffix(tx, f.epoch))?;
            Some(Delta {
                before,
                selection,
                tail: None,
                groups: Vec::new(),
                projected_groups: Vec::new(),
                patch: None,
                columns: Vec::new(),
                append: true,
            })
        } else if root.content != before.content
            && !affected.rows.is_empty()
            && (growth || root.domain == before.domain)
        {
            Some(self.write(|tx, f| {
                let index = |rows: Map<u64, Vec<u64>>| {
                    let units = rows.into_iter().map(|(b, p)| (UnitKey::Chunk(ordinal(b)), p));
                    crate::selections::selection(tx, units, f.epoch)
                };
                let mut columns = Vec::new();
                let sets =
                    crate::history::groups::field_sets(tx, &target.node, affected.columns.len(), |column| {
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
                    Some((fields, suffix(tx, f.epoch)?))
                } else {
                    None
                };
                for (column, rows) in affected.columns {
                    if rows != affected.rows {
                        columns.push((vec![column], index(rows)?));
                    }
                }
                let mut delta = Delta {
                    before,
                    selection: index(affected.rows)?,
                    columns,
                    groups: Vec::new(),
                    projected_groups: Vec::new(),
                    patch: None,
                    append: false,
                    tail,
                };
                if !growth {
                    affected.groups.save(tx, f.epoch, &mut delta)?;
                }
                Ok(delta)
            })?)
        } else {
            None
        };
        Ok(StagedEdit { head, target, root, delta })
    }
}
