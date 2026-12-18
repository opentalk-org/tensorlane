//! Copy only affected blocks. Ordinals in a mask are relative to the old
//! live block. Permanent IDs survive compaction of holes after a deletion.
use super::{Block, Table, codec, table};
use crate::{
    Edit, Editable, Head, Store,
    db::{Relation, Transaction},
    history::Delta,
    pages::{self, ordinal},
};
use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_select::{
    concat::concat,
    take::{take, take_record_batch},
};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_graph::TargetPort;
use tl_run::CommitId;
use tl_storage::ObjectStore;
use tl_work::UnitKey;

fn pick(a: &ArrayRef, positions: &[u64]) -> Result<ArrayRef> {
    take(a, &UInt64Array::from(positions.to_vec()), None).map_err(|e| Error::Schema(e.to_string()))
}
fn ids(tx: &dyn Transaction, b: &Block) -> Result<Vec<u64>> {
    match &b.ids {
        Some(page) => pages::load(tx, page),
        None => Ok((b.start..b.start + b.rows).collect()),
    }
}

#[derive(Default)]
struct Affected {
    rows: Map<u64, Vec<u64>>,
    groups: Map<Vec<usize>, Set<Hash>>,
}
impl<S: ObjectStore> Store<S> {
    pub fn row_ids(&self, root: &str, block: u64) -> Result<Vec<u64>> {
        self.read(|tx, _| ids(tx, &table(tx, root)?.block(tx, block)?))
    }
    async fn patch(
        &self,
        t: &mut Table,
        i: u64,
        column: usize,
        positions: &[u64],
        values: &ArrayRef,
        affected: &mut Affected,
    ) -> Result<()> {
        let field = t.schema.get(column).ok_or_else(|| invalid("unknown edit column"))?;
        let mut b = self.read(|tx, _| t.block(tx, i))?;
        if field.key
            || positions.len() != values.len()
            || positions.windows(2).any(|p| p[0] >= p[1])
            || positions.last().is_none_or(|&p| p >= b.rows)
            || !codec::compatible(&field.ty, values.data_type())
            || (!matches!(field.ty, tl_graph::TypeSpec::Nullable(_)) && values.null_count() > 0)
        {
            return Err(invalid("invalid sparse replacement"));
        }
        let mut projection = Set::from([column]);
        for cols in affected.groups.keys() {
            projection.extend(cols)
        }
        let wanted = projection.into_iter().collect::<Vec<_>>();
        let mut arrays: Map<_, _> = wanted.iter().copied().zip(self.arrays(&b, &wanted).await?).collect();
        let old = &arrays[&column];
        let combined = concat(&[old.as_ref(), values.as_ref()]).map_err(|e| Error::Schema(e.to_string()))?;
        let mut indices: Vec<_> = (0..b.rows).collect();
        for (n, &pos) in positions.iter().enumerate() {
            indices[pos as usize] = b.rows + n as u64
        }
        let replacement = pick(&combined, &indices)?;
        let id = codec::column(&replacement)?;
        if b.columns[column] == id {
            return Ok(());
        }
        for (columns, keys) in &mut affected.groups {
            let mut cols = columns.iter().map(|c| pick(&arrays[c], positions)).collect::<Result<Vec<_>>>()?;
            keys.extend(codec::keys(&cols)?);
            for (n, &c) in columns.iter().enumerate() {
                if c == column {
                    cols[n] = values.clone()
                }
            }
            keys.extend(codec::keys(&cols)?);
        }
        arrays.clear();
        b.columns[column] = self.persist_columns(&[replacement]).await?.remove(0);
        affected.rows.insert(i, positions.to_vec());
        self.write(|tx, _| t.set_block(tx, i, &b))
    }
    pub async fn replace_column(
        &self,
        root: &TableRoot,
        block: u64,
        column: usize,
        positions: &[u64],
        values: &ArrayRef,
    ) -> Result<TableRoot> {
        let mut t = self.read(|tx, _| table(tx, &root.content))?;
        if t.root != *root {
            return Err(Error::PlanStale);
        }
        self.patch(&mut t, block, column, positions, values, &mut Affected::default()).await?;
        self.write(|tx, _| t.save(tx, Some(root)))
    }
    async fn keyed(
        &self,
        t: &mut Table,
        data: RecordBatch,
        delete: bool,
        affected: &mut Affected,
    ) -> Result<()> {
        let primary = t.schema.iter().enumerate().filter(|(_, f)| f.key).map(|(i, _)| i).collect::<Vec<_>>();
        if primary.is_empty() {
            return Err(invalid("edit requires primary key"));
        }
        let keys = if delete {
            let fields = primary.iter().map(|&i| t.schema[i].clone()).collect();
            codec::validate(&fields, &data)?;
            codec::keys(data.columns())?
        } else {
            codec::validate(&t.schema, &data)?;
            t.keys(&data)?
        };
        if keys.iter().collect::<Set<_>>().len() != keys.len() {
            return Err(invalid("duplicate edit key"));
        }
        let mut grouped = Map::<u64, Map<u64, u64>>::new();
        let mut new = Vec::new();
        self.read(|tx, _| {
            for (row, key) in keys.iter().enumerate() {
                let value = t.keys.get(tx, key)?.unwrap_or_default();
                if value.is_empty() {
                    if !delete {
                        new.push(row as u64)
                    }
                    continue;
                }
                let (b, p) = value.split_once(':').ok_or(Error::PlanStale)?;
                grouped
                    .entry(b.parse().map_err(|_| Error::PlanStale)?)
                    .or_default()
                    .insert(p.parse().map_err(|_| Error::PlanStale)?, row as u64);
            }
            Ok(())
        })?;
        for (i, updates) in grouped {
            if delete {
                self.delete_rows(t, i, updates.keys().copied().collect(), &primary).await?;
                continue;
            }
            let positions = updates.keys().copied().collect::<Vec<_>>();
            let source = updates.values().copied().collect::<Vec<_>>();
            for (column, values) in data.columns().iter().enumerate() {
                if primary.contains(&column) {
                    continue;
                }
                self.patch(t, i, column, &positions, &pick(values, &source)?, affected).await?;
            }
        }
        if !new.is_empty() {
            let batch = take_record_batch(&data, &UInt64Array::from(new))
                .map_err(|e| Error::Schema(e.to_string()))?;
            self.append_blocks(t, &batch).await?;
        }
        Ok(())
    }
    async fn delete_rows(&self, t: &mut Table, i: u64, removed: Set<u64>, primary: &[usize]) -> Result<()> {
        let mut b = self.read(|tx, _| t.block(tx, i))?;
        let old = self.arrays(&b, &(0..b.columns.len()).collect::<Vec<_>>()).await?;
        let keys = codec::keys(&primary.iter().map(|&c| old[c].clone()).collect::<Vec<_>>())?;
        let keep = (0..b.rows).filter(|p| !removed.contains(p)).collect::<Vec<_>>();
        let values = old.iter().map(|col| pick(col, &keep)).collect::<Result<Vec<_>>>()?;
        b.columns = if keep.is_empty() {
            vec![tl_run::ArtifactId::default(); values.len()]
        } else {
            self.persist_columns(&values).await?
        };
        self.write(|tx, _| {
            let previous = ids(tx, &b)?;
            let mut mapping = keys.iter().cloned().map(|k| (k, String::new())).collect::<Map<_, _>>();
            for (pos, &row) in keep.iter().enumerate() {
                mapping.insert(keys[row as usize].clone(), format!("{i}:{pos}"));
            }
            t.keys.update(tx, mapping)?;
            let live = keep.iter().map(|&p| previous[p as usize]).collect::<Vec<_>>();
            b.ids = Some(pages::save(tx, &live)?);
            t.root.rows -= b.rows - live.len() as u64;
            b.rows = live.len() as u64;
            t.set_block(tx, i, &b)
        })
    }
}

impl<S: ObjectStore> Editable for Store<S> {
    async fn edit(&self, head: Head, target: TargetPort, change: Edit<RecordBatch>) -> Result<CommitId> {
        if target.port.is_some() {
            return Err(invalid("source port required"));
        }
        let before = self.source(&head, &target.node)?;
        let mut t = self.read(|tx, _| table(tx, &before.content))?;
        let groups: Set<Vec<usize>> =
            self.read(|tx, _| Ok(tx.get(Relation::Group, &target.node.0)?.unwrap_or_default()))?;
        let mut affected =
            Affected { groups: groups.into_iter().map(|k| (k, Set::new())).collect(), ..Default::default() };
        match change {
            Edit::Append(batch) => self.append_blocks(&mut t, &batch).await?,
            Edit::Upsert(batch) => self.keyed(&mut t, batch, false, &mut affected).await?,
            Edit::DeleteKeys(keys) => self.keyed(&mut t, keys, true, &mut affected).await?,
            Edit::Replace { block, column, positions, values } => {
                if values.num_columns() != 1 {
                    return Err(invalid("replacement requires one column"));
                }
                self.patch(&mut t, block, column, &positions, values.column(0), &mut affected).await?;
            }
        }
        let root = self.write(|tx, _| t.save(tx, None))?;
        let append = root.rows > before.rows && affected.rows.is_empty();
        let delta = if append {
            // Appends start a new block even when the previous tail was short.
            // Generate a single mask at a time without rereading the data tree.
            let rows = root.rows - before.rows;
            let width = super::BLOCK as u64;
            if root.blocks - before.blocks != rows.div_ceil(width) {
                return Err(Error::PlanStale);
            }
            let selection = self.index_changes((before.blocks..root.blocks).map(|block| {
                let left = rows - (block - before.blocks) * width;
                (UnitKey::Chunk(ordinal(block)), (0..left.min(width)).collect())
            }))?;
            Some(Delta { before, selection, groups: Vec::new(), append: true })
        } else if root.content != before.content && root.domain == before.domain && !affected.rows.is_empty()
        {
            let selection =
                self.index_changes(affected.rows.into_iter().map(|(b, p)| (UnitKey::Chunk(ordinal(b)), p)))?;
            let mut groups = Vec::new();
            for (cols, keys) in affected.groups {
                if keys.is_empty() {
                    continue;
                }
                groups.push((
                    cols,
                    self.index_changes(keys.into_iter().map(|k| (UnitKey::Bucket(k), vec![0])))?,
                ));
            }
            Some(Delta { before, selection, groups, append })
        } else {
            None
        };
        self.commit_source(&head, &target.node, &root, delta)
    }
}
