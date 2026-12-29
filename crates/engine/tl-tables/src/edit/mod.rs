//! Appends, upserts and deletes. Old chunks stay as they are: rows are hidden, drawn over or added.
mod blobs;
mod ids;
pub(crate) mod keys;
pub(crate) mod overlay;
mod upsert;

use std::collections::HashSet;

use arrow_array::RecordBatch;
use bytes::Bytes;
use futures_util::future::try_join;
use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::Field;
use tl_storage::TreeEdit;
use tl_types::TableRoot;

use self::blobs::Hidden;
use self::keys::{key_bytes, key_column, key_places, parse_key};
use self::upsert::Drawn;
use crate::EditOp;
use crate::blocks::{Uploads, check_schema, split};
use crate::manifest::entry::{Header, Place, RowBlock, block_key, decode};
use crate::manifest::visible::{hide, live, positions};
use crate::manifest::{Edits, Index, Manifest, put};
use crate::store::TableStore;
use crate::write::{Append, WriteContext};

/// Neighboring operations of one kind, done together.
enum Step<'a> {
    Append(Vec<RecordBatch>),
    Upsert(&'a str, Vec<RecordBatch>),
    Delete(&'a str, Vec<&'a [String]>),
    UpsertIds(Vec<(&'a [u64], RecordBatch)>),
    DeleteIds(Vec<&'a [u64]>),
}

fn steps<'a>(schema: &[Field], ops: &'a [EditOp]) -> Result<Vec<Step<'a>>> {
    let mut steps: Vec<Step> = Vec::new();
    for op in ops {
        if let EditOp::Append(batch) | EditOp::Upsert { batch, .. } | EditOp::UpsertId { batch, .. } = op {
            check_schema(schema, batch)?;
        }
        match (steps.last_mut(), op) {
            (Some(Step::Append(batches)), EditOp::Append(batch)) => batches.push(batch.clone()),
            (Some(Step::Upsert(column, batches)), EditOp::Upsert { key_col, batch }) if column == key_col => {
                batches.push(batch.clone());
            }
            (Some(Step::Delete(column, keys)), EditOp::DeleteKeys { key_col, keys: more })
                if column == key_col =>
            {
                keys.push(more);
            }
            (Some(Step::UpsertIds(changes)), EditOp::UpsertId { rows, batch }) => {
                changes.push((rows, batch.clone()));
            }
            (Some(Step::DeleteIds(ids)), EditOp::DeleteId { rows }) => ids.push(rows),
            (_, EditOp::Append(batch)) => steps.push(Step::Append(vec![batch.clone()])),
            (_, EditOp::Upsert { key_col, batch }) => steps.push(Step::Upsert(key_col, vec![batch.clone()])),
            (_, EditOp::DeleteKeys { key_col, keys }) => steps.push(Step::Delete(key_col, vec![keys])),
            (_, EditOp::UpsertId { rows, batch }) => {
                steps.push(Step::UpsertIds(vec![(rows, batch.clone())]));
            }
            (_, EditOp::DeleteId { rows }) => steps.push(Step::DeleteIds(vec![rows])),
        }
    }
    Ok(steps)
}

fn picked(batch: &RecordBatch, rows: &[u64]) -> Result<RecordBatch> {
    let columns = batch.columns().iter().map(|a| tl_columns::take_rows(a, rows)).collect::<Result<_>>()?;
    RecordBatch::try_new(batch.schema(), columns).map_err(runtime)
}

/// Keep the last row of every key.
fn last_rows(batches: Vec<RecordBatch>, column: usize) -> Result<Vec<RecordBatch>> {
    let mut seen = HashSet::new();
    let mut kept = Vec::with_capacity(batches.len());
    for batch in batches.into_iter().rev() {
        let keys = key_bytes(batch.column(column))?;
        let last = keys
            .into_iter()
            .enumerate()
            .rev()
            .filter_map(|(row, key)| seen.insert(key).then_some(row as u64));
        let mut last: Vec<_> = last.collect();
        if last.len() == batch.num_rows() {
            kept.push(batch);
            continue;
        }
        last.reverse();
        kept.push(picked(&batch, &last)?);
    }
    kept.reverse();
    Ok(kept)
}

/// A table while its edits are applied one by one. Nothing is written to its indexes before the end, and
/// nothing is read back from packs that may still be on their way to the store.
struct Editor<'a> {
    store: &'a TableStore,
    schema: &'a [Field],
    context: &'a WriteContext,
    base: &'a TableRoot,
    manifest: Manifest,
    /// Entries that differ from `manifest`, where `None` deletes one.
    pending: Map<Index, Map<Vec<u8>, Option<Bytes>>>,
    /// Blocks added so far, unless an index finds their rows.
    added: Map<u64, RecordBatch>,
    /// New values of rows that were there before, unless an index finds them.
    drawn: Drawn,
    /// Places of overlay chunks that this edit stores.
    fresh: Set<(String, u64)>,
    /// Rows with stored blobs that are not shown anymore.
    hidden: Vec<Hidden>,
    header: Header,
    rows: u64,
    /// Column of the key index, if the table has one.
    indexed: Option<usize>,
    uploads: Uploads,
}

impl TableStore {
    /// `edit_table` for rows with stored blobs or a known producer.
    pub async fn edit_table_with(
        &self,
        base: &TableRoot,
        schema: &[Field],
        ops: &[EditOp],
        context: &WriteContext,
    ) -> Result<TableRoot> {
        let steps = steps(schema, ops)?;
        if steps.is_empty() {
            return Ok(base.clone());
        }
        let manifest = Manifest::open(base)?;
        let new = manifest.columns().is_empty();
        if !new && manifest.columns() != (0..schema.len()).collect::<Vec<_>>() {
            return Err(invalid("the schema does not have the columns of the table"));
        }
        let (key, index) = (key_column(schema), manifest.key_column());
        if index.is_some() && index != key {
            return Err(invalid("the table has a primary key that the schema does not declare"));
        }
        let mut header = manifest.header(self).await?;
        if header.scope_id.is_empty() {
            header.scope_id = "default".into();
        }
        let mut editor = Editor {
            store: self,
            schema,
            context,
            base,
            manifest,
            pending: Map::new(),
            added: Map::new(),
            drawn: Drawn::default(),
            fresh: Set::new(),
            hidden: Vec::new(),
            header,
            rows: base.rows,
            indexed: key.filter(|_| index.is_some() || new),
            uploads: Uploads::default(),
        };
        if new {
            let indexes = (0..schema.len()).map(Index::Column).chain(key.map(Index::Keys));
            editor.pending = indexes.chain([Index::Rows]).map(|index| (index, Map::new())).collect();
        }
        for step in steps {
            match step {
                Step::Append(batches) => editor.append(batches).await?,
                Step::Upsert(name, batches) => {
                    let column = editor.key(name)?;
                    editor.upsert(last_rows(batches, column)?, column).await?;
                }
                Step::Delete(name, keys) => editor.delete(name, keys.into_iter().flatten()).await?,
                Step::UpsertIds(changes) => editor.upsert_ids(changes).await?,
                Step::DeleteIds(ids) => editor.delete_ids(ids).await?,
            }
        }
        editor.finish().await
    }
}

impl Editor<'_> {
    /// Number of the key column of an edit.
    fn key(&self, name: &str) -> Result<usize> {
        let column = self.schema.iter().position(|field| field.name == name);
        let column = column.ok_or_else(|| invalid(format!("key column {name} is not in the table")))?;
        match self.indexed {
            Some(indexed) if indexed != column => {
                Err(invalid(format!("{name} is not the primary key {}", self.schema[indexed].name)))
            }
            _ => Ok(column),
        }
    }

    async fn append(&mut self, batches: Vec<RecordBatch>) -> Result<()> {
        let blocks = split(batches)?;
        let added: u64 = blocks.iter().map(|block| block.num_rows() as u64).sum();
        if let Some(column) = self.indexed {
            let places = key_places(&blocks, column, self.header.next_block)?;
            let edits = places.into_iter().map(|(key, place)| put(key, &place));
            if !self.reindex(column, edits.collect::<Result<_>>()?).await?.is_empty() {
                return Err(invalid("duplicate primary key"));
            }
        } else {
            self.added.extend((self.header.next_block..).zip(blocks.iter().cloned()));
        }
        let mut edits = Edits::new();
        let append = Append { schema: self.schema, blocks, context: self.context };
        self.store.append(&self.manifest, &mut self.header, append, &mut edits, &mut self.uploads).await?;
        self.rows += added;
        self.stage(edits);
        Ok(())
    }

    /// Hide the rows with these keys. Unknown keys are fine.
    async fn delete(&mut self, name: &str, keys: impl Iterator<Item = &String>) -> Result<()> {
        let column = self.key(name)?;
        let ty = &self.schema[column].ty;
        let keys = keys.map(|key| parse_key(key, ty)).collect::<Result<HashSet<_>>>()?;
        let gone = if self.indexed.is_some() {
            let edits = keys.into_iter().map(|key| TreeEdit { key, value: None });
            self.reindex(column, edits.collect()).await?
        } else {
            self.find(column, keys).await?.into_iter().map(|(_, place)| place).collect()
        };
        self.hide(gone).await
    }

    fn stage(&mut self, edits: Edits) {
        for (index, edits) in edits {
            let entries = edits.into_iter().map(|TreeEdit { key, value }| (key, value));
            self.pending.entry(index).or_default().extend(entries);
        }
    }

    /// Current values in the order of `lookups`.
    async fn get_all(&self, lookups: Vec<(Index, Vec<u8>)>) -> Result<Vec<Option<Bytes>>> {
        let mut found = vec![None; lookups.len()];
        let (mut places, mut stored) = (Vec::new(), Vec::new());
        for (i, (index, key)) in lookups.into_iter().enumerate() {
            match self.pending.get(&index).and_then(|entries| entries.get(&key)) {
                Some(value) => found[i] = value.clone(),
                None => {
                    places.push(i);
                    stored.push((index, key));
                }
            }
        }
        for (i, value) in places.into_iter().zip(self.manifest.get_all(self.store, &stored).await?) {
            found[i] = value;
        }
        Ok(found)
    }

    /// Change the key index and return the places it no longer holds. A deleted key that the table lacks
    /// is not worth an edit.
    async fn reindex(&mut self, column: usize, edits: Vec<TreeEdit>) -> Result<Vec<Place>> {
        let index = Index::Keys(column);
        let old = self.get_all(edits.iter().map(|edit| (index, edit.key.clone())).collect()).await?;
        let gone = old.iter().flatten().map(|place| decode(place)).collect();
        let edits = edits.into_iter().zip(old).filter(|(edit, old)| edit.value.is_some() || old.is_some());
        self.stage([(index, edits.map(|(edit, _)| edit).collect())].into());
        gone
    }

    /// Find visible rows by a column without an index, in the order of the table and each with its key.
    async fn find(&self, column: usize, keys: HashSet<Vec<u8>>) -> Result<Vec<(Vec<u8>, Place)>> {
        let mut found = self.store.locate(self.base, column, &keys).await?;
        for (&block, batch) in &self.added {
            let rows = (0..).zip(key_bytes(batch.column(column))?).filter(|(_, key)| keys.contains(key));
            found.extend(rows.map(|(row, key)| (key, Place { block, row })));
        }
        self.drawn.correct(column, &keys, &mut found)?;
        let blocks: Set<u64> = found.iter().map(|(_, place)| place.block).collect();
        let entries = blocks.iter().map(|&block| (Index::Rows, block_key(block))).collect();
        let mut shown = Map::new();
        for (block, entry) in blocks.into_iter().zip(self.get_all(entries).await?) {
            if let Some(entry) = entry {
                let row: RowBlock = decode(&entry)?;
                shown.insert(block, positions(&row.visibility, row.rows)?);
            }
        }
        let visible = |place: &Place| {
            let rows = shown.get(&place.block);
            rows.is_some_and(|rows| rows.as_ref().is_none_or(|r| r.binary_search(&place.row.into()).is_ok()))
        };
        found.retain(|(_, place)| visible(place));
        Ok(found)
    }

    /// Mask rows, and drop the entries of blocks without any visible row.
    async fn hide(&mut self, places: Vec<Place>) -> Result<()> {
        let mut blocks: Map<u64, Vec<u64>> = Map::new();
        for Place { block, row } in places {
            blocks.entry(block).or_default().push(row.into());
        }
        let entries = blocks.keys().map(|&block| (Index::Rows, block_key(block))).collect();
        let entries = self.get_all(entries).await?;
        let mut edits = Edits::new();
        for ((block, mut gone), entry) in blocks.into_iter().zip(entries) {
            let entry = entry.ok_or_else(|| runtime("the key index names a block that does not exist"))?;
            let mut row: RowBlock = decode(&entry)?;
            gone.sort_unstable();
            let before = live(&row.visibility, row.rows);
            let visibility = hide(&row.visibility, row.rows, &gone)?;
            let after = live(&visibility, row.rows);
            self.rows -= before - after;
            let key = block_key(block);
            if after == before {
                continue;
            }
            self.note_hidden(block, &row, &gone).await?;
            row.visibility = visibility;
            if after > 0 {
                edits.entry(Index::Rows).or_default().push(put(key, &row)?);
                continue;
            }
            self.added.remove(&block);
            for index in (0..self.schema.len()).map(Index::Column).chain([Index::Rows]) {
                edits.entry(index).or_default().push(TreeEdit { key: key.clone(), value: None });
            }
        }
        self.stage(edits);
        Ok(())
    }

    /// Write all index changes at once. `UNREFRESH` would bring back a row index without these edits, so
    /// the new version has no base to roll back to.
    async fn finish(self) -> Result<TableRoot> {
        if self.pending.values().all(Map::is_empty) && !self.manifest.columns().is_empty() {
            return Ok(self.base.clone());
        }
        let edits = self.pending.into_iter().map(|(index, entries)| {
            let edits = entries.into_iter().map(|(key, value)| TreeEdit { key, value });
            (index, edits.collect())
        });
        let edits = edits.collect();
        let index = async { self.manifest.edit(self.store, edits).await?.seal(self.store, self.rows).await };
        let (root, ()) = try_join(index, self.uploads.finish()).await?;
        if self.hidden.is_empty() { Ok(root) } else { self.store.forget_blobs(root, &self.hidden).await }
    }
}
