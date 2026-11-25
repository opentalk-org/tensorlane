use super::read::{id_addresses, last_per_id, split_addresses};
use super::retype::{add_missing_columns, retype_for_recipe};
use super::write::{changed_rows, per_rank, prepare_columns, replacing};
use super::*;

impl Tables {
    /// Create `table` with no rows and `schema` (system columns first), unless it exists.
    pub async fn create_empty(&self, table: &str, schema: SchemaRef) -> Result<()> {
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        if self.latest(table).await?.is_some() {
            return Ok(());
        }
        let reader = RecordBatchIterator::new(std::iter::empty(), schema);
        let params = WriteParams {
            mode: WriteMode::Create,
            ..self.create_params(table).await?
        };
        match Dataset::write(reader, self.uri(table).as_str(), Some(params)).await {
            Err(e) if !e.to_string().contains("already exists") => Err(lerr(e)),
            _ => Ok(()),
        }
    }

    /// Write computed cells of existing rows (a partial-schema update by `_id`, or by the
    /// row's address when the batch carries [`ROWADDR_COLUMN`]; rows that do not exist are
    /// ignored). Returns the new Lance version.
    pub async fn write_cells(&self, table: &str, writes: Vec<CellWrite>) -> Result<Option<u64>> {
        let writes: Vec<_> = writes
            .into_iter()
            .filter(|w| w.batch.num_rows() > 0)
            .collect();
        if writes.is_empty() {
            return Ok(None);
        }
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self
            .latest(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        let writes = match only_new_columns(&ds, &writes) {
            true => vec![CellWrite {
                batch: join_cells(&writes)?,
            }],
            false => writes,
        };
        let mut version = None;
        for w in writes {
            if let Some((p, _)) = self.prepare_cells_at(table, &ds, &w.batch).await? {
                ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
                    .execute(p.tx)
                    .await
                    .map_err(lerr)?;
                version = Some(ds.version().version);
                continue;
            }
            // A widened type: widen the column first, then write the cells.
            let (batch, addrs) = split_addresses(last_per_id(&w.batch)?)?;
            let batch = drop_null_columns(&batch);
            if batch.num_columns() <= 1 {
                continue;
            }
            Box::pin(retype_for_recipe(&mut ds, &batch)).await?;
            Box::pin(add_missing_columns(&mut ds, &batch)).await?;
            let full = Schema::from(ds.schema());
            let fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    full.field_with_name(f.name())
                        .cloned()
                        .map_err(Error::storage)
                })
                .collect::<Result<_>>()?;
            let schema = Arc::new(Schema::new(fields));
            let aligned = align_to_schema(&batch, &schema)?;
            let params = self.create_params(table).await?;
            if let (Some(tx), _) = Box::pin(prepare_columns(&ds, aligned, addrs, params)).await? {
                ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
                    .execute(tx)
                    .await
                    .map_err(lerr)?;
                version = Some(ds.version().version);
            }
        }
        if version.is_some() {
            Box::pin(self.maintain_indexes_at(table, ds)).await?;
        }
        Ok(version)
    }

    /// Write computed cells of existing rows as column files without committing them (the
    /// first phase of [`Tables::write_cells`]), against the latest version, with the cells of
    /// rows the version does not hold (rows written in the same commit log), to write as
    /// cells after those rows. `None` when the table does not exist, the cells widen a
    /// column's type, or none of their rows exist: those are written as cells. The commit is
    /// refused as stale if another commit rewrote one of the fragments' columns since
    /// (`is_commit_conflict`); prepare it again then.
    pub async fn prepare_cells(
        &self,
        table: &str,
        cells: &RecordBatch,
    ) -> Result<Option<(Prepared, Option<RecordBatch>)>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        self.prepare_cells_at(table, &ds, cells).await
    }

    pub async fn prepare_cells_at(
        &self,
        table: &str,
        ds: &Dataset,
        cells: &RecordBatch,
    ) -> Result<Option<(Prepared, Option<RecordBatch>)>> {
        let (batch, addrs) = split_addresses(last_per_id(cells)?)?;
        let batch = drop_null_columns(&batch);
        let full = Schema::from(ds.schema());
        let cells_schema = batch.schema();
        let values: Vec<&FieldRef> = cells_schema
            .fields()
            .iter()
            .filter(|f| f.name() != "_id")
            .collect();
        let stored: Vec<Option<&Field>> = values
            .iter()
            .map(|f| full.field_with_name(f.name()).ok())
            .collect();
        // All of the cells' columns are stored with these types, or none of them is (the
        // commit adds them); anything else (a widened or retyped column) is written as cells.
        let all_stored = stored.iter().zip(&values).all(|(s, f)| {
            s.is_some_and(|s| s.data_type() == f.data_type() && kind_of(s) == kind_of(f))
        });
        if values.is_empty() || !(all_stored || stored.iter().all(Option::is_none)) {
            return Ok(None);
        }
        let rows = batch.num_rows() as u64;
        let aligned = if all_stored {
            let mut fields = vec![full.field_with_name("_id").map_err(Error::storage)?.clone()];
            fields.extend(stored.into_iter().flatten().cloned());
            align_to_schema(&batch, &Arc::new(Schema::new(fields)))?
        } else {
            batch.clone()
        };
        let params = self.create_params(table).await?;
        let cells = values
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !n.starts_with('_'))
            .collect();
        let (tx, missing) = Box::pin(prepare_columns(ds, aligned, addrs, params)).await?;
        let Some(tx) = tx else {
            return Ok(None);
        };
        let rest = match missing.is_empty() {
            true => None,
            false => Some(take_rows(&batch, &missing)?),
        };
        let prepared = Prepared {
            tx,
            rows: rows - missing.len() as u64,
            cells: Some(cells),
        };
        Ok(Some((prepared, rest)))
    }

    /// The cells of `column` in `ds` (a version of a table), for the rows whose `_id` is in
    /// `ids`: a batch of `_id`, the cells' keys (`__fg_key_<column>`) and `column`. `None`
    /// when that version has no such column.
    pub async fn cells(ds: &Dataset, column: &str, ids: &[&str]) -> Result<Option<RecordBatch>> {
        let key = crate::tables::columns::internal_key_column(column);
        if ds.schema().field(column).is_none() || ds.schema().field(&key).is_none() {
            return Ok(None);
        }
        let mut addrs: Vec<u64> = id_addresses(ds, ids).await?.into_values().collect();
        addrs.sort_unstable();
        let projection =
            ProjectionRequest::from_columns(["_id", key.as_str(), column], ds.schema());
        let b = ds.take_rows(&addrs, projection).await.map_err(lerr)?;
        Ok(Some(b))
    }

    /// Rows as they come, written to a new dataset at `uri` outside the store: a result
    /// staged to be checked before it is committed. `None` when no row comes.
    pub async fn stage(
        uri: String,
        rows: impl futures::Stream<Item = RecordBatch> + Send + Unpin + 'static,
    ) -> Result<Option<Dataset>> {
        // The first rows; an empty batch alone stages an empty dataset of its schema.
        let mut rows = rows.fuse();
        let mut empty = None;
        let first = loop {
            match rows.next().await {
                Some(b) if b.num_rows() > 0 => break b,
                Some(b) => {
                    empty.get_or_insert(b);
                }
                None => match empty {
                    Some(b) => break b,
                    None => return Ok(None),
                },
            }
        };
        let rows = rows.filter(|b| futures::future::ready(b.num_rows() > 0));
        let first = drop_null_columns(&first);
        let schema = first.schema();
        let target = schema.clone();
        let rest = rows.map(move |b| {
            align_to_schema(&drop_null_columns(&b), &target)
                .map_err(|e| DataFusionError::External(Box::new(e)))
        });
        let stream = futures::stream::once(async { Ok(first) }).chain(rest);
        let source: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        let params = WriteParams {
            mode: WriteMode::Create,
            ..write_params()
        };
        let ds = lance::dataset::InsertBuilder::new(uri.as_str())
            .with_params(&params)
            .execute_stream(source)
            .await
            .map_err(lerr)?;
        Ok(Some(ds))
    }

    /// The rows of `staged`, in `_pos` order, as the whole contents of `table`, written as
    /// files and uncommitted: rows whose `__fg_hash` the table holds stay as they are (they keep
    /// their `_job` and `_pos`), other rows replace or add, and the table's other rows are
    /// deleted. A table that does not exist, holds references or lacks a column of the
    /// rows (or holds it with another type) is overwritten.
    pub async fn prepare_replace(&self, table: &str, staged: &Dataset) -> Result<Prepared> {
        let rows = staged.count_rows(None).await.map_err(lerr)? as u64;
        let scan = |target: SchemaRef| async move {
            let s = staged.scan().try_into_stream().await.map_err(lerr)?;
            let to = target.clone();
            let aligned = s.map(move |b| {
                b.map_err(lerr)
                    .and_then(|b| align_to_schema(&b, &to))
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            });
            let source: SendableRecordBatchStream =
                Box::pin(RecordBatchStreamAdapter::new(target, aligned));
            Ok::<_, Error>(source)
        };
        let rows_schema: SchemaRef = Arc::new(Schema::from(staged.schema()));
        let prepared = |tx| Prepared {
            tx,
            rows,
            cells: None,
        };
        let ds = match self.latest(table).await? {
            None => {
                let params = WriteParams {
                    mode: WriteMode::Create,
                    ..self.create_params(table).await?
                };
                let tx = lance::dataset::InsertBuilder::new(self.uri(table).as_str())
                    .with_params(&params)
                    .execute_uncommitted_stream(scan(rows_schema).await?)
                    .await
                    .map_err(lerr)?;
                return Ok(prepared(tx));
            }
            Some(ds) => ds,
        };
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let fits = crate::tables::RefTarget::of(&ds).is_none()
            && rows_schema.fields().iter().all(|f| {
                schema.field_with_name(f.name()).is_ok_and(|s| {
                    s.data_type() == f.data_type() || f.metadata().contains_key(NO_VALUES)
                })
            });
        if !fits {
            let params = WriteParams {
                mode: WriteMode::Overwrite,
                session: Some(ds.session()),
                ..self.create_params(table).await?
            };
            let tx = lance::dataset::InsertBuilder::new(Arc::new(ds))
                .with_params(&params)
                .execute_uncommitted_stream(scan(rows_schema).await?)
                .await
                .map_err(lerr)?;
            return Ok(prepared(tx));
        }
        let changed = if schema.field_with_name(crate::tables::HASH_COLUMN).is_ok() {
            WhenMatched::UpdateIf(format!(
                "source.{0} != target.{0}",
                crate::tables::HASH_COLUMN
            ))
        } else {
            WhenMatched::UpdateAll
        };
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
        builder
            .when_matched(changed)
            .when_not_matched(WhenNotMatched::InsertAll)
            .when_not_matched_by_source(lance::dataset::WhenNotMatchedBySource::Delete);
        let merged = builder
            .try_build()
            .map_err(lerr)?
            .execute_uncommitted(scan(schema).await?)
            .await
            .map_err(lerr)?;
        Ok(prepared(merged.transaction))
    }

    /// Insert new rows and replace rows whose `__fg_hash` differs; identical rows are left
    /// alone (they keep their `_job` and `_pos`). Returns the new version, if any.
    pub async fn sync_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        match self.latest(table).await? {
            None => {
                let schemas: Vec<SchemaRef> = batches
                    .iter()
                    .map(|b| drop_null_columns(b).schema())
                    .collect();
                self.create_empty(table, unify_schemas(&schemas)?).await?;
            }
            // Rows replacing a view's references: a new version with the rows' schema.
            Some(ds) if crate::tables::RefTarget::of(&ds).is_some() => {
                let schema = batches[0].schema();
                return Ok(Some(self.overwrite(table, batches, schema).await?));
            }
            Some(_) => {}
        }
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self.latest(table).await?.unwrap();
        for b in &batches {
            Box::pin(add_missing_columns(&mut ds, &drop_null_columns(b))).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        // Writes joined into one call replace each other as separate commits would.
        let batch = last_per_id(&concat_batches(&schema, &aligned).map_err(Error::storage)?)?;
        let ids = batch
            .column_by_name("_id")
            .unwrap()
            .as_string::<i32>()
            .clone();
        let wanted: Vec<&str> = ids.iter().flatten().collect();
        let held = self
            .lookup_ids(
                &ds,
                &wanted,
                &["_id".to_string(), crate::tables::HASH_COLUMN.to_string()],
            )
            .await?;
        let (rows, replaced) = changed_rows(batch, held.as_ref())?;
        let replaced: Vec<&str> = replaced.iter().map(String::as_str).collect();
        if rows.num_rows() == 0 {
            return Ok(None);
        }
        // A table with sources keeps each source's rows of a commit in a fragment of their
        // own: a source that grows after a later one then adds a fragment that sorts
        // between theirs, instead of one spanning both.
        let rows = crate::tables::order::sort_by_pos(rows)?;
        let parts = match schema.field_with_name("_source") {
            Ok(_) => per_rank(&rows),
            Err(_) => vec![rows],
        };
        let mut fragments = Vec::new();
        for part in parts {
            let tx = lance::dataset::InsertBuilder::new(Arc::new(ds.clone()))
                .with_params(&WriteParams {
                    mode: WriteMode::Append,
                    session: Some(ds.session()),
                    ..write_params()
                })
                .execute_uncommitted(vec![part])
                .await
                .map_err(lerr)?;
            let lance::dataset::transaction::Operation::Append { fragments: f } = tx.operation
            else {
                return Err(Error::Storage(
                    "an append prepared as another operation".into(),
                ));
            };
            fragments.extend(f);
        }
        let tx = replacing(&ds, fragments, &replaced).await?;
        let ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
            .execute(tx)
            .await
            .map_err(lerr)?;
        self.committed(table, &ds);
        let version = ds.version().version;
        Box::pin(self.maintain_indexes_at(table, ds)).await?;
        Ok(Some(version))
    }
}

/// A row written again unchanged by its job at its `_pos` (a retry) keeps the cells the
/// table's row holds in the `absent` columns: cells computed into it since its first write.
/// Other rows replacing a row (new values, an edit, a rerun) leave those columns null.
pub(super) async fn carry_cells(
    ds: &Dataset,
    batch: RecordBatch,
    existing: &HashMap<String, Origin>,
    absent: &[String],
) -> Result<RecordBatch> {
    if absent.is_empty() || existing.is_empty() {
        return Ok(batch);
    }
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let retried: Vec<usize> = (0..batch.num_rows())
        .filter(|&i| {
            let origin = origin_of(&batch, i);
            origin.1.is_some() && existing.get(ids.value(i)) == Some(&origin)
        })
        .collect();
    if retried.is_empty() {
        return Ok(batch);
    }
    let written: Vec<&str> = batch
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| !absent.iter().any(|a| a == n))
        .collect();
    if written.iter().any(|n| ds.schema().field(n).is_none()) {
        return Ok(batch);
    }
    let want: Vec<&str> = retried.iter().map(|&i| ids.value(i)).collect();
    let addrs: Vec<u64> = id_addresses(ds, &want).await?.into_values().collect();
    let mut columns: Vec<&str> = absent.iter().map(String::as_str).collect();
    columns.extend(&written);
    let old = ds
        .take_rows(
            &addrs,
            ProjectionRequest::from_columns(columns, ds.schema()),
        )
        .await
        .map_err(lerr)?;
    let old_ids = old.column_by_name("_id").unwrap().as_string::<i32>();
    let at: HashMap<&str, u32> = (0..old.num_rows())
        .map(|r| (old_ids.value(r), r as u32))
        .collect();
    let same = |i: usize, r: u32| {
        written.iter().all(|n| {
            let (a, b) = (batch.column_by_name(n), old.column_by_name(n));
            a.zip(b)
                .is_some_and(|(a, b)| a.slice(i, 1).to_data() == b.slice(r as usize, 1).to_data())
        })
    };
    let mut from = vec![None; batch.num_rows()];
    for i in retried {
        from[i] = at.get(ids.value(i)).copied().filter(|&r| same(i, r));
    }
    let from = UInt32Array::from(from);
    let mut fields: Vec<FieldRef> = batch.schema().fields().iter().cloned().collect();
    let mut cols = batch.columns().to_vec();
    for name in absent {
        let (Ok(f), Some(c)) = (
            old.schema().field_with_name(name).cloned(),
            old.column_by_name(name),
        ) else {
            continue;
        };
        let carried = arrow::compute::take(c, &from, None).map_err(Error::storage)?;
        match fields.iter().position(|x| x.name() == name) {
            Some(k) => cols[k] = carried,
            None => {
                fields.push(Arc::new(f));
                cols.push(carried);
            }
        }
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )),
        cols,
    )
    .map_err(Error::storage)
}

/// Whether several writes of cells each add columns `ds` lacks, none of them the same:
/// `join_cells` makes them one commit.
pub(super) fn only_new_columns(ds: &Dataset, writes: &[CellWrite]) -> bool {
    let mut seen: HashSet<&str> = HashSet::new();
    writes.len() > 1
        && writes.iter().all(|w| {
            w.batch.column_by_name("_id").is_some()
                && w.batch.schema_ref().fields().iter().all(|f| {
                    let name = f.name().as_str();
                    name == "_id"
                        || name == ROWADDR_COLUMN
                        || (ds.schema().field(name).is_none() && seen.insert(name))
                })
        })
}

/// Cells of disjoint new columns (`only_new_columns`) as one batch: a row per `_id`, NULL
/// in a column with no cell for it, as the column added without one reads; its address
/// from the first write that has one.
pub(super) fn join_cells(writes: &[CellWrite]) -> Result<RecordBatch> {
    let batches: Vec<RecordBatch> = writes
        .iter()
        .map(|w| last_per_id(&w.batch))
        .collect::<Result<_>>()?;
    let id_cols: Vec<_> = batches
        .iter()
        .map(|b| b.column_by_name("_id").unwrap().as_string::<i32>())
        .collect();
    let mut ids: Vec<&str> = Vec::new();
    let mut row: HashMap<&str, usize> = HashMap::new();
    for c in &id_cols {
        for id in c.iter().flatten() {
            row.entry(id).or_insert_with(|| {
                ids.push(id);
                ids.len() - 1
            });
        }
    }
    let mut fields = vec![Field::new("_id", DataType::Utf8, false)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(arrow::array::StringArray::from(ids.clone()))];
    let mut addrs: Option<Vec<Option<u64>>> = None;
    for (b, c) in batches.iter().zip(&id_cols) {
        let mut at: Vec<Option<u32>> = vec![None; ids.len()];
        for (i, id) in c.iter().enumerate() {
            if let Some(id) = id {
                at[row[id]] = Some(i as u32);
            }
        }
        let take = UInt32Array::from(at);
        for (f, a) in b.schema_ref().fields().iter().zip(b.columns()) {
            if f.name() == "_id" {
                continue;
            }
            let taken = arrow::compute::take(a, &take, None).map_err(Error::storage)?;
            if f.name() == ROWADDR_COLUMN {
                let taken = taken.as_primitive::<arrow::datatypes::UInt64Type>();
                let addrs = addrs.get_or_insert_with(|| vec![None; ids.len()]);
                for (slot, a) in addrs.iter_mut().zip(taken.iter()) {
                    *slot = slot.or(a);
                }
                continue;
            }
            fields.push(f.as_ref().clone().with_nullable(true));
            columns.push(taken);
        }
    }
    if let Some(addrs) = addrs {
        fields.push(Field::new(ROWADDR_COLUMN, DataType::UInt64, true));
        columns.push(Arc::new(UInt64Array::from(addrs)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(Error::storage)
}

/// Lance cannot store the type Null. A column None in every row so far is stored as a
/// NULL Utf8 column, so readers find it; struct fields of type Null are left out (a reader
/// sees them as NULL); lists of Null (only empty or null lists so far) become lists of
/// Utf8, so an empty list stays empty. A later commit with values of another type turns
/// those NULL-only parts into its type (`schema::adopt`).
pub(super) fn drop_null_columns(b: &RecordBatch) -> RecordBatch {
    let schema = b.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (f, a) in schema.fields().iter().zip(b.columns()) {
        if f.data_type() == &DataType::Null {
            let marked = [(NO_VALUES.to_string(), "1".to_string())].into();
            fields.push(Field::new(f.name(), DataType::Utf8, true).with_metadata(marked));
            cols.push(null_column(&DataType::Utf8, a.len()));
        } else if let Some((nf, na)) = without_nulls(f, a) {
            fields.push(nf);
            cols.push(na);
        }
    }
    if fields.len() == b.num_columns()
        && fields
            .iter()
            .zip(schema.fields())
            .all(|(a, b)| a == b.as_ref())
    {
        return b.clone();
    }
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new_with_options(
        schema,
        cols,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows())),
    )
    .expect("same columns without their Null parts")
}

pub(super) fn without_nulls(f: &Field, a: &ArrayRef) -> Option<(Field, ArrayRef)> {
    match f.data_type() {
        DataType::Null => None,
        DataType::Struct(_) => {
            let s = a.as_any().downcast_ref::<arrow::array::StructArray>()?;
            let (fs, cs, nulls) = s.clone().into_parts();
            let kept: Vec<(Field, ArrayRef)> = fs
                .iter()
                .zip(cs.iter())
                .filter_map(|(cf, ca)| without_nulls(cf, ca))
                .collect();
            if kept.is_empty() {
                return None;
            }
            let (nfs, ncs): (Vec<Field>, Vec<ArrayRef>) = kept.into_iter().unzip();
            let arr = arrow::array::StructArray::try_new(nfs.clone().into(), ncs, nulls).ok()?;
            Some((
                f.clone().with_data_type(DataType::Struct(nfs.into())),
                Arc::new(arr) as ArrayRef,
            ))
        }
        DataType::List(inner) => {
            let l = a.as_any().downcast_ref::<arrow::array::ListArray>()?;
            let target = match inner.data_type() {
                DataType::Null => Some(inner.as_ref().clone().with_data_type(DataType::Utf8)),
                DataType::Struct(_) | DataType::List(_) => {
                    without_nulls(inner, l.values()).map(|(nf, _)| nf)
                }
                _ => return Some((f.clone(), a.clone())),
            };
            let target = target?;
            if &target == inner.as_ref() {
                return Some((f.clone(), a.clone()));
            }
            let values = match inner.data_type() {
                DataType::Null => arrow::compute::cast(l.values(), &DataType::Utf8).ok()?,
                _ => without_nulls(inner, l.values())?.1,
            };
            let arr = arrow::array::ListArray::try_new(
                Arc::new(target.clone()),
                l.offsets().clone(),
                values,
                l.nulls().cloned(),
            )
            .ok()?;
            Some((
                f.clone().with_data_type(DataType::List(Arc::new(target))),
                Arc::new(arr) as ArrayRef,
            ))
        }
        _ => Some((f.clone(), a.clone())),
    }
}
