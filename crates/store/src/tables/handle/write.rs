use super::cells::{carry_cells, drop_null_columns};
use super::read::{check_duplicates, existing_rows, id_addresses, live_addresses};
use super::retype::add_missing_columns;
use super::*;

impl Tables {
    /// Insert rows (system columns first), idempotent by `_id`: a row whose `_id` exists
    /// replaces it. Returns the new Lance version.
    pub async fn upsert_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Merge, None).await
    }

    /// Append rows known to be new (no `_id` check). Returns the new Lance version.
    pub async fn append_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Append, None).await
    }

    /// Append rows of a job none of which can be in `table` yet: a row of the same job with
    /// the same `_id` at another position fails the commit (`duplicate _id`), and nothing
    /// is written. Returns the new Lance version.
    pub async fn append_new_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::New, None).await
    }

    /// [`Tables::append_rows`] with `properties` in the commit's transaction
    /// ([`Tables::properties_back`] reads them).
    pub async fn append_rows_with(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        properties: HashMap<String, String>,
    ) -> Result<Option<u64>> {
        self.write_rows(table, batches, Rows::Append, Some(Arc::new(properties)))
            .await
    }

    /// The versions of `table` after `after` up to `upto` whose commit changed its rows or
    /// cells: all but compactions, index builds and configuration changes. A version whose
    /// transaction is gone counts as a change.
    pub async fn data_versions(&self, table: &str, after: u64, upto: u64) -> Result<Vec<u64>> {
        use lance::dataset::transaction::Operation;
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for v in after + 1..=upto {
            let tx = ds.read_transaction_by_version(v).await.ok().flatten();
            let keeps = tx.is_some_and(|t| {
                matches!(
                    t.operation,
                    Operation::Rewrite { .. }
                        | Operation::CreateIndex { .. }
                        | Operation::ReserveFragments { .. }
                        | Operation::UpdateConfig { .. }
                )
            });
            if !keeps {
                out.push(v);
            }
        }
        Ok(out)
    }

    /// The transaction properties of `table`'s versions, newest first, passed to `each`
    /// until it returns `false` or the versions end (the first, or one GC removed).
    pub async fn properties_back(
        &self,
        table: &str,
        mut each: impl FnMut(u64, &HashMap<String, String>) -> bool,
    ) -> Result<()> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(());
        };
        let none = HashMap::new();
        for v in (1..=ds.version().version).rev() {
            let Ok(tx) = ds.read_transaction_by_version(v).await else {
                return Ok(());
            };
            let props = tx
                .as_ref()
                .and_then(|t| t.transaction_properties.as_deref());
            if !each(v, props.unwrap_or(&none)) {
                return Ok(());
            }
        }
        Ok(())
    }

    pub(super) async fn write_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        rows: Rows,
        properties: Option<Arc<HashMap<String, String>>>,
    ) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        if rows == Rows::Merge {
            self.after_compaction(table).await;
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        match self.latest(table).await? {
            None => {
                let schemas: Vec<SchemaRef> = batches
                    .iter()
                    .map(|b| drop_null_columns(b).schema())
                    .collect();
                let schema = unify_schemas(&schemas)?;
                let aligned = batches
                    .iter()
                    .map(|b| align_to_schema(&drop_null_columns(b), &schema))
                    .collect::<Result<Vec<_>>>()?;
                let mut all = concat_batches(&schema, &aligned).map_err(Error::storage)?;
                if rows != Rows::Append {
                    all = dedupe_rows(table, &all)?;
                }
                let aligned = vec![crate::tables::order::sort_by_pos(all)?];
                let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
                let params = WriteParams {
                    mode: WriteMode::Create,
                    transaction_properties: properties.clone(),
                    ..self.create_params(table).await?
                };
                match Dataset::write(reader, self.uri(table).as_str(), Some(params)).await {
                    Ok(ds) => {
                        let version = ds.version().version;
                        Box::pin(self.maintain_indexes_at(table, ds)).await?;
                        Ok(Some(version))
                    }
                    // Another process (a node runtime) created it first: write into it.
                    Err(e) if e.to_string().contains("already exists") => {
                        drop(_guard);
                        Box::pin(self.write_rows(table, batches, rows, properties)).await
                    }
                    Err(e) => Err(lerr(e)),
                }
            }
            Some(mut ds) if rows != Rows::Merge => {
                let mut batch = Self::aligned_to(&mut ds, &batches).await?;
                if rows == Rows::New {
                    batch = dedupe_rows(table, &batch)?;
                    check_duplicates(table, &batch, &existing_rows(&ds, &batch).await?)?;
                }
                let batch = crate::tables::order::sort_by_pos(batch)?;
                let reader = RecordBatchIterator::new([Ok(batch.clone())], batch.schema());
                let params = WriteParams {
                    transaction_properties: properties,
                    ..write_params()
                };
                ds.append(reader, Some(params)).await.map_err(lerr)?;
                let version = ds.version().version;
                // An op cache is probed by key, never by a column.
                if !table.starts_with("cache:") {
                    Box::pin(self.maintain_indexes_at(table, ds)).await?;
                }
                Ok(Some(version))
            }
            Some(mut ds) => {
                let absent = absent_columns(&ds, batches.iter().map(|b| b.schema()));
                let batch = Self::aligned_to(&mut ds, &batches).await?;
                let ds = Box::pin(self.merge_rows(table, ds, batch, &absent)).await?;
                let version = ds.version().version;
                Box::pin(self.maintain_indexes_at(table, ds)).await?;
                Ok(Some(version))
            }
        }
    }

    /// Write `batches` as new fragments of `table` without committing them (the first phase
    /// of a commit): their files are in the store, and nothing references them until
    /// [`Tables::commit_prepared`]. `None` when the table does not exist yet or the rows add
    /// columns to it; those append as rows.
    pub async fn prepare_append(
        &self,
        table: &str,
        batches: &[RecordBatch],
    ) -> Result<Option<Prepared>> {
        let batches: Vec<RecordBatch> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(drop_null_columns)
            .collect();
        if batches.is_empty() {
            return Ok(None);
        }
        match self.latest(table).await? {
            Some(ds) => self.prepare_append_at(table, ds, &batches).await,
            None => Ok(None),
        }
    }

    /// `prepare_append` for a table that does not exist: the commit creates it
    /// (`commit_prepared`); another commit that created it first makes this one stale.
    pub async fn prepare_create(
        &self,
        table: &str,
        batches: &[RecordBatch],
    ) -> Result<Option<Prepared>> {
        let Some(schema) = batches.first().map(RecordBatch::schema) else {
            return Ok(None);
        };
        if batches.iter().any(|b| b.schema() != schema) {
            return Ok(None);
        }
        let batch = crate::tables::order::sort_by_pos(
            concat_batches(&schema, batches).map_err(Error::storage)?,
        )?;
        let rows = batch.num_rows() as u64;
        let params = WriteParams {
            mode: WriteMode::Create,
            ..self.create_params(table).await?
        };
        let tx = match write_uncommitted(None, &self.uri(table), &params, batch).await {
            Ok(tx) => tx,
            // Created since this process last saw it: the rows append to it.
            Err(e) if e.to_string().contains("Dataset already exists") => {
                return self.prepare_append(table, batches).await;
            }
            Err(e) => return Err(e),
        };
        Ok(Some(Prepared {
            tx,
            rows,
            cells: None,
        }))
    }

    pub async fn prepare_append_at(
        &self,
        table: &str,
        ds: Dataset,
        batches: &[RecordBatch],
    ) -> Result<Option<Prepared>> {
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let fits = batches.iter().all(|b| {
            b.schema().fields().iter().all(|f| {
                schema
                    .field_with_name(f.name())
                    .is_ok_and(|s| s.data_type() == f.data_type() && kind_of(s) == kind_of(f))
            })
        });
        if !fits {
            return Ok(None);
        }
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(b, &schema))
            .collect::<Result<Vec<_>>>()?;
        let batch = crate::tables::order::sort_by_pos(
            concat_batches(&schema, &aligned).map_err(Error::storage)?,
        )?;
        let rows = batch.num_rows() as u64;
        let params = WriteParams {
            mode: WriteMode::Append,
            session: Some(ds.session()),
            ..self.create_params(table).await?
        };
        let uri = ds.uri().to_string();
        let tx = write_uncommitted(Some(Arc::new(ds)), &uri, &params, batch).await?;
        Ok(Some(Prepared {
            tx,
            rows,
            cells: None,
        }))
    }

    /// Rows with system columns written as files for an upsert by `_id`, uncommitted (as
    /// [`Tables::prepare_append`]): new fragments, and in the same commit the deletion of the
    /// rows they replace (found through the `_id` index). For a table that does not exist
    /// yet, the commit creates it. `None` when the rows add or widen columns; those are
    /// written as rows (`upsert_rows`).
    pub async fn prepare_upsert(
        &self,
        table: &str,
        batch: &RecordBatch,
    ) -> Result<Option<Prepared>> {
        let batch =
            crate::tables::order::sort_by_pos(dedupe_rows(table, &drop_null_columns(batch))?)?;
        let rows = batch.num_rows() as u64;
        let Some(ds) = self.latest(table).await? else {
            let params = WriteParams {
                mode: WriteMode::Create,
                ..self.create_params(table).await?
            };
            let uri = self.uri(table);
            let tx = lance::dataset::InsertBuilder::new(uri.as_str())
                .with_params(&params)
                .execute_uncommitted(vec![batch])
                .await
                .map_err(lerr)?;
            return Ok(Some(Prepared {
                tx,
                rows,
                cells: None,
            }));
        };
        let existing = existing_rows(&ds, &batch).await?;
        check_duplicates(table, &batch, &existing)?;
        let absent = absent_columns(&ds, [batch.schema()]);
        let batch = carry_cells(&ds, batch, &existing, &absent).await?;
        let Some(append) = self
            .prepare_append_at(table, ds.clone(), std::slice::from_ref(&batch))
            .await?
        else {
            return Ok(None);
        };
        if existing.is_empty() {
            return Ok(Some(append));
        }
        let lance::dataset::transaction::Operation::Append { fragments } = append.tx.operation
        else {
            return Err(Error::Storage(
                "an append prepared as another operation".into(),
            ));
        };
        let ids: Vec<&str> = existing.keys().map(String::as_str).collect();
        Ok(Some(Prepared {
            tx: replacing(&ds, fragments, &ids).await?,
            rows,
            cells: None,
        }))
    }

    /// The deletion of the rows matching `predicate`, uncommitted; `None`: the table does
    /// not exist.
    pub async fn prepare_delete(&self, table: &str, predicate: &str) -> Result<Option<Prepared>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        let delete = lance::dataset::DeleteBuilder::new(Arc::new(ds), predicate)
            .execute_uncommitted()
            .await
            .map_err(lerr)?;
        Ok(Some(Prepared {
            tx: delete.transaction,
            rows: 0,
            cells: None,
        }))
    }

    /// Commit a prepared write onto the latest version of `table` (the second phase: one
    /// manifest commit, no row work), or create the table with it, and maintain its
    /// indexes. Returns the new version.
    pub async fn commit_prepared(&self, table: &str, prepared: Prepared) -> Result<u64> {
        use lance::dataset::transaction::Operation;
        if !matches!(prepared.tx.operation, Operation::Append { .. }) {
            self.after_compaction(table).await;
        }
        let lock = self.lock(table);
        let guard = lock.lock().await;
        let creates = matches!(prepared.tx.operation, Operation::Overwrite { .. })
            && prepared.tx.read_version == 0;
        let uri = self.uri(table);
        // The commit lists the versions since the one it was prepared on itself.
        let ds = match self.handle(table).await? {
            // Another commit created it since: prepared again, the rows upsert.
            Some(_) if creates => {
                return Err(Error::Storage(format!(
                    "commit conflict: {table} was created since its rows were prepared"
                )));
            }
            Some(ds) => lance::dataset::CommitBuilder::new(Arc::new(ds)),
            None if creates => {
                let params = self.create_params(table).await?;
                let b = lance::dataset::CommitBuilder::new(uri.as_str())
                    .with_store_params(params.store_params.unwrap_or_default())
                    .with_session(params.session.expect("create_params sets a session"));
                match params.commit_handler {
                    Some(h) => b.with_commit_handler(h),
                    None => b,
                }
            }
            None => return Err(Error::NotFound(format!("table {table}"))),
        };
        let ds = ds.execute(prepared.tx).await.map_err(lerr)?;
        drop(guard);
        let version = ds.version().version;
        Box::pin(self.maintain_indexes_at(table, ds)).await?;
        Ok(version)
    }

    /// Upsert by `_id`: rows the table lacks are appended, rows it holds are replaced, in one
    /// commit. Which is which comes from one probe of the `_id` index per commit; Lance's
    /// merge would build a hash table of the whole table's ids instead.
    /// `absent`: the table's columns none of the written batches had, null in `batch`.
    pub(super) async fn merge_rows(
        &self,
        table: &str,
        ds: Dataset,
        batch: RecordBatch,
        absent: &[String],
    ) -> Result<Dataset> {
        let batch = dedupe_rows(table, &batch)?;
        let existing = existing_rows(&ds, &batch).await?;
        check_duplicates(table, &batch, &existing)?;
        let batch = carry_cells(&ds, batch, &existing, absent).await?;
        let replaced: Vec<&str> = existing.keys().map(String::as_str).collect();
        let batch = crate::tables::order::sort_by_pos(batch)?;
        let append = lance::dataset::InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                session: Some(ds.session()),
                ..write_params()
            })
            .execute_uncommitted(vec![batch])
            .await
            .map_err(lerr)?;
        let lance::dataset::transaction::Operation::Append { fragments } = append.operation else {
            return Err(Error::Storage(
                "an append prepared as another operation".into(),
            ));
        };
        let tx = replacing(&ds, fragments, &replaced).await?;
        lance::dataset::CommitBuilder::new(Arc::new(ds))
            .execute(tx)
            .await
            .map_err(lerr)
    }

    /// Rewrite `table`'s small fragments into large ones, so its manifest, which every
    /// commit reads and writes, stays small. Indexes follow the rows. The files are rewritten
    /// beside this process's commits and committed between them. A commit that rewrote one
    /// of the fragments or an index since (another process's index fold) makes it plan
    /// again, up to `COMPACT_TRIES` times; a prepared write against one of the fragments is
    /// refused as stale (`is_stale`) and prepared again. Returns the version it compacted and
    /// the version it made, if it committed.
    pub async fn compact(&self, table: &str, how: Compaction) -> Result<Option<(u64, u64)>> {
        use lance::dataset::optimize::{CompactionOptions, commit_compaction, plan_compaction};
        let mut options = CompactionOptions {
            target_rows_per_fragment: FRAGMENT_ROWS,
            ..CompactionOptions::default()
        };
        if let Compaction::Purge = how {
            options.materialize_deletions_threshold = 0.0;
        }
        let maintenance = self.maintenance(table);
        let _maintaining = maintenance.lock().await;
        let mut folded = false;
        for _ in 0..COMPACT_TRIES {
            let Some(mut ds) = self.latest(table).await? else {
                return Ok(None);
            };
            let read_version = ds.version().version;
            let spans = crate::tables::order::spans(&ds, ds.fragments()).await?;
            let merges = match &spans {
                Some(spans) => {
                    let indices = ds.load_indices().await.map_err(lerr)?;
                    let covering: Vec<_> = indices
                        .iter()
                        .filter(|i| crate::tables::indexes::ours(&i.name))
                        .collect();
                    let merges = crate::tables::order::merges(spans.clone(), |f| {
                        (0..covering.len())
                            .filter(|i| {
                                covering[*i]
                                    .fragment_bitmap
                                    .as_ref()
                                    .is_some_and(|b| b.contains(f.id as u32))
                            })
                            .collect()
                    });
                    // Overlapping fragments that index segments split apart are merged once
                    // one segment covers them all.
                    if merges.classes > 1
                        && merges.chains > crate::tables::order::MAX_CHAINS
                        && !folded
                    {
                        folded = true;
                        self.fold_indexes(table, ds).await?;
                        continue;
                    }
                    merges.groups
                }
                None => Vec::new(),
            };
            let mut plan = plan_compaction(&ds, &options).await.map_err(lerr)?;
            if let Some(spans) = &spans {
                let merged: HashSet<u64> = merges.iter().flatten().map(|f| f.id).collect();
                plan.tasks = in_order_runs(std::mem::take(&mut plan.tasks), spans, &merged);
            }
            let read = &ds;
            let mut rewritten: Vec<_> = futures::future::try_join_all(
                plan.compaction_tasks()
                    .map(|t| async move { t.execute(read).await }),
            )
            .await
            .map_err(lerr)?;
            let params = WriteParams {
                mode: WriteMode::Append,
                session: Some(ds.session()),
                ..self.create_params(table).await?
            };
            let mut perms = Vec::with_capacity(merges.len());
            for group in merges {
                let (result, perm) = crate::tables::order::rewrite(&ds, group, &params).await?;
                rewritten.push(result);
                perms.push(perm);
            }
            let groups: Vec<(Vec<lance::table::format::Fragment>, Vec<String>)> = rewritten
                .iter()
                .map(|r| {
                    let files = r.new_fragments.iter();
                    let written = files.filter_map(|f| f.files.first().map(|d| d.path.clone()));
                    (r.original_fragments.clone(), written.collect())
                })
                .collect();
            let lock = self.lock(table);
            let _guard = lock.lock().await;
            let remap = Arc::new(crate::tables::order::Permuted::new(perms));
            match commit_compaction(&mut ds, rewritten, remap, &options)
                .await
                .map_err(lerr)
            {
                Err(e) if is_commit_conflict(&e) => continue,
                Err(e) => return Err(e),
                Ok(_) => {
                    self.committed(table, &ds);
                    let version = ds.version().version;
                    if let Some(catalog) = self.catalog.get()
                        && !table.starts_with("cache:")
                        && !table.starts_with("fg.")
                        && let Err(e) = crate::coverage::carry(catalog, table, &ds, &groups).await
                    {
                        tracing::warn!(%table, "carrying coverage through compaction: {e}");
                    }
                    // Maintenance skipped while this compaction ran.
                    match Box::pin(self.maintain_indexes_now(table, ds)).await {
                        Err(e) if !is_commit_conflict(&e) => return Err(e),
                        _ => {}
                    }
                    return Ok(Some((read_version, version)));
                }
            }
        }
        Ok(None)
    }

    /// Note a commit of rows to `table`: every `COMPACT_AFTER` of them, `table` is compacted
    /// in the background, one compaction at a time per table.
    pub fn appended(self: &Arc<Self>, table: &str) {
        {
            let mut c = self.compactions.lock().unwrap();
            let (commits, running) = c.entry(table.to_string()).or_default();
            *commits += 1;
            if *running || *commits < COMPACT_AFTER {
                return;
            }
            *commits = 0;
            *running = true;
        }
        let (this, table) = (self.clone(), table.to_string());
        tokio::spawn(async move {
            if let Err(e) = this.compact(&table, Compaction::Merge).await {
                tracing::warn!(%table, "compacting failed: {e}");
            }
            if let Some(c) = this.compactions.lock().unwrap().get_mut(&table) {
                c.1 = false;
            }
        });
    }

    /// `batches` as one batch of `ds`'s schema, after adding the columns they bring to `ds`.
    pub(super) async fn aligned_to(
        ds: &mut Dataset,
        batches: &[RecordBatch],
    ) -> Result<RecordBatch> {
        for b in batches {
            Box::pin(add_missing_columns(ds, &drop_null_columns(b))).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        concat_batches(&schema, &aligned).map_err(Error::storage)
    }
}

/// The transaction adding `fragments` to `ds` and deleting the rows with the `_id`s
/// `replaced` (found through the `_id` index), in one commit.
pub(super) async fn replacing(
    ds: &Dataset,
    fragments: Vec<lance::table::format::Fragment>,
    replaced: &[&str],
) -> Result<lance::dataset::transaction::Transaction> {
    use lance::dataset::transaction::{Operation, TransactionBuilder, UpdateMode};
    let version = ds.version().version;
    if replaced.is_empty() {
        return Ok(TransactionBuilder::new(version, Operation::Append { fragments }).build());
    }
    let list = replaced
        .iter()
        .map(|id| format!("'{}'", id.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    let delete =
        lance::dataset::DeleteBuilder::new(Arc::new(ds.clone()), format!("_id IN ({list})"))
            .execute_uncommitted()
            .await
            .map_err(lerr)?;
    let Operation::Delete {
        updated_fragments,
        deleted_fragment_ids,
        ..
    } = delete.transaction.operation
    else {
        return Err(Error::Storage(
            "a delete prepared as another operation".into(),
        ));
    };
    let operation = Operation::Update {
        removed_fragment_ids: deleted_fragment_ids,
        updated_fragments,
        new_fragments: fragments,
        fields_modified: vec![],
        compacted_sstables: vec![],
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteRows),
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    Ok(TransactionBuilder::new(version, operation).build())
}

/// The rows of `batch` that `ds` lacks or holds with another `__fg_hash`, and the `_id`s
/// of the held ones. A row whose hash is NULL on either side stays as it is.
pub(super) fn changed_rows(
    batch: RecordBatch,
    held: Option<&RecordBatch>,
) -> Result<(RecordBatch, Vec<String>)> {
    let Some(held) = held else {
        return Ok((batch, Vec::new()));
    };
    let hash_of = |b: &RecordBatch| -> Result<Vec<Option<Vec<u8>>>> {
        let c = b
            .column_by_name(crate::tables::HASH_COLUMN)
            .ok_or_else(|| {
                Error::Storage(format!(
                    "rows to sync have no {}",
                    crate::tables::HASH_COLUMN
                ))
            })?;
        let c = arrow::compute::cast(c, &DataType::Binary).map_err(Error::storage)?;
        Ok(c.as_binary::<i32>()
            .iter()
            .map(|h| h.map(<[u8]>::to_vec))
            .collect())
    };
    let held_ids = held.column_by_name("_id").unwrap().as_string::<i32>();
    let held: HashMap<&str, Option<Vec<u8>>> =
        held_ids.iter().flatten().zip(hash_of(held)?).collect();
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let hashes = hash_of(&batch)?;
    let mut replaced = Vec::new();
    let keep: arrow::array::BooleanArray = (0..batch.num_rows())
        .map(|i| {
            let Some(old) = held.get(ids.value(i)) else {
                return Some(true);
            };
            let differs = matches!((old, &hashes[i]), (Some(a), Some(b)) if a != b);
            if differs {
                replaced.push(ids.value(i).to_string());
            }
            Some(differs)
        })
        .collect();
    let rows = arrow::compute::filter_record_batch(&batch, &keep).map_err(Error::storage)?;
    Ok((rows, replaced))
}

/// Sorted rows split where the first element of `_pos` (a source's rank) changes.
pub(super) fn per_rank(rows: &RecordBatch) -> Vec<RecordBatch> {
    let l = rows.column_by_name("_pos").unwrap().as_list::<i32>();
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let rank = |i: usize| values.values()[l.value_offsets()[i] as usize];
    let mut out = Vec::new();
    let mut start = 0;
    for i in 1..=rows.num_rows() {
        if i == rows.num_rows() || rank(i) != rank(start) {
            out.push(rows.slice(start, i - start));
            start = i;
        }
    }
    out
}

/// `tasks` cut where their fragments stop following each other in table order (`spans`)
/// and leave out the fragments of `merged`: a rewritten fragment takes the place of a run of
/// fragments next to each other in id and table order that do not overlap, so it holds
/// its rows in table order and sorts where they were. A run of one fragment is kept only to
/// drop its deleted rows.
pub(super) fn in_order_runs(
    tasks: Vec<lance::dataset::optimize::TaskData>,
    spans: &[(lance::table::format::Fragment, crate::tables::order::Span)],
    merged: &HashSet<u64>,
) -> Vec<lance::dataset::optimize::TaskData> {
    use lance::dataset::optimize::TaskData;
    let mut sorted: Vec<_> = spans.iter().collect();
    sorted.sort_by(|a, b| a.1.first.cmp(&b.1.first).then(a.0.id.cmp(&b.0.id)));
    let order: HashMap<u64, (usize, &crate::tables::order::Span)> = sorted
        .iter()
        .enumerate()
        .map(|(i, (f, s))| (f.id, (i, s)))
        .collect();
    let mut out = Vec::new();
    for t in tasks {
        let mut run: Vec<lance::table::format::Fragment> = Vec::new();
        for f in t.fragments {
            let follows = !merged.contains(&f.id)
                && run.last().is_some_and(|p| {
                    matches!((order.get(&p.id), order.get(&f.id)),
                        (Some((i, a)), Some((j, b))) if p.id < f.id && *j == i + 1 && a.last < b.first)
                });
            if !follows && !run.is_empty() {
                out.push(TaskData {
                    fragments: std::mem::take(&mut run),
                });
            }
            if !merged.contains(&f.id) {
                run.push(f);
            }
        }
        out.push(TaskData { fragments: run });
    }
    out.retain(|t| match &t.fragments[..] {
        [] => false,
        [f] => f.deletion_file.is_some(),
        _ => true,
    });
    out
}

/// Write `cells` (`_id` plus columns) into the fragments holding their rows: each fragment
/// touched gets one new data file for these columns (design §8), written whole in row order
/// from the new cells, the values it held for the rows without one, and NULL for deleted
/// rows, and swapped in by one `DataReplacement`. Rows never move, a table read with its
/// computed columns stays a sequential scan, and nothing is joined. Rows come from the
/// addresses they were read at (`addrs`), else through the `_id` index. Cells of rows the
/// table lacks are dropped. `params` carry the store's credentials for the new files.
/// Columns the table does not have yet are added by the same commit (a Lance `Merge`
/// carrying the new schema). Returns the transaction, uncommitted (`None`: no row exists),
/// and the indices of the cells whose row `ds` does not hold.
pub(super) async fn prepare_columns(
    ds: &Dataset,
    cells: RecordBatch,
    addrs: Option<UInt64Array>,
    params: WriteParams,
) -> Result<(Option<lance::dataset::transaction::Transaction>, Vec<u32>)> {
    use lance::dataset::fragment::write::FragmentCreateBuilder;
    use lance::dataset::transaction::{DataReplacementGroup, Operation};

    let ids = cells.column_by_name("_id").unwrap().as_string::<i32>();
    let all: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
    let mut at = live_addresses(ds, addrs.as_ref(), all.len()).await?;
    let unknown: Vec<&str> = (0..all.len())
        .filter(|i| at[*i].is_none())
        .map(|i| all[i])
        .collect();
    if !unknown.is_empty() {
        let found = id_addresses(ds, &unknown).await?;
        for (i, id) in all.iter().enumerate() {
            if at[i].is_none() {
                at[i] = found.get(*id).copied();
            }
        }
    }
    // Rows per fragment, each with its address.
    let mut by_fragment: std::collections::BTreeMap<u64, Vec<(u32, u64)>> = Default::default();
    let mut missing = Vec::new();
    for (i, a) in at.iter().enumerate() {
        match a {
            Some(a) => by_fragment.entry(a >> 32).or_default().push((i as u32, *a)),
            None => missing.push(i as u32),
        }
    }
    if by_fragment.is_empty() {
        return Ok((None, missing));
    }
    let cells_schema = cells.schema();
    let names: Vec<&str> = cells_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .filter(|n| *n != "_id")
        .collect();
    let new: Vec<Field> = cells_schema
        .fields()
        .iter()
        .filter(|f| f.name() != "_id" && ds.schema().field(f.name()).is_none())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    let table_schema = if new.is_empty() {
        ds.schema().clone()
    } else {
        let mut merged = ds.schema().merge(&Schema::new(new.clone())).map_err(lerr)?;
        merged.set_field_id(ds.manifest().max_field_id().into());
        merged
    };
    let target = table_schema.project(&names).map_err(lerr)?;
    let schema = Arc::new(Schema::from(&target));
    let values: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|f| cells.column_by_name(f.name()).unwrap().clone())
        .collect();
    let field_ids: HashSet<i32> = target.field_ids().into_iter().collect();
    let params = WriteParams {
        data_storage_version: Some(
            ds.manifest()
                .data_storage_format
                .lance_file_format()
                .to_selector(),
        ),
        session: Some(ds.session()),
        ..params
    };
    // Each fragment's file is written at once with the others'.
    let replacements = futures::future::try_join_all(by_fragment.into_iter().map(|(fid, rows)| {
        let (schema, target, values, names, field_ids, params) =
            (&schema, &target, &values, &names, &field_ids, &params);
        async move {
            let fragment = ds
                .get_fragment(fid as usize)
                .ok_or_else(|| Error::Storage(format!("fragment {fid} is gone")))?;
            let n = fragment.physical_rows().await.map_err(lerr)?;
            let mut slot: Vec<Option<u32>> = vec![None; n];
            for (row, addr) in rows {
                slot[(addr & 0xffff_ffff) as usize] = Some(row);
            }
            let stored = fragment
                .metadata()
                .files
                .iter()
                .any(|f| f.fields.iter().any(|id| field_ids.contains(id)));
            let slot = Arc::new(slot);
            let source: SendableRecordBatchStream = if stored && slot.iter().any(Option::is_none) {
                merged_with_old(
                    ds,
                    fragment.metadata(),
                    &names,
                    schema.clone(),
                    values.clone(),
                    slot,
                )
                .await?
            } else {
                let columns = values
                    .iter()
                    .map(|v| fragment_column(v, None, &slot, 0..slot.len()))
                    .collect::<Result<Vec<_>>>()?;
                let batch =
                    RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)?;
                Box::pin(RecordBatchStreamAdapter::new(
                    schema.clone(),
                    futures::stream::iter([Ok(batch)]),
                ))
            };
            let written = FragmentCreateBuilder::new(ds.uri())
                .schema(&target)
                .write_params(&params)
                .write(source, Some(fid))
                .await
                .map_err(lerr)?;
            Ok::<_, Error>(DataReplacementGroup(fid, written.files[0].clone()))
        }
    }))
    .await?;
    let operation = if new.is_empty() {
        Operation::DataReplacement { replacements }
    } else {
        let mut fragments = ds.manifest().fragments.as_ref().clone();
        for DataReplacementGroup(fid, file) in replacements {
            if let Some(f) = fragments.iter_mut().find(|f| f.id == fid) {
                f.files.push(file);
            }
        }
        Operation::Merge {
            fragments,
            schema: table_schema,
            preserves_nullability: true,
        }
    };
    let tx = lance::dataset::transaction::TransactionBuilder::new(ds.version().version, operation)
        .build();
    Ok((Some(tx), missing))
}

/// A fragment's new column file as a stream, in row order: the fragment's stored values of
/// `names` are read batch by batch, each row taking its new cell from `values` (per `slot`)
/// or else its stored value; deleted rows are NULL. Memory stays one read batch.
pub(super) async fn merged_with_old(
    ds: &Dataset,
    fragment: &lance::table::format::Fragment,
    names: &[&str],
    schema: SchemaRef,
    values: Vec<ArrayRef>,
    slot: Arc<Vec<Option<u32>>>,
) -> Result<SendableRecordBatchStream> {
    let mut sc = ds.scan();
    sc.with_fragments(vec![fragment.clone()])
        .project(names)
        .map_err(lerr)?
        .with_row_address();
    let stored = sc.try_into_stream().await.map_err(lerr)?;
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let chunk = {
        let (schema, values, slot, next) =
            (schema.clone(), values.clone(), slot.clone(), next.clone());
        move |old: Option<RecordBatch>| -> Result<RecordBatch> {
            let from = next.load(std::sync::atomic::Ordering::Relaxed);
            let (to, at) = match &old {
                Some(b) => {
                    let addrs = b
                        .column_by_name(ROW_ADDR)
                        .ok_or_else(|| Error::Storage("a scan without row addresses".into()))?
                        .as_primitive::<arrow::datatypes::UInt64Type>();
                    let mut at = vec![None; slot.len()];
                    for (i, a) in addrs.values().iter().enumerate() {
                        at[(a & 0xffff_ffff) as usize] = Some(i);
                    }
                    let last = addrs
                        .values()
                        .last()
                        .map_or(from, |a| (a & 0xffff_ffff) as usize + 1);
                    (last, at)
                }
                None => (slot.len(), vec![None; slot.len()]),
            };
            next.store(to, std::sync::atomic::Ordering::Relaxed);
            let columns = schema
                .fields()
                .iter()
                .zip(&values)
                .map(|(f, v)| {
                    let o = old
                        .as_ref()
                        .map(|b| (b.column_by_name(f.name()).unwrap(), &at));
                    fragment_column(v, o, &slot, from..to)
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)
        }
    };
    let tail = chunk.clone();
    let stream = stored
        .map(move |b| {
            b.map_err(lerr)
                .and_then(|b| chunk(Some(b)))
                .map_err(|e| DataFusionError::External(Box::new(e)))
        })
        .chain(futures::stream::once(async move {
            tail(None).map_err(|e| DataFusionError::External(Box::new(e)))
        }))
        .filter(|b| futures::future::ready(!matches!(b, Ok(b) if b.num_rows() == 0)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
}

/// Rows `rows` of a fragment's column: the new cell where `slot` names one, else the stored
/// value of that row (`old`: the values and each row's index in them), else NULL. A whole
/// fragment of new cells in order is `new` itself (no copy).
pub(super) fn fragment_column(
    new: &ArrayRef,
    old: Option<(&ArrayRef, &Vec<Option<usize>>)>,
    slot: &[Option<u32>],
    rows: std::ops::Range<usize>,
) -> Result<ArrayRef> {
    if rows.len() == new.len()
        && slot[rows.clone()]
            .iter()
            .enumerate()
            .all(|(i, r)| *r == Some(i as u32))
    {
        return Ok(new.clone());
    }
    let null = arrow::array::new_null_array(new.data_type(), 1);
    let mut sources: Vec<&dyn Array> = vec![new.as_ref(), null.as_ref()];
    if let Some((o, _)) = old {
        sources.push(o.as_ref());
    }
    let picks: Vec<(usize, usize)> = rows
        .map(|i| match (slot[i], old.and_then(|(_, at)| at[i])) {
            (Some(r), _) => (0, r as usize),
            (None, Some(j)) => (2, j),
            (None, None) => (1, 0),
        })
        .collect();
    arrow::compute::interleave(&sources, &picks).map_err(Error::storage)
}

/// Rows written as new fragments' files, uncommitted: a file per `FRAGMENT_ROWS`, all
/// written at once. Appends to `ds`, or creates the table at `uri` without one.
async fn write_uncommitted(
    ds: Option<Arc<Dataset>>,
    uri: &str,
    params: &WriteParams,
    batch: RecordBatch,
) -> Result<lance::dataset::transaction::Transaction> {
    use lance::dataset::transaction::Operation;
    let chunks: Vec<RecordBatch> = (0..batch.num_rows().max(1))
        .step_by(FRAGMENT_ROWS)
        .map(|at| batch.slice(at, FRAGMENT_ROWS.min(batch.num_rows() - at)))
        .collect();
    let mut txs = futures::future::try_join_all(chunks.into_iter().map(|chunk| {
        let ds = ds.clone();
        async move {
            let b = match ds {
                Some(ds) => lance::dataset::InsertBuilder::new(ds),
                None => lance::dataset::InsertBuilder::new(uri),
            };
            b.with_params(params)
                .execute_uncommitted(vec![chunk])
                .await
                .map_err(lerr)
        }
    }))
    .await?
    .into_iter();
    let mut tx = txs.next().expect("one chunk at least");
    for more in txs {
        match (&mut tx.operation, more.operation) {
            (Operation::Append { fragments }, Operation::Append { fragments: f })
            | (Operation::Overwrite { fragments, .. }, Operation::Overwrite { fragments: f, .. }) => {
                fragments.extend(f)
            }
            _ => return Err(Error::Storage("mixed write operations".into())),
        }
    }
    // A created table's fragments are numbered here; an append's by its commit.
    if let Operation::Overwrite { fragments, .. } = &mut tx.operation {
        for (i, f) in fragments.iter_mut().enumerate() {
            f.id = i as u64;
        }
    }
    Ok(tx)
}
