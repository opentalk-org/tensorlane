use super::*;

impl Tables {
    /// The `_id`s of the latest version for which `pred` holds, read as a stream.
    pub async fn ids_where(&self, table: &str, pred: impl Fn(&str) -> bool) -> Result<Vec<String>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut stream = self
            .scan_stream(&ds, Some(&["_id".to_string()]), None, 65_536)
            .await?;
        let mut out = Vec::new();
        while let Some(b) = stream.try_next().await? {
            let ids = b.column(0).as_string::<i32>();
            out.extend(
                (0..ids.len())
                    .map(|i| ids.value(i))
                    .filter(|id| pred(id))
                    .map(String::from),
            );
        }
        Ok(out)
    }

    /// Delete rows by `_id`. Returns the new version if any row went.
    pub async fn delete_ids(&self, table: &str, ids: &[String]) -> Result<Option<u64>> {
        let mut version = None;
        for chunk in ids.chunks(DELETE_CHUNK) {
            let list = chunk
                .iter()
                .map(|id| format!("'{}'", id.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(",");
            if let Some(v) = self.delete(table, &format!("_id IN ({list})")).await? {
                version = Some(v);
            }
        }
        Ok(version)
    }

    /// Delete rows matching a Lance SQL predicate. Returns the new version if any row went.
    pub async fn delete(&self, table: &str, predicate: &str) -> Result<Option<u64>> {
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(None);
        };
        // Lance commits a version even when no row matches: a remote store pays for it.
        if ds
            .count_rows(Some(predicate.to_string()))
            .await
            .map_err(lerr)?
            == 0
        {
            return Ok(None);
        }
        let before = ds.version().version;
        ds.delete(predicate).await.map_err(lerr)?;
        let after = ds.version().version;
        Ok((after != before).then_some(after))
    }

    /// Delete rows by their address in the latest version (`_rowaddr`).
    pub async fn delete_rows(&self, table: &str, rows: &[u64]) -> Result<()> {
        self.after_compaction(table).await;
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(());
        };
        for chunk in rows.chunks(DELETE_CHUNK) {
            let list: Vec<String> = chunk.iter().map(u64::to_string).collect();
            ds.delete(&format!("{ROW_ADDR} IN ({})", list.join(", ")))
                .await
                .map_err(lerr)?;
        }
        Ok(())
    }

    /// The rows of `ds` whose `_id` is in `ids`, with `columns` (which hold `_id`): found
    /// through the `_id` index and taken by row address in one take (no scan of indexed
    /// fragments).
    pub async fn lookup_ids(
        &self,
        ds: &Dataset,
        ids: &[&str],
        columns: &[String],
    ) -> Result<Option<RecordBatch>> {
        let want: HashSet<&str> = ids.iter().copied().collect();
        let (mut rows, unindexed) = id_candidates(ds, &want).await?;
        rows.extend(unindexed.into_values());
        if rows.is_empty() {
            return Ok(None);
        }
        rows.sort_unstable();
        let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
        let projection = ds.schema().project(&cols).map_err(lerr)?;
        let b = ds.take_rows(&rows, projection).await.map_err(lerr)?;
        let got = b.column_by_name("_id").unwrap().as_string::<i32>();
        let keep: arrow::array::BooleanArray = got
            .iter()
            .map(|id| Some(id.is_some_and(|id| want.contains(id))))
            .collect();
        if keep.true_count() == 0 {
            return Ok(None);
        }
        if keep.true_count() == b.num_rows() {
            return Ok(Some(b));
        }
        Ok(Some(
            arrow::compute::filter_record_batch(&b, &keep).map_err(Error::storage)?,
        ))
    }

    /// Read a version with optional projection and filter, in table order.
    pub async fn scan(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<Vec<RecordBatch>> {
        let read = Read {
            columns,
            filter,
            ..Read::new(batch_rows)
        };
        read.stream(ds, None).await?.try_collect().await
    }

    /// Scan every column in table order, each row with its address in
    /// [`ROWADDR_COLUMN`]: cells computed for these rows are then written without looking
    /// their rows up (see [`Tables::write_cells`]). `fragments`: only those.
    pub async fn scan_addressed(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        batch_rows: usize,
    ) -> Result<impl futures::Stream<Item = Result<RecordBatch>> + use<>> {
        self.scan_addressed_columns(ds, fragments, None, batch_rows)
            .await
    }

    /// [`Tables::scan_addressed`] of `columns` only (`None`: every column).
    pub async fn scan_addressed_columns(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        columns: Option<&[String]>,
        batch_rows: usize,
    ) -> Result<impl futures::Stream<Item = Result<RecordBatch>> + use<>> {
        let read = Read {
            columns,
            addressed: true,
            ..Read::new(batch_rows)
        };
        let stream = read.stream(ds, fragments.as_deref()).await?;
        Ok(stream.map(|b| {
            let b = b?;
            let schema = b.schema();
            let fields: Vec<Field> = schema
                .fields()
                .iter()
                .map(|f| match f.name().as_str() {
                    ROW_ADDR => Field::new(ROWADDR_COLUMN, DataType::UInt64, true),
                    _ => f.as_ref().clone(),
                })
                .collect();
            RecordBatch::try_new(
                Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())),
                b.columns().to_vec(),
            )
            .map_err(Error::storage)
        }))
    }

    /// [`Tables::scan`] as a stream, for readers that must not hold a whole table.
    pub async fn scan_stream(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let read = Read {
            columns,
            filter,
            ..Read::new(batch_rows)
        };
        read.stream(ds, None).await
    }
}

impl<'a> Read<'a> {
    pub fn new(batch_rows: usize) -> Read<'a> {
        Read {
            columns: None,
            filter: None,
            addressed: false,
            batch_rows,
        }
    }

    /// The rows of `fragments` of `ds` (`None`: all of them). Fragments whose `_pos` ranges
    /// overlap are merged by `_pos`, as is a filtered read of fragments out of the
    /// manifest's order: Lance gives a filtered read in its own order.
    pub async fn stream(
        &self,
        ds: &Dataset,
        fragments: Option<&[lance::table::format::Fragment]>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let chains = match crate::tables::order::layout(ds, fragments).await? {
            crate::tables::order::Layout::AsGiven => {
                return self.scanner(ds, fragments.map(<[_]>::to_vec), false).await;
            }
            crate::tables::order::Layout::Chains(chains) => chains,
        };
        if let [chain] = &chains[..]
            && self.filter.is_none()
        {
            return self.scanner(ds, Some(chain.clone()), false).await;
        }
        let added = self.columns.is_some_and(|c| !c.iter().any(|c| c == "_pos"));
        let mut streams = Vec::with_capacity(chains.len());
        for chain in chains {
            streams.push(self.scanner(ds, Some(chain), added).await?);
        }
        let merged = crate::tables::order::merge(streams, self.batch_rows);
        if !added {
            return Ok(merged);
        }
        Ok(merged
            .map(|b| {
                let b = b?;
                let keep: Vec<usize> = (0..b.num_columns())
                    .filter(|i| b.schema().field(*i).name() != "_pos")
                    .collect();
                b.project(&keep).map_err(Error::storage)
            })
            .boxed())
    }

    pub(super) async fn scanner(
        &self,
        ds: &Dataset,
        fragments: Option<Vec<lance::table::format::Fragment>>,
        with_pos: bool,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut sc = ds.scan();
        if let Some(cols) = self.columns {
            let mut cols: Vec<&str> = cols
                .iter()
                .map(String::as_str)
                .filter(|c| ds.schema().field(c).is_some())
                .collect();
            if with_pos {
                cols.push("_pos");
            }
            sc.project(&cols).map_err(lerr)?;
        }
        if let Some(f) = self.filter {
            sc.filter(f).map_err(lerr)?;
            // Lance's default mixes early and late columns, which loses nested field
            // metadata of added columns and fails the scan.
            sc.materialization_style(MaterializationStyle::AllLate);
        }
        if let Some(f) = fragments {
            sc.with_fragments(f);
        }
        if self.addressed {
            sc.with_row_address();
        }
        sc.batch_size(self.batch_rows);
        let stream = sc.try_into_stream().await.map_err(lerr)?;
        Ok(stream.map_err(lerr).boxed())
    }
}

/// Take the row addresses of a cells batch out of it.
pub(super) fn split_addresses(b: RecordBatch) -> Result<(RecordBatch, Option<UInt64Array>)> {
    let Ok(i) = b.schema().index_of(ROWADDR_COLUMN) else {
        return Ok((b, None));
    };
    let addrs = b
        .column(i)
        .as_primitive::<arrow::datatypes::UInt64Type>()
        .clone();
    let keep: Vec<usize> = (0..b.num_columns()).filter(|c| *c != i).collect();
    Ok((b.project(&keep).map_err(Error::storage)?, Some(addrs)))
}

/// The addresses in `addrs` that still hold the row they were read from. Rows never move
/// within a fragment, so an address read at any earlier version is that row's while its
/// fragment exists and the row is not deleted (a replaced row is a deletion plus a new row).
pub(super) async fn live_addresses(
    ds: &Dataset,
    addrs: Option<&UInt64Array>,
    n: usize,
) -> Result<Vec<Option<u64>>> {
    let mut out: Vec<Option<u64>> = vec![None; n];
    let Some(addrs) = addrs else {
        return Ok(out);
    };
    let mut fragments = HashMap::new();
    for (i, slot) in out.iter_mut().enumerate() {
        if addrs.is_null(i) {
            continue;
        }
        let a = addrs.value(i);
        let fid = a >> 32;
        let state = match fragments.entry(fid) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let state = match ds.get_fragment(fid as usize) {
                    Some(f) => Some(f.get_deletion_vector().await.map_err(lerr)?),
                    None => None,
                };
                e.insert(state)
            }
        };
        *slot = match state {
            Some(Some(dv)) if dv.contains(a as u32) => None,
            Some(_) => Some(a),
            None => None,
        };
    }
    Ok(out)
}

/// Rows of `ds` whose `_id` is in `batch`, by `_id`.
pub(super) async fn existing_rows(
    ds: &Dataset,
    batch: &RecordBatch,
) -> Result<HashMap<String, Origin>> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let all: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
    let at = id_addresses(ds, &all).await?;
    let mut out = HashMap::with_capacity(at.len());
    if at.is_empty() {
        return Ok(out);
    }
    let addrs: Vec<u64> = at.values().copied().collect();
    let cols: Vec<&str> = ["_id", "_pos", "_job", "_parent"]
        .into_iter()
        .filter(|c| ds.schema().field(c).is_some())
        .collect();
    let b = ds
        .take_rows(&addrs, ProjectionRequest::from_columns(cols, ds.schema()))
        .await
        .map_err(lerr)?;
    let fid = b.column_by_name("_id").unwrap().as_string::<i32>();
    for i in 0..b.num_rows() {
        out.insert(fid.value(i).to_string(), origin_of(&b, i));
    }
    Ok(out)
}

/// Row addresses of the rows of `ds` whose `_id` is in `ids`. Fragments the `_id` index
/// covers are searched through its segments: an `IN` filter of a whole commit's ids costs
/// more in expression planning than the lookup. Fragments appended since the index was
/// last folded, or all of a table too small to be indexed, are scanned.
impl super::Tables {
    /// The addresses of the rows of `ds` with these `_id`s (those it holds).
    pub async fn id_addresses(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, u64>> {
        id_addresses(ds, ids).await
    }
}

pub(super) async fn id_addresses(ds: &Dataset, ids: &[&str]) -> Result<HashMap<String, u64>> {
    let want: HashSet<&str> = ids.iter().copied().collect();
    let (indexed, mut out) = id_candidates(ds, &want).await?;
    if !indexed.is_empty() {
        let b = ds
            .take_rows(
                &indexed,
                ProjectionRequest::from_columns(["_id"], ds.schema()),
            )
            .await
            .map_err(lerr)?;
        let got = b.column_by_name("_id").unwrap().as_string::<i32>();
        for (i, a) in indexed.iter().enumerate() {
            if want.contains(got.value(i)) {
                out.insert(got.value(i).to_string(), *a);
            }
        }
    }
    Ok(out)
}

/// The addresses the `_id` index gives for `want`, which may hold rows of other ids, and
/// the rows of `want` in the fragments it does not cover.
pub(super) async fn id_candidates(
    ds: &Dataset,
    want: &HashSet<&str>,
) -> Result<(Vec<u64>, HashMap<String, u64>)> {
    let mut out: HashMap<String, u64> = HashMap::new();
    if want.is_empty() {
        return Ok((Vec::new(), out));
    }
    let values = want
        .iter()
        .map(|s| ScalarValue::Utf8(Some(s.to_string())))
        .collect();
    let (indexed, unindexed) = index_search(ds, ID_INDEX, "_id", values).await?;
    if !unindexed.is_empty() {
        let mut sc = ds.scan();
        sc.with_fragments(unindexed);
        sc.project(&["_id"]).map_err(lerr)?;
        sc.with_row_address();
        let mut stream = sc.try_into_stream().await.map_err(lerr)?;
        while let Some(b) = stream.try_next().await.map_err(lerr)? {
            let fid = b.column_by_name("_id").unwrap().as_string::<i32>();
            let addr = b
                .column_by_name(ROW_ADDR)
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt64Type>();
            for i in 0..b.num_rows() {
                if want.contains(fid.value(i)) {
                    out.insert(fid.value(i).to_string(), addr.value(i));
                }
            }
        }
    }
    Ok((indexed, out))
}

/// The row addresses the BTREE `index` over `column` gives for `values`, without the rows
/// deleted since it was built (they may hold other values: callers check), and the
/// fragments it does not cover, which callers scan. One search per index segment: an `IN`
/// filter of thousands of values costs more in expression planning and refining than the
/// search.
/// Open the segments of `index` now, so a later [`index_search`] finds them loaded (the
/// session caches them): opened beside other work, their reads cost no round trip there.
pub async fn warm_index(ds: &Dataset, index: &str, column: &str) -> Result<()> {
    use lance::index::scalar::open_scalar_index;
    use lance_index::metrics::NoOpMetricsCollector;
    let indices = ds.load_indices().await.map_err(lerr)?;
    futures::future::try_join_all(
        indices
            .iter()
            .filter(|i| i.name == index)
            .map(|meta| open_scalar_index(ds, column, meta, &NoOpMetricsCollector)),
    )
    .await
    .map_err(lerr)?;
    Ok(())
}

pub async fn index_search(
    ds: &Dataset,
    index: &str,
    column: &str,
    values: Vec<ScalarValue>,
) -> Result<(Vec<u64>, Vec<lance::table::format::Fragment>)> {
    use lance::index::scalar::open_scalar_index;
    use lance_index::metrics::NoOpMetricsCollector;
    use lance_index::scalar::{SargableQuery, SearchResult};

    let indices = ds.load_indices().await.map_err(lerr)?;
    let segments: Vec<_> = indices.iter().filter(|i| i.name == index).collect();
    let mut covered = segments
        .iter()
        .find_map(|s| s.fragment_bitmap.clone())
        .unwrap_or_default();
    for b in segments.iter().filter_map(|s| s.fragment_bitmap.as_ref()) {
        covered |= b;
    }
    let fragments = ds.get_fragments();
    let unindexed: Vec<_> = fragments
        .iter()
        .filter(|f| !covered.contains(f.id() as u32))
        .map(|f| f.metadata().clone())
        .collect();
    if segments.is_empty() {
        return Ok((Vec::new(), unindexed));
    }
    let query = SargableQuery::IsIn(values);
    let mut found = Vec::new();
    for meta in &segments {
        let idx = open_scalar_index(ds, column, meta, &NoOpMetricsCollector)
            .await
            .map_err(lerr)?;
        match idx
            .search(&query, &NoOpMetricsCollector)
            .await
            .map_err(lerr)?
        {
            SearchResult::Exact(s) | SearchResult::AtMost(s) | SearchResult::AtLeast(s) => {
                found.extend(s.true_rows().into_addr_iter())
            }
        }
    }
    // The index may still list rows deleted since it was built.
    let mut deleted = HashMap::new();
    for f in &fragments {
        if covered.contains(f.id() as u32) {
            deleted.insert(f.id() as u64, f.get_deletion_vector().await.map_err(lerr)?);
        }
    }
    let indexed = found
        .into_iter()
        .filter(|a| match deleted.get(&(a >> 32)) {
            Some(Some(dv)) => !dv.contains(*a as u32),
            Some(None) => true,
            None => false,
        })
        .collect();
    Ok((indexed, unindexed))
}

/// A written row whose `_id` a committed row holds is a second row with it, or replaces
/// it (see [`duplicate`]).
pub(super) fn check_duplicates(
    table: &str,
    batch: &RecordBatch,
    existing: &HashMap<String, Origin>,
) -> Result<()> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    for i in 0..batch.num_rows() {
        if let Some(old) = existing.get(ids.value(i)) {
            duplicate(table, ids.value(i), old, &origin_of(batch, i))?;
        }
    }
    Ok(())
}

/// Keep the last row of each `_id` (a retried batch may write the same cell twice in one
/// commit; the later value wins).
pub(super) fn last_per_id(b: &RecordBatch) -> Result<RecordBatch> {
    let Some(ids) = b.column_by_name("_id") else {
        return Ok(b.clone());
    };
    let ids = ids.as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        last.insert(ids.value(i), i as u32);
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}
