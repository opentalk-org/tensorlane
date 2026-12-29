//! Reading and writing table rows with bounded memory, and naming what was written.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures_util::TryStreamExt;
use tl_columns::{concat_pages, visible_bytes};
use tl_core::{Hash, Map, Result, digest, invalid, runtime};
use tl_graph::{Field, PersistMode, Schema, TypeSpec};
use tl_tables::{BatchStream, BlobRefs, EditOp, ScanRequest, TableStore, Tables, WriteContext, WriteRequest};
use tl_types::{RawHash, TableHandle, TableRoot};

/// Rows of one stored block, as `tl-tables` cuts them.
pub(crate) const BLOCK_ROWS: usize = 65_536;
const BLOCK_BYTES: usize = 16 << 20;
/// Encoded together, so that a table of any size needs this much memory.
const WINDOW_BYTES: usize = 64 << 20;

/// A finished table and the version of each of its columns.
pub(crate) struct Written {
    pub root: TableRoot,
    pub columns: Vec<Hash>,
    pub blocks: u64,
}

impl Written {
    /// Version of a computed table whose rows belong to `domain`, or to the content itself.
    pub fn handle(&self, domain: Option<Hash>) -> TableHandle {
        let rows = self.root.rows;
        let count = rows.to_string();
        let content = digest("table-content-v1", self.columns.iter().chain([&count]));
        TableHandle {
            domain: domain.unwrap_or_else(|| content.clone()),
            content,
            row_ids: None,
            columns: self.columns.clone(),
            rows,
            blocks: self.blocks,
            shape: digest("table-shape-v1", [count]),
        }
    }
}

/// Versions of columns by the hashes of their values in each block.
pub(crate) fn column_versions(columns: &[Vec<Hash>]) -> Vec<Hash> {
    columns.iter().map(|blocks| digest("table-column-v1", blocks)).collect()
}

/// A raw hash as text.
pub(crate) fn hex(hash: &RawHash) -> Hash {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The raw hash behind such a text.
pub(crate) fn raw_hash_of(text: &str) -> Result<RawHash> {
    let byte = |i: usize| u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok();
    let mut hash = RawHash::default();
    let digits = text.len() == 2 * hash.len() && text.bytes().all(|byte| byte.is_ascii_hexdigit());
    for (i, place) in hash.iter_mut().enumerate() {
        *place = byte(i).filter(|_| digits).ok_or_else(|| invalid(format!("{text:?} is no hash")))?;
    }
    Ok(hash)
}

/// Writes pages in order. Block borders depend on the rows only, not on how they arrive.
pub(crate) struct TableWriter {
    tables: TableStore,
    scope: String,
    schema: Schema,
    context: WriteContext,
    root: Option<TableRoot>,
    parts: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    blocks: Vec<RecordBatch>,
    waiting: usize,
    columns: Vec<Vec<Hash>>,
    count: u64,
    /// Versions of the columns that the rows continue.
    before: Option<Vec<Hash>>,
}

impl TableWriter {
    pub fn new(tables: &TableStore, scope: &str, schema: &Schema, writer: &str) -> Self {
        Self {
            tables: tables.clone(),
            scope: scope.to_owned(),
            schema: schema.clone(),
            context: WriteContext { writer_lineage: writer.to_owned(), blobs: Map::new() },
            root: None,
            parts: Vec::new(),
            rows: 0,
            bytes: 0,
            blocks: Vec::new(),
            waiting: 0,
            columns: vec![Vec::new(); schema.len()],
            count: 0,
            before: None,
        }
    }

    /// Add rows behind those of a finished table, whose blocks stay where they are.
    pub fn behind(self, root: &TableRoot, version: &TableHandle) -> Self {
        let (root, before) = (Some(root.clone()), Some(version.columns.clone()));
        Self { root, before, count: version.blocks, ..self }
    }

    /// Places of the blobs in rows that follow.
    pub fn locate(&mut self, blobs: &BlobRefs) {
        for column in (0..self.schema.len()).filter(|&i| self.schema[i].ty.contains_blob()) {
            self.context.blobs.entry(column).or_default().extend(blobs.clone());
        }
    }

    /// Know the blobs of `column` from a writer of that column alone.
    pub fn take_places(&mut self, column: usize, other: Self) {
        let places = other.context.blobs.into_values().flatten();
        self.context.blobs.entry(column).or_default().extend(places);
    }

    pub async fn push(&mut self, mut page: RecordBatch) -> Result<()> {
        while page.num_rows() > 0 {
            let room = BLOCK_ROWS - self.rows;
            if room == 0 || self.bytes >= BLOCK_BYTES {
                self.seal()?;
                continue;
            }
            let size = visible_bytes(&page);
            let fit = if size > BLOCK_BYTES { (page.num_rows() * BLOCK_BYTES / size).max(1) } else { room };
            let len = page.num_rows().min(room).min(fit);
            let part = page.slice(0, len);
            page = page.slice(len, page.num_rows() - len);
            self.rows += len;
            self.bytes += visible_bytes(&part);
            self.parts.push(part);
        }
        if self.waiting >= WINDOW_BYTES { self.flush().await } else { Ok(()) }
    }

    fn seal(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let parts = std::mem::take(&mut self.parts);
        let block = if parts.len() == 1 { parts[0].clone() } else { concat_pages(&parts)? };
        for (versions, column) in self.columns.iter_mut().zip(block.columns()) {
            versions.push(tl_columns::column_id(column)?.0);
        }
        self.waiting += self.bytes;
        self.count += 1;
        self.blocks.push(block);
        (self.rows, self.bytes) = (0, 0);
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        let blocks = std::mem::take(&mut self.blocks);
        self.waiting = 0;
        self.root = Some(match self.root.take() {
            Some(root) if blocks.is_empty() => root,
            Some(root) => {
                let ops: Vec<_> = blocks.into_iter().map(EditOp::Append).collect();
                self.tables.edit_table_with(&root, &self.schema, &ops, &self.context).await?
            }
            None => {
                let request = WriteRequest {
                    scope: self.scope.clone(),
                    schema: self.schema.clone(),
                    persist: PersistMode::Stored,
                    batches: blocks,
                };
                self.tables.write_table_with(request, &self.context).await?
            }
        });
        Ok(())
    }

    pub async fn finish(mut self) -> Result<Written> {
        self.seal()?;
        self.flush().await?;
        let columns = match self.before {
            None => column_versions(&self.columns),
            Some(before) if self.columns.iter().all(Vec::is_empty) => before,
            Some(before) => {
                let longer = |(old, new): (&Hash, &Vec<Hash>)| {
                    digest("table-column-v1", std::iter::once(old).chain(new))
                };
                before.iter().zip(&self.columns).map(longer).collect()
            }
        };
        let root = self.root.ok_or_else(|| runtime("a table was not written"))?;
        Ok(Written { root, columns, blocks: self.count })
    }
}

/// Version of a table that users edit. It has to change whenever its root does, since publication compares
/// roots, and a column keeps its version while an edit leaves its pages alone.
pub(crate) fn source_handle(root: &TableRoot, width: usize) -> Result<TableHandle> {
    let content = tl_tables::table_version(root)?;
    let columns = tl_tables::column_roots(root, width)?;
    let rows = root.rows;
    Ok(TableHandle {
        domain: content.clone(),
        content,
        row_ids: None,
        columns,
        rows,
        blocks: rows.div_ceil(BLOCK_ROWS as u64),
        shape: Hash::default(),
    })
}

pub(crate) async fn scan(
    tables: &TableStore,
    root: &TableRoot,
    schema: &Schema,
    projection: Option<Vec<usize>>,
) -> Result<BatchStream> {
    scan_rows(tables, root, schema, projection, 0..root.rows).await
}

/// `scan` of the rows at some positions.
pub(crate) async fn scan_rows(
    tables: &TableStore,
    root: &TableRoot,
    schema: &Schema,
    projection: Option<Vec<usize>>,
    rows: Range<u64>,
) -> Result<BatchStream> {
    let request = ScanRequest {
        table: root.clone(),
        schema: schema.clone(),
        projection,
        row_range: Some(rows),
        filter_hint: None,
    };
    tables.scan(request).await
}

pub(crate) fn integers() -> Schema {
    vec![Field::new("rows", TypeSpec::Int)]
}

/// A table with one integer per row.
pub(crate) fn integers_table(scope: &str, values: &[i64]) -> Result<WriteRequest> {
    let page = |chunk: &[i64]| {
        let column: ArrayRef = Arc::new(Int64Array::from(chunk.to_vec()));
        RecordBatch::try_from_iter([("rows", column)]).map_err(runtime)
    };
    Ok(WriteRequest {
        scope: scope.to_owned(),
        schema: integers(),
        persist: PersistMode::Stored,
        batches: values.chunks(BLOCK_ROWS).map(page).collect::<Result<_>>()?,
    })
}

pub(crate) async fn read_integers(tables: &TableStore, root: &TableRoot) -> Result<Vec<i64>> {
    let mut pages = scan(tables, root, &integers(), None).await?;
    let mut values = Vec::new();
    while let Some(page) = pages.try_next().await? {
        values.extend(page.column(0).as_primitive::<Int64Type>().values());
    }
    Ok(values)
}

/// A table with a single cell of bytes.
pub(crate) fn bytes_table(scope: &str, data: &[u8]) -> Result<WriteRequest> {
    let column: ArrayRef = Arc::new(arrow_array::BinaryArray::from_vec(vec![data]));
    Ok(WriteRequest {
        scope: scope.to_owned(),
        schema: vec![Field::new("data", TypeSpec::Bytes)],
        persist: PersistMode::Stored,
        batches: vec![RecordBatch::try_from_iter([("data", column)]).map_err(runtime)?],
    })
}

pub(crate) async fn read_bytes(tables: &TableStore, root: &TableRoot) -> Result<Vec<u8>> {
    let schema = vec![Field::new("data", TypeSpec::Bytes)];
    let page = scan(tables, root, &schema, None).await?.try_next().await?;
    let page =
        page.filter(|page| page.num_rows() == 1).ok_or_else(|| invalid("expected one stored value"))?;
    Ok(page.column(0).as_binary::<i32>().value(0).to_vec())
}

/// Reads consecutive rows of one stream, however its pages are cut.
pub(crate) struct Cursor {
    pages: BatchStream,
    page: Option<RecordBatch>,
}

impl Cursor {
    pub fn new(pages: BatchStream) -> Self {
        Self { pages, page: None }
    }

    /// The next rows, at most `rows` of them.
    pub async fn next(&mut self, rows: u64) -> Result<RecordBatch> {
        let page = match self.page.take() {
            Some(page) => page,
            None => {
                let page = self.pages.try_next().await?;
                page.ok_or_else(|| runtime("a table has fewer rows than recorded"))?
            }
        };
        let len = usize::try_from(rows).unwrap_or(usize::MAX).min(page.num_rows());
        if len < page.num_rows() {
            self.page = Some(page.slice(len, page.num_rows() - len));
        }
        Ok(page.slice(0, len))
    }

    /// Pass the next `rows` rows to `out`, or skip them.
    pub async fn take(&mut self, mut rows: u64, mut out: Option<&mut TableWriter>) -> Result<()> {
        while rows > 0 {
            let page = self.next(rows).await?;
            rows -= page.num_rows() as u64;
            if let Some(out) = out.as_deref_mut() {
                out.push(page).await?;
            }
        }
        Ok(())
    }

    /// Fail if rows are left over.
    pub async fn end(mut self) -> Result<()> {
        let left = |page: &RecordBatch| page.num_rows() > 0;
        if self.page.as_ref().is_some_and(left) || self.pages.try_next().await?.as_ref().is_some_and(left) {
            return Err(runtime("a table has more rows than recorded"));
        }
        Ok(())
    }
}
