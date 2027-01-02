//! Tables as queries read them. The columns of a named table can come from several stored results.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::Schema as ArrowSchema;
use futures_util::{TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_columns::count_batch;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{Field, PortRef, Schema};
use tl_tables::{BatchStream, TableStore, WriteRequest, decode_cbor, encode_cbor};
use tl_types::{Commit, TableRoot, TargetKey};

use super::RowLabels;
use crate::engine::LocalEngine;
use crate::rows::{bytes_table, read_bytes, scan_rows};

/// Entry of `Commit::sys_tables` with the views that a name and a schema do not describe.
pub(crate) const VIEWS: &str = "views";

/// A named table: whose rows it has, and the column of a stored result behind each of its own.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct View {
    pub row: TargetKey,
    pub columns: Vec<(Field, TargetKey, usize)>,
}

impl View {
    pub fn of(table: &PortRef) -> Option<Self> {
        let column = |field: &Field| {
            let input = table.columns.get(&field.name)?;
            Some((field.clone(), TargetKey::from(input.target()), input.column?))
        };
        let columns = table.schema.iter().map(column).collect::<Option<_>>()?;
        Some(Self { row: TargetKey::from(table.row.target()), columns })
    }

    /// The view that a commit implies by a name and a schema alone.
    pub fn plain(row: &TargetKey, schema: &Schema) -> Self {
        let column = |(i, field): (usize, &Field)| (field.clone(), row.clone(), i);
        Self { row: row.clone(), columns: schema.iter().enumerate().map(column).collect() }
    }

    pub fn schema(&self) -> Schema {
        self.columns.iter().map(|(field, ..)| field.clone()).collect()
    }

    /// All results that the view reads.
    pub fn sources(&self) -> impl Iterator<Item = &TargetKey> {
        std::iter::once(&self.row).chain(self.columns.iter().map(|(_, target, _)| target))
    }

    /// Let `path` name this view in a commit that has its tables. `views` gets it if names and schemas do not
    /// say all of it.
    pub fn bind(self, path: &str, commit: &mut Commit, views: &mut Map<String, Self>) {
        commit.names.insert(path.to_owned(), self.row.clone());
        for (field, target, _) in self.columns.iter().filter(|(_, target, _)| *target != self.row) {
            commit.names.insert(format!("{path}.{}", field.name), target.clone());
        }
        if commit.schemas.get(&self.row).is_some_and(|schema| Self::plain(&self.row, schema) == self) {
            views.remove(path);
        } else {
            views.insert(path.to_owned(), self);
        }
    }
}

/// Whether a name with a dot is that of a column, and not that of one result of a loop or a function.
pub(crate) fn names_column(commit: &Commit, name: &str) -> bool {
    let file = name.find(':').map_or(0, |end| end + 1);
    name[file..].rfind('.').is_some_and(|dot| commit.names.contains_key(&name[..file + dot]))
}

/// The views that a commit of the store behind `tables` has to describe.
pub(crate) async fn described(tables: &TableStore, commit: &Commit) -> Result<Map<String, View>> {
    match commit.sys_tables.get(VIEWS) {
        Some(root) => decode_cbor(&read_bytes(tables, root).await?),
        None => Ok(Map::new()),
    }
}

/// All named tables of a commit, also those without data. `views` are those that it describes.
pub(crate) fn with_plain(commit: &Commit, mut views: Map<String, View>) -> Map<String, View> {
    for (name, target) in commit.names.iter().filter(|(name, _)| !names_column(commit, name)) {
        if let Some(schema) = commit.schemas.get(target) {
            views.entry(name.clone()).or_insert_with(|| View::plain(target, schema));
        }
    }
    views
}

impl LocalEngine {
    /// The views that a commit has to describe.
    pub(crate) async fn stored_views(&self, commit: &Commit) -> Result<Map<String, View>> {
        described(&self.tables_of(commit), commit).await
    }

    /// All named tables of a commit that can be read.
    pub(crate) async fn views(&self, commit: &Commit) -> Result<Map<String, View>> {
        let mut views = with_plain(commit, self.stored_views(commit).await?);
        views.retain(|_, view| view.sources().all(|target| commit.tables.contains_key(target)));
        Ok(views)
    }
}

/// The table with the views that `names` and `schemas` do not imply.
pub(crate) fn views_table(scope: &str, views: &Map<String, View>) -> Result<WriteRequest> {
    bytes_table(scope, &encode_cbor(views)?)
}

/// Something that a query can read.
#[derive(Clone)]
pub(crate) enum Relation {
    Stored(Arc<StoredView>),
    /// Rows that the engine made up.
    Memory(Arc<Vec<RecordBatch>>),
    /// Rows that are looked up while the query reads them. The argument has the ordinals of the columns.
    Live(Arc<dyn Fn(Vec<usize>) -> BatchStream + Send + Sync>),
}

/// Some columns of a page.
pub(super) fn project(page: &RecordBatch, columns: &[usize]) -> Result<RecordBatch> {
    match columns {
        [] => count_batch(page.num_rows()),
        columns => page.project(columns).map_err(runtime),
    }
}

pub(crate) struct StoredView {
    pub tables: TableStore,
    pub view: View,
    pub roots: Map<TargetKey, (TableRoot, Schema)>,
    /// Positions of the rows to read.
    pub rows: Range<u64>,
    /// Without them, rows are named by their position.
    pub labels: Option<RowLabels>,
}

impl StoredView {
    pub fn new(tables: TableStore, commit: &Commit, view: View) -> Result<Self> {
        let mut roots = Map::new();
        for target in view.sources() {
            let gone = || invalid(format!("the commit has no table for {}", target.node));
            let root = commit.tables.get(target).ok_or_else(gone)?;
            let schema = commit.schemas.get(target).ok_or_else(gone)?;
            roots.insert(target.clone(), (root.clone(), schema.clone()));
        }
        let rows = 0..roots[&view.row].0.rows;
        Ok(Self { tables, view, roots, rows, labels: None })
    }

    /// The columns `_pos` and `_id` of some rows.
    fn page(&self, rows: Range<u64>) -> Result<RecordBatch> {
        match &self.labels {
            Some(labels) => labels.page(rows),
            None => RowLabels::by_position(&self.view.row.node).page(rows),
        }
    }

    async fn scan(self: Arc<Self>, projection: Vec<usize>) -> Result<BatchStream> {
        // Every source delivers its own columns, and all have the same rows.
        let mut wanted: Map<&TargetKey, Vec<usize>> = Map::from([(&self.view.row, Vec::new())]);
        for (_, target, column) in projection.iter().filter_map(|&i| self.view.columns.get(i)) {
            let columns = wanted.entry(target).or_default();
            if !columns.contains(column) {
                columns.push(*column);
            }
        }
        if wanted.len() > 1 && wanted[&self.view.row].is_empty() {
            wanted.remove(&self.view.row);
        }
        let mut sides = Vec::new();
        for (target, columns) in wanted {
            let (root, schema) = &self.roots[target];
            let rows = self.rows.clone();
            let pages = scan_rows(&self.tables, root, schema, Some(columns.clone()), rows).await?;
            sides.push(Side { target: target.clone(), columns, pages, page: None });
        }
        let row = self.rows.start;
        let state = Zip { view: self, projection, sides, row };
        Ok(Box::pin(stream::try_unfold(state, |mut state| async move {
            Ok(state.next().await?.map(|page| (page, state)))
        })))
    }
}

struct Side {
    target: TargetKey,
    columns: Vec<usize>,
    pages: BatchStream,
    page: Option<RecordBatch>,
}

/// Reads aligned tables side by side.
struct Zip {
    view: Arc<StoredView>,
    projection: Vec<usize>,
    sides: Vec<Side>,
    row: u64,
}

impl Zip {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        for side in &mut self.sides {
            while side.page.as_ref().is_none_or(|page| page.num_rows() == 0) {
                side.page = side.pages.try_next().await?;
                if side.page.is_none() {
                    break;
                }
            }
        }
        let pages: Vec<_> = self.sides.iter().filter_map(|side| side.page.as_ref()).collect();
        let Some(rows) = pages.iter().map(|page| page.num_rows()).min() else { return Ok(None) };
        if pages.len() != self.sides.len() {
            return Err(runtime("the columns of a table have different numbers of rows"));
        }
        let width = self.view.view.columns.len();
        let (mut fields, mut columns) = (Vec::new(), Vec::<ArrayRef>::new());
        let mut system = None;
        for &i in &self.projection {
            let Some((field, target, column)) = self.view.view.columns.get(i) else {
                let page = match &system {
                    Some(page) => page,
                    None => system.insert(self.view.page(self.row..self.row + rows as u64)?),
                };
                fields.push(page.schema_ref().fields()[i - width].clone());
                columns.push(page.column(i - width).clone());
                continue;
            };
            let side = self.sides.iter().find(|side| side.target == *target);
            let place = side.and_then(|side| Some((side, side.columns.iter().position(|c| c == column)?)));
            let (side, at) = place.ok_or_else(|| runtime("a column was not read"))?;
            let page = side.page.as_ref().ok_or_else(|| runtime("a column was not read"))?;
            fields.push(Arc::new(page.schema_ref().field(at).clone().with_name(&field.name)));
            columns.push(page.column(at).slice(0, rows));
        }
        for side in &mut self.sides {
            side.page = side.page.take().map(|page| page.slice(rows, page.num_rows() - rows));
        }
        self.row += rows as u64;
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let schema = Arc::new(ArrowSchema::new(fields));
        RecordBatch::try_new_with_options(schema, columns, &options).map(Some).map_err(runtime)
    }
}

impl Relation {
    /// Read some columns. Ordinals beyond the last one are `_pos` and `_id`.
    pub fn read(&self, projection: Vec<usize>) -> BatchStream {
        match self.clone() {
            Self::Stored(view) => {
                Box::pin(stream::once(async move { view.scan(projection).await }).try_flatten())
            }
            Self::Memory(pages) => {
                let pages: Vec<_> = pages.iter().map(|page| project(page, &projection)).collect();
                Box::pin(stream::iter(pages))
            }
            Self::Live(read) => read(projection),
        }
    }
}
