//! Parquet files, one row group after the other. The next one is fetched while the current one is decoded.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{FieldRef, Schema as ArrowSchema, SchemaRef};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::schema::types::TypePtr;
use tl_columns::{inline_schema, validate_batch};
use tl_core::{Error, Result, runtime};
use tl_exec::{Emission, Output, worker_fields};
use tl_graph::{Field, Schema, TypeSpec};
use tl_types::CasToken;
use tokio::sync::{mpsc, oneshot};

use super::super::StageRun;
use super::super::sink::UnitSink;
use super::blobs;
use super::convert::{convert, missing};
use super::fetch::{Group, Pinned, corrupt};
use super::size::{Limits, batch_rows, fits, fixed_bytes};
use crate::background::Background;

impl StageRun {
    pub(super) async fn parquet(
        &self,
        uri: &str,
        version: &CasToken,
        schema: &Schema,
        sink: &mut UnitSink,
    ) -> Result<()> {
        self.row_groups(uri, version, schema, sink).await.map_err(|error| error.context(uri))
    }

    async fn row_groups(
        &self,
        uri: &str,
        version: &CasToken,
        schema: &Schema,
        sink: &mut UnitSink,
    ) -> Result<()> {
        let limits = Limits::new(self.budget.file);
        let file = Arc::new(Pinned::open(self.host.tables.inputs().clone(), uri, version, &limits).await?);
        let (metadata, footer) = file.metadata(&limits).await?;
        let plan = Arc::new(Plan::new(schema, Arc::new(metadata), footer, limits)?);
        let load = |index: usize| {
            let (file, ranges) = (file.clone(), plan.ranges(index)?);
            Ok::<_, Error>(Background::spawn(Group::load(file, ranges, limits)))
        };
        let output = output_schema(schema)?;
        let count = plan.file.metadata().num_row_groups();
        let mut next = if count > 0 { Some(load(0)?) } else { None };
        let mut index = 0;
        while let Some(mut loading) = next.take() {
            let group = loading.join().await??;
            next = if index + 1 < count { Some(load(index + 1)?) } else { None };
            let (sender, mut batches) = mpsc::channel(1);
            let (done, decoded) = oneshot::channel();
            let plan = plan.clone();
            // Decoding is computation, and other cores can do it. It ends when nobody takes its batches.
            let decode = move || done.send(plan.decode(index, &group, &sender));
            std::thread::Builder::new().name("parquet".into()).spawn(decode).map_err(runtime)?;
            while let Some(batch) = batches.recv().await {
                let batch = self.store_blobs(&output, batch).await?;
                validate_batch(schema, &batch)?;
                sink.emit(Emission { group: None, parent: None, port: None, batch }).await?;
            }
            decoded.await.map_err(|_| runtime("the Parquet decoder stopped"))??;
            index += 1;
        }
        Ok(())
    }

    /// Put the content of blob columns into the store, and descriptors in its place.
    async fn store_blobs(&self, schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch> {
        let Some(blobs) = self.blobs.as_ref() else { return Ok(batch) };
        let mut columns = Vec::with_capacity(batch.num_columns());
        for (column, field) in batch.columns().iter().zip(schema.fields()) {
            columns.push(blobs::store(column, field, None, blobs).await?);
        }
        RecordBatch::try_new(schema.clone(), columns).map_err(runtime)
    }
}

/// The layout of the output.
fn output_schema(schema: &Schema) -> Result<SchemaRef> {
    Ok(Arc::new(ArrowSchema::new(worker_fields(schema)?)))
}

/// Which columns of the file the table has, and how they are read.
struct Plan {
    file: ArrowReaderMetadata,
    declared: Schema,
    /// The layout of the output, but with the content of blobs.
    layout: SchemaRef,
    columns: ProjectionMask,
    /// Where the footer starts, and all data ends.
    footer: u64,
    limits: Limits,
}

impl Plan {
    /// Fails if the columns of the file cannot be read as `schema` declares them.
    fn new(schema: &Schema, metadata: Arc<ParquetMetaData>, footer: u64, limits: Limits) -> Result<Self> {
        // Without the Arrow types that a writer noted, each value has only one layout.
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let file = ArrowReaderMetadata::try_new(metadata, options).map_err(corrupt)?;
        let known = file.parquet_schema().root_schema().get_fields();
        let mut roots = Vec::new();
        for field in schema {
            let mut same = known.iter().enumerate().filter(|(_, column)| column.name() == field.name);
            match (same.next(), same.next()) {
                (Some((index, _)), None) => roots.push(index),
                (Some(_), Some(_)) => {
                    return Err(Error::Schema(format!("the file has several columns {}", field.name)));
                }
                (None, _) if matches!(field.ty, TypeSpec::Nullable(_)) => {}
                (None, _) => {
                    return Err(Error::Schema(format!(
                        "the file has no column {}, only {}",
                        field.name,
                        names(known)
                    )));
                }
            }
        }
        if roots.is_empty() {
            let known = names(known);
            return Err(Error::Schema(format!("the file has none of the declared columns, only {known}")));
        }
        let columns = ProjectionMask::roots(file.parquet_schema(), roots);
        let layout = inline_schema(output_schema(schema)?);
        let plan = Self { file, declared: schema.clone(), layout, columns, footer, limits };
        // An empty batch shows whether the types fit before any row is read.
        plan.convert(&RecordBatch::new_empty(plan.file.schema().clone()))?;
        Ok(plan)
    }

    fn group(&self, index: usize) -> &RowGroupMetaData {
        self.file.metadata().row_group(index)
    }

    /// The columns of the file, without records and lists, that the table has.
    fn leaves(&self) -> Vec<usize> {
        let all = 0..self.file.parquet_schema().num_columns();
        all.filter(|leaf| self.columns.leaf_included(*leaf)).collect()
    }

    /// Where the chunks of the columns are.
    fn ranges(&self, index: usize) -> Result<Vec<Range<u64>>> {
        let range = |leaf: usize| {
            let chunk = self.group(index).column(leaf);
            // The library panics on negative numbers.
            let start = chunk.dictionary_page_offset().unwrap_or_else(|| chunk.data_page_offset());
            if start < 0 || chunk.compressed_size() < 0 {
                return None;
            }
            let (start, len) = chunk.byte_range();
            let end = start.checked_add(len).filter(|end| *end <= self.footer)?;
            Some(start..end)
        };
        let ranges: Option<Vec<_>> = self.leaves().into_iter().map(range).collect();
        ranges.ok_or_else(|| corrupt("a column has no valid place"))
    }

    fn decode(&self, index: usize, group: &Group, sender: &mpsc::Sender<RecordBatch>) -> Result<()> {
        let widths = self.layout.fields().iter().map(|field| fixed_bytes(1, field.data_type()));
        let width = widths.fold(0, u64::saturating_add);
        fits("one row", width, self.limits.decoded)?;
        let batch_rows = batch_rows(group, self.group(index), &self.leaves(), width, &self.limits)?;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(group.clone(), self.file.clone())
            .with_row_groups(vec![index])
            .with_projection(self.columns.clone())
            .with_batch_size(batch_rows)
            .build()
            .map_err(|error| group.cause(error))?;
        let mut rows = 0;
        for batch in reader {
            let batch = batch.map_err(|error| group.cause(error))?;
            rows += batch.num_rows() as i64;
            self.check_size(&batch)?;
            let batch = self.convert(&batch)?;
            self.check_size(&batch)?;
            if sender.blocking_send(batch).is_err() {
                // The stage stopped, and knows why.
                return Ok(());
            }
        }
        let expected = self.group(index).num_rows();
        if rows == expected {
            Ok(())
        } else {
            Err(corrupt(format!("row group {index} has {rows} rows instead of {expected}")))
        }
    }

    fn check_size(&self, batch: &RecordBatch) -> Result<()> {
        let what = format_args!("a batch of {} decoded rows", batch.num_rows());
        fits(what, batch.get_array_memory_size() as u64, self.limits.decoded)
    }

    fn convert(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let column = |(declared, field): (&Field, &FieldRef)| -> Result<ArrayRef> {
            let most = self.limits.decoded;
            let Some(column) = batch.column_by_name(field.name()) else {
                return missing(field, batch.num_rows(), most);
            };
            let converted = convert(column, field, None, most);
            let site = || format!("column {}: {}", declared.name, declared.ty);
            converted.map_err(|error| error.context(&site()))
        };
        let columns = self.declared.iter().zip(self.layout.fields()).map(column).collect::<Result<_>>()?;
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.layout.clone(), columns, &rows).map_err(runtime)
    }
}

/// The first columns of the file, for a message.
fn names(columns: &[TypePtr]) -> String {
    let names: Vec<_> = columns.iter().take(20).map(|column| column.name()).collect();
    let more = if columns.len() > names.len() { ", …" } else { "" };
    names.join(", ") + more
}
