//! Minimal weighted-batch helpers (`positions`, `weighted`, `consolidate`, `Source`) for `merge` & `sink`.
//! (Superseded incremental Z-set view maintenance is replaced by Value-Edge Tier 1–4 SQL in `ve_sql.rs`.)

use arrow_array::cast::AsArray;
use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use fg_model::ids::Pos;
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::take_record_batch;
use lance::deps::datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) const WEIGHT: &str = "__fg_weight";
pub(crate) const POS: &str = "_pos";

#[allow(dead_code)]
pub(crate) trait Source: Send + Sync {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>>;
}

pub(crate) fn df(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("view: {e}"))
}

pub(crate) fn weights(chunk: &RecordBatch) -> Result<Vec<i8>> {
    match chunk.column_by_name(WEIGHT) {
        Some(w) => {
            Ok(w.as_primitive_opt::<Int8Type>().ok_or_else(|| df("weights are int8"))?.values().to_vec())
        }
        None => Ok(vec![1; chunk.num_rows()]),
    }
}

pub(crate) fn weighted(batch: &RecordBatch, w: &[i8]) -> Result<RecordBatch> {
    let keep: Vec<usize> =
        (0..batch.num_columns()).filter(|&i| batch.schema().field(i).name() != WEIGHT).collect();
    let batch = batch.project(&keep)?;
    let (mut fields, mut cols) = (batch.schema().fields().to_vec(), batch.columns().to_vec());
    fields.push(Arc::new(Field::new(WEIGHT, DataType::Int8, false)));
    cols.push(Arc::new(Int8Array::from(w.to_vec())));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

pub(crate) fn positions(chunk: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = chunk.column_by_name(POS).ok_or_else(|| df("rows without _pos"))?;
    Pos::from_arrow(pos.as_list::<i32>())
}

pub(crate) fn consolidate(rows: &RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema();
    let columns: Vec<_> = (0..rows.num_columns()).filter(|&i| schema.field(i).name() != WEIGHT).collect();
    let data = rows.project(&columns)?;
    let fields = data.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let converted = RowConverter::new(fields)?.convert_columns(data.columns())?;
    let w = weights(rows)?;
    let (mut first, mut sums): (HashMap<OwnedRow, usize>, Vec<(u32, i64)>) = Default::default();
    for (i, row) in converted.iter().enumerate() {
        let at = *first.entry(row.owned()).or_insert_with(|| (sums.push((i as u32, 0)), sums.len() - 1).1);
        sums[at].1 += i64::from(w[i]);
    }
    sums.retain(|s| s.1 != 0);
    let kept = take_record_batch(rows, &sums.iter().map(|s| s.0).collect::<UInt32Array>())?;
    let w = sums.iter().map(|s| i8::try_from(s.1).map_err(|_| df("a row's weight passed 127")));
    let w: ArrayRef = Arc::new(Int8Array::from(w.collect::<Result<Vec<_>>>()?));
    let at = schema.index_of(WEIGHT)?;
    let columns = kept.columns().iter().enumerate().map(|(i, c)| if i == at { w.clone() } else { c.clone() });
    Ok(RecordBatch::try_new(schema, columns.collect())?)
}
