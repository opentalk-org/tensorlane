//! Small Arrow helpers shared by the stages.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, StringArray, StructArray, UInt32Array, UInt64Array,
    new_null_array,
};
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use fg_core::{Error, Result};
use futures::{Stream, TryStreamExt};

/// Columns that are not user data in a stage batch: system (`_x`), internal (`__fg_x`) and
/// unnamed computed columns (`~node`).
pub fn is_user_column(name: &str) -> bool {
    !name.starts_with('_') && !name.starts_with('~')
}

pub fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    match batch.column_by_name(name) {
        None => vec![None; batch.num_rows()],
        Some(c) => {
            let c = cast(c, &DataType::Utf8).expect("string cast");
            let s = c.as_string::<i32>();
            (0..s.len())
                .map(|i| (!s.is_null(i)).then(|| s.value(i).to_string()))
                .collect()
        }
    }
}

pub fn positions(batch: &RecordBatch) -> Vec<Vec<u64>> {
    let Some(c) = batch.column_by_name("_pos") else {
        return vec![Vec::new(); batch.num_rows()];
    };
    let l = c.as_list::<i32>();
    (0..l.len())
        .map(|i| fg_tables::pos_values(l.value(i).as_ref()))
        .collect()
}

pub type Metadata = std::collections::HashMap<String, String>;

/// A column of the batch, following struct fields, with the field metadata the client needs
/// to rebuild its values.
pub fn extract(batch: &RecordBatch, column: &str, fields: &[String]) -> (ArrayRef, Metadata) {
    let schema = batch.schema();
    let (mut a, mut meta) = match schema.index_of(column) {
        Ok(i) => (batch.column(i).clone(), schema.field(i).metadata().clone()),
        Err(_) => (
            new_null_array(&DataType::Null, batch.num_rows()),
            Metadata::new(),
        ),
    };
    for f in fields {
        let next = match (a.as_struct_opt(), a.data_type()) {
            (Some(s), DataType::Struct(fs)) => fs
                .iter()
                .position(|x| x.name() == f)
                .map(|i| (s.column(i).clone(), fs[i].metadata().clone())),
            _ => None,
        };
        (a, meta) =
            next.unwrap_or_else(|| (new_null_array(&DataType::Null, a.len()), Metadata::new()));
    }
    (a, meta)
}

/// The row's user columns as one struct (a table passed to a plain parameter). Computed
/// columns of the table are not part of the record, so adding one changes no cell key.
pub fn row_struct(batch: &RecordBatch, computed: &[String]) -> Result<ArrayRef> {
    let schema = batch.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        if is_user_column(f.name())
            && f.data_type() != &DataType::Null
            && !computed.contains(f.name())
        {
            fields.push(f.as_ref().clone().with_nullable(true));
            cols.push(c.clone());
        }
    }
    if fields.is_empty() {
        return Ok(new_null_array(
            &DataType::Struct(Fields::empty()),
            batch.num_rows(),
        ));
    }
    Ok(Arc::new(
        StructArray::try_new(Fields::from(fields), cols, None).map_err(Error::storage)?,
    ))
}

/// Replace (or append) a column; `metadata` keeps how the client rebuilds values
/// (dataclass, blob, pickle).
pub fn set_column(
    batch: &RecordBatch,
    name: &str,
    array: ArrayRef,
    metadata: std::collections::HashMap<String, String>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut cols = batch.columns().to_vec();
    let field = Field::new(name, array.data_type().clone(), true).with_metadata(metadata);
    match schema.index_of(name) {
        Ok(i) => {
            fields[i] = field;
            cols[i] = array;
        }
        Err(_) => {
            fields.push(field);
            cols.push(array);
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)
}

/// The `SEED` column of the rows `idx` of a batch whose cell keys are `keys`.
pub fn seeds(keys: &[fg_core::Key], idx: &[u32]) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(
        idx.iter().map(|i| fg_protocol::seed(&keys[*i as usize])),
    ))
}

pub fn take_rows(batch: &RecordBatch, idx: &[u32]) -> Result<RecordBatch> {
    if let Some(first) = consecutive(idx) {
        return Ok(batch.slice(first, idx.len()));
    }
    let idx = UInt32Array::from(idx.to_vec());
    let cols = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &idx, None).map_err(Error::storage))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), cols).map_err(Error::storage)
}

/// The values of `a` at `idx`, like `take_rows` for one array.
pub fn take_values(a: &ArrayRef, idx: &[u32]) -> Result<ArrayRef> {
    if let Some(first) = consecutive(idx) {
        return Ok(a.slice(first, idx.len()));
    }
    take(a.as_ref(), &UInt32Array::from(idx.to_vec()), None).map_err(Error::storage)
}

/// Consecutive rows are a slice: no copy (all misses of a batch, the common case).
fn consecutive(idx: &[u32]) -> Option<usize> {
    let &first = idx.first()?;
    idx.windows(2)
        .all(|w| w[1] == w[0] + 1)
        .then_some(first as usize)
}

/// Cast `a` to `dt` (NULL arrays become typed nulls).
pub fn cast_to(a: &ArrayRef, dt: &DataType) -> Result<ArrayRef> {
    if a.data_type() == dt {
        return Ok(a.clone());
    }
    if a.data_type() == &DataType::Null || a.null_count() == a.len() {
        return Ok(new_null_array(dt, a.len()));
    }
    cast(a.as_ref(), dt).map_err(|e| {
        Error::Storage(format!(
            "cannot store a {} value in a {dt} column: {e}",
            a.data_type()
        ))
    })
}

/// Merge nested null types across pieces of one column.
pub fn common_type(pieces: &[&ArrayRef]) -> DataType {
    let first = pieces
        .iter()
        .find(|p| p.data_type() != &DataType::Null && p.null_count() < p.len())
        .or_else(|| pieces.iter().find(|p| p.data_type() != &DataType::Null))
        .map(|p| p.data_type().clone())
        .unwrap_or(DataType::Null);
    let mut field = Field::new("value", first, true);
    for piece in pieces {
        let mut merged = field.clone();
        if merged
            .try_merge(&Field::new("value", piece.data_type().clone(), true))
            .is_ok()
        {
            field = merged;
        }
    }
    field.data_type().clone()
}

pub fn str_array(v: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(v))
}

/// Quote a string for a Lance / DataFusion predicate.
pub fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Delete the `_id`s of each batch, up to 1000 to a predicate, before reading the next.
pub async fn delete_ids<F, Fut>(
    mut batches: impl Stream<Item = Result<RecordBatch>> + Unpin,
    mut delete: F,
) -> Result<()>
where
    F: FnMut(String) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    while let Some(b) = batches.try_next().await? {
        let ids: Vec<String> = strings(&b, "_id")
            .into_iter()
            .flatten()
            .map(|s| quote(&s))
            .collect();
        for chunk in ids.chunks(1000) {
            delete(format!("_id IN ({})", chunk.join(","))).await?;
        }
    }
    Ok(())
}

/// Bring batches with different user columns to one schema: the union of their columns,
/// merging nested null types (missing columns are null).
pub fn unify(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let mut names: Vec<String> = Vec::new();
    for b in batches {
        for f in b.schema().fields() {
            if !names.contains(f.name()) {
                names.push(f.name().clone());
            }
        }
    }
    let mut fields = Vec::new();
    for n in &names {
        let cols: Vec<&ArrayRef> = batches.iter().filter_map(|b| b.column_by_name(n)).collect();
        let dt = common_type(&cols);
        let meta = batches
            .iter()
            .filter_map(|b| {
                b.schema()
                    .field_with_name(n)
                    .ok()
                    .map(|f| f.metadata().clone())
            })
            .find(|m| !m.is_empty())
            .unwrap_or_default();
        fields.push(Field::new(n, dt, true).with_metadata(meta));
    }
    let schema = Arc::new(Schema::new(fields));
    batches
        .iter()
        .map(|b| {
            let cols = schema
                .fields()
                .iter()
                .map(|f| match b.column_by_name(f.name()) {
                    Some(c) => cast_to(c, f.data_type()),
                    None => Ok(new_null_array(f.data_type(), b.num_rows())),
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), cols).map_err(Error::storage)
        })
        .collect()
}

/// Rows picked from several same-schema batches, in the given order.
pub fn gather(batches: &[RecordBatch], order: &[(usize, usize)]) -> Result<RecordBatch> {
    let schema = batches[0].schema();
    let cols = (0..schema.fields().len())
        .map(|c| {
            let arrays: Vec<&dyn Array> = batches.iter().map(|b| b.column(c).as_ref()).collect();
            arrow::compute::interleave(&arrays, order).map_err(Error::storage)
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, cols).map_err(Error::storage)
}

pub fn u32s(batch: &RecordBatch, name: &str) -> Vec<Option<u32>> {
    match batch.column_by_name(name) {
        None => vec![None; batch.num_rows()],
        Some(c) => {
            let c = cast(c, &DataType::UInt32).expect("u32 cast");
            let p = c.as_primitive::<arrow::datatypes::UInt32Type>();
            (0..p.len())
                .map(|i| (!p.is_null(i)).then(|| p.value(i)))
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::StreamExt;

    use super::*;

    #[test]
    fn empty_nested_lists_merge_with_populated_lists() {
        let null_words = DataType::List(Arc::new(Field::new("item", DataType::Null, true)));
        let words = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("word", DataType::Utf8, true)].into()),
            true,
        )));
        let empty = DataType::Struct(vec![Field::new("words", null_words, true)].into());
        let populated = DataType::Struct(vec![Field::new("words", words, true)].into());
        let a = new_null_array(&empty, 1);
        let b = new_null_array(&populated, 1);
        assert_eq!(common_type(&[&a, &b]), populated);
        assert_eq!(common_type(&[&b, &a]), populated);
    }

    #[tokio::test]
    async fn ids_are_deleted_before_the_next_batch_is_read() {
        let deleted = Mutex::new(Vec::<String>::new());
        let batches = futures::stream::iter(0..3).map(|i: usize| {
            if deleted.lock().unwrap().len() != 2 * i {
                return Err(Error::Storage(format!("batch {i} read before deletes")));
            }
            let ids = str_array(vec![Some(format!("a{i}")), Some(format!("b{i}"))]);
            Ok(RecordBatch::try_from_iter([("_id", ids)]).unwrap())
        });
        delete_ids(batches, |p| {
            let n = p.matches(',').count() + 1;
            deleted.lock().unwrap().extend((0..n).map(|_| p.clone()));
            async { Ok(()) }
        })
        .await
        .unwrap();
        assert_eq!(deleted.lock().unwrap()[0], "_id IN ('a0','b0')");
    }
}
