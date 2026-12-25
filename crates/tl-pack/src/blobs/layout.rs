//! The recursive value layout shared by the embedded store and joined
//! workers: values above the inline budget become descriptors.
use super::{Blob, INLINE_BYTES};
use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, StructArray, UInt64Array, builder::FixedSizeBinaryBuilder,
    cast::AsArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, FieldRef, Schema as ArrowSchema};
use arrow_select::take::take;
use bytes::Bytes;
use std::sync::Arc;
use tl_columns::{has_promotable_values, mixes_blobs};
use tl_core::{Error, Result, runtime};
use tl_graph::{Schema, TypeSpec};
fn field(old: &FieldRef, array: &ArrayRef) -> FieldRef {
    Arc::new(old.as_ref().clone().with_data_type(array.data_type().clone()))
}

fn large(ty: &TypeSpec, array: &ArrayRef) -> bool {
    match (ty, array.data_type()) {
        (TypeSpec::Nullable(inner), _) => large(inner, array),
        (TypeSpec::Blob | TypeSpec::Bytes, DataType::Binary) => {
            array.as_binary::<i32>().iter().flatten().any(|b| b.len() > INLINE_BYTES)
        }
        (TypeSpec::List(inner), DataType::List(_)) => large(inner, array.as_list::<i32>().values()),
        (TypeSpec::Record(_, fields), DataType::Struct(_)) => {
            fields.iter().zip(array.as_struct().columns()).any(|(f, a)| large(&f.ty, a))
        }
        _ => false,
    }
}

// Both the embedded store and a joined worker use the same recursive
// promotion for lists, nullable values and nested records.
pub trait Pack {
    fn pack(&mut self, values: &[Bytes]) -> impl Future<Output = Result<Vec<Blob>>> + Send;
}

impl Pack for &mut super::WorkerBlobs<'_> {
    async fn pack(&mut self, values: &[Bytes]) -> Result<Vec<Blob>> {
        let mut out = Vec::with_capacity(values.len());
        for value in values {
            out.push(Blob::Descriptor(self.upload(value.clone()).await?));
        }
        Ok(out)
    }
}

// An SDK edit supplies bytes, never descriptors. When an individual
// payload exceeds the inline budget, promote the column in one pass.
/// `transient` keeps only fingerprints, for temporary outputs never stored.
pub async fn upload_blobs(
    mut store: impl Pack,
    schema: &Schema,
    batch: RecordBatch,
    transient: bool,
) -> Result<RecordBatch> {
    let mut changed = None;
    for (i, (f, a)) in schema.iter().zip(batch.columns()).enumerate() {
        if f.ty.holds_descriptors() && large(&f.ty, a) {
            let value = into(&mut store, &f.ty, a, transient).await?;
            changed.get_or_insert_with(|| batch.columns().to_vec())[i] = value;
        }
    }
    let Some(columns) = changed else { return Ok(batch) };
    // A worker frame is one mapping held against the slot's RAM credit until
    // every buffer slicing it is dropped. Copy the small remaining columns
    // so buffered rows release the frame once its large values are stored.
    let rows = arrow_array::UInt32Array::from_iter_values(0..batch.num_rows() as u32);
    let columns =
        columns.iter().map(|a| take(a, &rows, None).map_err(runtime)).collect::<Result<Vec<_>>>()?;
    let fields = batch.schema().fields().iter().zip(&columns).map(|(f, a)| field(f, a)).collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(runtime)
}

pub async fn promote_blobs(
    mut store: impl Pack,
    ty: &TypeSpec,
    array: &ArrayRef,
    transient: bool,
) -> Result<ArrayRef> {
    into(&mut store, ty, array, transient).await
}

async fn into(store: &mut impl Pack, ty: &TypeSpec, array: &ArrayRef, transient: bool) -> Result<ArrayRef> {
    let ty = if let TypeSpec::Nullable(inner) = ty { inner.as_ref() } else { ty };
    match (ty, array.data_type()) {
        (TypeSpec::Blob | TypeSpec::Bytes, DataType::Binary) => {
            let data = array.as_binary::<i32>();
            if data.len() > (64 << 20) / 52 {
                return Err(tl_core::invalid("blob descriptor column exceeds 64 MiB"));
            }
            let mut out = FixedSizeBinaryBuilder::with_capacity(data.len(), 52);
            if transient {
                // Raw frames were already delivered to the consumer. Only
                // fingerprints of this temporary block survive the lease.
                for bytes in data.iter() {
                    if let Some(value) = bytes {
                        out.append_value(tl_columns::blob_descriptor(value)).map_err(runtime)?;
                    } else {
                        out.append_null();
                    }
                }
                return Ok(Arc::new(out.finish()));
            }
            for start in (0..data.len()).step_by(4096) {
                let range = start..(start + 4096).min(data.len());
                let values = range
                    .clone()
                    .filter(|&i| data.is_valid(i))
                    .map(|i| Bytes::copy_from_slice(data.value(i)))
                    .collect::<Vec<_>>();
                let mut blobs = store.pack(&values).await?.into_iter();
                for i in range {
                    if data.is_null(i) {
                        out.append_null();
                    } else {
                        let Some(Blob::Descriptor(id)) = blobs.next() else { return Err(Error::PlanStale) };
                        out.append_value(id).map_err(runtime)?;
                    }
                }
            }
            Ok(Arc::new(out.finish()))
        }
        (TypeSpec::List(inner), DataType::List(item)) => {
            let data = array.as_list::<i32>();
            // Slices share their source's full child buffer. Exclude both
            // out-of-scope ranges and potentially nonempty null spans.
            let visible;
            let data = if data.null_count() == 0 {
                data
            } else {
                let indices = UInt64Array::from_iter_values(0..data.len() as u64);
                visible = take(data, &indices, None).map_err(runtime)?;
                visible.as_list::<i32>()
            };
            let offsets = data.value_offsets();
            let start = offsets[0] as usize;
            let values = data.values().slice(start, offsets[data.len()] as usize - start);
            let offsets = OffsetBuffer::from_lengths(offsets.windows(2).map(|p| (p[1] - p[0]) as usize));
            let child = Box::pin(into(store, inner, &values, transient)).await?;
            Ok(Arc::new(
                ListArray::try_new(field(item, &child), offsets, child, data.nulls().cloned())
                    .map_err(runtime)?,
            ))
        }
        (TypeSpec::Record(_, fields), DataType::Struct(actual)) => {
            let data = array.as_struct();
            let mut columns = data.columns().to_vec();
            let indices = (data.null_count() > 0).then(|| {
                UInt64Array::from_iter((0..data.len()).map(|i| data.is_valid(i).then_some(i as u64)))
            });
            for (f, column) in fields.iter().zip(&mut columns) {
                if !has_promotable_values(&f.ty, column.data_type()) {
                    continue;
                }
                if let Some(mask) = &indices {
                    *column = take(column.as_ref(), mask, None).map_err(runtime)?;
                }
                *column = Box::pin(into(store, &f.ty, column, transient)).await?;
            }
            let fields: arrow_schema::Fields =
                actual.iter().zip(&columns).map(|(f, a)| field(f, a)).collect();
            Ok(Arc::new(StructArray::try_new(fields, columns, data.nulls().cloned()).map_err(runtime)?))
        }
        _ => Ok(array.clone()),
    }
}

// A Union, SQL choice or selected replay may put inline values beside
// descriptors in the same logical block. Unify only affected columns,
// preserving the original field names and any trailing filter ordinal.
pub async fn unify_blob_layout(
    mut store: impl Pack,
    schema: &Schema,
    parts: &mut [RecordBatch],
    transient: bool,
) -> Result<bool> {
    // The joined block envelope tracks one inline flag per column. Parts and
    // sibling leaves must agree on representation.
    let mixed = schema
        .iter()
        .enumerate()
        .filter(|(i, f)| {
            f.ty.holds_descriptors() && mixes_blobs(&f.ty, parts.iter().map(|p| p.column(*i).data_type()))
        })
        .map(|(i, f)| (i, &f.ty))
        .collect::<Vec<_>>();
    if mixed.is_empty() {
        return Ok(false);
    }
    for part in parts {
        let mut columns = part.columns().to_vec();
        for &(i, ty) in &mixed {
            columns[i] = into(&mut store, ty, &columns[i], transient).await?;
        }
        // Joining the parts gives them common labels.
        let fields =
            part.schema_ref().fields.iter().zip(&columns).map(|(f, a)| field(f, a)).collect::<Vec<_>>();
        *part = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(runtime)?;
    }
    Ok(true)
}
