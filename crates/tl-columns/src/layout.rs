//! Arrow layouts of logical values: which values are kept inline or as
//! descriptors, and rebinding validated containers to a target layout.
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::sync::Arc;
use tl_core::{Error, Result};
use tl_graph::TypeSpec;

pub fn has_inline_blobs(ty: &TypeSpec, actual: &DataType) -> bool {
    match (ty, actual) {
        (TypeSpec::Nullable(inner), _) => has_inline_blobs(inner, actual),
        (TypeSpec::List(inner), DataType::List(item)) => has_inline_blobs(inner, item.data_type()),
        (TypeSpec::Record(_, fields), DataType::Struct(parts)) => {
            fields.iter().zip(parts).any(|(f, p)| has_inline_blobs(&f.ty, p.data_type()))
        }
        (TypeSpec::Blob, DataType::Binary) => true,
        _ => false,
    }
}

/// Inline bytes that promotion may store: blobs and byte values. Unlike
/// `inline`, which counts blob exceptions in table metadata, an inline byte
/// column is the default layout and needs no accounting.
pub fn has_promotable_values(ty: &TypeSpec, actual: &DataType) -> bool {
    match (ty, actual) {
        (TypeSpec::Nullable(inner), _) => has_promotable_values(inner, actual),
        (TypeSpec::List(inner), DataType::List(item)) => has_promotable_values(inner, item.data_type()),
        (TypeSpec::Record(_, fields), DataType::Struct(parts)) => {
            fields.iter().zip(parts).any(|(f, p)| has_promotable_values(&f.ty, p.data_type()))
        }
        (TypeSpec::Blob | TypeSpec::Bytes, DataType::Binary) => true,
        _ => false,
    }
}

pub fn has_blob_descriptors(actual: &DataType) -> bool {
    match actual {
        DataType::FixedSizeBinary(52) => true,
        DataType::List(item) => has_blob_descriptors(item.data_type()),
        DataType::Struct(parts) => parts.iter().any(|f| has_blob_descriptors(f.data_type())),
        _ => false,
    }
}

/// Whether some of these layouts of one column keep values inline that others,
/// or their own siblings, keep behind descriptors. Layouts that only label
/// equal values differently do not count, see `common_layout`.
pub fn mixes_blobs<'a>(ty: &TypeSpec, layouts: impl IntoIterator<Item = &'a DataType>) -> bool {
    let (mut inline, mut stored) = (false, false);
    for layout in layouts {
        inline |= has_promotable_values(ty, layout);
        stored |= has_blob_descriptors(layout);
    }
    inline && stored
}

/// The layout that can hold the values of both: stored values stay behind
/// their descriptors, so inline values next to them become descriptors too.
/// Literals, edits, SQL and workers also label equal values differently: a
/// timestamp with or without UTC, a record with other metadata.
pub fn common_layout(a: &DataType, b: &DataType) -> DataType {
    match (a, b) {
        (DataType::Binary, DataType::FixedSizeBinary(52)) => b.clone(),
        (DataType::Timestamp(x, None), DataType::Timestamp(y, Some(_))) if x == y => b.clone(),
        (DataType::List(x), DataType::List(y)) => DataType::List(Arc::new(common_field(x, y))),
        (DataType::Struct(x), DataType::Struct(y)) if x.len() == y.len() => {
            DataType::Struct(x.iter().zip(y).map(|(x, y)| common_field(x, y)).collect())
        }
        _ => a.clone(),
    }
}

pub fn common_field(a: &Field, b: &Field) -> Field {
    let layout = common_layout(a.data_type(), b.data_type());
    a.clone().with_data_type(layout).with_nullable(a.is_nullable() || b.is_nullable())
}

/// Join pages that hold their blobs in the same layout.
pub fn concat_pages(pages: &[RecordBatch]) -> Result<RecordBatch> {
    let failure = |e: arrow_schema::ArrowError| Error::Schema(e.to_string());
    let first = pages.first().ok_or(Error::PlanStale)?.schema();
    if pages.iter().all(|page| page.schema_ref().fields() == first.fields()) {
        return arrow_select::concat::concat_batches(&first, pages).map_err(failure);
    }
    let schema = common_schema(pages)?;
    let mut hold = |_, _: &[u8]| Err(Error::Schema("inline values beside stored ones".into()));
    let parts = pages.iter().map(|page| rebind(page, &schema, &mut hold)).collect::<Result<Vec<_>>>()?;
    arrow_select::concat::concat_batches(&schema, &parts).map_err(failure)
}

pub fn common_schema(pages: &[RecordBatch]) -> Result<SchemaRef> {
    let (first, rest) = pages.split_first().ok_or(Error::PlanStale)?;
    let first = first.schema_ref();
    if rest.iter().any(|page| page.num_columns() != first.fields().len()) {
        return Err(Error::PlanStale);
    }
    let common = |(i, field): (usize, &Arc<Field>)| {
        rest.iter()
            .fold(field.as_ref().clone(), |field, page| common_field(&field, page.schema_ref().field(i)))
    };
    let fields = first.fields().iter().enumerate().map(common).collect::<Vec<_>>();
    Ok(Arc::new(Schema::new_with_metadata(fields, first.metadata().clone())))
}

/// Give a page the layout of `schema`, see `describe_blobs`.
pub fn rebind(page: &RecordBatch, schema: &SchemaRef, hold: &mut HoldBlob<'_>) -> Result<RecordBatch> {
    let columns = page.columns().iter().zip(schema.fields());
    let columns = columns.map(|(a, f)| describe_blobs(a, f.data_type(), hold)).collect::<Result<_>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(|e| Error::Schema(e.to_string()))
}

/// Keeps one value readable behind its descriptor.
pub type HoldBlob<'a> = dyn FnMut([u8; 52], &[u8]) -> Result<()> + 'a;

/// Rewrite the inline values `target` keeps behind descriptors, and pass each
/// to `hold`, which has to keep it readable.
pub fn describe_blobs(array: &ArrayRef, target: &DataType, hold: &mut HoldBlob<'_>) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let failure = |e: arrow_schema::ArrowError| Error::Schema(e.to_string());
    Ok(match (target, array.data_type()) {
        (DataType::FixedSizeBinary(52), DataType::Binary) => {
            let mut out = arrow_array::builder::FixedSizeBinaryBuilder::with_capacity(array.len(), 52);
            for value in array.as_binary::<i32>() {
                let Some(value) = value else {
                    out.append_null();
                    continue;
                };
                let descriptor = crate::blob_descriptor(value);
                hold(descriptor, value)?;
                out.append_value(descriptor).map_err(failure)?;
            }
            Arc::new(out.finish())
        }
        (DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, zone), DataType::Timestamp(_, old))
            if zone != old =>
        {
            let instants = array.as_primitive::<arrow_array::types::TimestampMicrosecondType>();
            Arc::new(instants.clone().with_timezone_opt(zone.clone()))
        }
        (DataType::List(field), DataType::List(item)) if field != item => {
            // A slice shares the values of rows outside it. Leave them out.
            let rows = arrow_array::UInt64Array::from_iter_values(0..array.len() as u64);
            let own = arrow_select::take::take(array, &rows, None).map_err(failure)?;
            let list = own.as_list::<i32>();
            let values = describe_blobs(list.values(), field.data_type(), hold)?;
            Arc::new(
                arrow_array::ListArray::try_new(
                    field.clone(),
                    list.offsets().clone(),
                    values,
                    list.nulls().cloned(),
                )
                .map_err(failure)?,
            )
        }
        (DataType::Struct(fields), DataType::Struct(old)) if fields != old => {
            let data = array.as_struct();
            let columns = data
                .columns()
                .iter()
                .zip(fields)
                .map(|(a, f)| describe_blobs(a, f.data_type(), hold))
                .collect::<Result<_>>()?;
            Arc::new(
                arrow_array::StructArray::try_new(fields.clone(), columns, data.nulls().cloned())
                    .map_err(failure)?,
            )
        }
        _ => array.clone(),
    })
}

// Lance can widen child nullability and lose nested field metadata. Sparse
// replacements compare slices and concatenate arrays, both of which require
// the same Arrow fields. Rebind validated containers without copying payloads.
pub fn rebind_type(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    use arrow_array::cast::AsArray;
    let failure = |e: arrow_schema::ArrowError| Error::Schema(e.to_string());
    if array.data_type() == target {
        return Ok(array.clone());
    }
    let mask = array.nulls().cloned();
    match (target, array.data_type()) {
        (DataType::Timestamp(unit, zone), DataType::Timestamp(old, _))
            if unit == old && *unit == arrow_schema::TimeUnit::Microsecond =>
        {
            let instants = array.as_primitive::<arrow_array::types::TimestampMicrosecondType>();
            Ok(Arc::new(instants.clone().with_timezone_opt(zone.clone())))
        }
        (DataType::FixedSizeList(field, n), DataType::FixedSizeList(_, width)) if width == n => {
            let list = array.as_fixed_size_list();
            Ok(Arc::new(
                arrow_array::FixedSizeListArray::try_new(field.clone(), *n, list.values().clone(), mask)
                    .map_err(failure)?,
            ))
        }
        (DataType::List(field), DataType::List(_)) => {
            let list = array.as_list::<i32>();
            let values = rebind_type(list.values(), field.data_type())?;
            Ok(Arc::new(
                arrow_array::ListArray::try_new(field.clone(), list.offsets().clone(), values, mask)
                    .map_err(failure)?,
            ))
        }
        (DataType::Struct(fields), DataType::Struct(old)) if old.len() == fields.len() => {
            let data = array.as_struct();
            let columns = data
                .columns()
                .iter()
                .zip(fields)
                .map(|(a, f)| rebind_type(a, f.data_type()))
                .collect::<Result<_>>()?;
            Ok(Arc::new(arrow_array::StructArray::try_new(fields.clone(), columns, mask).map_err(failure)?))
        }
        _ => Err(Error::Schema("incompatible replacement layout".into())),
    }
}

#[test]
fn only_inline_and_stored_values_together_are_mixed() {
    use arrow_array::cast::AsArray;
    use arrow_schema::{Field, Fields, TimeUnit::Microsecond};
    let ty = TypeSpec::List(Box::new(TypeSpec::Record(
        "Shot".into(),
        vec![tl_graph::Field::new("at", TypeSpec::Timestamp), tl_graph::Field::new("thumb", TypeSpec::Bytes)],
    )));
    let shots = |zone: Option<&str>, thumb: DataType| {
        let at = DataType::Timestamp(Microsecond, zone.map(Into::into));
        let shot = Fields::from(vec![Field::new("at", at, false), Field::new("thumb", thumb, false)]);
        DataType::List(Arc::new(Field::new("item", DataType::Struct(shot), false)))
    };
    let stored = DataType::FixedSizeBinary(52);
    let (written, computed) = (shots(Some("+00:00"), DataType::Binary), shots(Some("UTC"), DataType::Binary));
    assert!(!mixes_blobs(&ty, [&written, &computed]), "only the zone labels differ");
    assert!(!mixes_blobs(&ty, [&shots(Some("UTC"), stored.clone())]));
    assert!(mixes_blobs(&ty, [&written, &shots(Some("UTC"), stored)]));

    // Equal instants take the label of the target, and no other unit does.
    let zone = |zone: &str| DataType::Timestamp(Microsecond, Some(zone.into()));
    let instants = arrow_array::TimestampMicrosecondArray::from(vec![Some(7), None]);
    let array: ArrayRef = Arc::new(instants.with_timezone("+00:00"));
    let bound = rebind_type(&array, &zone("UTC")).unwrap();
    assert_eq!(bound.data_type(), &zone("UTC"));
    assert_eq!(bound.as_primitive::<arrow_array::types::TimestampMicrosecondType>().value(0), 7);
    assert!(bound.is_null(1));
    let seconds = DataType::Timestamp(arrow_schema::TimeUnit::Second, None);
    assert!(rebind_type(&array, &seconds).is_err());
}
