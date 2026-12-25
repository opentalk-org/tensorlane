//! A pipeline source may have no materialized table yet. Bind both blob
//! representations before polling and keep them distinct through the query.
use super::*;
use arrow_array::{RecordBatch, builder::FixedSizeBinaryBuilder, cast::AsArray};
use tl_core::runtime;

type Pack<'a> = dyn FnMut(datafusion::arrow::buffer::Buffer) -> Result<[u8; 52]> + 'a;

impl InputSchema {
    pub fn streamed(mut self) -> Result<Self> {
        let schema = types::bound(&self)?;
        let mut fields = schema.fields.to_vec();
        let mut changed = false;
        for (field, logical) in fields.iter_mut().zip(&self.fields) {
            let data = match field.data_type() {
                // SQL scans also accept storage's widened tensor children.
                // A worker projection must validate and retain dense elements.
                DataType::FixedSizeList(item, n) => {
                    let child = item.as_ref().clone().with_nullable(false);
                    DataType::FixedSizeList(Arc::new(child), *n)
                }
                ty if logical.ty.contains_blob() => layout(ty, false)?,
                _ => continue,
            };
            changed = true;
            *field = Arc::new(field.as_ref().clone().with_data_type(data));
        }
        if changed {
            self.physical = Some(Arc::new(ArrowSchema::new(fields)));
        }
        Ok(self)
    }
}

impl crate::Batches {
    /// Preserve homogeneous output without reading blob bytes. If SQL combines
    /// representations in one column, the caller packs its inline branch.
    pub fn worker_page(input: RecordBatch, pack: &mut Pack<'_>) -> Result<RecordBatch> {
        let mut columns = None;
        for (i, (field, array)) in input.schema_ref().fields.iter().zip(input.columns()).enumerate() {
            if let Some(native) = narrow(field, array, None, pack)? {
                columns.get_or_insert_with(|| input.columns().to_vec())[i] = native;
            }
        }
        let Some(columns) = columns else { return Ok(input) };
        let fields = input
            .schema_ref()
            .fields
            .iter()
            .zip(&columns)
            .map(|(f, a)| f.as_ref().clone().with_data_type(a.data_type().clone()))
            .collect::<Vec<_>>();
        let schema = Arc::new(ArrowSchema::new_with_metadata(fields, input.schema_ref().metadata.clone()));
        RecordBatch::try_new(schema, columns).map_err(runtime)
    }
}

fn narrow(
    field: &Field,
    array: &ArrayRef,
    parent: Option<&StructArray>,
    pack: &mut Pack<'_>,
) -> Result<Option<ArrayRef>> {
    match array.data_type() {
        DataType::Struct(_) if tagged(field) && *field.data_type() == mixed() => {
            let pair = array.as_struct();
            // Never cast a 52-byte payload to a descriptor. The child type,
            // not the payload length, proves which branch can be returned.
            let inline = pair.column(0).as_binary::<i32>();
            let descriptor = pair.column(1).as_fixed_size_binary();
            if inline.null_count() < inline.len() && descriptor.null_count() < descriptor.len() {
                let mut out = FixedSizeBinaryBuilder::with_capacity(pair.len(), 52);
                for i in 0..pair.len() {
                    if pair.is_null(i) || parent.is_some_and(|record| record.is_null(i)) {
                        out.append_null();
                    } else if inline.is_valid(i) == descriptor.is_valid(i) {
                        return Err(Error::PlanStale);
                    } else if inline.is_valid(i) {
                        let start = inline.value_offsets()[i] as usize;
                        let slice = inline.values().slice_with_length(start, inline.value_length(i) as usize);
                        out.append_value(pack(slice)?).map_err(runtime)?;
                    } else {
                        out.append_value(descriptor.value(i)).map_err(runtime)?;
                    }
                }
                return Ok(Some(Arc::new(out.finish())));
            }
            let ty = if descriptor.null_count() == descriptor.len() {
                DataType::Binary
            } else {
                DataType::FixedSizeBinary(52)
            };
            mixed_column(array, &field.clone().with_data_type(ty))
        }
        DataType::Struct(children) => {
            let data = array.as_struct();
            let mut columns = None;
            let mut fields = children.to_vec();
            for (i, child) in fields.iter_mut().enumerate() {
                if let Some(value) = narrow(child, data.column(i), Some(data), pack)? {
                    *child = Arc::new(child.as_ref().clone().with_data_type(value.data_type().clone()));
                    columns.get_or_insert_with(|| data.columns().to_vec())[i] = value;
                }
            }
            let Some(columns) = columns else { return Ok(None) };
            let value =
                StructArray::try_new(fields.into(), columns, data.nulls().cloned()).map_err(runtime)?;
            Ok(Some(Arc::new(value)))
        }
        DataType::List(item) if matches!(item.data_type(), DataType::Struct(_) | DataType::List(_)) => {
            let list = array.as_list::<i32>();
            let (offsets, values) = visible(list)?;
            let Some(child) = narrow(item, &values, None, pack)? else { return Ok(None) };
            let item = Arc::new(item.as_ref().clone().with_data_type(child.data_type().clone()));
            let list = ListArray::try_new(item, offsets, child, list.nulls().cloned()).map_err(runtime)?;
            Ok(Some(Arc::new(list)))
        }
        _ => Ok(None),
    }
}

#[test]
fn choices_only_pack_visible_inline_leaves() -> Result<()> {
    use arrow_array::BinaryArray;
    use datafusion::arrow::buffer::NullBuffer;
    let DataType::Struct(branches) = mixed() else { unreachable!() };
    let inline = BinaryArray::from(vec![Some(&b"hidden"[..]), Some(&[3; 52][..]), None]);
    let mut ids = FixedSizeBinaryBuilder::new(52);
    ids.append_null();
    ids.append_null();
    ids.append_value([5; 52]).map_err(runtime)?;
    let pairs = StructArray::new(branches, vec![Arc::new(inline), Arc::new(ids.finish())], None);
    let field = Field::new("x", mixed(), false)
        .with_metadata([("tensorlane.type".into(), r#""Blob""#.into())].into());
    let data = StructArray::new(
        vec![field].into(),
        vec![Arc::new(pairs)],
        Some(NullBuffer::from(vec![false, true, true])),
    );
    let rows = RecordBatch::try_from_iter_with_nullable([("r", Arc::new(data) as ArrayRef, true)])
        .map_err(runtime)?;
    let mut count = 0;
    let result = crate::Batches::worker_page(rows, &mut |value| {
        count += 1;
        assert_eq!(value.as_slice(), &[3; 52]);
        Ok([4; 52])
    })?;
    let cells = result.column(0).as_struct().column(0).as_fixed_size_binary();
    assert_eq!(count, 1);
    assert!(cells.is_null(0));
    assert_eq!(cells.value(1), &[4; 52]);
    assert_eq!(cells.value(2), &[5; 52]);
    Ok(())
}
