//! A pipeline source may have no materialized table yet. Bind both blob
//! representations before polling and keep them distinct through the query.
use super::*;
use arrow_array::{RecordBatch, builder::FixedSizeBinaryBuilder, cast::AsArray};
use datafusion::arrow::buffer::NullBuffer;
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
    // Rows hidden by a null in any enclosing record.
    hidden: Option<&NullBuffer>,
    pack: &mut Pack<'_>,
) -> Result<Option<ArrayRef>> {
    match array.data_type() {
        DataType::Struct(_) if tagged(field) && *field.data_type() == mixed() => {
            let pair = array.as_struct();
            let hidden = NullBuffer::union(hidden, pair.nulls());
            // Never cast a 52-byte payload to a descriptor. The child type,
            // not the payload length, proves which branch can be returned.
            let inline = pair.column(0).as_binary::<i32>();
            let descriptor = pair.column(1).as_fixed_size_binary();
            if inline.null_count() == inline.len() || descriptor.null_count() == descriptor.len() {
                let child = pair.column(usize::from(descriptor.null_count() < descriptor.len()));
                return only(child, pair.nulls(), hidden.as_ref()).map(Some);
            }
            let mut out = FixedSizeBinaryBuilder::with_capacity(pair.len(), 52);
            for i in 0..pair.len() {
                if hidden.as_ref().is_some_and(|rows| rows.is_null(i)) {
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
            Ok(Some(Arc::new(out.finish())))
        }
        DataType::Struct(children) => {
            let data = array.as_struct();
            let hidden = NullBuffer::union(hidden, data.nulls());
            let mut columns = None;
            let mut fields = children.to_vec();
            for (i, child) in fields.iter_mut().enumerate() {
                if let Some(value) = narrow(child, data.column(i), hidden.as_ref(), pack)? {
                    *child = Arc::new(child.as_ref().clone().with_data_type(value.data_type().clone()));
                    columns.get_or_insert_with(|| data.columns().to_vec())[i] = value;
                }
            }
            let Some(columns) = columns else { return Ok(None) };
            // A hidden blob is null below, so its record must state that too.
            let value = StructArray::try_new(fields.into(), columns, hidden).map_err(runtime)?;
            Ok(Some(Arc::new(value)))
        }
        DataType::List(item) if matches!(item.data_type(), DataType::Struct(_) | DataType::List(_)) => {
            let list = array.as_list::<i32>();
            // Drop the items of hidden lists, so no item below needs a mask.
            let nulls = NullBuffer::union(hidden, list.nulls());
            let (_, offsets, values, _) = list.clone().into_parts();
            let list = ListArray::try_new(item.clone(), offsets, values, nulls).map_err(runtime)?;
            let (offsets, values) = visible(&list)?;
            let Some(child) = narrow(item, &values, None, pack)? else { return Ok(None) };
            let item = Arc::new(item.as_ref().clone().with_data_type(child.data_type().clone()));
            let list = ListArray::try_new(item, offsets, child, list.nulls().cloned()).map_err(runtime)?;
            Ok(Some(Arc::new(list)))
        }
        _ => Ok(None),
    }
}

/// The one representation in use, which must state every visible value.
fn only(child: &ArrayRef, nulls: Option<&NullBuffer>, hidden: Option<&NullBuffer>) -> Result<ArrayRef> {
    let count = |nulls: Option<&NullBuffer>| nulls.map_or(0, NullBuffer::null_count);
    if count(NullBuffer::union(child.nulls(), hidden).as_ref()) != count(hidden) {
        return Err(Error::PlanStale);
    }
    let nulls = NullBuffer::union(child.nulls(), nulls);
    if count(nulls.as_ref()) == child.null_count() {
        return Ok(child.clone());
    }
    let data = child.to_data().into_builder().nulls(nulls).build().map_err(runtime)?;
    Ok(arrow_array::make_array(data))
}

#[test]
fn choices_only_pack_visible_inline_leaves() -> Result<()> {
    use arrow_array::BinaryArray;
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

/// Row 0 is null two records up, row 1 one record up. Neither has a visible blob.
#[test]
fn a_null_in_any_enclosing_record_hides_the_blob() -> Result<()> {
    use arrow_array::{BinaryArray, FixedSizeBinaryArray};
    let field = |name: &str, ty: DataType| Arc::new(Field::new(name, ty, true));
    let blob = |name: &str| {
        let tag = [("tensorlane.type".into(), r#""Blob""#.into())];
        Arc::new(Field::new(name, mixed(), false).with_metadata(tag.into()))
    };
    let nest = |leaf: Arc<Field>, values: ArrayRef| {
        let inner = StructArray::new(vec![leaf].into(), vec![values], Some(vec![true, false, true].into()));
        let fields = vec![field("inner", inner.data_type().clone())];
        let outer =
            StructArray::new(fields.into(), vec![Arc::new(inner)], Some(vec![false, true, true].into()));
        RecordBatch::try_from_iter_with_nullable([("outer", Arc::new(outer) as ArrayRef, true)])
            .map_err(runtime)
    };
    let pairs = |inline: [Option<&[u8]>; 3], files: [Option<[u8; 52]>; 3]| -> Result<ArrayRef> {
        let DataType::Struct(branches) = mixed() else { unreachable!() };
        let files = FixedSizeBinaryArray::try_from_sparse_iter_with_size(files.into_iter(), 52);
        let files = Arc::new(files.map_err(runtime)?);
        Ok(Arc::new(StructArray::new(branches, vec![Arc::new(BinaryArray::from_iter(inline)), files], None)))
    };
    let mut hidden = |_| -> Result<[u8; 52]> { panic!("packed a hidden blob") };

    let both = pairs([Some(b"a"), Some(b"b"), None], [None, None, Some([5; 52])])?;
    let page = crate::Batches::worker_page(nest(blob("b"), both.clone())?, &mut hidden)?;
    let leaf = page.column(0).as_struct().column(0).as_struct().column(0).clone();
    assert_eq!((leaf.null_count(), leaf.as_fixed_size_binary().value(2)), (2, &[5; 52][..]));

    // Hidden rows need no value at all, and lists hide their items.
    let absent = pairs([None; 3], [None, None, Some([5; 52])])?;
    let page = crate::Batches::worker_page(nest(blob("b"), absent)?, &mut hidden)?;
    let leaf = page.column(0).as_struct().column(0).as_struct().column(0).clone();
    assert_eq!(leaf.as_fixed_size_binary().value(2), [5; 52]);

    let item = blob("item");
    let list = ListArray::new(item.clone(), OffsetBuffer::from_lengths([1; 3]), both, None);
    let page = crate::Batches::worker_page(
        nest(field("blobs", DataType::List(item)), Arc::new(list))?,
        &mut hidden,
    )?;
    let lists = page.column(0).as_struct().column(0).as_struct().column(0).clone();
    assert_eq!(lists.as_list::<i32>().value(2).as_fixed_size_binary().value(0), [5; 52]);
    Ok(())
}
