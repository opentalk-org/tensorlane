//! Normalize only visible list items. A null list can span nonempty storage.
use super::{ArrowSchema, InputSchema, mixed_column, result, types};
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, ListArray, StructArray,
    builder::{BinaryBuilder, FixedSizeBinaryBuilder},
};
use datafusion::arrow::{
    buffer::{NullBuffer, OffsetBuffer},
    datatypes::{DataType, Field},
};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::TypeSpec;

fn field(inline: u64) -> Result<Field> {
    let item = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let ty = TypeSpec::Nullable(Box::new(TypeSpec::List(Box::new(item))));
    let counts = if inline == 0 { Map::new() } else { Map::from([(0, inline)]) };
    let schema = InputSchema::stored(vec![tl_graph::Field::new("x", ty)], 6, &counts)?;
    Ok(types::bound(&schema)?.field(0).clone())
}

// Prefix and suffix are not selected. Within the slice, 65 values are hidden
// by a null parent. The following valid empty list must remain distinct.
fn sliced(inline: bool, already_mixed: bool) -> Result<ArrayRef> {
    let mut bytes = BinaryBuilder::new();
    let mut files = FixedSizeBinaryBuilder::new(52);
    let mut valid = vec![true; 197];
    valid[65] = false;
    for (i, &present) in valid.iter().enumerate() {
        let visible = matches!(i, 64 | 65 | 131 | 132);
        let binary = if already_mixed && !visible { !inline } else { inline };
        if present && binary {
            match i {
                64 => bytes.append_value(b"in"),
                131 => bytes.append_value(b""),
                _ => bytes.append_value([i as u8; 52]),
            }
        } else {
            bytes.append_null();
        }
        if present && !binary {
            files.append_value([i as u8; 52]).unwrap();
        } else {
            files.append_null();
        }
    }
    let kind = if already_mixed {
        3
    } else if inline {
        6
    } else {
        0
    };
    let column = field(kind)?;
    let DataType::List(item) = column.data_type() else { panic!("missing list") };
    let values: ArrayRef = if let DataType::Struct(parts) = item.data_type() {
        let children: Vec<ArrayRef> = vec![Arc::new(bytes.finish()), Arc::new(files.finish())];
        Arc::new(StructArray::new(parts.clone(), children, Some(NullBuffer::from(valid))))
    } else if inline {
        Arc::new(bytes.finish())
    } else {
        Arc::new(files.finish())
    };
    let offsets = OffsetBuffer::new(vec![0, 64, 66, 131, 131, 133, 197].into());
    let nulls = NullBuffer::from(vec![true, true, false, true, true, true]);
    let list = ListArray::new(item.clone(), offsets, values, Some(nulls)).slice(1, 4);
    assert_eq!(list.value_offsets(), &[64, 66, 131, 131, 133]);
    assert_eq!(list.values().len(), 197);
    Ok(Arc::new(list))
}

fn compact(array: &ArrayRef) -> &ArrayRef {
    let list = array.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), &[0, 2, 2, 2, 4], "hidden child ranges retained");
    assert_eq!(list.null_count(), 1);
    assert!(list.is_null(1) && list.is_valid(2));
    assert_eq!(list.values().len(), 4);
    assert_eq!(list.values().null_count(), 1);
    assert!(list.values().is_null(1));
    let DataType::List(item) = list.data_type() else { panic!() };
    assert_eq!(item.metadata()["tensorlane.type"], r#""Blob""#);
    list.values()
}

fn values(array: &ArrayRef, inline: bool) {
    if inline {
        let binary = array.as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(binary.value(0), b"in");
        assert_eq!(binary.value(2), b"");
        assert_eq!(binary.value(3), &[132; 52]);
    } else {
        let files = array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
        for (i, code) in [(0, 64), (2, 131), (3, 132)] {
            assert_eq!(files.value(i), &[code; 52]);
        }
    }
}

#[test]
fn tagging_allocates_only_for_visible_list_items() -> Result<()> {
    for inline in [true, false] {
        let source = sliced(inline, false)?;
        let mixed = mixed_column(&source, &field(3)?)?.unwrap();
        let pair = compact(&mixed).as_any().downcast_ref::<StructArray>().unwrap();
        let hidden = pair.column(usize::from(inline));
        assert_eq!(hidden.len(), 4);
        assert_eq!(hidden.null_count(), 4);
        if inline {
            let pad = hidden.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
            assert_eq!(pad.value_data().len(), 4 * 52);
            assert!(pad.values().capacity() < 64 * 52, "descriptor padding retained hidden children");
        }
        values(pair.column(usize::from(!inline)), inline);
        let original = mixed_column(&mixed, &field(if inline { 6 } else { 0 })?)?.unwrap();
        values(compact(&original), inline);
    }
    Ok(())
}

#[test]
fn narrowing_ignores_only_unreachable_opposite_layout_items() -> Result<()> {
    for inline in [true, false] {
        let source = sliced(inline, true)?;
        let original = mixed_column(&source, &field(if inline { 6 } else { 0 })?)?.unwrap();
        values(compact(&original), inline);
        assert!(mixed_column(&source, &field(if inline { 0 } else { 6 })?).is_err());
    }
    Ok(())
}

#[test]
fn null_and_empty_list_slice_needs_no_padding() -> Result<()> {
    let source = sliced(true, false)?.slice(1, 2);
    let mixed = mixed_column(&source, &field(3)?)?.unwrap();
    let list = mixed.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value_offsets(), &[0, 0, 0]);
    assert!(list.is_null(0) && list.is_valid(1));
    let pair = list.values().as_any().downcast_ref::<StructArray>().unwrap();
    assert!(pair.columns().iter().all(|column| column.is_empty()));
    Ok(())
}

/// The planner may drop nested metadata from the type of a choice. The result
/// states again that the innermost items are blobs, however deep the list.
#[test]
fn a_choice_between_lists_gets_its_item_tag_back() -> Result<()> {
    use datafusion::{
        common::DFSchema,
        datasource::{empty::EmptyTable, provider_as_source},
        functions::expr_fn::coalesce,
        logical_expr::{LogicalPlan, LogicalPlanBuilder, Projection},
        prelude::{col, lit, when},
    };
    use tl_graph::{Field as Named, TypeSpec};
    fn stripped(ty: &DataType) -> DataType {
        let DataType::List(item) = ty else { return ty.clone() };
        DataType::List(Arc::new(Field::new("item", stripped(item.data_type()), item.is_nullable())))
    }
    let list = |ty| TypeSpec::List(Box::new(ty));
    for (ty, tagged) in [
        (list(TypeSpec::Blob), true),
        (list(list(TypeSpec::Blob)), true),
        (TypeSpec::Blob, true),
        (list(TypeSpec::Bytes), false),
    ] {
        let fields = vec![Named::new("x", ty.clone()), Named::new("y", ty)];
        let table = Arc::new(EmptyTable::new(types::bound(&fields.into())?));
        let choices = (|| {
            let scan = LogicalPlanBuilder::scan("t", provider_as_source(table), None)?.build()?;
            let choice = when(lit(true), col("t.x")).otherwise(col("t.y"))?.alias("a");
            let other = coalesce(vec![col("t.y"), col("t.x")]).alias("b");
            Projection::try_new(vec![choice, other], Arc::new(scan))
        })();
        let choices = choices.map_err(crate::schema::sql_error)?;
        let bare =
            choices.schema.fields().iter().map(|f| Field::new(f.name(), stripped(f.data_type()), true));
        let bare = Arc::new(ArrowSchema::new(bare.collect::<Vec<_>>()));
        let schema = DFSchema::try_from(bare.clone()).map_err(crate::schema::sql_error)?;
        let plan = Projection::try_new_with_schema(choices.expr, choices.input, Arc::new(schema));
        let plan = LogicalPlan::Projection(plan.map_err(crate::schema::sql_error)?);
        for field in result(&plan, bare).fields() {
            assert_eq!(super::tagged(field), tagged, "{field}");
        }
    }
    Ok(())
}

/// A block of nulls has the layout of inline values in a column of descriptors, and the other way round.
#[test]
fn a_block_of_nulls_takes_the_layout_of_its_column() -> Result<()> {
    let ty = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let field = |inline: &Map<usize, u64>| -> Result<Field> {
        let schema = InputSchema::stored(vec![tl_graph::Field::new("x", ty.clone())], 6, inline)?;
        Ok(types::bound(&schema)?.field(0).clone())
    };
    let nulls: [ArrayRef; 2] = [
        Arc::new(BinaryArray::new_null(3)),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(std::iter::repeat_n(None::<&[u8]>, 3), 52)
                .unwrap(),
        ),
    ];
    for inline in [Map::new(), Map::from([(0, 6)])] {
        let target = field(&inline)?;
        for values in &nulls {
            let bound = mixed_column(values, &target)?.unwrap();
            assert_eq!((bound.data_type(), bound.null_count()), (target.data_type(), 3));
        }
    }
    let one: ArrayRef = Arc::new(BinaryArray::from_iter([None, Some(b"a")]));
    assert!(mixed_column(&one, &field(&Map::new())?)?.is_none(), "a value keeps its layout");
    Ok(())
}
