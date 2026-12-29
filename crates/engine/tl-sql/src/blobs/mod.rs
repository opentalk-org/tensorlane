//! Bind the representation of a logical blob before starting a query.
//! A 52-byte inline value can be identical to an actual descriptor.
use crate::{InputSchema, exec::Table, schema::types};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, StructArray, new_null_array};
use datafusion::arrow::{
    buffer::OffsetBuffer,
    datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit},
};
use datafusion::{
    arrow::datatypes::SchemaRef,
    logical_expr::{Expr, LogicalPlan},
};
use std::sync::Arc;
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Schema;
mod common;
mod gate;
mod keys;
mod operands;
mod worker;
pub(crate) use common::{Widen, bind, widen};
pub(crate) use keys::keyed;

/// The names are reserved: a user record of `bytes?` and `blob?` fields must
/// stay distinct after `Untagged` strips the metadata that tells them apart.
fn mixed() -> DataType {
    DataType::Struct(
        vec![
            Field::new("__tl_inline", DataType::Binary, true),
            Field::new("__tl_descriptor", DataType::FixedSizeBinary(52), true),
        ]
        .into(),
    )
}

fn layout(expected: &DataType, all_inline: bool) -> Result<DataType> {
    Ok(match expected {
        DataType::List(item) => {
            let nested = layout(item.data_type(), all_inline)?;
            DataType::List(Arc::new(item.as_ref().clone().with_data_type(nested)))
        }
        DataType::Binary if !all_inline => mixed(),
        DataType::Struct(_) if *expected == mixed() => mixed(),
        DataType::Struct(fields) => {
            // Inline counts are per column. A sibling in the same record
            // can still be a descriptor, even when every block has inline data.
            let mut children = fields.to_vec();
            for child in &mut children {
                let mut leaf = child.data_type();
                while let DataType::List(item) = leaf {
                    leaf = item.data_type();
                }
                if tagged(child) || matches!(leaf, DataType::Struct(_)) {
                    let data = layout(child.data_type(), false)?;
                    *child = Arc::new(child.as_ref().clone().with_data_type(data));
                }
            }
            DataType::Struct(children.into())
        }
        DataType::FixedSizeBinary(52) if all_inline => DataType::Binary,
        DataType::FixedSizeBinary(52) => mixed(),
        _ => return Err(invalid("unexpected inline blob layout")),
    })
}

impl InputSchema {
    /// Bind one selected table. Counts refer to rows in inline blocks,
    /// including nulls. Omitted columns keep their default representation.
    pub fn stored(fields: Schema, rows: u64, inline: &Map<usize, u64>) -> Result<Self> {
        if inline.is_empty() {
            return Ok(fields.into());
        }
        let mut columns = types::arrow(&fields)?.fields.to_vec();
        for (&index, &count) in inline {
            if count == 0 || count > rows || !fields.get(index).is_some_and(|f| f.ty.contains_blob()) {
                return Err(Error::PlanStale);
            }
            let field = &columns[index];
            let ty = layout(field.data_type(), count == rows)?;
            columns[index] = Arc::new(field.as_ref().clone().with_data_type(ty));
        }
        Ok(Self { fields, physical: Some(Arc::new(ArrowSchema::new(columns))), aligned: None })
    }
}

pub(crate) fn compatible(expected: &DataType, actual: &DataType) -> bool {
    expected == actual
        || layout(expected, true).as_ref() == Ok(actual)
        || layout(expected, false).as_ref() == Ok(actual)
}

// List slices share the parent array's entire child buffer. Project only
// the visible items before allocating the other branch or checking masks.
fn visible(list: &ListArray) -> Result<(OffsetBuffer<i32>, ArrayRef)> {
    let offsets = list.value_offsets();
    let mut start = offsets[0] as usize;
    let end = offsets[list.len()] as usize;
    let mut parts = Vec::new();
    if list.null_count() != 0 {
        for (i, pair) in offsets.windows(2).enumerate() {
            if list.is_null(i) && pair[0] != pair[1] {
                if start < pair[0] as usize {
                    parts.push(list.values().slice(start, pair[0] as usize - start));
                }
                start = pair[1] as usize;
            }
        }
    }
    if start == 0 && end == list.values().len() {
        return Ok((list.offsets().clone(), list.values().clone()));
    }
    if start < end {
        parts.push(list.values().slice(start, end - start));
    }
    let child = match parts.len() {
        0 => list.values().slice(0, 0),
        1 => parts.pop().unwrap(),
        _ => {
            let slices: Vec<_> = parts.iter().map(AsRef::as_ref).collect();
            datafusion::arrow::compute::concat(&slices).map_err(|e| Error::Schema(e.to_string()))?
        }
    };
    let offsets = OffsetBuffer::from_lengths(
        (0..list.len()).map(|i| if list.is_null(i) { 0 } else { list.value_length(i) as usize }),
    );
    Ok((offsets, child))
}

pub(crate) fn mixed_column(values: &ArrayRef, target: &Field) -> Result<Option<ArrayRef>> {
    let fail = |e: datafusion::arrow::error::ArrowError| Error::Schema(e.to_string());
    match target.data_type() {
        // A block of nulls or empty lists can have the layout of its siblings.
        DataType::Binary | DataType::FixedSizeBinary(52)
            if matches!(values.data_type(), DataType::Binary | DataType::FixedSizeBinary(52))
                && values.logical_null_count() == values.len() =>
        {
            Ok(Some(new_null_array(target.data_type(), values.len())))
        }
        DataType::FixedSizeList(item, width) => {
            let Some(list) = values.as_any().downcast_ref::<FixedSizeListArray>() else { return Ok(None) };
            if list.value_length() != *width || list.values().data_type() != item.data_type() {
                return Ok(None);
            }
            let bound = FixedSizeListArray::try_new(
                item.clone(),
                *width,
                list.values().clone(),
                list.nulls().cloned(),
            )
            .map_err(|e| Error::Schema(format!("SQL schema mismatch for {}: {e}", target.name())))?;
            Ok(Some(Arc::new(bound)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _)
            if matches!(values.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _)) =>
        {
            datafusion::arrow::compute::cast(values, target.data_type()).map(Some).map_err(fail)
        }
        DataType::List(item) => {
            let Some(list) = values.as_any().downcast_ref::<ListArray>() else { return Ok(None) };
            if list.values().data_type() == item.data_type() {
                let (_, offsets, child, nulls) = list.clone().into_parts();
                return Ok(Some(Arc::new(
                    ListArray::try_new(item.clone(), offsets, child, nulls).map_err(fail)?,
                )));
            }
            let (offsets, child) = visible(list)?;
            let Some(bound) = mixed_column(&child, item)? else { return Ok(None) };
            let output =
                ListArray::try_new(item.clone(), offsets, bound, list.nulls().cloned()).map_err(fail)?;
            Ok(Some(Arc::new(output)))
        }
        DataType::Binary | DataType::FixedSizeBinary(52)
            if target.metadata().contains_key("tensorlane.type") && values.data_type() == &mixed() =>
        {
            let pair = values.as_any().downcast_ref::<StructArray>().ok_or(Error::PlanStale)?;
            let child = pair.column(usize::from(*target.data_type() != DataType::Binary));
            if (child.null_count() != 0 || pair.null_count() != 0) && child.nulls() != pair.nulls() {
                return Err(Error::PlanStale);
            }
            Ok(Some(child.clone()))
        }
        DataType::Struct(fields)
            if target.metadata().contains_key("tensorlane.type") && target.data_type() == &mixed() =>
        {
            let children = match values.data_type() {
                DataType::Binary => vec![values.clone(), new_null_array(fields[1].data_type(), values.len())],
                DataType::FixedSizeBinary(52) => {
                    vec![new_null_array(fields[0].data_type(), values.len()), values.clone()]
                }
                _ => return Err(Error::Schema("expected an inline or referenced blob".into())),
            };
            let output =
                StructArray::try_new(fields.clone(), children, values.nulls().cloned()).map_err(fail)?;
            Ok(Some(Arc::new(output)))
        }
        DataType::Struct(fields) => {
            let Some(record) = values.as_any().downcast_ref::<StructArray>() else { return Ok(None) };
            if record.num_columns() != fields.len() {
                return Err(Error::PlanStale);
            }
            let mut columns = record.columns().to_vec();
            for ((input, child), target) in record.fields().iter().zip(&mut columns).zip(fields) {
                if input.name() != target.name() {
                    return Err(Error::PlanStale);
                }
                if child.data_type() != target.data_type() {
                    *child = mixed_column(child, target)?.ok_or(Error::PlanStale)?;
                }
            }
            let output =
                StructArray::try_new(fields.clone(), columns, record.nulls().cloned()).map_err(fail)?;
            Ok(Some(Arc::new(output)))
        }
        _ => Ok(None),
    }
}

// CASE and COALESCE may drop field metadata. Follow each distinct value
// column once per choice. NULL, including a cast inserted during analysis,
// contributes to nullability but cannot establish a blob type on its own.
fn choice_columns(expr: &Expr, input: &LogicalPlan, columns: &mut tl_core::Set<usize>) -> bool {
    let mut visit = |e: &Expr| choice_columns(e, input, columns);
    match expr {
        Expr::Alias(alias) => visit(&alias.expr),
        Expr::Column(c) => {
            let Ok(i) = input.schema().index_of_column(c) else { return false };
            columns.insert(i);
            true
        }
        Expr::Case(case) => {
            case.when_then_expr.iter().all(|(_, value)| visit(value))
                && case.else_expr.as_deref().is_none_or(visit)
        }
        Expr::ScalarFunction(f) if f.name() == "coalesce" => f.args.iter().all(visit),
        Expr::Literal(value, _) => value.is_null(),
        Expr::Cast(cast) => matches!(&*cast.expr, Expr::Literal(value, _) if value.is_null()),
        _ => false,
    }
}

fn chooses_blob(expr: &Expr, input: &LogicalPlan) -> bool {
    let mut columns = tl_core::Set::new();
    choice_columns(expr, input, &mut columns)
        && !columns.is_empty()
        && columns.into_iter().all(|i| tagged(input.schema().field(i)) || source(input, i).is_some())
}

fn tagged(mut field: &Field) -> bool {
    while let DataType::List(item) = field.data_type() {
        field = item;
    }
    field.metadata().get("tensorlane.type").is_some_and(|tag| tag == r#""Blob""#)
}

// The innermost item of a list carries the tag, as in a stored schema.
fn tag(mut field: Field) -> Field {
    if let DataType::List(item) = field.data_type() {
        let item = tag(item.as_ref().clone());
        return field.with_data_type(DataType::List(Arc::new(item)));
    }
    field.metadata_mut().insert("tensorlane.type".into(), r#""Blob""#.into());
    field
}

// Restore the native layout for a direct projection. An expression which
// selects from multiple layouts retains the common representation.
fn source(mut plan: &LogicalPlan, mut i: usize) -> Option<DataType> {
    loop {
        match plan {
            LogicalPlan::TableScan(scan) => {
                let field = plan.schema().field(i);
                if !tagged(field) {
                    return None;
                }
                let provider = datafusion::datasource::source_as_provider(&scan.source).ok()?;
                if let Some(table) = provider.downcast_ref::<Table>() {
                    let index = scan.projection.as_ref().map_or(i, |cols| cols[i]);
                    return Some(table.native.field(index).data_type().clone());
                }
                // During compilation the source is a schema-only provider.
                return Some(field.data_type().clone());
            }
            LogicalPlan::Projection(p) => {
                let mut expr = &p.expr[i];
                while let Expr::Alias(alias) = expr {
                    expr = &alias.expr;
                }
                let Expr::Column(c) = expr else {
                    return chooses_blob(expr, &p.input).then(|| plan.schema().field(i).data_type().clone());
                };
                plan = &p.input;
                i = plan.schema().index_of_column(c).ok()?;
            }
            LogicalPlan::Distinct(datafusion::logical_expr::Distinct::All(input)) => plan = input,
            LogicalPlan::Join(join) => {
                let (qualifier, field) = plan.schema().qualified_field(i);
                let (child, index) = [&join.left, &join.right].into_iter().find_map(|child| {
                    let index = child.schema().index_of_column_by_name(qualifier, field.name())?;
                    Some((child, index))
                })?;
                i = index;
                plan = child;
            }
            LogicalPlan::Filter(p) => plan = &p.input,
            LogicalPlan::Limit(p) => plan = &p.input,
            LogicalPlan::Sort(p) => plan = &p.input,
            LogicalPlan::SubqueryAlias(p) => plan = &p.input,
            _ => return None,
        }
    }
}

pub(crate) fn result(plan: &LogicalPlan, schema: SchemaRef) -> SchemaRef {
    let mut fields = None;
    for (i, field) in schema.fields.iter().enumerate() {
        let mut ty = field.data_type();
        while let DataType::List(item) = ty {
            ty = item.data_type();
        }
        let common = matches!(ty, DataType::Struct(_)) && *ty == mixed();
        let untagged =
            !tagged(field) && (common || matches!(ty, DataType::Binary | DataType::FixedSizeBinary(52)));
        if (common || untagged)
            && let Some(data) = source(plan, i)
            && (untagged || &data != field.data_type())
        {
            let columns = fields.get_or_insert_with(|| schema.fields.to_vec());
            let column = field.as_ref().clone().with_data_type(data);
            columns[i] = Arc::new(if untagged { tag(column) } else { column });
        }
    }
    fields.map_or(schema, |fields| Arc::new(ArrowSchema::new(fields)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tl_graph::{Field, TypeSpec};

    #[test]
    fn all_valid_slice_retains_the_original_inline_buffer() {
        use arrow_array::BinaryArray;
        let values = BinaryArray::from(vec![None, Some(b"in".as_slice()), None]);
        let input = Arc::new(values.slice(1, 1)) as ArrayRef;
        assert!(input.nulls().is_some() && input.null_count() == 0);
        let schema = vec![Field::new("x", TypeSpec::Nullable(Box::new(TypeSpec::Blob)))];
        let column = |count| {
            let input = InputSchema::stored(schema.clone(), 2, &Map::from([(0, count)])).unwrap();
            types::bound(&input).unwrap()
        };
        let tagged = mixed_column(&input, column(1).field(0)).unwrap().unwrap();
        let recovered = mixed_column(&tagged, column(2).field(0)).expect("lost all-valid slice").unwrap();
        assert!(Arc::ptr_eq(&input, &recovered));
    }

    #[test]
    fn inline_counts_must_belong_to_rows_and_blob_columns() {
        let schema = vec![Field::new("x", TypeSpec::Blob), Field::new("bytes", TypeSpec::Bytes)];
        for (index, count) in [(0, 0), (0, 4), (1, 2), (2, 1)] {
            let input = InputSchema::stored(schema.clone(), 3, &Map::from([(index, count)]));
            assert!(matches!(input, Err(Error::PlanStale)), "accepted {count} in column {index}");
        }
        let formats = [DataType::FixedSizeBinary(52), mixed(), mixed(), DataType::Binary];
        for (n, expected) in formats.into_iter().enumerate() {
            let rows = if n == 0 { Map::new() } else { Map::from([(0, n as u64)]) };
            let input = InputSchema::stored(schema.clone(), 3, &rows).unwrap();
            let result = types::bound(&input).unwrap();
            assert_eq!(result.field(0).data_type(), &expected);
            assert_eq!(result.field(1).data_type(), &DataType::Binary);
        }
    }
}

#[cfg(test)]
mod slice_tests;
