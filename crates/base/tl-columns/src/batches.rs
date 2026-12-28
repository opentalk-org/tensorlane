//! Assemble projected batches from decoded columns.
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{Field, Schema};
use arrow_select::take::take;
use std::sync::Arc;
use tl_core::{Error, Map, Result, invalid, runtime};

/// `_pos` and `_id` columns requested after the `width` stored columns.
pub fn append_metadata(
    width: usize,
    positions: &[u64],
    ids: Option<ArrayRef>,
    projection: &[usize],
    cols: &mut Vec<ArrayRef>,
) -> Result<()> {
    let mut ordinal = None;
    for (index, &column) in projection.iter().enumerate() {
        let Some(kind) = column.checked_sub(width) else { continue };
        let array = match kind {
            0 => ordinal.get_or_insert_with(|| {
                Arc::new(Int64Array::from_iter_values(positions.iter().map(|&p| p as i64))) as ArrayRef
            }),
            1 => ids.as_ref().ok_or(Error::PlanStale)?,
            _ => return Err(Error::PlanStale),
        };
        cols.insert(index, array.clone());
    }
    Ok(())
}

/// A batch without columns that still reports its rows.
pub fn count_batch(count: usize) -> Result<RecordBatch> {
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(count));
    RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
        .map_err(|e| Error::Schema(e.to_string()))
}

pub fn project_batch(
    schema: &tl_graph::Schema,
    projection: &[usize],
    mut cols: Vec<ArrayRef>,
) -> Result<RecordBatch> {
    use arrow_array::{ListArray, cast::AsArray};
    use arrow_schema::DataType;
    use tl_graph::TypeSpec;
    fn unbox(ty: &TypeSpec) -> &TypeSpec {
        if let TypeSpec::Nullable(inner) = ty { inner } else { ty }
    }
    // A fixed-size list retains the extent but loses its individual axes.
    // Rebind a list cell as well as a top-level projected tensor.
    fn tensor(field: &mut Field, dims: &[String]) -> Result<()> {
        field
            .metadata_mut()
            .insert("tl.tensor".into(), serde_json::to_string(dims).map_err(tl_core::runtime)?);
        Ok(())
    }
    let mut fields = Vec::with_capacity(cols.len());
    for (&i, c) in projection.iter().zip(&mut cols) {
        let mut field = Field::new(&schema[i].name, c.data_type().clone(), true);
        match unbox(&schema[i].ty) {
            TypeSpec::Tensor(dims) => tensor(&mut field, dims)?,
            TypeSpec::List(inner) if let TypeSpec::Tensor(dims) = unbox(inner) => {
                let DataType::List(item) = c.data_type() else { return Err(Error::PlanStale) };
                let mut item = item.as_ref().clone();
                item.metadata_mut().remove("tensorlane.type");
                tensor(&mut item, dims)?;
                let (_, offsets, values, nulls) = c.as_list::<i32>().clone().into_parts();
                *c = Arc::new(
                    ListArray::try_new(Arc::new(item), offsets, values, nulls).map_err(tl_core::runtime)?,
                );
                field = field.with_data_type(c.data_type().clone());
            }
            _ => {}
        }
        fields.push(field);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| Error::Schema(e.to_string()))
}

/// In-memory bytes of exactly the visible rows.
pub fn visible_bytes(batch: &RecordBatch) -> usize {
    batch.columns().iter().map(|a| slice_bytes(a.as_ref())).fold(0, usize::saturating_add)
}

/// Arrow charges a slice of a list for the values of every row it was cut
/// from. Count only the values its own rows hold.
fn slice_bytes(array: &dyn Array) -> usize {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;
    let nulls = if array.nulls().is_some() { array.len().div_ceil(8) } else { 0 };
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            let values = slice_bytes(list.values().slice(start, end - start).as_ref());
            values.saturating_add(nulls + size_of_val(offsets))
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns().iter();
            columns.map(|a| slice_bytes(a.as_ref())).fold(nulls, usize::saturating_add)
        }
        _ => array.to_data().get_slice_memory_size().unwrap_or(usize::MAX),
    }
}

/// Add one block's primary keys with their `block:row` places.
pub fn index_block_keys(keys: &mut Map<String, String>, index: u64, ids: Vec<String>) -> Result<()> {
    for (pos, key) in ids.into_iter().enumerate() {
        if keys.insert(key, format!("{index}:{pos}")).is_some() {
            return Err(invalid("duplicate primary key"));
        }
    }
    Ok(())
}

/// The ordinal column a filtered SELECT appends after `width` columns.
pub fn filter_ordinals(batch: &RecordBatch, width: usize) -> Result<&Int64Array> {
    if batch.num_columns() != width + 1 || batch.schema_ref().field(width).name() != "__tl_position" {
        return Err(invalid("missing SQL filter positions"));
    }
    batch
        .column(width)
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|a| a.null_count() == 0)
        .ok_or_else(|| invalid("invalid SQL filter positions"))
}

/// The permanent positions that survive, from increasing selected ordinals.
pub fn surviving_positions(selected: &[u64], ordinals: &[i64]) -> Result<Vec<u64>> {
    let mut live = Vec::with_capacity(ordinals.len());
    for &ordinal in ordinals {
        let index = usize::try_from(ordinal).map_err(runtime)?;
        let id = *selected.get(index).ok_or(Error::PlanStale)?;
        if live.last().is_some_and(|prev| *prev >= id) {
            return Err(Error::PlanStale);
        }
        live.push(id);
    }
    Ok(live)
}

/// Concatenate and clear the parts of one block.
pub fn take_joined(parts: &mut Vec<RecordBatch>) -> Result<RecordBatch> {
    let batch = if parts.len() == 1 {
        parts.pop().unwrap()
    } else {
        // The writers of a spread label equal values differently.
        crate::layout::concat_pages(parts)?
    };
    parts.clear();
    Ok(batch)
}

pub fn take_rows(a: &ArrayRef, positions: &[u64]) -> Result<ArrayRef> {
    take(a, &UInt64Array::from(positions.to_vec()), None).map_err(|e| Error::Schema(e.to_string()))
}

/// The primary-key hash of every row.
pub fn primary_keys(schema: &tl_graph::Schema, batch: &RecordBatch) -> Result<Vec<tl_core::Hash>> {
    let cols =
        schema.iter().zip(batch.columns()).filter(|(f, _)| f.key).map(|(_, a)| a.clone()).collect::<Vec<_>>();
    crate::codec::hash_rows(&cols)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slice_of_lists_counts_only_its_own_values() {
        // Regression: each one-row result of a group was charged for the
        // values of its whole frame.
        use arrow_array::types::Int64Type;
        let lists = |rows: usize| {
            let rows = (0..rows).map(|i| Some(vec![Some(i as i64); 128]));
            let list: ArrayRef =
                Arc::new(arrow_array::ListArray::from_iter_primitive::<Int64Type, _, _>(rows));
            let both = arrow_array::StructArray::from(vec![(
                Arc::new(arrow_schema::Field::new("l", list.data_type().clone(), true)),
                list.clone(),
            )]);
            RecordBatch::try_from_iter([("a", list), ("b", Arc::new(both) as ArrayRef)]).unwrap()
        };
        let one = visible_bytes(&lists(1000).slice(500, 1));
        assert!((2 * 128 * 8..2 * 128 * 9).contains(&one), "{one}");
        assert!(visible_bytes(&lists(1000)) >= 1000 * 2 * 128 * 8);
    }

    #[test]
    fn filter_ordinals_are_ordered_and_bound_to_the_assigned_positions() {
        let selected = [7, 135, 4077, 4101];
        assert_eq!(surviving_positions(&selected, &[0, 2, 3]).unwrap(), [7, 4077, 4101]);
        assert!(surviving_positions(&selected, &[]).unwrap().is_empty());
        assert!(surviving_positions(&selected, &[0, 0]).is_err(), "repeated SQL survivor");
        assert!(surviving_positions(&selected, &[3, 1]).is_err(), "out of order SQL survivors");
        assert!(surviving_positions(&selected, &[4]).is_err(), "ordinal after EOF");
        assert!(surviving_positions(&selected, &[-1]).is_err(), "negative ordinal");
    }
}
