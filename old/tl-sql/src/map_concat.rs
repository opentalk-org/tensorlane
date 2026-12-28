use arrow_array::{Array, ArrayRef, MapArray};
use datafusion::{
    arrow::{
        buffer::{NullBuffer, OffsetBuffer},
        compute::interleave,
        datatypes::{DataType, FieldRef},
    },
    common::{
        HashMap, Result, ScalarValue,
        cast::{as_map_array, as_struct_array},
        exec_err,
        hash_map::Entry,
        hash_utils::{RandomState, create_hashes},
        plan_err,
    },
    execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation},
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
        binary::type_union_resolution,
    },
};
use std::{
    hash::{Hash, Hasher},
    sync::Arc,
};

pub(super) fn function(pool: Arc<dyn MemoryPool>) -> Arc<ScalarUDF> {
    let signature = Signature::user_defined(Volatility::Immutable);
    Arc::new(ScalarUDF::from(MapConcat { signature, pool }))
}

#[derive(Debug)]
struct MapConcat {
    signature: Signature,
    pool: Arc<dyn MemoryPool>,
}

// The session budget is not part of expression identity.
impl PartialEq for MapConcat {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
    }
}
impl Eq for MapConcat {}
impl Hash for MapConcat {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.signature.hash(state);
    }
}

fn compatible(source: &DataType, target: &DataType) -> bool {
    if source == target
        || matches!(source, DataType::Null)
        || (source.is_string() && target.is_string())
        || (source.is_binary() && target.is_binary())
    {
        return true;
    }
    let wider = source.primitive_width() < target.primitive_width();
    wider
        && ((source.is_floating() && target.is_floating())
            || (source.is_integer()
                && target.is_integer()
                && (!source.is_signed_integer() || target.is_signed_integer())))
}

fn common_type(args: &[DataType]) -> Result<(FieldRef, bool)> {
    let Some(DataType::Map(entries, sorted)) = type_union_resolution(args) else {
        return plan_err!("map_concat requires one or more compatible maps");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return plan_err!("map_concat requires key-value entries");
    };
    // Implicit string/numeric casts can turn distinct keys into the same key.
    for arg in args.iter().filter(|arg| !matches!(arg, DataType::Null)) {
        let DataType::Map(field, _) = arg else {
            return plan_err!("map_concat requires map arguments, got {arg}");
        };
        let DataType::Struct(input) = field.data_type() else {
            return plan_err!("map_concat requires key-value entries");
        };
        if input.len() != 2
            || fields.len() != 2
            || !input.iter().zip(fields).all(|(a, b)| compatible(a.data_type(), b.data_type()))
        {
            return plan_err!("map_concat requires compatible key and value types");
        }
    }
    Ok((entries, sorted))
}

impl ScalarUDFImpl for MapConcat {
    fn name(&self) -> &str {
        "map_concat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, args: &[DataType]) -> Result<Vec<DataType>> {
        let (field, sorted) = common_type(args)?;
        Ok(vec![DataType::Map(field, sorted); args.len()])
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        let (field, sorted) = common_type(args)?;
        Ok(DataType::Map(field, sorted && args.len() == 1))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [single] = args.args.as_slice() {
            return Ok(single.clone());
        }
        let DataType::Map(field, _) = args.return_type() else {
            return exec_err!("map_concat expected a map result");
        };
        let workspace = MemoryConsumer::new("map_concat").register(&self.pool);
        let per_map = size_of::<&MapArray>() + size_of::<Vec<u64>>() + size_of::<&dyn Array>();
        workspace.try_grow(per_map * args.args.len())?;
        // Keep scalar maps as one physical row, even when mixed with array arguments.
        let mut maps = Vec::with_capacity(args.args.len());
        let mut scalar = true;
        for arg in &args.args {
            maps.push(match arg {
                ColumnarValue::Scalar(ScalarValue::Map(map)) => map.as_ref(),
                ColumnarValue::Array(array) if array.len() == args.number_rows => {
                    scalar = false;
                    as_map_array(array)?
                }
                _ => return exec_err!("map_concat received a non-map or misaligned column"),
            });
        }
        let rows = if scalar { 1 } else { args.number_rows };
        let result = Arc::new(merge(&maps, rows, field, &workspace)?);
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::Map(result))
        } else {
            ColumnarValue::Array(result)
        })
    }
}

fn index(map: &MapArray, row: usize) -> usize {
    if map.len() == 1 { 0 } else { row }
}

fn key_hashes(map: &MapArray, workspace: &MemoryReservation) -> Result<Vec<u64>> {
    let offsets = map.value_offsets();
    let start = offsets[0] as usize;
    let n = offsets[map.len()] as usize - start;
    workspace.try_grow(n * size_of::<u64>())?;
    let mut keys = vec![0; n];
    create_hashes([map.keys().slice(start, n)], &RandomState::with_seed(0), &mut keys)?;
    Ok(keys)
}

type Pick = (usize, usize);

fn merge(
    maps: &[&MapArray],
    rows: usize,
    field: &FieldRef,
    workspace: &MemoryReservation,
) -> Result<MapArray> {
    // Even a batch of entirely null maps needs validity flags and offsets.
    workspace.try_grow(rows * (size_of::<bool>() + size_of::<i32>()) + size_of::<i32>())?;
    let mut total = 0usize;
    let mut widest = 0;
    let mut valid = Vec::with_capacity(rows);
    for row in 0..rows {
        let present = maps.iter().all(|map| map.is_valid(index(map, row)));
        valid.push(present);
        if present {
            let width = maps
                .iter()
                .fold(0usize, |n, map| n.saturating_add(map.value_length(index(map, row)) as usize));
            total = total.saturating_add(width);
            widest = widest.max(width);
        }
    }

    // One selection per potential output entry. The per-row hash table needs
    // bucket rounding, load-factor headroom and control bytes.
    let buckets = widest.saturating_mul(4 * (size_of::<(Key, usize)>() + 1)).saturating_add(32);
    let bytes = total.saturating_mul(size_of::<Pick>()).saturating_add(buckets);
    if bytes > isize::MAX as usize {
        return exec_err!("map_concat workspace size overflow");
    }
    workspace.try_grow(bytes)?;
    let hashes = maps.iter().map(|map| key_hashes(map, workspace)).collect::<Result<Vec<_>>>()?;
    let mut picks = Vec::<Pick>::with_capacity(total);
    let mut positions = HashMap::with_capacity(widest);
    let mut offsets = Vec::with_capacity(rows + 1);
    offsets.push(0i32);
    for (row, present) in valid.iter().enumerate() {
        if !present {
            offsets.push(picks.len() as i32);
            continue;
        }
        positions.clear();
        for (source, map) in maps.iter().enumerate() {
            let row = index(map, row);
            let range = map.value_offsets();
            for i in range[row] as usize..range[row + 1] as usize {
                let hash = hashes[source][i - range[0] as usize];
                let key = Key { hash, column: map.keys(), index: i };
                // Keep the first position, including when a later value is null.
                match positions.entry(key) {
                    Entry::Vacant(slot) => {
                        slot.insert(picks.len());
                        picks.push((source, i));
                    }
                    Entry::Occupied(slot) => picks[*slot.get()] = (source, i),
                }
            }
        }
        let Ok(end) = i32::try_from(picks.len()) else {
            return exec_err!("map_concat exceeds the Arrow map offset limit");
        };
        offsets.push(end);
    }

    let sources = maps.iter().map(|map| map.entries() as &dyn Array).collect::<Vec<_>>();
    let entries = interleave(&sources, &picks)?;
    let entries = as_struct_array(&entries)?.clone();
    let nulls = valid.contains(&false).then(|| NullBuffer::from(valid));
    Ok(MapArray::try_new(field.clone(), OffsetBuffer::new(offsets.into()), entries, nulls, false)?)
}

// Hash each physical key once. Compare the original Arrow values on a hit so
// even a collision cannot replace an unrelated key. No key payload is copied.
struct Key<'a> {
    hash: u64,
    column: &'a ArrayRef,
    index: usize,
}

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && self.column.slice(self.index, 1) == other.column.slice(other.index, 1)
    }
}
impl Eq for Key<'_> {}
impl Hash for Key<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array, new_null_array};
    use datafusion::{arrow::datatypes::Field, execution::memory_pool::GreedyMemoryPool};

    #[test]
    fn hash_collisions_do_not_overwrite_unrelated_keys() {
        let values = Arc::new(Int64Array::from(vec![4, 5, 4])) as ArrayRef;
        let key = |index| Key { hash: 0, column: &values, index };
        let mut table = HashMap::new();
        table.insert(key(0), 2);
        table.insert(key(1), 3);
        assert_eq!(table.get(&key(2)), Some(&2));
    }

    #[test]
    fn sliced_maps_compare_physical_keys_and_broadcast_one_row() {
        let nan = f64::NAN;
        let input = MapArray::from_vec_of_maps::<Float64Array, Int64Array, f64, i64>(
            vec![
                Some(vec![(99.0, Some(99))]),
                Some(vec![(-0.0, Some(1)), (0.0, Some(2))]),
                Some(vec![(nan, Some(3))]),
                Some(vec![]),
                Some(vec![(0.0, Some(4)), (nan, Some(5))]),
            ],
            false,
        );
        let DataType::Map(field, _) = input.data_type() else { unreachable!() };
        let pool = Arc::new(GreedyMemoryPool::new(2048)) as Arc<dyn MemoryPool>;
        let workspace = MemoryConsumer::new("map_concat").register(&pool);
        let result = merge(&[&input.slice(1, 3), &input.slice(4, 1)], 3, field, &workspace).unwrap();
        assert_eq!(result.value_offsets(), [0, 3, 5, 7]);
        let keys = Float64Array::from(vec![-0.0, 0.0, nan, nan, 0.0, 0.0, nan]);
        assert_eq!(result.keys().as_ref(), &keys);
        assert_eq!(result.values().as_ref(), &Int64Array::from(vec![1, 4, 5, 5, 4, 4, 5]));
    }

    #[test]
    fn null_rows_need_workspace_even_without_entries() {
        let fields =
            vec![Field::new("key", DataType::Int64, false), Field::new("value", DataType::Int64, true)];
        let entries = Arc::new(Field::new("entries", DataType::Struct(fields.into()), false));
        let array = new_null_array(&DataType::Map(entries.clone(), false), 4096);
        let map = as_map_array(&array).unwrap();
        assert_eq!(map.keys().len(), 0);
        let pool = Arc::new(GreedyMemoryPool::new(1024)) as Arc<dyn MemoryPool>;
        let workspace = MemoryConsumer::new("map_concat").register(&pool);
        let error = merge(&[map, map], map.len(), &entries, &workspace).unwrap_err();
        assert!(matches!(error, datafusion::common::DataFusionError::ResourcesExhausted(_)));
    }
}
