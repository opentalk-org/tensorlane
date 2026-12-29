//! Primary keys as bytes, and the rows that hold them.
use std::collections::{HashMap, HashSet};

use arrow_array::types::{Float64Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::DataType;
use futures_util::TryStreamExt;
use tl_core::{Error, Result, invalid, raw_hash};
use tl_graph::{Field, TypeSpec};
use tl_storage::SlabTier;
use tl_types::{Stat, TableRoot};

use crate::filter::parse_text;
use crate::manifest::entry::Place;
use crate::manifest::visible::positions;
use crate::store::TableStore;

/// Longer keys are indexed by their hash.
const MAX_KEY: usize = 256;

/// The column the key index covers: the only key field, if its values have an order.
pub(crate) fn key_column(schema: &[Field]) -> Option<usize> {
    let mut keys = schema.iter().enumerate().filter(|(_, field)| field.key);
    match (keys.next(), keys.next()) {
        (Some((i, field)), None) if indexable(&field.ty) => Some(i),
        _ => None,
    }
}

fn indexable(ty: &TypeSpec) -> bool {
    matches!(ty, TypeSpec::Str | TypeSpec::Int | TypeSpec::Float | TypeSpec::Bool | TypeSpec::Timestamp)
}

/// One leading byte keeps every key apart from the empty one, and hashes apart from short keys.
fn render(value: &[u8]) -> Vec<u8> {
    if value.len() > MAX_KEY { [&[1], &raw_hash(value)[..]].concat() } else { [&[0], value].concat() }
}

/// Order-preserving for integers. Both zeros are one key.
fn number(value: i64) -> Vec<u8> {
    render(&(value ^ i64::MIN).to_be_bytes())
}

/// NaN equals nothing, not even itself, so it cannot name a row.
fn float(value: f64) -> Result<Vec<u8>> {
    if value.is_nan() {
        return Err(invalid("a primary key is NaN"));
    }
    Ok(render(&(if value == 0.0 { 0.0 } else { value }).to_bits().to_be_bytes()))
}

/// Key bytes of every row.
pub(crate) fn key_bytes(array: &ArrayRef) -> Result<Vec<Vec<u8>>> {
    if array.null_count() > 0 {
        return Err(invalid("a primary key is null"));
    }
    Ok(match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().iter().flatten().map(|v| render(v.as_bytes())).collect(),
        DataType::Int64 => array.as_primitive::<Int64Type>().values().iter().map(|&v| number(v)).collect(),
        DataType::Timestamp(..) => {
            array.as_primitive::<TimestampMicrosecondType>().values().iter().map(|&v| number(v)).collect()
        }
        DataType::Boolean => array.as_boolean().iter().flatten().map(|v| number(v.into())).collect(),
        DataType::Float64 => {
            array.as_primitive::<Float64Type>().values().iter().map(|&v| float(v)).collect::<Result<_>>()?
        }
        ty => return Err(Error::Schema(format!("{ty} values cannot be primary keys"))),
    })
}

/// Key bytes of a key written as text.
pub(crate) fn parse_key(text: &str, ty: &TypeSpec) -> Result<Vec<u8>> {
    let ty = if let TypeSpec::Nullable(inner) = ty { inner } else { ty };
    Ok(match parse_text(text, ty)? {
        Stat::Int(value) => number(value),
        Stat::Float(value) => float(value)?,
        Stat::Bytes(value) => render(&value),
    })
}

/// Places that `blocks` get in the key index when they start at block `next`. Keys are
/// unique.
pub(crate) fn key_places(
    blocks: &[RecordBatch],
    column: usize,
    next: u64,
) -> Result<HashMap<Vec<u8>, Place>> {
    let mut places = HashMap::with_capacity(blocks.iter().map(RecordBatch::num_rows).sum());
    for (block, batch) in (next..).zip(blocks) {
        for (row, key) in (0..).zip(key_bytes(batch.column(column))?) {
            if places.insert(key, Place { block, row }).is_some() {
                return Err(invalid("duplicate primary key"));
            }
        }
    }
    Ok(places)
}

impl TableStore {
    /// Find rows by the values of a column that has no index, each with its key.
    pub(crate) async fn locate(
        &self,
        table: &TableRoot,
        column: usize,
        keys: &HashSet<Vec<u8>>,
    ) -> Result<Vec<(Vec<u8>, Place)>> {
        let units = self.units(table, &[column], 0..u64::MAX, SlabTier::Demand).await?;
        let mut units = std::pin::pin!(units);
        let mut places = Vec::new();
        while let Some(unit) = units.try_next().await? {
            let (block, live) = (unit.block, positions(&unit.row.visibility, unit.row.rows)?);
            for (_, columns) in self.load(vec![unit], SlabTier::Demand).await? {
                for (i, key) in key_bytes(&columns[0])?.into_iter().enumerate() {
                    if keys.contains(&key) {
                        let row = live.as_ref().map_or(i as u64, |live| live[i]);
                        places.push((key, Place { block, row: row as u32 }));
                    }
                }
            }
        }
        Ok(places)
    }
}
