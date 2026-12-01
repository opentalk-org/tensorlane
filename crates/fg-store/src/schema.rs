//! Schema widening: the one type two writes of a column agree on, and the cast into it.
//!
//! - `Null` widens to any type.
//! - Integers widen to `Int64` and, mixed with floats, to `Float64`; floats never narrow back.
//! - Structs widen field by field; a field only one side has is nullable; lists by their items.
//! - Anything else (string vs int) conflicts.

use arrow_array::{Array, ArrayRef, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{CastOptions, cast_with_options};
use std::collections::BTreeSet;
use std::sync::Arc;

fn int(t: &DataType) -> bool {
    t.is_integer()
}

/// The type both `a` and `b` read as.
pub fn widen(column: &str, a: &DataType, b: &DataType) -> Result<DataType> {
    use DataType::*;
    Ok(match (a, b) {
        (a, b) if a == b => a.clone(),
        (Null, t) | (t, Null) => t.clone(),
        (a, b) if int(a) && int(b) => Int64,
        (a, b) if (int(a) || a.is_floating()) && (int(b) || b.is_floating()) => Float64,
        (List(a), List(b)) => List(Arc::new(Field::new(
            a.name(),
            widen(&format!("{column}[]"), a.data_type(), b.data_type())?,
            true,
        ))),
        (Map(a, sorted), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(x), Struct(y)) if x.len() == 2 && y.len() == 2 => {
                let key = widen(&format!("{column}.key"), x[0].data_type(), y[0].data_type())?;
                let value = widen(&format!("{column}[]"), x[1].data_type(), y[1].data_type())?;
                let entries = [Field::new(x[0].name(), key, false), Field::new(x[1].name(), value, true)];
                Map(Arc::new(Field::new(a.name(), Struct(Fields::from(entries.to_vec())), false)), *sorted)
            }
            _ => {
                return Err(Error::Invalid(format!("column {column}: {a} and {b} do not widen to one type")));
            }
        },
        (Struct(a), Struct(b)) => {
            let mut fields: Vec<Field> = vec![];
            for f in a.iter().chain(b.iter()) {
                match fields.iter_mut().find(|g| g.name() == f.name()) {
                    Some(g) => {
                        *g = Field::new(
                            f.name(),
                            widen(&format!("{column}.{}", f.name()), g.data_type(), f.data_type())?,
                            true,
                        )
                    }
                    None => fields.push(Field::new(f.name(), f.data_type().clone(), true)),
                }
            }
            let both = |f: &Field| a.find(f.name()).is_some() && b.find(f.name()).is_some();
            let fields = fields.into_iter().map(|f| {
                let nullable = !both(&f)
                    || a.find(f.name()).unwrap().1.is_nullable()
                    || b.find(f.name()).unwrap().1.is_nullable();
                f.with_nullable(nullable)
            });
            Struct(Fields::from(fields.collect::<Vec<_>>()))
        }
        (a, b) => {
            return Err(Error::Invalid(format!("column {column}: {a} and {b} do not widen to one type")));
        }
    })
}

/// The columns of one round's parts so far, `before`, with a part's `schema`: cell runs of a column
/// may hold an int and a float, as a literal's rows may (readers widen them, `interleave`); a
/// fragment column (`fragments`) keeps its type, so it only fills `Null`s. Fails naming the column.
pub fn merged(
    before: &Schema,
    schema: &Schema,
    fragments: &BTreeSet<&String>,
) -> std::result::Result<Schema, String> {
    let mut fields: Vec<Field> = before.fields().iter().map(|f| f.as_ref().clone()).collect();
    for f in schema.fields() {
        let Some(g) = fields.iter_mut().find(|g| g.name() == f.name()) else {
            fields.push(f.as_ref().clone().with_metadata(Default::default()));
            continue;
        };
        let (a, b) = (g.data_type(), f.data_type());
        let t = match fragments.contains(f.name()) {
            true => fg_logic::commit::filled(a, b),
            false => widen(f.name(), a, b).ok(),
        };
        let t = t.ok_or_else(|| format!("column {} is {a} and {b}", f.name()))?;
        *g = g.clone().with_data_type(t);
    }
    Ok(Schema::new(fields))
}

/// `values` as `to`, a widening of their type; a value that does not fit fails naming it.
pub fn cast(column: &str, values: &dyn Array, to: &DataType) -> Result<ArrayRef> {
    if let (DataType::Struct(from), DataType::Struct(fields)) = (values.data_type(), to) {
        let s = values.as_any().downcast_ref::<StructArray>().expect("struct type");
        let field = |f: &Arc<Field>| match from.find(f.name()) {
            Some((i, _)) => cast(&format!("{column}.{}", f.name()), s.column(i), f.data_type()),
            None => Ok(new_null_array(f.data_type(), s.len())),
        };
        let columns = fields.iter().map(field).collect::<Result<Vec<_>>>()?;
        return Ok(Arc::new(StructArray::try_new(fields.clone(), columns, s.nulls().cloned())?));
    }
    let strict = CastOptions { safe: false, ..Default::default() };
    let out = cast_with_options(values, to, &strict);
    out.map_err(|e| {
        Error::Invalid(format!("column {column}: a {} value does not fit {to}: {e}", values.data_type()))
    })
}

/// The rows `picks` (`(array, row)`) of `arrays`, read as `to`, or else as the type they widen to:
/// cells of one column written in several calls or rounds may hold an int and a float.
pub fn interleave(
    column: &str,
    arrays: &[&dyn Array],
    picks: &[(usize, usize)],
    to: Option<&DataType>,
) -> Result<ArrayRef> {
    use lance::deps::datafusion::arrow::compute::interleave;
    let ty = match to {
        Some(t) => t.clone(),
        None => arrays.iter().try_fold(DataType::Null, |t, a| widen(column, &t, a.data_type()))?,
    };
    if arrays.iter().all(|a| a.data_type() == &ty) {
        return Ok(interleave(arrays, picks)?);
    }
    let cast: Vec<ArrayRef> = arrays.iter().map(|a| cast(column, *a, &ty)).collect::<Result<_>>()?;
    Ok(interleave(&cast.iter().map(|a| a.as_ref()).collect::<Vec<_>>(), picks)?)
}

/// `t` in the form `DataType::from_str` parses: its fields' metadata (the codec's tags) dropped,
/// as part messages and catalog rows carry a column type.
pub fn type_name(t: &DataType) -> String {
    fn bare(t: &DataType) -> DataType {
        let field = |f: &Arc<Field>| Arc::new(Field::new(f.name(), bare(f.data_type()), f.is_nullable()));
        match t {
            DataType::Struct(fs) => DataType::Struct(fs.iter().map(field).collect()),
            DataType::List(f) => DataType::List(field(f)),
            DataType::LargeList(f) => DataType::LargeList(field(f)),
            DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f), *n),
            DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
            other => other.clone(),
        }
    }
    bare(t).to_string()
}

/// A column's type as a part message and `files.value_type` carry it: its Arrow field as JSON,
/// codec tags (`fg` field metadata) kept at every depth.
pub fn field_text(f: &Field) -> String {
    serde_json::to_string(f).expect("fields serialize")
}

/// The field `field_text` wrote, named `column`; `Null` before any value has a type.
pub fn field_of(column: &str, text: Option<&str>) -> Result<Field> {
    let Some(text) = text else { return Ok(Field::new(column, DataType::Null, true)) };
    let f: Field = serde_json::from_str(text)
        .map_err(|e| Error::Corrupt(format!("column {column} type {text}: {e}")))?;
    Ok(f.with_name(column))
}

/// `schema` with the field of `c` (a fragment's column) given `c`'s type when that type widens the
/// stored one: a new field (Lance maps data files by field id), so every fragment holding the old
/// one must be among `replaced` (`compact::rewrite_all`). Another type than the stored one fails.
pub(crate) fn retyped(
    mut schema: lance::datatypes::Schema,
    c: &arrow_schema::Field,
    replaced: &[fg_model::ids::FileId],
) -> Result<lance::datatypes::Schema> {
    let Some(at) = schema.fields.iter().position(|f| &f.name == c.name()) else { return Ok(schema) };
    let have = schema.fields[at].data_type();
    let filled = fg_logic::commit::filled(&have, c.data_type());
    if filled.as_ref() == Some(&have) {
        return Ok(schema); // `c` is `have` with `Null`s (`[]`-only lists), which read as `have`
    }
    if filled.as_ref() == Some(c.data_type()) {
        // `have`'s `Null`s take `c`'s types in place, keeping field ids: the stored `[]` stay `[]`
        let mut next = schema.max_field_id().unwrap_or(-1) + 1;
        let mut field =
            lance::datatypes::Field::try_from(&c.clone().with_nullable(true)).map_err(lance_err)?;
        keep_ids(&mut field, &schema.fields[at], &mut next);
        schema.fields[at] = field;
        return Ok(schema);
    }
    if widen(c.name(), &have, c.data_type())? != *c.data_type() {
        let msg = format!("column {} holds {have}; a fragment of {} does not fit", c.name(), c.data_type());
        return Err(Error::Invalid(msg));
    }
    if have != arrow_schema::DataType::Null && replaced.is_empty() {
        let msg = format!("column {} widens to {} only by rewriting its fragments", c.name(), c.data_type());
        return Err(Error::Invalid(msg));
    }
    let kept: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).filter(|n| n != c.name()).collect();
    let new = arrow_schema::Schema::new(vec![c.clone().with_nullable(true)]);
    schema = schema
        .project(&kept)
        .map_err(|e| Error::Invalid(format!("schema: {e}")))?
        .merge(&new)
        .map_err(|e| Error::Invalid(format!("schema: {e}")))?;
    let field = schema.fields.pop().expect("the merged field comes last");
    schema.fields.insert(at, field);
    Ok(schema)
}

fn lance_err(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("schema: {e}"))
}

/// `new` with `old`'s field ids where their shapes agree, and fresh ids from `next` elsewhere.
pub(crate) fn keep_ids(new: &mut lance::datatypes::Field, old: &lance::datatypes::Field, next: &mut i32) {
    (new.id, new.parent_id) = (old.id, old.parent_id);
    for (i, child) in new.children.iter_mut().enumerate() {
        match old.children.get(i).filter(|o| o.name == child.name) {
            Some(o) => keep_ids(child, o, next),
            None => fresh_ids(child, new.id, next),
        }
    }
}

fn fresh_ids(f: &mut lance::datatypes::Field, parent: i32, next: &mut i32) {
    (f.id, f.parent_id, *next) = (*next, parent, *next + 1);
    for child in &mut f.children {
        fresh_ids(child, f.id, next);
    }
}

/// The Arrow schema of `t`'s fragments at its head (`_id`, `_pos`, `__fg_h`, input columns), from
/// the cached head manifest; `None` before its first version.
pub async fn fragment_schema(
    store: &crate::objstore::Store,
    catalog: &crate::catalog::Catalog,
    t: fg_model::ids::TableId,
) -> fg_model::Result<Option<arrow_schema::Schema>> {
    let Some(h) = catalog.head_row(t).await? else { return Ok(None) };
    let m = store.manifest(t, if h.lance == 0 { h.version } else { h.lance }).await?;
    Ok(Some(arrow_schema::Schema::from(&m.schema)))
}

#[cfg(test)]
#[path = "tests/schema.rs"]
mod tests;
