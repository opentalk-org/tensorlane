//! Schema widening, strict casts, interleaving, field serialization, and Lance field-id preservation.

use arrow_array::{Array, ArrayRef, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{CastOptions, cast_with_options};
use std::collections::BTreeSet;
use std::sync::Arc;

pub fn widen(column: &str, a: &DataType, b: &DataType) -> Result<DataType> {
    use DataType::*;
    let bad = || Err(Error::Invalid(format!("column {column}: {a} and {b} do not widen to one type")));
    Ok(match (a, b) {
        (a, b) if a == b => a.clone(),
        (Null, t) | (t, Null) => t.clone(),
        (a, b) if a.is_integer() && b.is_integer() => Int64,
        (a, b) if (a.is_integer() || a.is_floating()) && (b.is_integer() || b.is_floating()) => Float64,
        (List(a), List(b)) => List(Arc::new(Field::new(
            a.name(),
            widen(&format!("{column}[]"), a.data_type(), b.data_type())?,
            true,
        ))),
        (Map(a, sorted), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(x), Struct(y)) if x.len() == 2 && y.len() == 2 => {
                let key = widen(&format!("{column}.key"), x[0].data_type(), y[0].data_type())?;
                let val = widen(&format!("{column}[]"), x[1].data_type(), y[1].data_type())?;
                let entries = [Field::new(x[0].name(), key, false), Field::new(x[1].name(), val, true)];
                Map(Arc::new(Field::new(a.name(), Struct(Fields::from(entries.to_vec())), false)), *sorted)
            }
            _ => return bad(),
        },
        (Struct(a), Struct(b)) => {
            let mut fields: Vec<Field> = vec![];
            for f in a.iter().chain(b.iter()) {
                match fields.iter_mut().find(|g| g.name() == f.name()) {
                    Some(g) => {
                        let t = widen(&format!("{column}.{}", f.name()), g.data_type(), f.data_type())?;
                        *g = Field::new(f.name(), t, true);
                    }
                    None => fields.push(Field::new(f.name(), f.data_type().clone(), true)),
                }
            }
            let fields = fields.into_iter().map(|f| {
                let nullable = a.find(f.name()).is_none_or(|(_, x)| x.is_nullable())
                    || b.find(f.name()).is_none_or(|(_, x)| x.is_nullable());
                f.with_nullable(nullable)
            });
            Struct(Fields::from(fields.collect::<Vec<_>>()))
        }
        _ => return bad(),
    })
}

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
        *g = g.clone().with_data_type(t.ok_or_else(|| format!("column {} is {a} and {b}", f.name()))?);
    }
    Ok(Schema::new(fields))
}

pub fn cast(column: &str, values: &dyn Array, to: &DataType) -> Result<ArrayRef> {
    if let (DataType::Struct(from), DataType::Struct(fields)) = (values.data_type(), to) {
        let s = values.as_any().downcast_ref::<StructArray>().expect("struct type");
        let field = |f: &Arc<Field>| match from.find(f.name()) {
            Some((i, _)) => cast(&format!("{column}.{}", f.name()), s.column(i), f.data_type()),
            None => Ok(new_null_array(f.data_type(), s.len())),
        };
        let columns = fields.iter().map(field).collect::<Result<Vec<_>>>()?;
        return Ok(Arc::new(StructArray::try_new_with_length(
            fields.clone(),
            columns,
            s.nulls().cloned(),
            s.len(),
        )?));
    }
    let strict = CastOptions { safe: false, ..Default::default() };
    cast_with_options(values, to, &strict).map_err(|e| {
        Error::Invalid(format!("column {column}: a {} value does not fit {to}: {e}", values.data_type()))
    })
}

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

pub fn field_text(f: &Field) -> String {
    serde_json::to_string(f).expect("fields serialize")
}

pub fn field_of(column: &str, text: Option<&str>) -> Result<Field> {
    let Some(text) = text else { return Ok(Field::new(column, DataType::Null, true)) };
    let f: Field = serde_json::from_str(text)
        .map_err(|e| Error::Corrupt(format!("column {column} type {text}: {e}")))?;
    Ok(f.with_name(column))
}

pub(crate) fn retyped(
    mut schema: lance::datatypes::Schema,
    c: &Field,
    replaced: &[fg_model::ids::FileId],
) -> Result<lance::datatypes::Schema> {
    let Some(at) = schema.fields.iter().position(|f| &f.name == c.name()) else { return Ok(schema) };
    let have = schema.fields[at].data_type();
    let filled = fg_logic::commit::filled(&have, c.data_type());
    if filled.as_ref() == Some(&have) {
        return Ok(schema);
    }
    if filled.as_ref() == Some(c.data_type()) {
        let mut next = schema.max_field_id().unwrap_or(-1) + 1;
        let mut field =
            lance::datatypes::Field::try_from(&c.clone().with_nullable(true)).map_err(lance_err)?;
        keep_ids(&mut field, &schema.fields[at], &mut next);
        schema.fields[at] = field;
        return Ok(schema);
    }
    if widen(c.name(), &have, c.data_type())? != *c.data_type() {
        return Err(Error::Invalid(format!(
            "column {} holds {have}; a fragment of {} does not fit",
            c.name(),
            c.data_type()
        )));
    }
    if have != DataType::Null && replaced.is_empty() {
        return Err(Error::Invalid(format!(
            "column {} widens to {} only by rewriting its fragments",
            c.name(),
            c.data_type()
        )));
    }
    let kept: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).filter(|n| n != c.name()).collect();
    let new = Schema::new(vec![c.clone().with_nullable(true)]);
    schema = schema.project(&kept).map_err(lance_err)?.merge(&new).map_err(lance_err)?;
    let field = schema.fields.pop().expect("the merged field comes last");
    schema.fields.insert(at, field);
    Ok(schema)
}

fn lance_err(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("schema: {e}"))
}

pub(crate) fn keep_ids(new: &mut lance::datatypes::Field, old: &lance::datatypes::Field, next: &mut i32) {
    if old.data_type() == DataType::Null
        && new.data_type() != DataType::Null
        && (old.parent_id < 0 || !new.children.is_empty())
    {
        return fresh_ids(new, old.parent_id, next);
    }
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
    f.children.iter_mut().for_each(|c| fresh_ids(c, f.id, next));
}

pub async fn fragment_schema(
    store: &crate::objstore::Store,
    catalog: &crate::catalog::Catalog,
    t: fg_model::ids::TableId,
) -> Result<Option<Schema>> {
    let Some(h) = catalog.head_row(t).await? else { return Ok(None) };
    let m = store.manifest(t, if h.lance == 0 { h.version } else { h.lance }).await?;
    Ok(Some(Schema::from(&m.schema)))
}

#[cfg(test)]
#[path = "tests/schema.rs"]
mod tests;
