//! Schema widening, strict casts, interleaving, field serialization, and Lance field-id preservation.

use arrow_array::{Array, ArrayRef, StructArray, new_null_array};
use arrow_schema::{DataType, Field, Fields, Schema};
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::compute::{CastOptions, cast_with_options};
use std::{collections::BTreeSet, sync::Arc};
pub fn widen(column: &str, a: &DataType, b: &DataType) -> Result<DataType> {
    use DataType::*;
    let bad = || Err(Error::Invalid(format!("column {column}: {a} and {b} do not widen to one type")));
    Ok(match (a, b) {
        (a, b) if a == b => a.clone(),
        (Null, t) | (t, Null) => t.clone(),
        (Binary | LargeBinary, Struct(s)) | (Struct(s), Binary | LargeBinary)
            if fg_model::formats::is_bytes_blob(s) =>
        {
            Struct(s.clone())
        }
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
        let t = t.ok_or_else(|| format!("column {} is {a} and {b}", f.name()))?;
        let meta = if g.metadata().is_empty() && !f.metadata().is_empty() {
            f.metadata().clone()
        } else {
            g.metadata().clone()
        };
        *g = g.clone().with_data_type(t).with_metadata(meta);
    }
    Ok(Schema::new(fields))
}

pub fn cast(column: &str, values: &dyn Array, to: &DataType) -> Result<ArrayRef> {
    if matches!(values.data_type(), DataType::Binary | DataType::LargeBinary)
        && let DataType::Struct(fs) = to
        && fg_model::formats::is_bytes_blob(fs)
    {
        let n = values.len();
        let inline = cast(&format!("{column}.inline"), values, fs[2].data_type())?;
        let cols = vec![
            new_null_array(fs[0].data_type(), n),
            new_null_array(fs[1].data_type(), n),
            inline,
            new_null_array(fs[3].data_type(), n),
        ];
        return Ok(Arc::new(StructArray::try_new_with_length(fs.clone(), cols, values.nulls().cloned(), n)?));
    }
    if let (DataType::List(_), DataType::List(to_f)) = (values.data_type(), to) {
        let l = values.as_any().downcast_ref::<arrow_array::ListArray>().expect("list");
        let v = cast(&format!("{column}[]"), l.values().as_ref(), to_f.data_type())?;
        return Ok(Arc::new(arrow_array::ListArray::try_new(
            to_f.clone(),
            l.offsets().clone(),
            v,
            l.nulls().cloned(),
        )?));
    }
    if let (DataType::LargeList(_), DataType::LargeList(to_f)) = (values.data_type(), to) {
        let l = values.as_any().downcast_ref::<arrow_array::LargeListArray>().expect("large list");
        let v = cast(&format!("{column}[]"), l.values().as_ref(), to_f.data_type())?;
        return Ok(Arc::new(arrow_array::LargeListArray::try_new(
            to_f.clone(),
            l.offsets().clone(),
            v,
            l.nulls().cloned(),
        )?));
    }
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

pub fn retyped(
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

pub fn keep_ids(new: &mut lance::datatypes::Field, old: &lance::datatypes::Field, next: &mut i32) {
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

pub use crate::functions::remap_root_cols;

/// Builds a pure Value-Edge `TableSpec` from `StoreCatalog::source_groups` + `groups/` + `edges/`.
pub async fn build_ve_table_spec(
    store: &crate::objstore::Store,
    cat: &crate::commit::StoreCatalog,
    vt: &fg_model::edge::VeTableDef,
) -> Result<Option<crate::sql::TableSpec>> {
    let sgs = cat.source_groups(&vt.source_id).await?;
    let mut first_sc = None;
    for sg in &sgs {
        if let Some(sc) = crate::lance_write::sg_schema(store, sg).await? {
            first_sc = Some(sc);
            break;
        }
    }
    let Some(first_sc) = first_sc else { return Ok(None) };
    let any_ext =
        sgs.iter().any(|sg| sg.ext_meta.as_deref().and_then(crate::ext_parquet::parse_ext_str).is_some());
    let by_ord: std::collections::BTreeMap<usize, &str> = if any_ext {
        Default::default()
    } else {
        vt.root_cols.iter().map(|(n, o)| (*o, n.as_str())).collect()
    };
    let (mut fields, mut base_cols, mut ord) = (Vec::new(), Vec::new(), 0usize);
    for f in first_sc.fields() {
        let (logical, base) = if f.name().starts_with('_') {
            (f.name().as_str(), f.name().clone())
        } else {
            let l = by_ord.get(&ord).copied().unwrap_or(f.name().as_str());
            let b = if by_ord.is_empty() { f.name().clone() } else { format!("{l}#{ord}") };
            ord += 1;
            (l, b)
        };
        let fld = if f.name().starts_with('_') {
            (**f).clone()
        } else {
            (**f).clone().with_name(logical).with_nullable(true)
        };
        fields.push(fld);
        base_cols.push(base);
    }
    for sg in sgs.iter().skip(1) {
        if let Ok(Some(sc)) = crate::lance_write::sg_schema(store, sg).await {
            let mut gord = 0usize;
            for f in sc.fields() {
                let logical = if f.name().starts_with('_') {
                    f.name().as_str()
                } else {
                    let l = by_ord.get(&gord).copied().unwrap_or(f.name().as_str());
                    gord += 1;
                    l
                };
                if let Some(ex) = fields.iter_mut().find(|x| x.name() == logical) {
                    if ex.data_type() != f.data_type()
                        && let Ok(wt) = widen(logical, ex.data_type(), f.data_type())
                    {
                        let meta = if ex.metadata().is_empty() && !f.metadata().is_empty() {
                            f.metadata().clone()
                        } else {
                            ex.metadata().clone()
                        };
                        *ex = ex.clone().with_data_type(wt).with_metadata(meta);
                    }
                } else if by_ord.is_empty() {
                    fields.push((**f).clone().with_nullable(true));
                    base_cols.push(f.name().clone());
                }
            }
        }
    }
    let mut edge_overrides = std::collections::BTreeMap::new();
    for (col, &eh) in &vt.derived_edges {
        let mut ef: Option<Field> = None;
        for sg in sgs.iter().rev() {
            let esc = match crate::store::read_edge_schema(store, eh, sg.group).await {
                Ok(sc) => sc,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            let Some(cand) = esc
                .field_with_name(col)
                .or_else(|_| esc.field_with_name("value"))
                .ok()
                .or_else(|| esc.fields().first().map(Arc::as_ref))
            else {
                continue;
            };
            ef = Some(match ef {
                None => cand.clone(),
                Some(prev) if prev.data_type() == cand.data_type() => prev,
                Some(prev) => {
                    let wt = widen(col, prev.data_type(), cand.data_type())
                        .unwrap_or_else(|_| prev.data_type().clone());
                    let meta = if prev.metadata().is_empty() && !cand.metadata().is_empty() {
                        cand.metadata().clone()
                    } else {
                        prev.metadata().clone()
                    };
                    prev.with_data_type(wt).with_metadata(meta)
                }
            });
        }
        let Some(ef) = ef else { continue };
        if !fields.iter().any(|f| f.name() == col) {
            fields.push(ef.with_name(col).with_nullable(true));
        }
        edge_overrides.insert(col.clone(), crate::sql::EdgeSource::EdgeFile(eh));
    }
    let rev_edges: std::collections::BTreeMap<String, String> =
        vt.derived_edges.iter().map(|(c, eh)| (eh.to_string(), c.clone())).collect();
    let mut groups = Vec::with_capacity(sgs.len());
    for sg in sgs {
        let mut stats = std::collections::BTreeMap::new();
        for r in sqlx::query("SELECT edge_hash, min_val, max_val FROM group_stats WHERE group_hash=?1")
            .bind(sg.group.to_string())
            .fetch_all(cat.pool())
            .await
            .map_err(|e| Error::Failed(format!("ve_group_stats: {e}")))?
        {
            use sqlx::Row;
            let k: String = r.get(0);
            stats.insert(
                rev_edges.get(&k).cloned().unwrap_or(k),
                fg_model::edge::GroupStats {
                    row_count: sg.row_count.unwrap_or(0),
                    min_f64: Some(r.get(1)),
                    max_f64: Some(r.get(2)),
                    ..Default::default()
                },
            );
        }
        groups.push(crate::sql::GroupBinding {
            group: sg.group,
            del_bitmap: sg.del_bitmap,
            mask_bits: None,
            stats,
            edge_overrides: edge_overrides.clone(),
            seq: sg.seq,
            ext_meta: sg.ext_meta,
            row_count: sg.row_count,
        });
    }
    Ok(Some(crate::sql::TableSpec { schema: Arc::new(arrow_schema::Schema::new(fields)), base_cols, groups }))
}
pub use crate::fleet::register_ve_tables;
pub(crate) use crate::functions::pred_ok;
pub use crate::local::build_ve_run_spec;
#[cfg(test)]
#[path = "tests/schema.rs"]
mod tests;
