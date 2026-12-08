//! Row and call identities (contracts §6): cell keys, argument batches, and 1→N child stamps.

use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray, StructArray, UInt32Array, cast::AsArray,
};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use fg_logic::{ir::Param, keys};
use fg_model::formats::Row;
use fg_model::ids::{Key, Pos};
use fg_model::wire::Call;
use fg_model::{Error, Result};
use lance::deps::datafusion::arrow::{compute::take, ipc::reader::StreamReader};
use std::collections::HashMap;
use std::sync::Arc;

const TEMPLATE: &str = "fg.template";
const CONSTANT: &str = "fg.constant";
const TYPE: &str = "fg.type";

pub(crate) fn leaf(batch: &RecordBatch, column: &str, fields: &[String]) -> Result<(Meta, ArrayRef)> {
    let i = batch.schema().index_of(column).map_err(|_| {
        let sc = batch.schema();
        let names: Vec<_> = sc.fields().iter().map(|f| f.name().as_str()).collect();
        Error::Invalid(format!("rows without argument column {column} (have: {names:?})"))
    })?;
    let (mut meta, mut array) = (batch.schema().field(i).metadata().clone(), batch.column(i).clone());
    for f in fields {
        let s = array.as_struct_opt().ok_or_else(|| Error::Invalid(format!("{column}.{f}: not a struct")))?;
        let (i, field) =
            s.fields().find(f).ok_or_else(|| Error::Invalid(format!("{column} has no field {f}")))?;
        (meta, array) = (field.metadata().clone(), s.column(i).clone());
    }
    Ok((meta, array))
}

type Meta = HashMap<String, String>;

pub(crate) fn leaves<'a>(params: &'a [(String, Param)], out: &mut Vec<(&'a str, &'a [String])>) {
    fn walk<'a>(p: &'a Param, out: &mut Vec<(&'a str, &'a [String])>) {
        match p {
            Param::Column { column, fields } => out.push((column, fields)),
            Param::Value { value, fields } => out.push((value, fields)),
            Param::List(ps) => ps.iter().for_each(|p| walk(p, out)),
            Param::Map(ps) => ps.values().for_each(|p| walk(p, out)),
            _ => {}
        }
    }
    params.iter().for_each(|(_, p)| walk(p, out));
}

pub(crate) type Known = HashMap<String, std::collections::BTreeMap<usize, fg_logic::commit::CellLoc>>;

pub(crate) fn has_blob(schema: &Schema) -> bool {
    fn field(f: &Field) -> bool {
        f.metadata().get("fg").is_some_and(|v| v == "blob")
            || matches!(f.data_type(), DataType::Struct(fs) if fs.iter().any(|c| field(c)))
    }
    schema.fields().iter().any(|f| field(f))
}

pub(crate) fn slice_or_take(a: &ArrayRef, rows: &[usize]) -> Result<ArrayRef> {
    if rows.is_empty() {
        return Ok(a.slice(0, 0));
    }
    let start = rows[0];
    if rows.len() == 1 || rows.iter().enumerate().all(|(i, r)| *r == start + i) {
        return Ok(a.slice(start, rows.len()));
    }
    Ok(take(a, &UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32)), None)?)
}

fn apply_known(c: &str, f: &[String], known: &Known, start: usize, keys: &mut [Key]) -> Result<()> {
    for (&r, k) in known.get(c).into_iter().flatten() {
        if r >= start && r < start + keys.len() {
            if !f.is_empty() {
                return Err(Error::Invalid(format!("{c}.{}: row {r} was not read", f.join("."))));
            }
            keys[r - start] = k.value;
        }
    }
    Ok(())
}

/// Cell keys for each row of `batch`, consulting `known` for unread whole-column hits.
pub(crate) fn cell_keys(
    op_key: &Key,
    constants: &[u8],
    (params, streams): (&[(String, Param)], &[Key]),
    batch: &RecordBatch,
    known: &Known,
) -> Result<Vec<Key>> {
    use rayon::prelude::*;
    let mut read = vec![];
    leaves(params, &mut read);
    let n = batch.num_rows();
    let combine = |args: &[Vec<Key>], len: usize, par: bool| -> Vec<Key> {
        if args.len() == 1 && streams.is_empty() {
            let key = |r: usize| keys::cell_key(op_key, constants, &[args[0][r]]);
            return match par {
                true => (0..len).into_par_iter().with_min_len(1024).map(key).collect(),
                false => (0..len).map(key).collect(),
            };
        }
        let width = args.len() + streams.len();
        let fill = |buf: &mut Vec<Key>, r: usize| {
            buf.clear();
            buf.extend(args.iter().map(|a| a[r]));
            buf.extend_from_slice(streams);
            keys::cell_key(op_key, constants, buf)
        };
        match par {
            true => (0..len)
                .into_par_iter()
                .with_min_len(1024)
                .map_init(|| Vec::with_capacity(width), fill)
                .collect(),
            false => {
                let mut buf = Vec::with_capacity(width);
                (0..len).map(|r| fill(&mut buf, r)).collect()
            }
        }
    };
    if read.len() > 16 && n > 0 {
        let chunk = (16384 / read.len()).clamp(32, 1024);
        let cols: Vec<_> =
            read.into_iter().map(|(c, f)| Ok((c, f, leaf(batch, c, f)?.1))).collect::<Result<_>>()?;
        let mut out = Vec::with_capacity(n);
        for start in (0..n).step_by(chunk) {
            let len = chunk.min(n - start);
            let args: Vec<Vec<Key>> = cols
                .par_iter()
                .map(|(c, f, arr)| {
                    let mut ks = keys::value_keys(arr.slice(start, len).as_ref())?;
                    apply_known(c, f, known, start, &mut ks)?;
                    Ok(ks)
                })
                .collect::<Result<_>>()?;
            out.extend(combine(&args, len, true));
        }
        return Ok(out);
    }
    let col_keys = |(c, f): (&str, &[String])| {
        let mut ks = keys::value_keys(leaf(batch, c, f)?.1.as_ref())?;
        apply_known(c, f, known, 0, &mut ks)?;
        Ok(ks)
    };
    let args: Vec<Vec<Key>> = match read.len() > 1 {
        true => read.into_par_iter().map(col_keys).collect::<Result<_>>()?,
        false => read.into_iter().map(col_keys).collect::<Result<_>>()?,
    };
    let par = n >= 2048 || n * (args.len() + streams.len()) >= 65536;
    Ok(combine(&args, n, par))
}

pub(crate) fn args(params: &[(String, Param)], batch: &RecordBatch, rows: &[usize]) -> Result<RecordBatch> {
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = params
        .iter()
        .filter(|(_, p)| !matches!(p, Param::Stream { .. }))
        .map(|(name, p)| arg(name, p, batch, rows))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len()));
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
}

fn arg(name: &str, p: &Param, batch: &RecordBatch, rows: &[usize]) -> Result<(Field, ArrayRef)> {
    let field =
        |meta: Meta, a: ArrayRef| (Field::new(name, a.data_type().clone(), true).with_metadata(meta), a);
    let template = |kind: &str, named: Vec<(Field, ArrayRef)>| -> Result<(Field, ArrayRef)> {
        let mark = |f: Field| {
            let mut meta = f.metadata().clone();
            meta.insert(TEMPLATE.to_owned(), kind.to_owned());
            f.with_metadata(meta)
        };
        let all_const = named.iter().all(|(f, _)| f.metadata().contains_key(CONSTANT));
        let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) =
            named.into_iter().map(|(f, a)| (mark(f), a)).unzip();
        let array: ArrayRef = match fields.is_empty() {
            true => Arc::new(StructArray::new_empty_fields(rows.len(), None)),
            false => Arc::new(StructArray::try_new(Fields::from(fields), arrays, None)?),
        };
        let mut outer = Meta::new();
        if all_const {
            outer.insert(CONSTANT.to_owned(), "1".to_owned());
        }
        Ok(field(outer, array))
    };
    match p {
        Param::Column { column, fields } => {
            let (meta, array) = leaf(batch, column, fields)?;
            Ok(field(meta, slice_or_take(&array, rows)?))
        }
        Param::Constant { value, hash } => {
            let (mut meta, one) =
                constant(value).map_err(|e| Error::Invalid(format!("constant {hash}: {e}")))?;
            meta.insert(CONSTANT.to_owned(), "1".to_owned());
            Ok(field(meta, take(&one, &UInt32Array::from(vec![0; rows.len()]), None)?))
        }
        Param::List(ps) => template(
            "list",
            ps.iter().enumerate().map(|(i, p)| arg(&i.to_string(), p, batch, rows)).collect::<Result<_>>()?,
        ),
        Param::Map(ps) => {
            template("map", ps.iter().map(|(k, p)| arg(k, p, batch, rows)).collect::<Result<_>>()?)
        }
        other => Err(Error::Invalid(format!("per-row calls cannot take {other:?} yet"))),
    }
}

pub(crate) fn constant(hex: &str) -> std::result::Result<(Meta, ArrayRef), String> {
    let digit = |c: u8| (c as char).to_digit(16).ok_or("not hex");
    let byte = |p: &[u8]| Ok((digit(p[0])? * 16 + digit(*p.get(1).ok_or("odd hex")?)?) as u8);
    let bytes = hex.as_bytes().chunks(2).map(byte).collect::<std::result::Result<Vec<u8>, &str>>()?;
    let mut reader = StreamReader::try_new(std::io::Cursor::new(bytes), None).map_err(|e| e.to_string())?;
    let batch = reader.next().ok_or("no value")?.map_err(|e| e.to_string())?;
    match (batch.num_rows(), batch.num_columns()) {
        (1, 1) => Ok((batch.schema().field(0).metadata().clone(), batch.column(0).clone())),
        _ => Err("not a one-row column".into()),
    }
}

pub(crate) fn tag<'a>(found: impl IntoIterator<Item = &'a Meta>, input: Option<&Field>) -> Meta {
    found.into_iter().find(|m| !m.is_empty()).or(input.map(|f| f.metadata())).cloned().unwrap_or_default()
}

pub(crate) fn with_column(
    batch: &RecordBatch,
    column: &str,
    meta: Meta,
    values: ArrayRef,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let kept = schema.fields().iter().zip(batch.columns()).filter(|(f, _)| f.name() != column);
    let (mut fields, mut columns): (Vec<FieldRef>, Vec<ArrayRef>) =
        kept.map(|(f, c)| (f.clone(), c.clone())).unzip();
    fields.push(Arc::new(Field::new(column, values.data_type().clone(), true).with_metadata(meta)));
    columns.push(values);
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

pub(crate) fn one_row() -> Result<RecordBatch> {
    let one = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one)?)
}

pub(crate) fn instance_key(op: &fg_logic::ir::OpSpec) -> Key {
    fn hashes<'a>(p: &'a Param, out: &mut Vec<&'a [u8]>) {
        match p {
            Param::Constant { hash, .. } => out.push(&hash.0),
            Param::List(ps) => ps.iter().for_each(|p| hashes(p, out)),
            Param::Map(ps) => ps.values().for_each(|p| hashes(p, out)),
            _ => {}
        }
    }
    if op.init.is_empty() {
        return op.op_key;
    }
    let mut parts = vec![&op.op_key.0[..]];
    op.init.values().for_each(|p| hashes(p, &mut parts));
    Key::derive(fg_model::ids::Domain::Cell, &parts)
}

pub(crate) fn init(op: &fg_logic::ir::OpSpec) -> Result<Option<fg_model::wire::Init>> {
    if op.init.is_empty() {
        return Ok(None);
    }
    let params: Vec<(String, Param)> = op.init.clone().into_iter().collect();
    let (instance, entry, seed) = (instance_key(op), op.entry.clone(), keys::seed(&op.op_key));
    let (body, bundle) = (args(&params, &one_row()?, &[0])?, None);
    Ok(Some(fg_model::wire::Init { instance, entry, seed, body, bundle }))
}

pub(crate) fn call(
    op: &fg_logic::ir::OpSpec,
    key: Key,
    args: RecordBatch,
    params: &[(String, Param)],
) -> Call {
    let (op_key, seed, lang, entry) = (op.op_key, keys::seed(&key), op.lang.clone(), op.entry.clone());
    let instance = (!op.init.is_empty()).then(|| instance_key(op));
    let streams =
        params.iter().filter(|p| matches!(p.1, Param::Stream { .. })).map(|p| p.0.clone()).collect();
    let (method, tmpdir, batch) = (None, String::new(), op.exec.batch.is_some());
    Call {
        op_key,
        call_key: key,
        seed,
        lang,
        entry,
        args,
        instance,
        method,
        streams,
        tmpdir,
        batch,
        bundle: None,
    }
}

pub(crate) fn children(
    parent: (&str, &Pos, &Key),
    first: u64,
    n: usize,
    keyed: Option<&dyn Array>,
) -> Result<Vec<(String, ArrayRef)>> {
    let (id, pos, call) = parent;
    let index: Vec<u64> = (first..first + n as u64).collect();
    let keyed =
        keyed.map(|k| lance::deps::datafusion::arrow::compute::cast(k, &DataType::Utf8)).transpose()?;
    let keyed = keyed.as_ref().map(|k| k.as_string::<i32>());
    let id_of = |j: usize, i: u64| match keyed.filter(|k| k.is_valid(j)) {
        Some(k) => k.value(j).to_owned(),
        None => format!("{id}/{i}"),
    };
    let ids: StringArray = index.iter().enumerate().map(|(j, i)| Some(id_of(j, *i))).collect();
    let positions: Vec<Pos> = index.iter().map(|i| pos.child(*i as i64)).collect();
    let stamps = index.iter().map(|i| Some(keys::child_stamp(call, *i).0));
    Ok(vec![
        ("_id".into(), Arc::new(ids)),
        ("_pos".into(), Arc::new(Pos::to_arrow(&positions))),
        ("_parent".into(), Arc::new(StringArray::from(vec![id; n]))),
        ("__fg_h".into(), Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(stamps, 16)?)),
    ])
}

#[derive(Clone)]
pub(crate) struct Head {
    pub(crate) id: String,
    pub(crate) pos: Pos,
    pub(crate) call: Key,
    pub(crate) at: Row,
}

impl Head {
    pub(crate) fn places(spec: &crate::expand::Spec, batch: &RecordBatch) -> Result<(Vec<String>, Vec<Pos>)> {
        let col =
            |c: &str| batch.column_by_name(c).ok_or_else(|| Error::Invalid(format!("rows without {c}")));
        let id = lance::deps::datafusion::arrow::compute::cast(col("_id")?, &DataType::Utf8)?;
        let id = id.as_string::<i32>();
        let ids: Vec<String> = (0..batch.num_rows()).map(|i| id.value(i).to_owned()).collect();
        let pos = Pos::from_arrow(col("_pos")?.as_list::<i32>())?;
        let pos = match spec.rank {
            Some(k) => pos.into_iter().map(|p| Pos([&[k][..], &p.0].concat())).collect(),
            None => pos,
        };
        Ok((ids, pos))
    }
}

pub(crate) const CHUNK_ROWS: usize = 65536;
pub(crate) const CHUNK_BYTES: usize = 8 << 20;

pub(crate) fn bytes(rows: &RecordBatch) -> usize {
    rows.columns().iter().map(|c| c.to_data().get_slice_memory_size().unwrap_or(0)).sum()
}

pub(crate) fn split(records: RecordBatch) -> Vec<RecordBatch> {
    let (n, bytes) = (records.num_rows(), bytes(&records).max(1));
    let per = CHUNK_ROWS.min(n * CHUNK_BYTES / bytes).max(1);
    (0..n).step_by(per).map(|i| records.slice(i, per.min(n - i))).collect()
}

pub(crate) fn mismatch(sent: &[Key], again: &[Key], from: usize) -> Option<usize> {
    sent.iter().skip(from).zip(again).position(|(a, b)| a != b).map(|i| from + i)
}

pub(crate) fn records(body: RecordBatch) -> Result<RecordBatch> {
    let kind = body.schema().metadata().get(TYPE).cloned();
    match (body.num_columns(), body.column_by_name("value").map(|v| v.data_type().is_nested())) {
        (1, Some(true)) => kinded(RecordBatch::from(body.column(0).as_struct().clone()), kind),
        _ => kinded(body, kind),
    }
}

pub(crate) fn typed(body: RecordBatch) -> Result<RecordBatch> {
    let kind = body.schema().metadata().get(TYPE).cloned();
    kinded(body, kind)
}

fn kinded(body: RecordBatch, kind: Option<String>) -> Result<RecordBatch> {
    let Some(kind) = kind else { return Ok(body) };
    with_column(
        &body,
        "__fg_type",
        Default::default(),
        Arc::new(StringArray::from(vec![kind; body.num_rows()])),
    )
}

pub(crate) fn seeded(args: RecordBatch, keys: impl Iterator<Item = Key>) -> Result<RecordBatch> {
    let seeds: ArrayRef = Arc::new(arrow_array::UInt64Array::from_iter_values(keys.map(|k| keys::seed(&k))));
    let mut fields = args.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("__fg_seed", DataType::UInt64, false)));
    let columns = args.columns().iter().cloned().chain([seeds]).collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
#[path = "tests/stamp.rs"]
mod tests;
