//! Row and call identities (contracts §6): the cell key of each row's call, the argument batch a
//! call sends (K10), and the `__fg_h` row stamps and child `_id`/`_pos` of 1→N output, cut into
//! chunks and reconciled with what a failed attempt sent; and where cells are already: coverage
//! and the cache's hits.
//!
//! A call's arguments are one column per IR parameter, in name order, named by the parameter: a
//! `Column` leaf is the input column (or a field path into it), a `Constant` is its one-row value
//! repeated, and a `List`/`Map` template is a struct column (fields `0,1,…` or the map keys, field
//! metadata `fg.template`) that the worker's codec rebuilds. Only leaves enter the cell key;
//! constants enter through the IR node's `constants` digest.

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, RecordBatch, StringArray, StructArray, UInt32Array,
};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema};
use fg_logic::commit::{Decision, per_row};
use fg_logic::ir::Param;
use fg_logic::keys;
use fg_model::formats::{CellRun, Loc, Row};
use fg_model::ids::{FileId, FileName, Key, Pos};
use fg_model::record::{Coverage, File};
use fg_model::{Error, Result};
use fg_store::cellrun_io::{self, Ref};
use fg_store::keymap::{self, Run};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::compute::{concat_batches, take};
use lance::deps::datafusion::arrow::ipc::reader::StreamReader;
use std::collections::HashMap;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::Mutex;

/// The template metadata key of struct argument columns.
const TEMPLATE: &str = "fg.template";
const CONSTANT: &str = "fg.constant";

/// The column a `Column` or `Value` leaf reads, through its field path.
/// The leaf's column with its field metadata (the codec's tag).
fn leaf(batch: &RecordBatch, column: &str, fields: &[String]) -> Result<(Meta, ArrayRef)> {
    let missing = || Error::Invalid(format!("rows without argument column {column}"));
    let i = batch.schema().index_of(column).map_err(|_| missing())?;
    let (mut meta, mut array) = (batch.schema().field(i).metadata().clone(), batch.column(i).clone());
    for f in fields {
        let s = array.as_struct_opt().ok_or_else(|| Error::Invalid(format!("{column}.{f}: not a struct")))?;
        let no_field = || Error::Invalid(format!("{column} has no field {f}"));
        let (i, field) = s.fields().find(f).ok_or_else(no_field)?;
        (meta, array) = (field.metadata().clone(), s.column(i).clone());
    }
    Ok((meta, array))
}

type Meta = HashMap<String, String>;

/// The columns and values each call reads, in parameter name order, then template order.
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

/// The cell key of each row of `batch`: the op key, the call-site constants and the hash of each
/// leaf value.
pub(crate) fn cell_keys(
    op_key: &Key,
    constants: &[u8],
    params: &[(String, Param)],
    batch: &RecordBatch,
) -> Result<Vec<Key>> {
    let mut read = vec![];
    leaves(params, &mut read);
    let args = read.into_iter().map(|(c, f)| keys::value_keys(leaf(batch, c, f)?.1.as_ref()));
    let args: Vec<Vec<Key>> = args.collect::<Result<_>>()?;
    let row = |r: usize| args.iter().map(|a| a[r]).collect::<Vec<Key>>();
    Ok((0..batch.num_rows()).map(|r| keys::cell_key(op_key, constants, &row(r))).collect())
}

/// The argument batch of a call over `rows` of `batch`; each argument keeps its column's field
/// metadata, the codec's tag.
pub(crate) fn args(params: &[(String, Param)], batch: &RecordBatch, rows: &[usize]) -> Result<RecordBatch> {
    let picked = UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32));
    let (fields, columns): (Vec<Field>, Vec<ArrayRef>) = params
        .iter()
        .map(|(name, p)| arg(name, p, batch, &picked))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
}

fn arg(name: &str, p: &Param, batch: &RecordBatch, rows: &UInt32Array) -> Result<(Field, ArrayRef)> {
    let field =
        |meta: Meta, a: ArrayRef| (Field::new(name, a.data_type().clone(), true).with_metadata(meta), a);
    let template = |kind: &str, named: Vec<(Field, ArrayRef)>| -> Result<(Field, ArrayRef)> {
        let mark = |f: Field| {
            let mut meta = f.metadata().clone();
            meta.insert(TEMPLATE.to_owned(), kind.to_owned());
            f.with_metadata(meta)
        };
        let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) =
            named.into_iter().map(|(f, a)| (mark(f), a)).unzip();
        let array: ArrayRef = match fields.is_empty() {
            true => Arc::new(StructArray::new_empty_fields(rows.len(), None)),
            false => Arc::new(StructArray::try_new(Fields::from(fields), arrays, None)?),
        };
        Ok(field(Meta::new(), array))
    };
    match p {
        Param::Column { column, fields } => {
            let (meta, array) = leaf(batch, column, fields)?;
            Ok(field(meta, take(&array, rows, None)?))
        }
        Param::Constant { value, hash } => {
            let (mut meta, one) =
                constant(value).map_err(|e| Error::Invalid(format!("constant {hash}: {e}")))?;
            meta.insert(CONSTANT.to_owned(), "1".to_owned()); // a batched call takes it once, not as a list
            Ok(field(meta, take(&one, &UInt32Array::from(vec![0; rows.len()]), None)?))
        }
        Param::List(ps) => {
            let named = ps.iter().enumerate().map(|(i, p)| arg(&i.to_string(), p, batch, rows));
            template("list", named.collect::<Result<_>>()?)
        }
        Param::Map(ps) => {
            template("map", ps.iter().map(|(k, p)| arg(k, p, batch, rows)).collect::<Result<_>>()?)
        }
        other => Err(Error::Invalid(format!("per-row calls cannot take {other:?} yet"))),
    }
}

/// A constant's one-row column from the codec's IPC encoding, in hex (K11).
pub(crate) fn constant(hex: &str) -> std::result::Result<(Meta, ArrayRef), String> {
    let digit = |c: u8| (c as char).to_digit(16).ok_or("not hex");
    let pairs = hex.as_bytes().chunks(2);
    let byte = |p: &[u8]| Ok((digit(p[0])? * 16 + digit(*p.get(1).ok_or("odd hex")?)?) as u8);
    let bytes = pairs.map(byte).collect::<std::result::Result<Vec<u8>, &str>>()?;
    let mut reader = StreamReader::try_new(std::io::Cursor::new(bytes), None).map_err(|e| e.to_string())?;
    let batch = reader.next().ok_or("no value")?.map_err(|e| e.to_string())?;
    match (batch.num_rows(), batch.num_columns()) {
        (1, 1) => Ok((batch.schema().field(0).metadata().clone(), batch.column(0).clone())),
        _ => Err("not a one-row column".into()),
    }
}

/// `batch` with `column` set to `values`, replaced in place or appended.
/// A stage column's codec tag: the first one a worker replied or a hit stored, else its input's.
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

/// The `Init` a class op's calls run on (its init arguments, one row), keyed by its op key; `None`
/// for a function.
pub(crate) fn init(op: &fg_logic::ir::OpSpec) -> Result<Option<fg_model::wire::Init>> {
    if op.init.is_empty() {
        return Ok(None);
    }
    let params: Vec<(String, Param)> = op.init.clone().into_iter().collect();
    let one = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
    let row = RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::empty()), vec![], &one)?;
    let (instance, entry, seed) = (op.op_key, op.entry.clone(), keys::seed(&op.op_key));
    Ok(Some(fg_model::wire::Init { instance, entry, seed, body: args(&params, &row, &[0])? }))
}

/// The call of `op` over `args`, keyed and seeded by `key`.
pub(crate) fn call(op: &fg_logic::ir::OpSpec, key: Key, args: RecordBatch) -> fg_model::wire::Call {
    let (op_key, seed, lang, entry) = (op.op_key, keys::seed(&key), op.lang.clone(), op.entry.clone());
    let instance = (!op.init.is_empty()).then_some(op.op_key);
    let (method, streams, tmpdir, batch) = (None, vec![], String::new(), op.exec.batch.is_some());
    let call_key = key;
    fg_model::wire::Call {
        op_key,
        call_key,
        seed,
        lang,
        entry,
        args,
        instance,
        method,
        streams,
        tmpdir,
        batch,
    }
}

/// The 1→N children of a parent: `_id` (the `key=` field of each record; where it is missing or
/// null, the parent `_id`, `/` and the child index), `_pos` (`P ++ [i]`), `_parent` and `__fg_h` (`H(parent call key, i)`), for
/// children `first..first + n`.
pub(crate) fn children(
    parent: (&str, &Pos, &Key),
    first: u64,
    n: usize,
    keyed: Option<&dyn Array>,
) -> Result<Vec<(String, ArrayRef)>> {
    let (id, pos, call) = parent;
    let index = (first..first + n as u64).collect::<Vec<u64>>();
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

/// A parent row: its `_id`, `_pos`, call key and address.
#[derive(Clone)]
pub(crate) struct Head {
    pub(crate) id: String,
    pub(crate) pos: Pos,
    pub(crate) call: Key,
    pub(crate) at: Row,
}

impl Head {
    pub(crate) fn of(spec: &crate::expand::Spec, row: &RecordBatch) -> Result<Head> {
        let column =
            |c: &str| row.column_by_name(c).ok_or_else(|| Error::Invalid(format!("rows without {c}")));
        let call = cell_keys(&spec.op.op_key, &spec.constants, &spec.params, row)?[0];
        let id = lance::deps::datafusion::arrow::compute::cast(column("_id")?, &DataType::Utf8)?;
        let id = id.as_string::<i32>().value(0).to_owned();
        let pos = Pos::from_arrow(column("_pos")?.as_list::<i32>())?.remove(0);
        let pos = spec.rank.map_or(pos.clone(), |k| Pos([&[k][..], &pos.0].concat()));
        let addr = column(crate::cell::ADDR)?.as_primitive::<arrow_array::types::UInt64Type>().value(0);
        Ok(Head { id, pos, call, at: Row { file: FileId(addr >> 32), row: addr as u32 } })
    }
}

/// Rows a 1→N chunk holds at most; it also closes once it holds `CHUNK_BYTES`.
pub(crate) const CHUNK_ROWS: usize = 1024;
pub(crate) const CHUNK_BYTES: usize = 8 << 20;

/// A parent's yields not yet in a chunk.
#[derive(Default)]
pub(crate) struct Chunker {
    pending: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
}

impl Chunker {
    /// Adds records; returns the chunks that reached a limit, each of at most `CHUNK_ROWS` rows.
    pub(crate) fn push(&mut self, records: RecordBatch) -> Result<Vec<RecordBatch>> {
        (self.rows, self.bytes) =
            (self.rows + records.num_rows(), self.bytes + records.get_array_memory_size());
        self.pending.push(records);
        if self.rows < CHUNK_ROWS && self.bytes < CHUNK_BYTES {
            return Ok(vec![]);
        }
        let all = self.take()?.expect("records are pending");
        let mut chunks: Vec<RecordBatch> = (0..all.num_rows())
            .step_by(CHUNK_ROWS)
            .map(|i| all.slice(i, CHUNK_ROWS.min(all.num_rows() - i)))
            .collect();
        if chunks.len() > 1 && chunks.last().is_some_and(|c| c.num_rows() < CHUNK_ROWS) {
            let rest = chunks.pop().expect("a last chunk");
            (self.rows, self.bytes) = (rest.num_rows(), rest.get_array_memory_size());
            self.pending.push(rest);
        }
        Ok(chunks)
    }

    /// The records pending, as one chunk.
    pub(crate) fn take(&mut self) -> Result<Option<RecordBatch>> {
        let pending = std::mem::take(&mut self.pending);
        (self.rows, self.bytes) = (0, 0);
        match pending.first() {
            None => Ok(None),
            Some(first) => Ok(Some(concat_batches(&first.schema(), &pending)?)),
        }
    }
}

/// Where a retry's children `again`, from index `from`, first differ from the `sent` ones.
pub(crate) fn mismatch(sent: &[Key], again: &[Key], from: usize) -> Option<usize> {
    sent.iter().skip(from).zip(again).position(|(a, b)| a != b).map(|i| from + i)
}

/// The records of a yield: the fields of a struct `value` column, else its columns.
pub(crate) fn records(body: RecordBatch) -> Result<RecordBatch> {
    match (body.num_columns(), body.column_by_name("value").map(|v| v.data_type().is_nested())) {
        (1, Some(true)) => Ok(RecordBatch::from(body.column(0).as_struct().clone())),
        _ => Ok(body),
    }
}

/// Bytes of cell values a stage keeps of the runs it read for hits.
const HIT_BUDGET: usize = 64 << 20;

/// What `covered` reads of a coverage row: the fragment ids in `files_read`.
fn fragment(name: &str) -> Option<FileId> {
    match name.parse() {
        Ok(FileName::Fragment(id)) => Some(id),
        _ => None,
    }
}

/// The fragments where every row has a cell of the stage's recipe (or a kept one).
pub(crate) fn covered(stage: &crate::stages::Stage) -> BTreeSet<FileId> {
    let binding = keys::binding(stage.params.iter().map(|p| &p.1));
    let recipes: Vec<Key> =
        stage.keys.iter().map(|k| keys::recipe_key(k, &stage.constants, &binding)).collect();
    let ours = |c: &&Coverage| c.column_name == stage.column && recipes.contains(&c.recipe);
    let covered = stage.coverage.iter().filter(ours).filter(|c| {
        let read: Vec<FileId> = c.files_read.split(',').filter_map(fragment).collect();
        per_row(Some((c.op_key, &read)), &[c.fragment], &stage.keys, None) == Decision::Covered
    });
    covered.map(|c| c.fragment).collect()
}

/// A stage's cache: its key-map runs, and the cell runs it read for hits, least recent first,
/// holding at most `budget` bytes of values (one run at least).
pub(crate) struct Hits {
    cache: Vec<File>,
    runs: Vec<Run>,
    pub(crate) read: Mutex<VecDeque<(FileId, Arc<CellRun>)>>,
    pub(crate) budget: usize,
}

impl Hits {
    pub(crate) fn new(store: &Store, cache: &[File]) -> Hits {
        let run = |f: &File| Run {
            path: format!("{}/data/c{}.lance", store.table_path(f.table_id), f.id.0).into(),
            tail: f.tail_start..f.tail_end,
        };
        let (runs, cache) = (cache.iter().map(run).collect(), cache.to_vec());
        Hits { cache, runs, read: Mutex::default(), budget: HIT_BUDGET }
    }

    /// Where each key's value is, if a run holds it.
    pub(crate) async fn probe(&self, store: &Store, keys: &[Key]) -> Result<Vec<Option<Loc>>> {
        match self.runs.is_empty() || keys.is_empty() {
            true => Ok(vec![None; keys.len()]),
            false => keymap::lookup::<Loc>(store, &self.runs, keys).await,
        }
    }

    /// The cache run `id`.
    pub(crate) fn run(&self, id: FileId) -> Option<&File> {
        self.cache.iter().find(|f| f.id == id)
    }

    /// A hit's value from its cell run, and where that run holds it.
    pub(crate) async fn get(&self, store: &Store, loc: Loc) -> Result<(ArrayRef, Ref, Meta)> {
        let f = self.cache.iter().find(|f| f.id == loc.file);
        let f = f.ok_or_else(|| Error::Corrupt(format!("cache entry in unknown file c{}", loc.file.0)))?;
        let at = Ref { table: f.table_id, file: f.id, row: loc.row };
        let cached = {
            let mut read = self.read.lock().unwrap();
            let at = read.iter().position(|r| r.0 == loc.file);
            at.and_then(|i| read.remove(i)).inspect(|r| read.push_back(r.clone())).map(|r| r.1)
        };
        let run = match cached {
            Some(run) => run,
            None => {
                let run = Arc::new(cellrun_io::read(store, f).await?);
                let mut read = self.read.lock().unwrap();
                read.push_back((loc.file, run.clone()));
                let size = |r: &(FileId, Arc<CellRun>)| r.1.values.get_array_memory_size();
                let mut held: usize = read.iter().map(size).sum();
                while held > self.budget && read.len() > 1 {
                    held -= read.pop_front().as_ref().map_or(0, size);
                }
                run
            }
        };
        Ok((run.values.slice(loc.row as usize, loc.n as usize), at, run.value_meta.clone()))
    }
}

#[cfg(test)]
#[path = "tests/stamp.rs"]
mod tests;
