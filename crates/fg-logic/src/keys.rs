//! Op keys, cell keys, recipe keys, stream, bucket and group keys, row stamps, `_id` hashes,
//! literal digests, argument value hashes and call seeds (docs/contracts.md §6).
//!
//! Python computes the same keys (golden: `tests/testdata/keys.jsonl`):
//! - `op_key = Key::derive(Op, [code, lock, shape])`: the walker's code digest (reached code,
//!   constants, init arguments), the worker lockfile digest and the op shape metadata, each opaque
//!   bytes from the client. Placement options never enter.
//! - `cell_key = Key::derive(Cell, [op_key, constants, arg_0, …, arg_n])`: the call-site constants
//!   and argument kinds as one opaque digest, then the hash of each argument value read.
//! - `value_keys`: the hash of an argument value is `Key::derive(Cell, ["value", "null"])` for
//!   a null (type-independent so widening `Null → Int64 → Float64` keeps cache hits) and
//!   `Key::derive(Cell, ["value", tag, "=", bytes])` otherwise, so it depends on the
//!   logical value only, never on chunking, offsets, view layout or dictionary encoding. `tag` is
//!   the Arrow C data interface format of the logical type: every string type is `u`, every binary
//!   `z`, a dictionary its value type's tag; a list of any layout is `+l(<item>)`, a struct
//!   `+s(<len>:<name><tag>,…)` and a map `+m(<key>,<value>)`. `bytes` are a fixed-width value's
//!   little-endian bytes (a bool is one byte; floats keep their bits, so -0.0 and each NaN payload
//!   differ), a string's or binary's bytes, a list's element keys, a struct's field keys in order,
//!   and a map's entries as key key ‖ value key, sorted. A blob cell (O-D3, `formats::is_blob`)
//!   is keyed as the struct `{hash, name}`: `at` says where one copy sits, not what the value is.
//!   Hand-written: a key must not change with the Arrow version; Python calls it through
//!   `_native.value_keys`.
//! - `seed(key)`: the first 8 bytes, little-endian, of `BLAKE3("fg-seed" ‖ key)`, unframed. A row
//!   call is seeded by its cell key, a chain by its call key and then by each closed link's key.

use crate::ir::Param;
use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use fg_model::ids::{Domain, Key, TableId};
use fg_model::{Error, Result};

pub fn op_key(code: &[u8], lock: &[u8], shape: &[u8]) -> Key {
    Key::derive(Domain::Op, &[code, lock, shape])
}

/// The identity of a recipe, its coverage and its cell runs: an op key under its constants and its
/// argument binding (`binding`; empty for a call that reads no column or value).
pub fn recipe_key(op_key: &Key, constants: &[u8], binding: &[u8]) -> Key {
    match binding.is_empty() {
        true => Key::derive(Domain::Recipe, &[&op_key.0, constants]),
        false => Key::derive(Domain::Recipe, &[&op_key.0, constants, binding]),
    }
}

/// Which columns and values a call binds where, as bytes for `recipe_key`: each leaf of
/// `params` (in name order), with its field path.
pub fn binding<'a>(params: impl IntoIterator<Item = &'a crate::ir::Param>) -> Vec<u8> {
    let mut leaves = vec![];
    params.into_iter().for_each(|p| p.leaves(&mut leaves));
    let mut out = vec![];
    for leaf in leaves {
        let (kind, name, fields) = match leaf {
            crate::ir::Param::Column { column, fields } => ("c", column, fields),
            crate::ir::Param::Value { value, fields } => ("v", value, fields),
            _ => continue,
        };
        for part in [kind, name.as_str()].into_iter().chain(fields.iter().map(String::as_str)) {
            out.extend((part.len() as u32).to_le_bytes());
            out.extend(part.as_bytes());
        }
        out.push(0xff);
    }
    out
}

/// A stream parameter's key: the table, and the column or empty (K19).
pub fn stream_key(table: TableId, column: Option<&str>) -> Key {
    let column = column.unwrap_or("").as_bytes();
    Key::derive(Domain::Cell, &[b"table", &table.0.to_le_bytes(), column])
}

/// A stream a per-row or 1→N call reads, at the committed version it reads (K19): its cells key
/// on it, so a change of the stream recomputes the rows. A chain keeps `stream_key`.
pub fn stream_key_at(table: TableId, column: Option<&str>, version: u64) -> Key {
    Key::derive(Domain::Cell, &[&stream_key(table, column).0, b"at", &version.to_le_bytes()])
}

/// The streams `params` read, keyed at the versions `at` gives (K19 `stream_key_at`), in order;
/// none while one has none.
pub fn streams_at<'a>(
    params: impl IntoIterator<Item = &'a Param>,
    at: impl Fn(&str) -> Option<(TableId, Option<u64>)>,
) -> Option<Vec<Key>> {
    let key = |p: &Param| match p {
        Param::Stream { table, column, .. } => {
            Some(at(table).map(|(t, v)| stream_key_at(t, column.as_deref(), v.unwrap_or(0))))
        }
        _ => None,
    };
    params.into_iter().filter_map(key).collect()
}

/// A recipe as read (K19): with the streams its call reads at their versions (`stream_key_at`),
/// which coverage holds, so a moved stream opens it. The recipe itself when it reads none.
pub fn recipe_at(recipe: Key, streams: &[Key]) -> Key {
    let parts = [&b"read"[..], &recipe.0[..]].into_iter().chain(streams.iter().map(|s| &s.0[..]));
    let parts: Vec<&[u8]> = parts.collect();
    if streams.is_empty() { recipe } else { Key::derive(Domain::Cell, &parts) }
}

/// The current recipes (`recipes`) of the columns of `over` that a 1→N op's `params` read, by
/// column name: its recipe as read takes them after its streams (`recipe_at`), so redefining a
/// column it reads re-opens what it expanded, though the input's Lance version stays.
pub fn read_recipes<'a>(
    params: impl IntoIterator<Item = &'a Param>,
    over: TableId,
    recipes: &[fg_model::record::Recipe],
) -> Vec<Key> {
    let mut leaves = vec![];
    params.into_iter().for_each(|p| p.leaves(&mut leaves));
    let mut wanted: std::collections::BTreeSet<&str> = leaves
        .iter()
        .filter_map(|l| match l {
            Param::Column { column, .. } => Some(column.as_str()),
            _ => None,
        })
        .collect();
    let table: Vec<_> = recipes.iter().filter(|r| r.table_id == over).collect();
    loop {
        let before = wanted.len();
        for r in &table {
            if wanted.contains(r.column_name.as_str()) {
                wanted.extend(r.args.0.iter().map(String::as_str));
            }
        }
        if wanted.len() == before {
            break;
        }
    }
    let mut read: Vec<_> = table.into_iter().filter(|r| wanted.contains(r.column_name.as_str())).collect();
    read.sort_by(|a, b| a.column_name.cmp(&b.column_name));
    read.into_iter().map(|r| r.recipe).collect()
}

/// The call key of bucket `b` of a `by=` call (K19).
pub fn bucket_key(call: &Key, b: u32) -> Key {
    Key::derive(Domain::Cell, &[&call.0, b"bucket", &b.to_le_bytes()])
}

/// The call key of an `n`-rank group (K19).
pub fn group_key(call: &Key, n: u32) -> Key {
    Key::derive(Domain::Cell, &[&call.0, b"ranks", &n.to_le_bytes()])
}

/// `__fg_h` of row `i` of an editable or appended block.
pub fn row_stamp(block: i64, i: u64) -> Key {
    Key::derive(Domain::Stamp, &[&block.to_le_bytes(), &i.to_le_bytes()])
}

/// `__fg_h` of child `i` of a 1→N call.
pub fn child_stamp(parent_call: &Key, i: u64) -> Key {
    Key::derive(Domain::Stamp, &[&parent_call.0, &i.to_le_bytes()])
}

/// `__fg_h` of yield `i` of a chain link, after the previous link and the running input digest.
pub fn yield_stamp(prev_link: &Key, input_digest: &[u8; 16], i: u64) -> Key {
    Key::derive(Domain::Stamp, &[&prev_link.0, input_digest, &i.to_le_bytes()])
}

/// The `_id` hash of a user-keyed row.
pub fn id_hash(id: &str) -> Key {
    Key::derive(Domain::Id, &[id.as_bytes()])
}

/// O-D9: a literal table's digest: per column in schema order (`_id` first), its name and the
/// value keys of its values.
pub fn literal_digest(batch: &RecordBatch) -> Result<Key> {
    let schema = batch.schema();
    let mut order: Vec<usize> = (0..batch.num_columns()).collect();
    order.sort_by_key(|&i| schema.field(i).name() != "_id");
    let mut parts: Vec<Vec<u8>> = vec![b"literal".to_vec()];
    for i in order {
        parts.push(schema.field(i).name().as_bytes().to_vec());
        parts.push(value_keys(batch.column(i))?.iter().flat_map(|k| k.0).collect());
    }
    Ok(Key::derive(Domain::Cell, &parts.iter().map(Vec::as_slice).collect::<Vec<_>>()))
}

pub fn cell_key(op_key: &Key, constants: &[u8], args: &[Key]) -> Key {
    let parts = [&op_key.0[..], constants].into_iter();
    let parts: Vec<&[u8]> = parts.chain(args.iter().map(|a| &a.0[..])).collect();
    Key::derive(Domain::Cell, &parts)
}

/// The tag of a logical type in `value_keys`.
fn tag(t: &DataType) -> Result<String> {
    let unit = |u: &TimeUnit| ["s", "m", "u", "n"][*u as usize];
    Ok(match t {
        DataType::Dictionary(_, v) => tag(v)?,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "u".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "z".into(),
        DataType::FixedSizeBinary(n) => format!("w:{n}"),
        DataType::Date32 => "tdD".into(),
        DataType::Date64 => "tdm".into(),
        DataType::Time32(u) | DataType::Time64(u) => format!("tt{}", unit(u)),
        DataType::Timestamp(u, tz) => format!("ts{}:{}", unit(u), tz.as_deref().unwrap_or("")),
        DataType::Duration(u) => format!("tD{}", unit(u)),
        DataType::Interval(i) => ["tiM", "tiD", "tin"][*i as usize].into(),
        DataType::Decimal32(p, s) => format!("d:{p},{s},32"),
        DataType::Decimal64(p, s) => format!("d:{p},{s},64"),
        DataType::Decimal128(p, s) => format!("d:{p},{s}"),
        DataType::Decimal256(p, s) => format!("d:{p},{s},256"),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => format!("+l({})", tag(f.data_type())?),
        DataType::Struct(fs) => {
            let field = |f: &arrow_schema::FieldRef| {
                Ok(format!("{}:{}{}", f.name().len(), f.name(), tag(f.data_type())?))
            };
            let fs = &fs[..keyed_fields(t)];
            format!("+s({})", fs.iter().map(field).collect::<Result<Vec<_>>>()?.join(","))
        }
        DataType::Map(f, _) => {
            let DataType::Struct(kv) = f.data_type() else { unreachable!("map entries are structs") };
            format!("+m({},{})", tag(kv[0].data_type())?, tag(kv[1].data_type())?)
        }
        DataType::Null => "n".into(),
        DataType::Boolean => "b".into(),
        DataType::Int8 => "c".into(),
        DataType::UInt8 => "C".into(),
        DataType::Int16 => "s".into(),
        DataType::UInt16 => "S".into(),
        DataType::Int32 => "i".into(),
        DataType::UInt32 => "I".into(),
        DataType::Int64 => "l".into(),
        DataType::UInt64 => "L".into(),
        DataType::Float16 => "e".into(),
        DataType::Float32 => "f".into(),
        DataType::Float64 => "g".into(),
        t => return Err(Error::Invalid(format!("arguments of type {t} cannot be keyed"))),
    })
}

/// The hash of each value of `col` (see the module doc), in parallel parts of 1,024 rows.
pub fn value_keys(col: &dyn Array) -> Result<Vec<Key>> {
    use rayon::prelude::*;
    const PART: usize = 1 << 10;
    if col.len() <= PART {
        return keys_of(col);
    }
    let starts: Vec<usize> = (0..col.len()).step_by(PART).collect();
    let part = |s: &usize| keys_of(col.slice(*s, PART.min(col.len() - s)).as_ref());
    Ok(starts.par_iter().map(part).collect::<Result<Vec<_>>>()?.concat())
}

fn keys_of(col: &dyn Array) -> Result<Vec<Key>> {
    let (t, n, data) = (tag(col.data_type())?, col.len(), col.to_data());
    Ok(match col.data_type() {
        DataType::Dictionary(..) => {
            let d = col.as_any_dictionary();
            let values = value_keys(d.values().as_ref())?;
            let at = d.normalized_keys();
            (0..n).map(|r| if col.is_null(r) { null() } else { values[at[r]] }).collect()
        }
        DataType::Null => vec![null(); n],
        DataType::Boolean => keyed(col, &t, |r, o| o.push(col.as_boolean().value(r) as u8)),
        DataType::Utf8 => keyed(col, &t, |r, o| o.extend(col.as_string::<i32>().value(r).as_bytes())),
        DataType::LargeUtf8 => keyed(col, &t, |r, o| o.extend(col.as_string::<i64>().value(r).as_bytes())),
        DataType::Utf8View => keyed(col, &t, |r, o| o.extend(col.as_string_view().value(r).as_bytes())),
        DataType::Binary => keyed(col, &t, |r, o| o.extend(col.as_binary::<i32>().value(r))),
        DataType::LargeBinary => keyed(col, &t, |r, o| o.extend(col.as_binary::<i64>().value(r))),
        DataType::BinaryView => keyed(col, &t, |r, o| o.extend(col.as_binary_view().value(r))),
        DataType::FixedSizeBinary(_) => keyed(col, &t, |r, o| o.extend(col.as_fixed_size_binary().value(r))),
        DataType::List(_) => {
            list(col, &t, col.as_list::<i32>().values(), col.as_list::<i32>().value_offsets())?
        }
        DataType::LargeList(_) => {
            list(col, &t, col.as_list::<i64>().values(), col.as_list::<i64>().value_offsets())?
        }
        DataType::ListView(_) => {
            let l = col.as_list_view::<i32>();
            let child = value_keys(l.values().as_ref())?;
            let at = |r: usize| l.value_offset(r) as usize..(l.value_offset(r) + l.value_size(r)) as usize;
            keyed(col, &t, |r, o| child[at(r)].iter().for_each(|k| o.extend(k.0)))
        }
        DataType::FixedSizeList(_, size) => {
            let (l, size) = (col.as_fixed_size_list(), *size as usize);
            let child = value_keys(l.values().as_ref())?;
            keyed(col, &t, |r, o| {
                child[l.value_offset(r) as usize..][..size].iter().for_each(|k| o.extend(k.0))
            })
        }
        DataType::Struct(_) => {
            let columns = &col.as_struct().columns()[..keyed_fields(col.data_type())];
            let fields: Vec<Vec<Key>> = columns.iter().map(|c| value_keys(c)).collect::<Result<_>>()?;
            keyed(col, &t, |r, o| fields.iter().for_each(|f| o.extend(f[r].0)))
        }
        DataType::Map(..) => {
            let m = col.as_map();
            let (keys, values) = (value_keys(m.keys())?, value_keys(m.values())?);
            let offsets = m.value_offsets();
            keyed(col, &t, |r, o| {
                let range = offsets[r] as usize..offsets[r + 1] as usize;
                let mut pairs: Vec<[u8; 32]> =
                    range.map(|e| [keys[e].0, values[e].0].concat().try_into().unwrap()).collect();
                pairs.sort();
                pairs.iter().for_each(|p| o.extend(p));
            })
        }
        ty if ty.is_primitive() => {
            let w = ty.primitive_width().expect("primitive types have a width");
            let values = &data.buffers()[0].as_slice()[data.offset() * w..];
            keyed(col, &t, |r, o| o.extend(&values[r * w..(r + 1) * w]))
        }
        _ => unreachable!("tag refuses the other types"),
    })
}

/// How many leading fields of a struct its key covers: a blob keys without its trailing `at`.
fn keyed_fields(t: &DataType) -> usize {
    let DataType::Struct(fs) = t else { unreachable!("called on structs") };
    fs.len() - usize::from(fg_model::formats::is_any_blob(fs))
}

fn null() -> Key {
    Key::derive(Domain::Cell, &[b"value", b"null"])
}

/// The key of each row: null, or `put` writes its bytes.
fn keyed(col: &dyn Array, tag: &str, put: impl Fn(usize, &mut Vec<u8>)) -> Vec<Key> {
    let nulls = col.logical_nulls();
    let mut bytes = vec![];
    let key = |r: usize| match nulls.as_ref().is_some_and(|n| n.is_null(r)) {
        true => null(),
        false => {
            bytes.clear();
            put(r, &mut bytes);
            Key::derive(Domain::Cell, &[b"value", tag.as_bytes(), b"=", &bytes])
        }
    };
    (0..col.len()).map(key).collect()
}

/// The keys of a list with offsets: each row's element keys; only the elements in reach are hashed.
fn list<O: OffsetSizeTrait>(
    col: &dyn Array,
    tag: &str,
    values: &dyn Array,
    offsets: &[O],
) -> Result<Vec<Key>> {
    let (lo, hi) = (offsets[0].as_usize(), offsets[offsets.len() - 1].as_usize());
    let child = value_keys(&values.slice(lo, hi - lo))?;
    let at = |r: usize| offsets[r].as_usize() - lo..offsets[r + 1].as_usize() - lo;
    Ok(keyed(col, tag, |r, o| child[at(r)].iter().for_each(|k| o.extend(k.0))))
}

pub fn seed(key: &Key) -> u64 {
    let hash = blake3::Hasher::new().update(b"fg-seed").update(&key.0).finalize();
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

#[cfg(test)]
#[path = "tests/keys.rs"]
mod tests;
