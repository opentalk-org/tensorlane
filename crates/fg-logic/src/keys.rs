//! Op keys, cell keys, argument value hashes and call seeds.
//!
//! Python computes the same keys (golden: `tests/testdata/keys.jsonl`):
//! - `op_key = Key::derive(Op, [code, lock, shape])`: the walker's code digest (reached code,
//!   constants, init arguments), the worker lockfile digest and the op shape metadata, each opaque
//!   bytes from the client. Placement options never enter.
//! - `cell_key = Key::derive(Cell, [op_key, constants, arg_0, …, arg_n])`: the call-site constants
//!   and argument kinds as one opaque digest, then the hash of each argument value read.
//! - `value_keys`: the hash of an argument value is `Key::derive(Cell, ["value", tag, "null"])` for
//!   a null and `Key::derive(Cell, ["value", tag, "=", bytes])` otherwise, so it depends on the
//!   logical value only, never on chunking, offsets, view layout or dictionary encoding. `tag` is
//!   the Arrow C data interface format of the logical type: every string type is `u`, every binary
//!   `z`, a dictionary its value type's tag; a list of any layout is `+l(<item>)`, a struct
//!   `+s(<len>:<name><tag>,…)` and a map `+m(<key>,<value>)`. `bytes` are a fixed-width value's
//!   little-endian bytes (a bool is one byte; floats keep their bits, so -0.0 and each NaN payload
//!   differ), a string's or binary's bytes, a list's element keys, a struct's field keys in order,
//!   and a map's entries as key key ‖ value key, sorted. Hand-written: a key must not change with
//!   the Arrow version, and Python computes it too (`fieldgraph.codec.value_keys`).
//! - `seed(key)`: the first 8 bytes, little-endian, of `BLAKE3("fg-seed" ‖ key)`, unframed. A row
//!   call is seeded by its cell key, a chain by its call key and then by each closed link's key.

use arrow_array::cast::AsArray;
use arrow_array::{Array, OffsetSizeTrait};
use arrow_schema::{DataType, TimeUnit};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};

pub fn op_key(code: &[u8], lock: &[u8], shape: &[u8]) -> Key {
    Key::derive(Domain::Op, &[code, lock, shape])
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

/// The hash of each value of `col` (see the module doc).
pub fn value_keys(col: &dyn Array) -> Result<Vec<Key>> {
    let (t, n, data) = (tag(col.data_type())?, col.len(), col.to_data());
    Ok(match col.data_type() {
        DataType::Dictionary(..) => {
            let d = col.as_any_dictionary();
            let values = value_keys(d.values().as_ref())?;
            let at = d.normalized_keys();
            (0..n).map(|r| if col.is_null(r) { null(&t) } else { values[at[r]] }).collect()
        }
        DataType::Null => vec![null(&t); n],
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
            let fields: Vec<Vec<Key>> =
                col.as_struct().columns().iter().map(|c| value_keys(c)).collect::<Result<_>>()?;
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

fn null(tag: &str) -> Key {
    Key::derive(Domain::Cell, &[b"value", tag.as_bytes(), b"null"])
}

/// The key of each row: null, or `put` writes its bytes.
fn keyed(col: &dyn Array, tag: &str, put: impl Fn(usize, &mut Vec<u8>)) -> Vec<Key> {
    let nulls = col.logical_nulls();
    let mut bytes = vec![];
    let key = |r: usize| match nulls.as_ref().is_some_and(|n| n.is_null(r)) {
        true => null(tag),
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
