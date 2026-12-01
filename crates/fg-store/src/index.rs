//! `index=` key-map runs. A row's key is an 8-byte order-preserving prefix of its value, then the
//! first 8 bytes of its value key (`fg_logic::keys::value_keys`, so the key depends on the logical
//! value only). A run answers `=` and `IN` by probes, and ranges by reading the pages between the
//! bounds' prefixes (`range`). Nulls are not indexed: no comparison matches them.
//!
//! A fragment's run sits in its tail after the postings it needs: a value on one row maps to
//! `Span { off: row, len: 1 }`; a value on `n > 1` rows to `Span { off: d, len: n }`, its rows `n`
//! u32 LE that end `d` bytes before the run starts. DataFusion re-checks the rows read
//! (`Inexact`), so a prefix-and-hash collision costs a row, never a wrong answer.
//!
//! `hits` serves the overlay's pushdown of `col = v` and `col IN (…)` for `_id` and indexed columns,
//! and of `<`, `<=`, `>`, `>=` and `BETWEEN` for indexed columns.

use crate::keymap::{self, Run};
use crate::objstore::Store;
use crate::tables::{deletions, file_path, id_keys};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use fg_model::formats::Row;
use fg_model::formats::{self, PAGE, Span};
use fg_model::ids::TableId;
use fg_model::ids::{FileId, Key};
use fg_model::part::{MapKind, TailRun};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use lance::Dataset;
use lance::deps::datafusion::arrow::compute::cast;
use lance::deps::datafusion::common::ScalarValue;
use lance::deps::datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use std::collections::BTreeMap;
use std::ops::Range;

/// The prefix of each value: integers (dates and times as their integers) sign-flipped
/// big-endian, floats in IEEE total order big-endian, strings and bytes zero-padded, booleans one
/// byte. `None` for a null.
fn prefixes(col: &dyn Array) -> Result<Vec<Option<[u8; 8]>>> {
    let pad = |b: &[u8]| {
        let mut p = [0u8; 8];
        p[..b.len().min(8)].copy_from_slice(&b[..b.len().min(8)]);
        p
    };
    Ok(match col.data_type() {
        DataType::Boolean => col.as_boolean().iter().map(|v| v.map(|v| pad(&[1 + v as u8]))).collect(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let text = cast(col, &DataType::Utf8)?;
            text.as_string::<i32>().iter().map(|v| v.map(|v| pad(v.as_bytes()))).collect()
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            cast(col, &DataType::Binary)?.as_binary::<i32>().iter().map(|v| v.map(pad)).collect()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            let v = cast(col, &DataType::UInt64)?;
            v.as_primitive::<UInt64Type>().iter().map(|v| v.map(u64::to_be_bytes)).collect()
        }
        t if t.is_floating() => {
            let v = cast(col, &DataType::Float64)?;
            let order = |f: f64| {
                let b = f.to_bits();
                if b >> 63 == 1 { !b } else { b ^ 1 << 63 }
            };
            v.as_primitive::<Float64Type>().iter().map(|v| v.map(|f| order(f).to_be_bytes())).collect()
        }
        t if t.is_integer() || t.is_temporal() => {
            let v = cast(col, &DataType::Int64)?;
            let flip = |i: i64| ((i as u64) ^ 1 << 63).to_be_bytes();
            v.as_primitive::<Int64Type>().iter().map(|v| v.map(flip)).collect()
        }
        t => return Err(Error::Invalid(format!("index= over a {t} column"))),
    })
}

/// Whether `index=` can index a column of type `t`: the types `prefixes` orders, checked by
/// running it, so the check and the index never disagree.
pub fn indexable(t: &DataType) -> Result<()> {
    prefixes(arrow_array::new_empty_array(t).as_ref()).map(|_| ())
}

/// 8-byte order-preserving prefix ‖ first 8 bytes of the value key, per row; `None` for a null.
pub fn index_keys(col: &dyn Array) -> Result<Vec<Option<Key>>> {
    let hashes = fg_logic::keys::value_keys(col)?;
    let key = |(p, h): (Option<[u8; 8]>, Key)| {
        p.map(|p| Key([p, h.0[..8].try_into().unwrap()].concat().try_into().unwrap()))
    };
    Ok(prefixes(col)?.into_iter().zip(hashes).map(key).collect())
}

/// The tail bytes of a column's run on fragment `file`, from `parts` (values and the row of each;
/// a computed column's cells per op key): postings, then the run, which starts at the returned offset.
pub fn encode(parts: &[(&dyn Array, &[u32])], file: FileId) -> Result<(Vec<u8>, usize)> {
    let mut rows: BTreeMap<Key, Vec<u32>> = BTreeMap::new();
    for (col, at) in parts {
        for (row, key) in at.iter().zip(index_keys(*col)?) {
            key.into_iter().for_each(|k| rows.entry(k).or_default().push(*row));
        }
    }
    rows.values_mut().for_each(|r| (r.sort(), r.dedup()).1);
    let mut postings: Vec<u8> = vec![];
    let mut entries = Vec::with_capacity(rows.len());
    for (key, rows) in &rows {
        let (off, len) = match rows[..] {
            [row] => (u64::from(row), 1),
            _ => {
                rows.iter().for_each(|r| postings.extend(r.to_le_bytes()));
                (postings.len() as u64, rows.len() as u64)
            }
        };
        entries.push((*key, Span { pack: file, off, len }));
    }
    // An entry's `off` so far counts to the end of its rows; make it the distance to the run start.
    let end = postings.len() as u64;
    entries.iter_mut().filter(|e| e.1.len > 1).for_each(|e| e.1.off = end - e.1.off + 4 * e.1.len);
    let start = postings.len();
    postings.extend(formats::encode(&entries)?);
    Ok((postings, start))
}

/// The rows of the fragment whose run is `run` whose value has one of `keys`: one probe, then the
/// postings of the values on several rows, in parallel.
pub async fn find(store: &Store, run: &Run, keys: &[Key]) -> Result<Vec<u32>> {
    let spans = keymap::lookup::<Span>(store, std::slice::from_ref(run), keys).await?;
    rows_of(store, run, spans.into_iter().flatten().collect()).await
}

/// The keys bounding values from `lo` to `hi` (one value each; `None`: unbounded), inclusive.
/// Prefixes keep order, so the rows between them hold every value in the range and maybe more.
pub fn bounds(lo: Option<&dyn Array>, hi: Option<&dyn Array>) -> Result<(Key, Key)> {
    let prefix = |a: Option<&dyn Array>, open: u8| match a {
        Some(a) => {
            prefixes(a)?.first().copied().flatten().ok_or_else(|| Error::Invalid("a null bound".into()))
        }
        None => Ok([open; 8]),
    };
    let key = |p: [u8; 8], fill: u8| Key([p, [fill; 8]].concat().try_into().unwrap());
    Ok((key(prefix(lo, 0)?, 0), key(prefix(hi, 0xff)?, 0xff)))
}

/// The rows of the fragment whose run is `run` with a key from `lo` to `hi`: the pages the fence
/// keys place between them, in parallel, then the postings.
pub async fn range(store: &Store, run: &Run, lo: Key, hi: Key) -> Result<Vec<u32>> {
    let (footer, _) = keymap::footer::<Span>(store, run, PAGE as u64).await?;
    let first = fg_logic::commit::page(&footer, &lo).unwrap_or(0);
    let Some(last) = fg_logic::commit::page(&footer, &hi) else { return Ok(vec![]) };
    let pages = (first..=last).map(|i| {
        let r = footer.page(i);
        store.get(&run.path, run.tail.start + r.start..run.tail.start + r.end)
    });
    let mut spans = vec![];
    for page in try_join_all(pages).await? {
        let entries = formats::decode_page::<Span>(&page)?;
        spans.extend(entries.into_iter().filter(|(k, _)| lo <= *k && *k <= hi).map(|e| e.1));
    }
    rows_of(store, run, spans).await
}

/// The rows of `spans` of `run`: inline ones, and the postings of the rest read in parallel.
async fn rows_of(store: &Store, run: &Run, spans: Vec<Span>) -> Result<Vec<u32>> {
    let (one, many): (Vec<Span>, Vec<Span>) = spans.into_iter().partition(|s| s.len == 1);
    let read = many.iter().map(|s| {
        let at = run.tail.start - s.off;
        async move { store.get(&run.path, at..at + 4 * s.len).await }
    });
    let mut rows: Vec<u32> = one.iter().map(|s| s.off as u32).collect();
    for bytes in try_join_all(read).await? {
        rows.extend(bytes.as_chunks::<4>().0.iter().map(|b| u32::from_le_bytes(*b)));
    }
    rows.sort();
    rows.dedup();
    Ok(rows)
}

/// The rows a lookup found per fragment; `None` when the fragment has no run for the column, so
/// every row of it may match.
pub(crate) type Hits = BTreeMap<FileId, Option<Vec<u32>>>;

/// The `index:` run of `column` in the tail of `f`, if it was written with one.
fn index_run(f: &File, column: &str) -> Option<Range<u64>> {
    let extra: Vec<TailRun> = serde_json::from_str(&f.extra).ok()?;
    let mine = |r: &TailRun| matches!(&r.map, MapKind::Index { column: c, .. } if c == column);
    extra.into_iter().find(mine).map(|r| r.range)
}

/// Whether file `f` carries an `index:` run of `column` in its tail.
pub fn has_run(f: &File, column: &str) -> bool {
    index_run(f, column).is_some()
}

/// Whether a lookup on `column` skips rows: it is `_id`, or some file of `files` indexes it.
pub(crate) fn indexed(files: &[File], column: &str) -> bool {
    column == "_id" || files.iter().any(|f| index_run(f, column).is_some())
}

/// What a pushed-down filter looks up: values (`=`, `IN`), or an inclusive range whose bounds
/// are one-value arrays (`None`: unbounded); a strict bound is re-checked by DataFusion.
pub(crate) enum Lookup<T> {
    Values(T),
    Range(Option<T>, Option<T>),
}

/// The live rows of `ds` (table `t`, files `files`) whose `column` matches `lookup`: one parallel
/// probe of the fragments' runs (`_id` runs newest first), then their deletion vectors in parallel.
pub(crate) async fn hits(
    store: &Store,
    t: TableId,
    ds: &Dataset,
    files: &[File],
    column: &str,
    lookup: Lookup<&dyn Array>,
) -> Result<Hits> {
    let live = |f: &&File| f.id == f.fragment && ds.fragments().iter().any(|g| g.id == f.id.0);
    let fragments: Vec<&File> = files.iter().filter(live).collect();
    let path = |f: &File| file_path(store, t, &format!("f{}", f.id.0));
    let found: Vec<(FileId, Option<Vec<u32>>)> = if let (Lookup::Values(values), "_id") = (&lookup, column) {
        let runs: Vec<Run> =
            fragments.iter().rev().map(|f| Run { path: path(f), tail: f.tail_start..f.tail_end }).collect();
        let mut found: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        for row in keymap::lookup::<Row>(store, &runs, &id_keys(*values)?).await?.into_iter().flatten() {
            found.entry(row.file).or_default().push(row.row);
        }
        found.into_iter().map(|(f, rows)| (f, Some(rows))).collect()
    } else {
        let (keys, between) = match lookup {
            Lookup::Values(values) => (index_keys(values)?.into_iter().flatten().collect(), None),
            Lookup::Range(lo, hi) => (vec![], Some(bounds(lo, hi)?)),
        };
        let probe = fragments.iter().map(|f| {
            let (run, keys) = (index_run(f, column).map(|tail| Run { path: path(f), tail }), &keys);
            async move {
                let rows = match (run, between) {
                    (Some(run), None) => Some(find(store, &run, keys).await?),
                    (Some(run), Some((lo, hi))) => Some(range(store, &run, lo, hi).await?),
                    (None, _) => None,
                };
                Ok::<_, Error>((f.id, rows))
            }
        });
        try_join_all(probe).await?
    };
    let live = found.into_iter().map(|(id, rows)| async move {
        let Some(mut rows) = rows else { return Ok::<_, Error>((id, None)) };
        let f = ds.fragments().iter().find(|f| f.id == id.0).expect("probed runs are live");
        let deleted = deletions(store, t, f).await?;
        rows.retain(|o| !deleted.as_ref().is_some_and(|d| d.contains(*o)));
        rows.sort();
        rows.dedup();
        Ok((id, Some(rows)))
    });
    let found = try_join_all(live).await?.into_iter();
    let found: Hits = found.filter(|(_, rows)| rows.as_ref().is_none_or(|r| !r.is_empty())).collect();
    // A take of the rows found reads a small fragment whole, by one GET (`local::read_small`).
    for f in fragments.iter().filter(|f| (1..=1 << 20).contains(&f.size) && found.contains_key(&f.id)) {
        store.local.read_whole(&path(f));
    }
    Ok(found)
}

/// `hits` of `lookup`'s literals cast to the column's type `ty`.
pub(crate) async fn typed_hits(
    store: &Store,
    t: TableId,
    ds: &Dataset,
    files: &[File],
    column: &str,
    ty: &DataType,
    lookup: Lookup<Vec<ScalarValue>>,
) -> Result<Hits> {
    let array = |v: Vec<ScalarValue>| -> Result<ArrayRef> {
        Ok(cast(&ScalarValue::iter_to_array(v).map_err(|e| Error::Invalid(e.to_string()))?, ty)?)
    };
    match lookup {
        Lookup::Values(v) => hits(store, t, ds, files, column, Lookup::Values(&*array(v)?)).await,
        Lookup::Range(lo, hi) => {
            let (lo, hi) = (lo.map(array).transpose()?, hi.map(array).transpose()?);
            hits(store, t, ds, files, column, Lookup::Range(lo.as_deref(), hi.as_deref())).await
        }
    }
}

/// The rows both lookups found (a conjunction of filters).
pub(crate) fn both(a: Hits, b: &Hits) -> Hits {
    let pick = |(f, x): (FileId, Option<Vec<u32>>)| {
        let rows = match (x, b.get(&f)?) {
            (x, None) => x,
            (None, y) => y.clone(),
            (Some(x), Some(y)) => Some(x.into_iter().filter(|o| y.binary_search(o).is_ok()).collect()),
        };
        rows.as_ref().is_none_or(|r: &Vec<u32>| !r.is_empty()).then_some((f, rows))
    };
    a.into_iter().filter_map(pick).collect()
}

/// The column and lookup of a `col = v`, `col IN (…)`, `col = v OR col = w …`, `col < v` (any
/// comparison, either side) or `col BETWEEN v AND w` filter. Ranges are on indexed columns only.
pub(crate) fn lookup_of(e: &Expr) -> Option<(String, Lookup<Vec<ScalarValue>>)> {
    let lit = |e: &Expr| match e {
        Expr::Literal(v, _) if !v.is_null() => Some(v.clone()),
        _ => None,
    };
    let col = |e: &Expr| match e {
        Expr::Column(c) => Some(c.name.clone()),
        _ => None,
    };
    let range = |c: String, lo: Option<ScalarValue>, hi: Option<ScalarValue>| {
        (c != "_id").then(|| (c, Lookup::Range(lo.map(|v| vec![v]), hi.map(|v| vec![v]))))
    };
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if op.swap().is_some() && *op != Operator::NotEq => {
            let (c, v, op) = match (col(left), col(right)) {
                (Some(c), None) => (c, lit(right)?, *op),
                (None, Some(c)) => (c, lit(left)?, op.swap()?),
                _ => return None,
            };
            match op {
                Operator::Eq => Some((c, Lookup::Values(vec![v]))),
                Operator::Gt | Operator::GtEq => range(c, Some(v), None),
                Operator::Lt | Operator::LtEq => range(c, None, Some(v)),
                _ => None,
            }
        }
        Expr::Between(b) if !b.negated => range(col(&b.expr)?, Some(lit(&b.low)?), Some(lit(&b.high)?)),
        Expr::InList(l) if !l.negated => {
            Some((col(&l.expr)?, Lookup::Values(l.list.iter().map(lit).collect::<Option<_>>()?)))
        }
        // DataFusion turns short `IN` lists into `OR`s.
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => {
            match (lookup_of(left)?, lookup_of(right)?) {
                ((a, Lookup::Values(x)), (b, Lookup::Values(y))) => {
                    (a == b).then(|| (a, Lookup::Values([x, y].concat())))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "tests/index.rs"]
mod tests;
