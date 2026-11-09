//! Table order over fragments (design §3.3, §8). A version's rows in `_pos` order are its
//! fragments sorted by their first live row's `_pos`, each read front to back: every write
//! stores its rows sorted, and a source's rows of one commit are one fragment of their own.
//! Lance keeps a manifest's fragments in id order, which is table order until a compaction
//! gives the fragments it rewrites new ids above the others, or a source grows after a later
//! one. `_pos` is `list<int64>`, so no zone map holds it: the first row of each fragment is
//! read once and kept while its rows and deletions stay the same.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use arrow::array::{Array, AsArray, RecordBatch};
use fg_core::{Error, Result};
use lance::Dataset;
use lance::table::format::Fragment;

/// Fragments whose first `_pos` is kept, at most; past it the cache starts again.
const KEPT: usize = 1 << 18;

/// A fragment's rows: its first data file (named by a UUID) and its deletion file.
type Key = (String, Option<(u64, u64)>);

static FIRSTS: LazyLock<Mutex<HashMap<Key, Vec<i64>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn key(f: &Fragment) -> Option<Key> {
    let file = f.files.first()?;
    Some((
        file.path.clone(),
        f.deletion_file.as_ref().map(|d| (d.read_version, d.id)),
    ))
}

/// The `_pos` of each fragment's first live row, in the manifest's order; `None` for a
/// dataset without `_pos`.
async fn firsts(ds: &Dataset) -> Result<Option<Vec<(Fragment, Vec<i64>)>>> {
    let Some(pos) = ds.schema().project(&["_pos"]).ok() else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(ds.fragments().len());
    for f in ds.get_fragments() {
        let meta = f.metadata().clone();
        let k = key(&meta);
        if let Some(k) = &k
            && let Some(first) = FIRSTS.lock().unwrap().get(k)
        {
            out.push((meta, first.clone()));
            continue;
        }
        if meta.num_rows() == Some(0) {
            continue;
        }
        let b = f.take(&[0], &pos).await.map_err(Error::storage)?;
        let first = first_pos(&b);
        if let Some(k) = k {
            let mut kept = FIRSTS.lock().unwrap();
            if kept.len() >= KEPT {
                kept.clear();
            }
            kept.insert(k, first.clone());
        }
        out.push((meta, first));
    }
    Ok(Some(out))
}

fn first_pos(b: &RecordBatch) -> Vec<i64> {
    let l = b.column(0).as_list::<i32>();
    if l.is_empty() {
        return Vec::new();
    }
    l.value(0)
        .as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .to_vec()
}

/// `ds`'s fragments in table order, when it is not the manifest's order (`None`: a scan in
/// the manifest's order reads table order, or the dataset has no `_pos`).
pub async fn fragments_in_order(ds: &Dataset) -> Result<Option<Vec<Fragment>>> {
    let Some(firsts) = firsts(ds).await? else {
        return Ok(None);
    };
    if firsts.windows(2).all(|w| w[0].1 <= w[1].1) {
        return Ok(None);
    }
    let mut sorted = firsts;
    sorted.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.id.cmp(&b.0.id)));
    Ok(Some(sorted.into_iter().map(|(f, _)| f).collect()))
}

/// Each fragment id's index among `ds`'s fragments in table order.
pub async fn order_index(ds: &Dataset) -> Result<Arc<HashMap<u64, usize>>> {
    let frags = match fragments_in_order(ds).await? {
        Some(f) => f,
        None => ds.fragments().to_vec(),
    };
    Ok(Arc::new(
        frags.iter().enumerate().map(|(i, f)| (f.id, i)).collect(),
    ))
}

/// Whether the rows of `b` are in `_pos` order (true without `_pos`).
pub fn sorted_by_pos(b: &RecordBatch) -> bool {
    let Some(l) = b.column_by_name("_pos").map(|c| c.as_list::<i32>()) else {
        return true;
    };
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let offsets = l.value_offsets();
    let at = |i: usize| &values.values()[offsets[i] as usize..offsets[i + 1] as usize];
    (1..l.len()).all(|i| at(i - 1) <= at(i))
}

/// The rows of `b` in `_pos` order.
pub fn sort_by_pos(b: RecordBatch) -> Result<RecordBatch> {
    if sorted_by_pos(&b) {
        return Ok(b);
    }
    let l = b.column_by_name("_pos").unwrap().as_list::<i32>();
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let offsets = l.value_offsets();
    let at = |i: usize| &values.values()[offsets[i] as usize..offsets[i + 1] as usize];
    let mut idx: Vec<u32> = (0..l.len() as u32).collect();
    idx.sort_by(|x, y| at(*x as usize).cmp(at(*y as usize)));
    arrow::compute::take_record_batch(&b, &arrow::array::UInt32Array::from(idx))
        .map_err(Error::storage)
}
