//! The Decision pass for per-row calls: a covered fragment is not read; otherwise each row's cell
//! key is probed in the key map.

use fg_model::{cellrun::CellRun, ids::FileId, key::Key, keymap_page::Loc};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Decision {
    /// The fragment has a cell for every row under the key set: nothing to read.
    Covered,
    Hit(Loc),
    New,
}

/// `coverage` is the fragment's coverage row for the column: the op key it was computed under and
/// the files it read. `read` is the files a read now uses; `keys` is `{op_key} ∪ keeps(op_key)`;
/// `hit` is the key-map probe of the row's cell key.
pub fn per_row(
    coverage: Option<(Key, &[FileId])>,
    read: &[FileId],
    keys: &[Key],
    hit: Option<Loc>,
) -> Decision {
    match (coverage, hit) {
        (Some((key, files)), _) if keys.contains(&key) && files == read => Decision::Covered,
        (_, Some(loc)) => Decision::Hit(loc),
        _ => Decision::New,
    }
}

/// The cache entries of a cell run stored as `file`, sorted: each successful cell's key and row.
/// Failures are never cached; of equal keys the first row is kept.
pub fn entries(run: &CellRun, file: FileId) -> Vec<(Key, Loc)> {
    let cells = run.offsets.iter().zip(&run.keys).enumerate();
    let ok = cells.filter(|(_, (o, _))| run.failed.binary_search(o).is_err());
    let loc = |row: usize| Loc {
        file,
        row: row as u32,
        n: 1,
    };
    let mut out: Vec<(Key, Loc)> = ok.map(|(row, (_, k))| (*k, loc(row))).collect();
    out.sort_by_key(|e| e.0);
    out.dedup_by_key(|e| e.0);
    out
}

#[cfg(test)]
mod tests;
