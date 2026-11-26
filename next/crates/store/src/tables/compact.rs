//! Compaction and op-file merge (spec 5.22-5.26): plans groups from the held head over closed
//! fragments, reads them and PUTs the new files outside the table's commit slot, and returns
//! the groups; they ride the table's next `Update` cycle (spec 5.23).

use std::collections::{BTreeSet, HashMap, HashSet};

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use arrow_schema::Schema;
use fg_core::Result;
use futures::TryStreamExt;
use lance::Dataset;
use lance_table::format::{DataFile, Fragment};

use crate::commit::{ReadFragment, RewriteGroup};
use crate::lance_err;
use crate::layout::Store;
use crate::tables::{Head, TableKind, Tables};

/// Default fragment target; 1 << 22 past 200 KB of head manifest (spec 5.7).
pub const FRAGMENT_ROWS: u64 = 1 << 21;
/// Coverage-digest unit (spec 5.36).
pub const BLOCK_ROWS: u64 = 1 << 16;
/// Byte cap per compacted fragment (256 MiB): keeps inline tensor/embedding tables from
/// producing multi-GB single fragments.
pub const MAX_FRAGMENT_BYTES: u64 = 256 << 20;
/// Entries of fragments of at least the target past which the target doubles (spec 5.7).
const ENTRY_LIMIT: u64 = 200_000;
/// Smallest fragment a job writes (spec 5.7).
pub(crate) const MIN_FRAGMENT_ROWS: u64 = 65_536;
/// Minimum fragment count preserved by `compact_final` when fragments are already
/// `>= MIN_FRAGMENT_ROWS`, so small-to-medium tables keep read/write parallelism.
pub(crate) const MIN_FINAL_FRAGMENTS: usize = 4;
/// Fragments of one class merged at once (rule 1 (a)).
const MERGE_FAN: usize = 8;
/// Data files past which a fragment's op files merge (rule 2).
pub(crate) const MAX_FILES: usize = 4;

/// Rules 1 (a)(b), 2 and 4 (≥ half deleted) over closed fragments (spec 5.25).
pub async fn compact(
    tables: &Tables,
    table: &str,
    open: &BTreeSet<u64>,
) -> Result<Vec<RewriteGroup>> {
    run(tables, table, open, Rules::Running).await
}

/// Rule 1 (d) as well: once the producers' leases of the table ended, every small fragment
/// merges into target-row fragments plus one remainder.
pub async fn compact_final(
    tables: &Tables,
    table: &str,
    open: &BTreeSet<u64>,
) -> Result<Vec<RewriteGroup>> {
    run(tables, table, open, Rules::Final).await
}

/// Rule 4 in a gc run: a group for every closed fragment with a deleted row; a fully deleted
/// fragment gets a group with no new files.
pub async fn compact_gc(
    tables: &Tables,
    table: &str,
    open: &BTreeSet<u64>,
) -> Result<Vec<RewriteGroup>> {
    run(tables, table, open, Rules::Gc).await
}

async fn run(
    tables: &Tables,
    table: &str,
    open: &BTreeSet<u64>,
    rules: Rules,
) -> Result<Vec<RewriteGroup>> {
    let kind = tables.kind(table).unwrap_or(match table {
        "blobs.lance" => TableKind::Blobs,
        t if t.starts_with("cache:") => TableKind::Cache,
        _ => TableKind::Output,
    });
    if kind == TableKind::External {
        return Ok(Vec::new());
    }
    let head = tables.head(table).await?;
    let bounds = if kind.ordered() {
        pos_bounds(&head).await?
    } else {
        HashMap::new()
    };
    let store = tables.store_for(table)?;
    let mut out = Vec::new();
    for p in plan(&head, kind, open, rules, &bounds) {
        out.push(rewrite(&store, table, p).await?);
    }
    Ok(out)
}

/// The table's target: `FRAGMENT_ROWS`, doubled once the entries of fragments of at least
/// the target pass 200 KB of `Head.manifest` (entry bytes: the manifest's share per
/// fragment).
pub fn target_rows(head: &Head) -> u64 {
    let frags = head.dataset.fragments();
    if frags.is_empty() {
        return FRAGMENT_ROWS;
    }
    let full = frags
        .iter()
        .filter(|f| live_rows(f) >= FRAGMENT_ROWS)
        .count() as u64;
    let entry = head.manifest.len() as u64 / frags.len() as u64;
    if full * entry > ENTRY_LIMIT {
        FRAGMENT_ROWS << 1
    } else {
        FRAGMENT_ROWS
    }
}

/// Class k ≥ 1 holds [target / 8^k, target / 8^(k−1)) rows; 0 for ≥ target.
pub fn size_class(rows: u64, target: u64) -> u32 {
    if rows >= target {
        return 0;
    }
    let mut k = 1;
    let mut lo = target / 8;
    while rows < lo && lo > 0 {
        k += 1;
        lo /= 8;
    }
    k
}

/// clamp(rows / (4 × nodes), 65,536, target); the target when `rows` is unknown.
pub fn fragment_rows(planned_rows: Option<u64>, nodes: u32, target: u64) -> u64 {
    planned_rows.map_or(target, |r| {
        (r / (4 * nodes.max(1) as u64))
            .max(MIN_FRAGMENT_ROWS)
            .min(target)
    })
}

enum Rules {
    Running,
    Final,
    Gc,
}

/// One group to rewrite; `out_rows`: rows of each new fragment, in order (empty: every row
/// is deleted). When `op_files_only` is true (Rule 2 on an undeleted fragment with a base
/// file and multiple op files), only the op files are read and merged while the base file
/// is reused untouched. `pub(crate)`: `commit.rs` builds one for `Maintenance::Restore`.
pub(crate) struct Planned {
    pub(crate) ds: Dataset,
    pub(crate) old: Vec<Fragment>,
    pub(crate) out_rows: Vec<u64>,
    pub(crate) op_files_only: bool,
}

pub(crate) fn deleted_rows(f: &Fragment) -> u64 {
    f.deletion_file
        .as_ref()
        .and_then(|d| d.num_deleted_rows)
        .unwrap_or(0) as u64
}

pub(crate) fn live_rows(f: &Fragment) -> u64 {
    (f.physical_rows.unwrap_or(0) as u64).saturating_sub(deleted_rows(f))
}

pub(crate) fn fragment_bytes(f: &Fragment) -> u64 {
    f.files
        .iter()
        .map(|d| d.file_size_bytes.get().map(u64::from).unwrap_or(0))
        .sum()
}

pub(crate) fn read_fragment(f: &Fragment) -> ReadFragment {
    ReadFragment {
        id: f.id,
        deletion_file: f.deletion_file.as_ref().map(|d| d.id),
        files: f.files.iter().map(|d| d.path.clone()).collect(),
    }
}

/// Effective row cap for a stretch of `total_rows` and `total_bytes`, respecting both
/// `target` rows and `MAX_FRAGMENT_BYTES`.
pub(crate) fn capped_target(total_rows: u64, total_bytes: u64, target: u64) -> u64 {
    if total_rows == 0 || total_bytes <= MAX_FRAGMENT_BYTES {
        return target.max(1);
    }
    let by_bytes = ((total_rows as u128 * MAX_FRAGMENT_BYTES as u128) / total_bytes as u128) as u64;
    by_bytes.max(1).min(target.max(1))
}

/// `total` rows as fragments of `cap` rows plus one remainder.
pub(crate) fn pieces(total: u64, cap: u64) -> Vec<u64> {
    let cap = cap.max(1);
    let mut out = vec![cap; (total / cap) as usize];
    if !total.is_multiple_of(cap) {
        out.push(total % cap);
    }
    out
}

/// True when `f` has at least one base file (`_id` or `_pos`) and at least two op files,
/// so Rule 2 can merge only the op files without reading or rewriting the base file.
fn can_merge_op_files_only(ds: &Dataset, f: &Fragment) -> bool {
    if deleted_rows(f) > 0 || f.files.len() <= MAX_FILES {
        return false;
    }
    let (base, ops) = split_base_and_op_files(ds, f);
    !base.is_empty() && ops.len() >= 2
}

/// Partition `f.files` into base files (holding `_id` or `_pos`) and op files (neither).
fn split_base_and_op_files<'a>(
    ds: &Dataset,
    f: &'a Fragment,
) -> (Vec<&'a DataFile>, Vec<&'a DataFile>) {
    let id_fid = ds.schema().field("_id").map(|fld| fld.id);
    let pos_fid = ds.schema().field("_pos").map(|fld| fld.id);
    let mut base = Vec::new();
    let mut ops = Vec::new();
    for d in &f.files {
        let is_base = id_fid.is_some_and(|i| d.fields.contains(&i))
            || pos_fid.is_some_and(|i| d.fields.contains(&i));
        if is_base {
            base.push(d);
        } else {
            ops.push(d);
        }
    }
    (base, ops)
}

type Bounds = HashMap<u64, (Vec<i64>, Vec<i64>)>;

fn plan(
    head: &Head,
    kind: TableKind,
    open: &BTreeSet<u64>,
    rules: Rules,
    bounds: &Bounds,
) -> Vec<Planned> {
    let target = target_rows(head);
    let ds = &head.dataset;
    let mut out = Vec::new();
    let alone = |f: &Fragment| -> Option<Planned> {
        let deleted = deleted_rows(f);
        if deleted > 0
            && (matches!(rules, Rules::Gc) || deleted * 2 >= f.physical_rows.unwrap_or(0) as u64)
        {
            let live = live_rows(f);
            let out_rows = if live == 0 { Vec::new() } else { vec![live] };
            return Some(Planned {
                ds: ds.clone(),
                old: vec![f.clone()],
                out_rows,
                op_files_only: false,
            });
        }
        (f.files.len() > MAX_FILES).then(|| Planned {
            ds: ds.clone(),
            old: vec![f.clone()],
            out_rows: vec![live_rows(f)],
            op_files_only: can_merge_op_files_only(ds, f),
        })
    };
    // Rules 4 and 2 take a fragment alone; it then cuts the runs of rule 1.
    let mut taken: BTreeSet<u64> = BTreeSet::new();
    for f in ds.fragments().iter().filter(|f| !open.contains(&f.id)) {
        if let Some(p) = alone(f) {
            taken.insert(f.id);
            out.push(p);
        }
    }
    let cut: BTreeSet<u64> = open.union(&taken).copied().collect();
    let runs = if kind.ordered() {
        runs(head, &cut, bounds)
    } else {
        vec![unordered(head, &cut)]
    };
    let final_rules =
        matches!(rules, Rules::Final) || (matches!(rules, Rules::Gc) && open.is_empty());
    for run in runs {
        out.extend(merge_run(ds, &run, target, final_rules));
    }
    out
}

/// Every closed fragment of a table read by key (caches, `blobs.lance`): one run.
fn unordered(head: &Head, cut: &BTreeSet<u64>) -> Vec<Fragment> {
    head.dataset
        .fragments()
        .iter()
        .filter(|f| !cut.contains(&f.id))
        .cloned()
        .collect()
}

/// Rule 1 over one run of adjacent fragments, bounded by both `target` rows and
/// `MAX_FRAGMENT_BYTES`.
pub(crate) fn merge_run(
    ds: &Dataset,
    run: &[Fragment],
    target: u64,
    final_rules: bool,
) -> Vec<Planned> {
    let mut out = Vec::new();
    let group = |old: Vec<Fragment>, out_rows: Vec<u64>| Planned {
        ds: ds.clone(),
        old,
        out_rows,
        op_files_only: false,
    };
    // A fragment at or past `MAX_FRAGMENT_BYTES` is already full (class 0).
    let class = |f: &Fragment| {
        if fragment_bytes(f) >= MAX_FRAGMENT_BYTES {
            0
        } else {
            size_class(live_rows(f), target)
        }
    };
    if final_rules {
        // Keep parallelism on small-to-medium tables: when there are at most
        // `MIN_FINAL_FRAGMENTS` fragments and every fragment already meets
        // `MIN_FRAGMENT_ROWS`, do not collapse them into one fragment.
        if run.len() <= MIN_FINAL_FRAGMENTS
            && run
                .iter()
                .all(|f| live_rows(f) >= MIN_FRAGMENT_ROWS || fragment_bytes(f) >= MAX_FRAGMENT_BYTES)
        {
            return out;
        }
        // (d): every stretch of small fragments → target/byte-capped fragments plus one remainder;
        // a lone remainder whose neighbour is ≥ target merges into the smaller neighbour,
        // tracking `taken` so a full fragment between two small stretches is NEVER merged twice.
        let mut taken: HashSet<u64> = HashSet::new();
        let mut start = 0;
        for stretch in run.chunk_by(|a, b| (class(a) == 0) == (class(b) == 0)) {
            let (s, end) = (start, start + stretch.len());
            start = end;
            if class(&stretch[0]) == 0 {
                continue;
            }
            let mut old = stretch.to_vec();
            let total_rows: u64 = old.iter().map(live_rows).sum();
            let total_bytes: u64 = old.iter().map(fragment_bytes).sum();
            let left = s
                .checked_sub(1)
                .map(|j| &run[j])
                .filter(|f| !taken.contains(&f.id));
            let right = run.get(end).filter(|f| !taken.contains(&f.id));
            let neighbour = match (left, right) {
                (Some(l), Some(r)) if live_rows(r) < live_rows(l) => Some((r, false)),
                (Some(l), _) => Some((l, true)),
                (None, r) => r.map(|r| (r, false)),
            };
            match neighbour {
                Some((n, before))
                    if total_rows < target
                        && total_bytes + fragment_bytes(n) <= MAX_FRAGMENT_BYTES =>
                {
                    taken.insert(n.id);
                    for f in &old {
                        taken.insert(f.id);
                    }
                    let rows = total_rows + live_rows(n);
                    old.insert(if before { 0 } else { old.len() }, n.clone());
                    out.push(group(old, vec![rows]));
                }
                _ if old.len() > 1 => {
                    for f in &old {
                        taken.insert(f.id);
                    }
                    let cap = capped_target(total_rows, total_bytes, target);
                    out.push(group(old, pieces(total_rows, cap)));
                }
                _ => {}
            }
        }
        return out;
    }
    // (a) and (b): contiguous fragments of one class, respecting `MAX_FRAGMENT_BYTES`.
    for same in run.chunk_by(|a, b| class(a) == class(b)) {
        match class(&same[0]) {
            0 => {}
            1 => {
                let mut acc: Vec<Fragment> = Vec::new();
                let (mut sum_rows, mut sum_bytes) = (0u64, 0u64);
                for f in same {
                    let fb = fragment_bytes(f);
                    if !acc.is_empty() && sum_bytes + fb > MAX_FRAGMENT_BYTES {
                        if acc.len() > 1 {
                            let cap = capped_target(sum_rows, sum_bytes, target);
                            out.push(group(std::mem::take(&mut acc), pieces(sum_rows, cap)));
                        } else {
                            acc.clear();
                        }
                        sum_rows = 0;
                        sum_bytes = 0;
                    }
                    acc.push(f.clone());
                    sum_rows += live_rows(f);
                    sum_bytes += fb;
                    if sum_rows >= target || (acc.len() > 1 && sum_bytes >= MAX_FRAGMENT_BYTES) {
                        let cap = capped_target(sum_rows, sum_bytes, target);
                        out.push(group(std::mem::take(&mut acc), pieces(sum_rows, cap)));
                        sum_rows = 0;
                        sum_bytes = 0;
                    }
                }
            }
            _ => {
                let mut acc: Vec<Fragment> = Vec::new();
                let (mut sum_rows, mut sum_bytes) = (0u64, 0u64);
                for f in same {
                    let fb = fragment_bytes(f);
                    if acc.len() >= 2 && sum_bytes + fb > MAX_FRAGMENT_BYTES {
                        let cap = capped_target(sum_rows, sum_bytes, target);
                        out.push(group(std::mem::take(&mut acc), pieces(sum_rows, cap)));
                        sum_rows = 0;
                        sum_bytes = 0;
                    }
                    acc.push(f.clone());
                    sum_rows += live_rows(f);
                    sum_bytes += fb;
                    if acc.len() == MERGE_FAN || (acc.len() >= 2 && sum_bytes >= MAX_FRAGMENT_BYTES)
                    {
                        let cap = capped_target(sum_rows, sum_bytes, target);
                        out.push(group(std::mem::take(&mut acc), pieces(sum_rows, cap)));
                        sum_rows = 0;
                        sum_bytes = 0;
                    }
                }
            }
        }
    }
    out
}

/// The cut rule (spec 5.23): fragments sorted by `(lo, id)` then unbounded by `id`; a run is
/// a maximal stretch of closed bounded fragments that neither cross nor overlap any `cut`
/// (open or alone-rewritten) fragment. Overlapping closed fragments (e.g. `by=` outputs)
/// stay in the same run so `rewrite()` merges and sorts them by `_pos` into non-overlapping
/// fragments.
fn runs(head: &Head, cut: &BTreeSet<u64>, bounds: &Bounds) -> Vec<Vec<Fragment>> {
    let mut frags: Vec<&Fragment> = head.dataset.fragments().iter().collect();
    frags.sort_by(|a, b| match (bounds.get(&a.id), bounds.get(&b.id)) {
        (Some(x), Some(y)) => x.0.cmp(&y.0).then_with(|| a.id.cmp(&b.id)),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => a.id.cmp(&b.id),
    });
    let cut_intervals: Vec<(&Vec<i64>, &Vec<i64>)> = cut
        .iter()
        .filter_map(|id| bounds.get(id).map(|(lo, hi)| (lo, hi)))
        .collect();
    let mut out = Vec::new();
    let mut cur: Vec<Fragment> = Vec::new();
    for f in frags {
        let b = bounds.get(&f.id);
        let overlaps_cut = b.is_some_and(|(lo, hi)| {
            cut_intervals
                .iter()
                .any(|(clo, chi)| lo <= *chi && hi >= *clo)
        });
        let joins = !cut.contains(&f.id) && b.is_some() && !overlaps_cut;
        if !joins {
            if cur.len() > 1 {
                out.push(std::mem::take(&mut cur));
            }
            cur.clear();
        } else {
            cur.push(f.clone());
        }
    }
    if cur.len() > 1 {
        out.push(cur);
    }
    out
}

/// `_pos` bounds of ALL live fragments of `head` (open fragments included so `runs()` never
/// merges closed fragments across an open fragment's `_pos` range). Cached in `read::pos_bounds`.
async fn pos_bounds(head: &Head) -> Result<Bounds> {
    let ids: Vec<u64> = head
        .dataset
        .fragments()
        .iter()
        .filter(|f| live_rows(f) > 0)
        .map(|f| f.id)
        .collect();
    let read = crate::tables::read::pos_bounds(&head.dataset, &ids).await?;
    Ok(read.into_iter().map(|(id, lo, hi)| (id, (lo, hi))).collect())
}

/// Reads the old fragments' live rows (deletion vectors applied) in `_pos` order and writes
/// files of `out_rows` rows. For Rule 2 (`op_files_only`), only the op files' live columns
/// are read and written as one merged op file while base files stay untouched.
pub(crate) async fn rewrite(store: &Store, table: &str, p: Planned) -> Result<RewriteGroup> {
    let read = |f: &Fragment| ReadFragment {
        id: f.id,
        deletion_file: f.deletion_file.as_ref().map(|d| d.id),
        files: f.files.iter().map(|d| d.path.clone()).collect(),
    };
    let old: Vec<ReadFragment> = p.old.iter().map(read).collect();
    if p.out_rows.is_empty() {
        return Ok(RewriteGroup {
            old,
            new: Vec::new(),
        });
    }
    if p.op_files_only && p.old.len() == 1 {
        return rewrite_op_files(store, table, &p.ds, &p.old[0], old).await;
    }
    let schema = Schema::from(p.ds.schema());
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut scan = p.ds.scan();
    scan.with_fragments(p.old.clone());
    scan.project(&names).map_err(lance_err)?;
    scan.scan_in_order(true);
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .map_err(lance_err)?
        .try_collect()
        .await
        .map_err(lance_err)?;
    let mut rows = concat_batches(&std::sync::Arc::new(schema.clone()), &batches)
        .map_err(fg_core::Error::storage)?;
    if schema.field_with_name(crate::tables::columns::POS).is_ok() {
        rows = crate::tables::read::sort_by_pos(rows)?;
    }
    let mut new = Vec::new();
    let mut at = 0usize;
    for n in &p.out_rows {
        let n = (*n as usize).min(rows.num_rows().saturating_sub(at));
        if n == 0 {
            break;
        }
        // The new fragment's id is assigned when the cycle is built (spec 5.33).
        let (file, _) = crate::tables::write::write_fragment(
            store,
            table,
            &schema,
            fg_protocol::FragmentRef::Id(0),
            rows.slice(at, n),
        )
        .await?;
        new.push(file);
        at += n;
    }
    Ok(RewriteGroup { old, new })
}

/// Rule 2 column-independent op-file merge: reads ONLY the live columns stored in op files
/// (never reading or rewriting base files), writes one merged op file, and reuses the base
/// `DataFile`(s) verbatim (preserving their field ids and `-2` tombstones).
async fn rewrite_op_files(
    store: &Store,
    table: &str,
    ds: &Dataset,
    frag: &Fragment,
    old: Vec<ReadFragment>,
) -> Result<RewriteGroup> {
    let (base_files, op_files) = split_base_and_op_files(ds, frag);
    let lance_schema = ds.schema();
    // Collect live top-level column names residing in op files (ignoring `-2` tombstones).
    let op_field_ids: HashSet<i32> = op_files
        .iter()
        .flat_map(|d| d.fields.iter().copied().filter(|id| *id >= 0))
        .collect();
    let op_cols: Vec<String> = lance_schema
        .fields
        .iter()
        .filter(|f| op_field_ids.contains(&f.id))
        .map(|f| f.name.clone())
        .collect();
    let mut kept_wires: Vec<fg_protocol::WireDataFile> = base_files
        .iter()
        .map(|d| {
            let cols: Vec<String> = lance_schema
                .fields
                .iter()
                .filter(|f| d.fields.contains(&f.id))
                .map(|f| f.name.clone())
                .collect();
            let mut w = crate::tables::write::to_wire(d, cols);
            // Preserve exact field ids (including `-2` tombstones) and column_indices so
            // `Committer::to_data_file` reuses this committed base file verbatim.
            w.fields = d.fields.to_vec();
            w.column_indices = d.column_indices.to_vec();
            w
        })
        .collect();
    if !op_cols.is_empty() {
        let proj = lance_schema.project(&op_cols).map_err(lance_err)?;
        let op_schema = Schema::from(&proj);
        let mut scan = ds.scan();
        scan.with_fragments(vec![frag.clone()]);
        scan.project(&op_cols).map_err(lance_err)?;
        scan.scan_in_order(true);
        let batches: Vec<RecordBatch> = scan
            .try_into_stream()
            .await
            .map_err(lance_err)?
            .try_collect()
            .await
            .map_err(lance_err)?;
        let merged = concat_batches(&std::sync::Arc::new(op_schema.clone()), &batches)
            .map_err(fg_core::Error::storage)?;
        let (op_ref, _) = crate::tables::write::write_cells(
            store,
            table,
            &op_schema,
            fg_protocol::FragmentRef::Id(0),
            "compact",
            merged,
        )
        .await?;
        kept_wires.extend(op_ref.files);
    }
    let rows = live_rows(frag);
    let new_ref = fg_protocol::FileRef {
        files: kept_wires,
        rows,
        fragment: fg_protocol::FragmentRef::Id(0),
        pos: None,
    };
    Ok(RewriteGroup {
        old,
        new: vec![new_ref],
    })
}
