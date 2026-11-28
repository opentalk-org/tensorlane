//! Writes of data files (node and coordinator), deletes resolved at take, edits and
//! deletion files. Files carry no Lance field ids (spec 5.11): `WireDataFile.fields` and
//! `column_indices` stay empty until the coordinator fills them at take. A
//! `WireDataFile.path` is relative to the table's `data/` directory, as Lance's
//! `DataFile.path` is.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeBinaryArray, RecordBatch, RecordBatchOptions, StringArray,
    UInt32Array, new_null_array,
};
use arrow::compute::kernels::zip::zip;
use arrow::compute::{cast, is_null};
use arrow_schema::{Field, Schema, SchemaRef};
use bytes::Bytes;
use fg_core::{Error, Key, Result};
use fg_protocol::{FileRef, FragmentRef, Part, PartKind, PosRange, WireDataFile};
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment};
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutMode};

use crate::cache::store::{CACHE_INDEX, CACHE_KEY, probe_index, probe_index_all};
use crate::disk::IdPages;
use crate::layout::Store;
use crate::tables::Head;
use crate::tables::columns::{
    SystemColumns, internal_key_column, internal_recipe_column, with_system_columns,
};
use crate::tables::indexes::{ID_INDEX, probe_ids};
use crate::tables::read::{
    by_ids, existing_rows, pos_at, read_physical, row_hashes, sort_by_pos, unindexed_fragments,
};
use crate::tables::schema::{NO_VALUES, cast_unified, check_kinds, is_no_values, read_file_schema, unify};
use crate::{lance_err, new_uuid, store_err};

/// Rows to delete in one fragment, as offsets in the fragment's current post-image.
#[derive(Clone, Debug)]
pub struct FragmentDeletes {
    pub fragment: FragmentRef,
    pub offsets: Vec<u32>,
}

/// `Ids`: editable delete (coordinator); `Pos`: a node's `PosRange` (`drop_after` withdrawal
/// or a 1→N parent's old children); `Keys`: cache `__fg_key IN` (UD013, UD014), `hash` of
/// `blobs.lance` (prune); `Source`: a writer's rows by `_source` (UD041); `Job`: a dropped
/// job's rows (UD042, LJ036).
#[derive(Clone, Debug)]
pub enum DeleteRows {
    Ids(StringArray),
    Pos(PosRange),
    Keys(FixedSizeBinaryArray),
    Source(String),
    Job(String),
}

/// A part taken into the cycle being built, with its inline rows when it has them.
#[derive(Clone, Debug)]
pub struct TakenPart {
    pub part: Part,
    pub inline: Option<RecordBatch>,
}

/// `Update`: `_id` + columns; `Delete`: `_id`s.
pub enum Edit {
    Append(RecordBatch),
    Update(RecordBatch),
    Delete(Vec<String>),
}

/// Columns in `out`'s stored order; each column cast to its stored type when the values fit;
/// a column whose values need a wider type is written at `unify(stored, batch)` and the part
/// gets `Part.schema`.
/// plan gap: the signature in signatures-store.md has no `fragment`, but the base file is
/// named from it (`data/g<g>-n<n>-<uuid>.lance`, spec 5.1, 6.9); it is passed here, in the
/// place `write_cells` takes it. `FragmentRef::Id(_)` names a coordinator-written new
/// fragment (`data/<uuid>.lance`; its id is assigned at build).
pub async fn write_fragment(
    store: &Store,
    table: &str,
    out: &Schema,
    fragment: FragmentRef,
    rows: RecordBatch,
) -> Result<(FileRef, Option<SchemaRef>)> {
    put_rows(
        store,
        format!("{}/{}", table_dir(store, table), data_file_name(&fragment)),
        table,
        out,
        &rows,
        fragment,
    )
    .await
}

/// One (fragment, op) file: op columns + key and recipe columns, rows as the fragment's.
/// Op files hold no `_pos`, so their `FileRef.pos` is None.
pub async fn write_cells(
    store: &Store,
    table: &str,
    out: &Schema,
    fragment: FragmentRef,
    _op: &str,
    cells: RecordBatch,
) -> Result<(FileRef, Option<SchemaRef>)> {
    // Op files are never named like base files: `job_refs` reads only base-file names.
    put_rows(
        store,
        format!("{}/data/{}.lance", table_dir(store, table), new_uuid()),
        table,
        out,
        &cells,
        fragment,
    )
    .await
}

/// Coordinator only, at take (spec 5.20): offsets of the rows `which` names in the head plus
/// the parts taken earlier in the same cycle (never the deleting part's own rows).
pub async fn resolve_deletes(
    head: &Head,
    earlier: &[TakenPart],
    which: &DeleteRows,
    pages: Option<&IdPages>,
    tail: &HashMap<String, u64>,
) -> Result<Vec<FragmentDeletes>> {
    let ds = &head.dataset;
    let mut out: BTreeMap<FragmentRef, Vec<u32>> = BTreeMap::new();
    let add_addrs = |out: &mut BTreeMap<FragmentRef, Vec<u32>>, addrs: &[u64]| {
        for a in addrs {
            out.entry(FragmentRef::Id(a >> 32))
                .or_default()
                .push((a & 0xFFFF_FFFF) as u32);
        }
    };
    match which {
        DeleteRows::Ids(ids) => {
            let ids: Vec<&str> = ids.iter().flatten().collect();
            let wanted: HashSet<&str> = ids.iter().copied().collect();
            let mut found: HashSet<&str> = HashSet::new();
            // Rows of earlier parts of this cycle (inline rows; an upsert then a delete).
            for t in earlier {
                let (Some(b), Some(f)) = (&t.inline, t.part.files.first()) else {
                    continue;
                };
                let Some(col) = b
                    .column_by_name("_id")
                    .and_then(|c| c.as_string_opt::<i32>())
                else {
                    continue;
                };
                for (i, v) in col.iter().enumerate() {
                    let Some(v) = v.filter(|v| wanted.contains(v)) else {
                        continue;
                    };
                    out.entry(f.fragment).or_default().push(i as u32);
                    found.insert(v);
                }
            }
            let rest: Vec<&str> = ids
                .iter()
                .copied()
                .filter(|id| !tail.contains_key(*id))
                .collect();
            let mut addrs: Vec<u64> = ids.iter().filter_map(|id| tail.get(*id).copied()).collect();
            found.extend(ids.iter().copied().filter(|id| tail.contains_key(*id)));
            if !rest.is_empty() {
                let hits = match pages {
                    Some(p) => probe_ids(p, head, &rest).await?,
                    None => {
                        let keys: Vec<&[u8]> = rest.iter().map(|s| s.as_bytes()).collect();
                        let unindexed = unindexed_fragments(ds, ID_INDEX).await?;
                        probe_index(ds, ID_INDEX, "_id", &keys, &unindexed, None).await?
                    }
                };
                for (id, a) in rest.iter().zip(hits).filter_map(|(id, h)| Some((*id, h?))) {
                    addrs.push(a);
                    found.insert(id);
                }
            }
            missing(&ids, |i| found.contains(i))?;
            add_addrs(&mut out, &addrs);
        }
        DeleteRows::Pos(r) => {
            return resolve_pos_deletes(head, earlier, std::slice::from_ref(r)).await;
        }
        DeleteRows::Keys(keys) => {
            // Op caches key on `__fg_key`; `blobs.lance` on `hash` (spec 5.38).
            // Return ALL matching row addresses per key (1→N `refresh=` and duplicate blob hashes).
            let (index, column) = if head.schema.field_with_name(CACHE_KEY).is_ok() {
                (CACHE_INDEX, CACHE_KEY)
            } else {
                ("hash_idx", "hash")
            };
            let raw: Vec<&[u8]> = keys.iter().flatten().collect();
            let unindexed = unindexed_fragments(ds, index).await?;
            let hits = probe_index_all(ds, index, column, &raw, &unindexed, None).await?;
            let all_addrs: Vec<u64> = hits.into_iter().flatten().collect();
            add_addrs(&mut out, &all_addrs);
        }
        DeleteRows::Source(v) | DeleteRows::Job(v) => {
            let col = if matches!(which, DeleteRows::Source(_)) {
                "_source"
            } else {
                "_job"
            };
            if head.schema.field_with_name(col).is_ok() {
                let mut s = ds.scan();
                s.project(&["_id"]).map_err(lance_err)?;
                s.filter(&format!("{col} = '{}'", v.replace('\'', "''")))
                    .map_err(lance_err)?;
                s.with_row_address();
                let mut stream = s.try_into_stream().await.map_err(lance_err)?;
                while let Some(b) = stream.try_next().await.map_err(lance_err)? {
                    if let Some(a) = b.column_by_name(lance_core::ROW_ADDR) {
                        add_addrs(
                            &mut out,
                            a.as_primitive::<arrow::datatypes::UInt64Type>().values(),
                        );
                    }
                }
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|(fragment, mut offsets)| {
            offsets.sort_unstable();
            offsets.dedup();
            FragmentDeletes { fragment, offsets }
        })
        .filter(|d| !d.offsets.is_empty())
        .collect())
}

/// Resolves many `PosRange` deletes in a single pass over overlapping fragments:
/// merges overlapping/adjacent ranges, reads each overlapping fragment at most once,
/// and matches rows with zero-alloc slice binary search in O((N + R) log R).
pub async fn resolve_pos_deletes(
    head: &Head,
    earlier: &[TakenPart],
    ranges: &[PosRange],
) -> Result<Vec<FragmentDeletes>> {
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let (plain, by_call) = prepare_pos_ranges(ranges);
    if plain.is_empty() && by_call.is_empty() {
        return Ok(Vec::new());
    }
    let ds = &head.dataset;
    let mut out: HashMap<FragmentRef, Vec<u32>> = HashMap::new();
    let ids: Vec<u64> = ds.manifest().fragments.iter().map(|f| f.id).collect();
    for (id, first, last) in crate::tables::read::pos_bounds(ds, &ids).await? {
        let covers_all = range_covers_all(&plain, &first, &last);
        if covers_all {
            let frag = ds
                .get_fragment(id as usize)
                .ok_or_else(|| Error::Storage(format!("no fragment {id}")))?;
            let physical = frag.metadata().physical_rows.unwrap_or(0) as u32;
            out.entry(FragmentRef::Id(id))
                .or_default()
                .extend(0..physical);
            continue;
        }
        let plain_hits = range_overlaps(&plain, &first, &last);
        let call_hits = by_call
            .values()
            .any(|rs| range_overlaps(rs, &first, &last));
        if !plain_hits && !call_hits {
            continue;
        }
        let cols: &[&str] = if call_hits {
            &["_pos", "_call"]
        } else {
            &["_pos"]
        };
        let b = read_physical(ds, id, cols).await?;
        let matched = in_pos_ranges(&b, &plain, &by_call);
        if !matched.is_empty() {
            out.entry(FragmentRef::Id(id)).or_default().extend(matched);
        }
    }
    for t in earlier {
        if let Some(b) = &t.inline {
            if let Some(f) = t.part.files.first() {
                let matched = in_pos_ranges(b, &plain, &by_call);
                if !matched.is_empty() {
                    out.entry(f.fragment).or_default().extend(matched);
                }
            }
            continue;
        }
        for f in &t.part.files {
            if let Some((first, last)) = &f.pos {
                let plain_hits = range_overlaps(&plain, first, last);
                let call_hits = by_call.values().any(|rs| range_overlaps(rs, first, last));
                if !plain_hits && !call_hits {
                    continue;
                }
            }
            let Some(base) = f
                .files
                .iter()
                .find(|w| w.columns.iter().any(|c| c == "_pos"))
            else {
                continue;
            };
            let b = pos_and_call(head, base, f.rows).await?;
            let matched = in_pos_ranges(&b, &plain, &by_call);
            if !matched.is_empty() {
                out.entry(f.fragment).or_default().extend(matched);
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|(fragment, mut offsets)| {
            offsets.sort_unstable();
            offsets.dedup();
            FragmentDeletes { fragment, offsets }
        })
        .filter(|d| !d.offsets.is_empty())
        .collect())
}

type MergedRanges = Vec<(Vec<i64>, Vec<i64>)>;

fn merge_intervals(mut raw: MergedRanges) -> MergedRanges {
    raw.retain(|(lo, hi)| lo < hi);
    if raw.len() <= 1 {
        return raw;
    }
    raw.sort_unstable();
    let mut merged: MergedRanges = Vec::with_capacity(raw.len());
    for (lo, hi) in raw {
        if let Some((_, cur_hi)) = merged.last_mut()
            && lo <= *cur_hi
        {
            if hi > *cur_hi {
                *cur_hi = hi;
            }
            continue;
        }
        merged.push((lo, hi));
    }
    merged
}

fn prepare_pos_ranges(ranges: &[PosRange]) -> (MergedRanges, HashMap<&str, MergedRanges>) {
    let mut plain_raw = Vec::new();
    let mut by_call_raw: HashMap<&str, MergedRanges> = HashMap::new();
    for r in ranges {
        if r.lo >= r.hi {
            continue;
        }
        match r.call.as_deref() {
            None => plain_raw.push((r.lo.clone(), r.hi.clone())),
            Some(c) => by_call_raw
                .entry(c)
                .or_default()
                .push((r.lo.clone(), r.hi.clone())),
        }
    }
    let plain = merge_intervals(plain_raw);
    let by_call = by_call_raw
        .into_iter()
        .map(|(c, rs)| (c, merge_intervals(rs)))
        .filter(|(_, rs)| !rs.is_empty())
        .collect();
    (plain, by_call)
}

fn range_contains(merged: &MergedRanges, p: &[i64]) -> bool {
    let idx = merged.partition_point(|(_, hi)| hi.as_slice() <= p);
    idx < merged.len() && merged[idx].0.as_slice() <= p
}

fn range_overlaps(merged: &MergedRanges, first: &[i64], last: &[i64]) -> bool {
    let idx = merged.partition_point(|(_, hi)| hi.as_slice() <= first);
    idx < merged.len() && merged[idx].0.as_slice() <= last
}

fn range_covers_all(merged: &MergedRanges, first: &[i64], last: &[i64]) -> bool {
    let idx = merged.partition_point(|(_, hi)| hi.as_slice() <= first);
    idx < merged.len() && merged[idx].0.as_slice() <= first && merged[idx].1.as_slice() > last
}

/// Row offsets of `b` whose `_pos` lies in any of `plain` (or `by_call` matching `_call`).
/// Operates directly on the flat Int64 values slice with zero per-row allocations.
fn in_pos_ranges(
    b: &RecordBatch,
    plain: &MergedRanges,
    by_call: &HashMap<&str, MergedRanges>,
) -> Vec<u32> {
    let Some(pos) = b.column_by_name("_pos").map(|c| c.as_list::<i32>()) else {
        return vec![];
    };
    let values = pos
        .values()
        .as_primitive::<arrow::datatypes::Int64Type>()
        .values();
    let offsets = pos.value_offsets();
    let call = (!by_call.is_empty())
        .then(|| {
            b.column_by_name("_call")
                .and_then(|c| c.as_string_opt::<i32>())
        })
        .flatten();
    let mut matched = Vec::new();
    for i in 0..b.num_rows() {
        let lo = offsets[i] as usize;
        let hi = offsets[i + 1] as usize;
        let p = &values[lo..hi];
        let hit = (!plain.is_empty() && range_contains(plain, p))
            || call
                .filter(|c| c.is_valid(i))
                .and_then(|c| by_call.get(c.value(i)))
                .is_some_and(|rs| range_contains(rs, p));
        if hit {
            matched.push(i as u32);
        }
    }
    matched
}

/// The stored value of rows not yet done, read by `__fg_key_<c>` (spec 5.6
/// `merged_with_old`): `cells` holds one row per physical row of the fragment; a row whose
/// `__fg_key_<c>` is NULL takes the stored `c`, key and recipe.
pub async fn merged_with_old(
    ds: &Dataset,
    fragment: u64,
    op_fields: &[String],
    cells: RecordBatch,
) -> Result<RecordBatch> {
    let want: Vec<String> = op_fields
        .iter()
        .flat_map(|c| [c.clone(), internal_key_column(c), internal_recipe_column(c)])
        .filter(|n| ds.schema().field(n).is_some() && cells.column_by_name(n).is_some())
        .collect();
    if want.is_empty() || ds.get_fragment(fragment as usize).is_none() {
        return Ok(cells);
    }
    let names: Vec<&str> = want.iter().map(String::as_str).collect();
    let old = read_physical(ds, fragment, &names).await?;
    if old.num_rows() != cells.num_rows() {
        return Err(Error::Storage(format!(
            "fragment {fragment} has {} rows, the cells {}",
            old.num_rows(),
            cells.num_rows()
        )));
    }
    let schema = cells.schema();
    let mut cols: Vec<ArrayRef> = cells.columns().to_vec();
    for c in op_fields {
        let key = internal_key_column(c);
        let Some(new_key) = cells.column_by_name(&key) else {
            continue;
        };
        let not_done = is_null(new_key.as_ref()).map_err(Error::storage)?;
        if not_done.true_count() == 0 {
            continue;
        }
        for n in [c.clone(), key.clone(), internal_recipe_column(c)] {
            let (Ok(i), Some(stored)) = (schema.index_of(&n), old.column_by_name(&n)) else {
                continue;
            };
            let stored = cast(stored, cols[i].data_type()).map_err(Error::storage)?;
            cols[i] = zip(&not_done, &stored, &cols[i]).map_err(Error::storage)?;
        }
    }
    RecordBatch::try_new(schema, cols).map_err(Error::storage)
}

/// Unique per-edit fragment reference for intra-cycle delete resolution (spec 5.34).
static EDIT_FRAGMENT: AtomicU32 = AtomicU32::new(1);

fn next_edit_fragment() -> FragmentRef {
    FragmentRef::Job {
        generation: 0,
        n: EDIT_FRAGMENT.fetch_add(1, Ordering::Relaxed),
    }
}

/// Coordinator only (spec 5.21, 6.17): the edit's part, optional `DeleteRows::Ids` of the
/// old rows (for update or delete), and the widened/new `SchemaRef` when any column changed
/// or was added (so the caller attaches it to `Part.schema`).
pub async fn write_edit(
    head: &Head,
    store: &Store,
    edit: Edit,
    positions: Range<u64>,
) -> Result<(Part, Option<DeleteRows>, Option<SchemaRef>)> {
    let dir = dir_of_uri(store, head.dataset.uri());
    let table = table_of_dir(&dir);
    // A coordinator-written base file of an edit, aligned to the head schema.
    // Unique `FragmentRef::Job { generation: 0, n }` lets later edits in the same cycle
    // (e.g. upsert then delete of one `_id`, spec 5.34) target this new fragment rather
    // than committed fragment 0, while keeping the `data/<uuid>.lance` path.
    let put = async |full: RecordBatch| {
        let path = format!("{dir}/{}", data_file_name(&FragmentRef::Id(0)));
        put_rows(
            store,
            path,
            &table,
            &head.schema,
            &full,
            next_edit_fragment(),
        )
        .await
    };
    match edit {
        Edit::Append(rows) => {
            let ids = ids_of(&rows)?;
            if ids.len() as u64 > positions.end - positions.start {
                return Err(Error::Storage(format!(
                    "{} rows, {} positions",
                    ids.len(),
                    positions.end - positions.start
                )));
            }
            let pos = (0..ids.len() as u64)
                .map(|i| vec![(positions.start + i) as i64])
                .collect();
            let (file, schema) =
                put(with_system_columns(sys(ids, pos), &user_columns(&rows))?).await?;
            Ok((
                edit_part(&table, head, PartKind::Append, vec![file]),
                None,
                schema,
            ))
        }
        Edit::Update(rows) => {
            let ids = ids_of(&rows)?;
            let stored = existing_rows(
                &head.dataset,
                &ids.iter().map(String::as_str).collect::<Vec<_>>(),
            )
            .await?;
            missing(&ids, |id| stored.contains_key(id))?;
            let user = user_columns(&rows);
            // A partial update first reads the unchanged columns and their `__fg_key_*` /
            // `__fg_recipe_*` metadata columns (spec 5.21).
            let other: Vec<String> = head
                .schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .filter(|n| !n.starts_with('_') && user.column_by_name(n).is_none())
                .collect();
            let mut copy_cols: Vec<String> = Vec::new();
            for n in &other {
                copy_cols.push(n.clone());
                for internal in [internal_key_column(n), internal_recipe_column(n)] {
                    if head.schema.field_with_name(&internal).is_ok() {
                        copy_cols.push(internal);
                    }
                }
            }
            let user = if copy_cols.is_empty() {
                user
            } else {
                let old = by_ids(
                    &head.dataset,
                    &StringArray::from(ids.clone()),
                    &[vec!["_id".to_string()], copy_cols.clone()].concat(),
                )
                .await?;
                let old_ids = old
                    .column_by_name("_id")
                    .and_then(|c| c.as_string_opt::<i32>());
                let at: HashMap<&str, u32> = old_ids
                    .map(|c| {
                        c.iter()
                            .enumerate()
                            .filter_map(|(i, v)| Some((v?, i as u32)))
                            .collect()
                    })
                    .unwrap_or_default();
                let take = UInt32Array::from(
                    ids.iter()
                        .map(|id| at.get(id.as_str()).copied())
                        .collect::<Vec<_>>(),
                );
                let mut fields: Vec<Field> = user
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect();
                let mut cols = user.columns().to_vec();
                for n in &copy_cols {
                    let c = old
                        .column_by_name(n)
                        .ok_or_else(|| Error::Storage(format!("no column {n}")))?;
                    cols.push(
                        arrow::compute::take(c.as_ref(), &take, None).map_err(Error::storage)?,
                    );
                    let orig = old
                        .schema()
                        .field_with_name(n)
                        .map(|f| f.clone().with_nullable(true))
                        .unwrap_or_else(|_| Field::new(n, c.data_type().clone(), true));
                    fields.push(orig);
                }
                RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?
            };
            let pos = ids.iter().map(|id| stored[id].1.pos.clone()).collect();
            let mut s = sys(ids.clone(), pos);
            s.parents = Some(ids.iter().map(|id| stored[id].1.parent.clone()).collect());
            let full = sort_by_pos(with_system_columns(s, &user)?)?;
            let (file, schema) = put(full).await?;
            Ok((
                edit_part(&table, head, PartKind::Update, vec![file]),
                Some(DeleteRows::Ids(StringArray::from(ids))),
                schema,
            ))
        }
        Edit::Delete(ids) => {
            let stored = existing_rows(
                &head.dataset,
                &ids.iter().map(String::as_str).collect::<Vec<_>>(),
            )
            .await?;
            missing(&ids, |id| stored.contains_key(id))?;
            Ok((
                edit_part(&table, head, PartKind::Delete, vec![]),
                Some(DeleteRows::Ids(StringArray::from(ids))),
                None,
            ))
        }
    }
}

/// `p.table(name, rows)` on a literal: the `_id` diff against the stored rows by
/// `read::row_hashes` (literal row i at `_pos` [i]); None when equal. One part: an Append
/// of new rows, a Delete of gone rows, or an Update of both (changed rows are deleted and
/// written again), plus any widened/new `SchemaRef`.
pub async fn sync_literal(
    head: &Head,
    rows: RecordBatch,
    _hash: Key,
) -> Result<Option<Vec<(Part, Option<DeleteRows>, Option<SchemaRef>)>>> {
    let ids = ids_of(&rows)?;
    let user = user_columns(&rows);
    // Cast to stored types only when compatible (never into `fg.none` placeholder type), and
    // preserve field metadata.
    let mut cols = Vec::with_capacity(user.num_columns());
    let mut fields = Vec::with_capacity(user.num_columns());
    for (f, c) in user.schema().fields().iter().zip(user.columns()) {
        let (cast_col, field) = match head.schema.field_with_name(f.name()) {
            Ok(s)
                if !is_no_values(s)
                    && c.null_count() < c.len()
                    && s.data_type() != f.data_type()
                    && unify(s.data_type(), f.data_type()).as_ref() == Some(s.data_type()) =>
            {
                let cc = cast_unified(c, s.data_type())?;
                let mut meta = s.metadata().clone();
                if meta.is_empty() {
                    meta = f.metadata().clone();
                }
                (
                    cc,
                    Field::new(f.name(), s.data_type().clone(), true).with_metadata(meta),
                )
            }
            _ => (c.clone(), f.as_ref().clone().with_nullable(true)),
        };
        cols.push(cast_col);
        fields.push(field);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(user.num_rows()));
    let user = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &options)
        .map_err(Error::storage)?;
    let pos: Vec<Vec<i64>> = (0..ids.len() as i64).map(|i| vec![i]).collect();
    let new = with_system_columns(sys(ids.clone(), pos), &user)?;
    let new_hashes = row_hashes(&new);
    // Stored rows: `_id` + the literal's columns + `_pos`.
    let mut want = vec!["_id".to_string(), "_pos".to_string()];
    want.extend(
        user.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| head.schema.field_with_name(n).is_ok()),
    );
    let mut stored: HashMap<String, Key> = HashMap::new();
    if head.rows > 0 {
        let mut s =
            crate::tables::read::scan(&head.dataset, &want, None, crate::tables::read::Order::Any)?;
        while let Some(b) = s.next().await {
            let b = b.map_err(Error::storage)?;
            let hashes = row_hashes(&b);
            let id = b
                .column_by_name("_id")
                .ok_or_else(|| Error::Storage("no _id".into()))?
                .as_string::<i32>()
                .clone();
            for (i, h) in hashes.into_iter().enumerate() {
                stored.insert(id.value(i).to_string(), h);
            }
        }
    }
    let lit: HashSet<&str> = ids.iter().map(String::as_str).collect();
    let mut gone: Vec<String> = stored
        .keys()
        .filter(|k| !lit.contains(k.as_str()))
        .cloned()
        .collect();
    let write: Vec<u32> = (0..ids.len())
        .filter(|&i| stored.get(&ids[i]) != Some(&new_hashes[i]))
        .map(|i| i as u32)
        .collect();
    gone.extend(
        write
            .iter()
            .map(|&i| &ids[i as usize])
            .filter(|id| stored.contains_key(*id))
            .cloned(),
    );
    if gone.is_empty() && write.is_empty() {
        return Ok(None);
    }
    let table = table_of_dir(&dir_of_uri_str(&head.dataset));
    let mut files = Vec::new();
    let mut widened = None;
    if !write.is_empty() {
        let rows = arrow::compute::take_record_batch(&new, &UInt32Array::from(write))
            .map_err(Error::storage)?;
        let (file, schema) = write_literal(head, &table, rows).await?;
        files.push(file);
        widened = schema;
    }
    gone.sort();
    let deletes = (!gone.is_empty()).then(|| DeleteRows::Ids(StringArray::from(gone)));
    let kind = match (files.is_empty(), deletes.is_some()) {
        (false, true) => PartKind::Update,
        (false, false) => PartKind::Append,
        _ => PartKind::Delete,
    };
    Ok(Some(vec![(
        edit_part(&table, head, kind, files),
        deletes,
        widened,
    )]))
}

/// `data/g<generation>-n<n>-<uuid>.lance` for `FragmentRef::Job`, `data/<uuid>.lance`
/// otherwise (spec 5.1).
pub fn data_file_name(fragment: &FragmentRef) -> String {
    match fragment {
        FragmentRef::Job { generation, n } => {
            format!("data/g{generation}-n{n}-{}.lance", new_uuid())
        }
        FragmentRef::Id(_) => format!("data/{}.lance", new_uuid()),
    }
}

/// (generation, n) of a base file a lease made, from its path (with or without `data/`).
pub fn parse_job_file(path: &str) -> Option<(u64, u32)> {
    let name = path.rsplit('/').next()?;
    let rest = name.strip_prefix('g')?;
    let (g, rest) = rest.split_once("-n")?;
    let (n, _) = rest.split_once('-')?;
    Some((g.parse().ok()?, n.parse().ok()?))
}

/// Coordinator, at build (spec 5.34): one deletion file for `fragment` holding the union of
/// its existing deletion vector and `offsets`, PUT to `_deletions/`; in cluster mode kept
/// with `BlockCache::keep` (spec 5.2).
pub async fn write_deletions(
    store: &Store,
    table: &str,
    fragment: &Fragment,
    offsets: &[u32],
    keep: bool,
) -> Result<DeletionFile> {
    use lance_table::io::deletion::relative_deletion_file_path;
    let dir = table_dir(store, table);
    let mut set = roaring::RoaringBitmap::new();
    if let Some(old) = &fragment.deletion_file {
        let path = store.path(&format!(
            "{dir}/{}",
            relative_deletion_file_path(fragment.id, old)
        ));
        set = parse_deletions(old.file_type.clone(), &read_whole(store, &path).await?)?;
    }
    set.extend(offsets.iter().copied());
    let id = u64::from_str_radix(&new_uuid().replace('-', "")[..16], 16).unwrap_or(1);
    let read_version = fragment
        .deletion_file
        .as_ref()
        .map(|d| d.read_version)
        .unwrap_or(0);
    let df = DeletionFile {
        read_version,
        id,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(set.len() as usize),
        base_id: None,
    };
    let mut out = Vec::new();
    set.serialize_into(&mut out)?;
    let path = store.path(&format!(
        "{dir}/{}",
        relative_deletion_file_path(fragment.id, &df)
    ));
    store
        .put(&path, Bytes::from(out.clone()), PutMode::Overwrite)
        .await?;
    if keep {
        store.cache.keep(path.as_ref(), &out)?;
    }
    Ok(df)
}

/// A Lance `DataFile` → the wire form, `fields` and `column_indices` left empty (spec 5.11).
pub fn to_wire(d: &DataFile, columns: Vec<String>) -> WireDataFile {
    let file_size_bytes = d.file_size_bytes.get().map(|n| n.get()).unwrap_or(0);
    WireDataFile {
        path: d.path.clone(),
        fields: Vec::new(),
        column_indices: Vec::new(),
        columns,
        file_major_version: d.file_major_version,
        file_minor_version: d.file_minor_version,
        file_size_bytes,
        base_id: d.base_id,
    }
}

// ---- private

/// The batch in stored order, cast; the file's schema when a column widened, dropped
/// `fg.none`, or is new. All-null columns skip kind checks and adopt the stored type.
fn file_columns(
    table: &str,
    out: &Schema,
    batch: &RecordBatch,
) -> Result<(RecordBatch, Option<SchemaRef>)> {
    let bs = batch.schema();
    // Skip `check_kinds` for all-null columns: they carry no values to conflict with stored kinds.
    let non_null_fields: Vec<Field> = bs
        .fields()
        .iter()
        .enumerate()
        .filter(|(i, _)| batch.column(*i).null_count() < batch.column(*i).len())
        .map(|(_, f)| f.as_ref().clone())
        .collect();
    check_kinds(table, out, &Schema::new(non_null_fields))?;
    let mut order: Vec<usize> = out
        .fields()
        .iter()
        .filter_map(|f| bs.index_of(f.name()).ok())
        .collect();
    order.extend(
        (0..bs.fields().len()).filter(|i| out.field_with_name(bs.field(*i).name()).is_err()),
    );
    let (mut fields, mut cols, mut changed) = (Vec::new(), Vec::new(), false);
    for i in order {
        let (f, col) = (bs.field(i), batch.column(i));
        let Ok(stored) = out.field_with_name(f.name()) else {
            changed = true;
            fields.push(f.as_ref().clone().with_nullable(true));
            cols.push(col.clone());
            continue;
        };
        let st = stored.data_type();
        let (col, meta) = if col.null_count() == col.len() {
            (new_null_array(st, col.len()), stored.metadata().clone())
        } else if is_no_values(stored) {
            // An `fg.none`/`Null` column accepts any non-null Arrow type; drop `fg.none` and mark
            // schema changed even when the incoming type is Utf8.
            changed = true;
            let mut m = f.metadata().clone();
            m.remove(NO_VALUES);
            (col.clone(), m)
        } else {
            let to = unify(st, f.data_type()).ok_or_else(|| Error::TypeConflict {
                table: table.to_string(),
                column: f.name().clone(),
                detail: format!(
                    "column {} of {table} stores {st} values, the rows hold {}",
                    f.name(),
                    f.data_type()
                ),
            })?;
            changed |= &to != st;
            (cast_unified(col, &to)?, stored.metadata().clone())
        };
        let nullable = stored.is_nullable() || col.null_count() > 0;
        fields.push(Field::new(f.name(), col.data_type().clone(), nullable).with_metadata(meta));
        cols.push(col);
    }
    let schema = Arc::new(Schema::new(fields));
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let b = RecordBatch::try_new_with_options(schema.clone(), cols, &options)
        .map_err(Error::storage)?;
    Ok((b, changed.then_some(schema)))
}

/// `rows` aligned to `out` (`file_columns`) and PUT as one file at `path` (relative to the
/// store root): its `FileRef` with the `_pos` bounds, and the widened schema.
async fn put_rows(
    store: &Store,
    path: String,
    table: &str,
    out: &Schema,
    rows: &RecordBatch,
    fragment: FragmentRef,
) -> Result<(FileRef, Option<SchemaRef>)> {
    let (batch, widened) = file_columns(table, out, rows)?;
    let pos = pos_bounds_of(&batch);
    let n = batch.num_rows() as u64;
    let file = write_file(store, &store.path(&path), batch).await?;
    Ok((
        FileRef {
            files: vec![file],
            rows: n,
            fragment,
            pos,
        },
        widened,
    ))
}

/// One lance-file v2.2 file of `batch`, uploaded at `path` (multipart in 16 MiB parts past `BLOCK`).
async fn write_file(store: &Store, path: &Path, batch: RecordBatch) -> Result<WireDataFile> {
    let bytes = encode_file(&batch).await?;
    let size = bytes.len() as u64;
    store.put_object(path, bytes.clone()).await?;
    if store.local.is_none() {
        store.cache.know_size(path.as_ref(), size);
        if store.cache.is_priority(path.as_ref()) || size <= store.cache.limit() / 4 {
            for at in (0..bytes.len()).step_by(crate::disk::BLOCK as usize) {
                let end = (at + crate::disk::BLOCK as usize).min(bytes.len());
                let _ = store.cache.put_range(path.as_ref(), at as u64, &bytes[at..end]);
            }
        }
    }
    Ok(wire(
        path.filename().unwrap_or_default().to_string(),
        &batch,
        size,
    ))
}

/// The wire form of a lance-file v2.2 file of `batch` (no field ids, spec 5.11).
fn wire(path: String, batch: &RecordBatch, size: u64) -> WireDataFile {
    let columns = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    WireDataFile {
        path,
        fields: Vec::new(),
        column_indices: Vec::new(),
        columns,
        file_major_version: 2,
        file_minor_version: 2,
        file_size_bytes: size,
        base_id: None,
    }
}

/// The bytes of a lance-file v2.2 file holding `batch` (written to a temporary file, the
/// writer's one local sink).
async fn encode_file(batch: &RecordBatch) -> Result<Bytes> {
    let schema =
        lance_core::datatypes::Schema::try_from(batch.schema().as_ref()).map_err(lance_err)?;
    let tmp = tempfile::NamedTempFile::new()?;
    let file = tokio::fs::File::create(tmp.path()).await?;
    let options = lance_file::writer::FileWriterOptions::default();
    let mut w = lance_file::versions::v2_2::Writer::try_new(Box::new(file), schema, options)
        .map_err(lance_err)?;
    w.write_batch(batch).await.map_err(lance_err)?;
    w.finish().await.map_err(lance_err)?;
    Ok(Bytes::from(tokio::fs::read(tmp.path()).await?))
}

/// The first and last `_pos` (lexicographic min and max) of a base file's rows.
fn pos_bounds_of(batch: &RecordBatch) -> Option<(Vec<i64>, Vec<i64>)> {
    let l = batch.column_by_name("_pos")?.as_list_opt::<i32>()?;
    let all = move || {
        (0..l.len())
            .filter(move |i| l.is_valid(*i))
            .map(move |i| pos_at(l, i))
    };
    Some((all().min()?, all().max()?))
}

/// `_pos` and `_call` of a node file of an earlier part, by physical row: reads the file's
/// own schema so columns not yet in `head.dataset.schema()` are tolerated.
async fn pos_and_call(head: &Head, file: &WireDataFile, rows: u64) -> Result<RecordBatch> {
    use lance_file::version::ConcreteFileVersion;
    let ds = &head.dataset;
    let version = ConcreteFileVersion::from_data_file_numbers(
        file.file_major_version,
        file.file_minor_version,
    )
    .unwrap_or(ConcreteFileVersion::V2_2);
    let name = file.path.strip_prefix("data/").unwrap_or(&file.path);
    let full_path = ds.data_dir().clone().join(name);
    let mut file_schema = read_file_schema(ds, &full_path, file.file_size_bytes).await?;
    file_schema.set_field_id(None);
    let (fields, column_indices) = lance_file::versions::data_file_columns(version, &file_schema);
    let mut frag = Fragment::new(u32::MAX as u64);
    frag.files = vec![DataFile::new(
        name.to_string(),
        fields,
        column_indices,
        version,
        std::num::NonZero::new(file.file_size_bytes),
        file.base_id,
    )];
    frag.physical_rows = Some(rows as usize);
    let ff = lance::dataset::fragment::FileFragment::new(Arc::new(ds.clone()), frag);
    let want: Vec<&str> = ["_pos", "_call"]
        .into_iter()
        .filter(|c| file_schema.field(c).is_some())
        .collect();
    let proj = file_schema.project(&want).map_err(lance_err)?;
    // Open with `proj` directly so shifted field IDs on `ds.manifest.schema` cannot collide
    // with `file_schema.set_field_id(None)`.
    let reader = ff
        .open(&proj, lance::dataset::fragment::FragReadConfig::default())
        .await
        .map_err(lance_err)?;
    let parts: Vec<RecordBatch> = reader
        .read_all(8192)
        .await
        .map_err(lance_err)?
        .buffered(1)
        .try_collect()
        .await
        .map_err(lance_err)?;
    arrow::compute::concat_batches(&Arc::new(Schema::from(&proj)), &parts).map_err(Error::storage)
}

/// The table directory (relative to the store root) of a table name, as `Tables::uri` maps
/// names (placement aside: these writers get one `Store`).
fn table_dir(store: &Store, table: &str) -> String {
    let uri = if let Some(op) = table.strip_prefix("cache:") {
        store.cache_uri(op)
    } else if table == "blobs.lance" {
        store.blobs_uri()
    } else if let Some(n) = crate::system::system_table(table) {
        store.system_uri(n)
    } else {
        store.table_uri(table)
    };
    dir_of_uri(store, &uri)
}

fn dir_of_uri(store: &Store, uri: &str) -> String {
    uri.strip_prefix(store.root.as_str())
        .unwrap_or(uri)
        .trim_matches('/')
        .to_string()
}

/// The table directory of a dataset under its store, from the URI alone: the part from
/// `tables/`, `cache/`, `system/` or `blobs.lance` on.
fn dir_of_uri_str(ds: &Dataset) -> String {
    let uri = ds.uri().trim_end_matches('/');
    match ["/tables/", "/cache/", "/system/"]
        .into_iter()
        .find_map(|mark| uri.rfind(mark))
    {
        Some(i) => uri[i + 1..].to_string(),
        None => uri.rsplit('/').next().unwrap_or(uri).to_string(),
    }
}

/// The table name of a directory: `tables/t.lance` → `t`, `cache/o.lance` → `cache:o`.
fn table_of_dir(dir: &str) -> String {
    let base = dir.trim_end_matches(".lance");
    if let Some(t) = base.strip_prefix("tables/") {
        t.to_string()
    } else if let Some(o) = base.strip_prefix("cache/") {
        format!("cache:{o}")
    } else if let Some(s) = base.strip_prefix("system/") {
        if s == "calls_recent" {
            s.to_string()
        } else {
            format!("fg.{s}")
        }
    } else {
        dir.to_string()
    }
}

/// `sync_literal`'s file: PUT through the head dataset's object store (Lance's own store
/// client, block-cache wrapped) under the dataset's `data/`.
async fn write_literal(
    head: &Head,
    table: &str,
    rows: RecordBatch,
) -> Result<(FileRef, Option<SchemaRef>)> {
    let (batch, widened) = file_columns(table, head.schema.as_ref(), &rows)?;
    let bytes = encode_file(&batch).await?;
    let os = head.dataset.object_store(None).await.map_err(lance_err)?;
    let name = format!("{}.lance", new_uuid());
    let path = head.dataset.data_dir().clone().join(name.as_str());
    os.put(&path, &bytes).await.map_err(lance_err)?;
    let file = wire(name, &batch, bytes.len() as u64);
    Ok((
        FileRef {
            files: vec![file],
            rows: batch.num_rows() as u64,
            fragment: next_edit_fragment(),
            pos: pos_bounds_of(&batch),
        },
        widened,
    ))
}

fn edit_part(table: &str, head: &Head, kind: PartKind, files: Vec<FileRef>) -> Part {
    Part {
        table: table.to_string(),
        seq: 0,
        kind,
        files,
        inline: None,
        pack: None,
        deletes: Vec::new(),
        ids: None,
        schema: None,
        schema_version: head.schema_version,
        depends_on: Vec::new(),
        known: None,
    }
}

fn sys(ids: Vec<String>, positions: Vec<Vec<i64>>) -> SystemColumns {
    SystemColumns {
        ids,
        positions,
        job: None,
        parents: None,
        call: None,
        source: None,
    }
}

/// The `_id` column of client rows: strings, none null, none twice.
fn ids_of(rows: &RecordBatch) -> Result<Vec<String>> {
    let col = rows
        .column_by_name("_id")
        .ok_or_else(|| Error::Definition("rows need an id".into()))?;
    let col = col
        .as_string_opt::<i32>()
        .ok_or_else(|| Error::Definition("_id must be a string".into()))?;
    if col.null_count() > 0 {
        return Err(Error::Definition("every row needs an id".into()));
    }
    let ids: Vec<String> = col
        .iter()
        .map(|s| s.unwrap_or_default().to_string())
        .collect();
    let mut seen = HashSet::with_capacity(ids.len());
    if let Some(dup) = ids.iter().find(|id| !seen.insert(*id)) {
        return Err(Error::Definition(format!("duplicate _id {dup:?}")));
    }
    Ok(ids)
}

fn user_columns(rows: &RecordBatch) -> RecordBatch {
    let keep: Vec<usize> = (0..rows.num_columns())
        .filter(|&i| !rows.schema().field(i).name().starts_with('_'))
        .collect();
    rows.project(&keep).expect("existing columns")
}

/// `NotFound` naming the `_id`s `has` lacks (UD027, UD030, UA044).
fn missing<S: AsRef<str>>(ids: &[S], has: impl Fn(&str) -> bool) -> Result<()> {
    let gone: Vec<&str> = ids.iter().map(S::as_ref).filter(|id| !has(id)).collect();
    gone.is_empty()
        .then_some(())
        .ok_or_else(|| Error::NotFound(format!("no rows with _id {}", gone.join(", "))))
}

/// A whole object: from the block cache when its size is known there, else one GET.
async fn read_whole(store: &Store, path: &Path) -> Result<Bytes> {
    if let Some(size) = store.cache.size(path.as_ref()) {
        return store.get_range(path, 0..size).await;
    }
    let r = store.object_store.get(path).await.map_err(store_err)?;
    r.bytes().await.map_err(store_err)
}

fn parse_deletions(kind: DeletionFileType, bytes: &[u8]) -> Result<roaring::RoaringBitmap> {
    match kind {
        DeletionFileType::Bitmap => {
            roaring::RoaringBitmap::deserialize_from(bytes).map_err(Error::storage)
        }
        DeletionFileType::Array => {
            let mut set = roaring::RoaringBitmap::new();
            for b in
                arrow_ipc::reader::FileReader::try_new(std::io::Cursor::new(bytes.to_vec()), None)
                    .map_err(Error::storage)?
            {
                set.extend(
                    b.map_err(Error::storage)?
                        .column(0)
                        .as_primitive::<arrow::datatypes::UInt32Type>()
                        .values()
                        .iter()
                        .copied(),
                );
            }
            Ok(set)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_file_names_round_trip() {
        let name = data_file_name(&FragmentRef::Job {
            generation: 7,
            n: 3,
        });
        assert!(name.starts_with("data/g7-n3-") && name.ends_with(".lance"));
        assert_eq!(parse_job_file(&name), Some((7, 3)));
        assert_eq!(
            parse_job_file(name.trim_start_matches("data/")),
            Some((7, 3))
        );
        assert_eq!(parse_job_file(&data_file_name(&FragmentRef::Id(1))), None);
    }

    #[test]
    fn in_pos_ranges_handles_many_single_row_ranges_and_calls() {
        use arrow::array::{Int64Builder, ListBuilder};
        use arrow_schema::DataType;

        let n = 50_000usize;
        let mut lb = ListBuilder::new(Int64Builder::new());
        let mut calls = Vec::with_capacity(n);
        for i in 0..n {
            lb.values().append_value(i as i64);
            lb.append(true);
            calls.push(if i % 2 == 0 { "c1" } else { "c2" });
        }
        let pos_arr: ArrayRef = Arc::new(lb.finish());
        let call_arr: ArrayRef = Arc::new(StringArray::from(calls));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "_pos",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                false,
            ),
            Field::new("_call", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![pos_arr, call_arr]).unwrap();

        // 49,998 single-row plain ranges (leaving only rows 0 and 1, mimicking limit=2 on 50k rows)
        // plus one call-scoped range hitting row 0 ("c1") and missing row 1 ("c2").
        let mut ranges: Vec<PosRange> = (2..n as i64)
            .map(|i| PosRange {
                lo: vec![i],
                hi: vec![i + 1],
                call: None,
            })
            .collect();
        ranges.push(PosRange {
            lo: vec![0],
            hi: vec![2],
            call: Some("c1".into()),
        });

        let (plain, by_call) = prepare_pos_ranges(&ranges);
        assert_eq!(plain.len(), 1, "contiguous single-row ranges should merge into 1 interval");
        let matched = in_pos_ranges(&batch, &plain, &by_call);
        assert_eq!(matched.len(), n - 1);
        assert_eq!(matched[0], 0);
        assert_eq!(matched[1], 2);
        assert_eq!(*matched.last().unwrap(), (n - 1) as u32);
    }
}
