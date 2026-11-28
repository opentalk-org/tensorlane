//! `ExpandOp`: the `Variant` of 1→N ops (`Shape::Expand`); yielded records to rows (`_id`,
//! `_pos` = P ++ [index], `_parent`), shared with `stream.rs`, `of.rs` and `writers.rs`; the
//! parent's children range sent with its new children; the orphan check off the path.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::Schema;
use async_trait::async_trait;
use fg_core::{Error, Key, Result, SOURCE_COLUMN, StoredKey, new_call_id};
use fg_protocol::{FragmentRef, NodeKind, OpSpec, PartKind, PosRange, Progress};
use fg_store::cache::store::{OpCache, Probe, entry_keys};
use fg_store::system::CallEvent;
use fg_store::tables::columns::{
    KEY_COLUMN, SystemColumns, key_array, key_at, pos_array, with_system_columns,
};
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;

use crate::execution::edge::{Kind, Msg};
use crate::execution::runtime::Ctx;
use crate::execution::stage::*;
use crate::execution::util::*;
use crate::execution::worker::{RowError, RowsRequest, YieldChunk, root_skip};

pub const ROW: &str = "__fg_row";
pub const INDEX: &str = "__fg_index";
pub const IDVAL: &str = "__fg_idval";

/// The writer a producing stage is in a table with writers (`<name>:<id>`, `_source`, `[rank] ++ _pos`).
#[derive(Clone, Debug)]
pub struct Scope {
    pub name: String,
    pub rank: u64,
}

impl Scope {
    pub fn of(index: &fg_graph::GraphIndex<'_>, node: &str) -> Option<Scope> {
        index.writer_of(node).map(|(name, rank)| Scope {
            name: name.to_string(),
            rank,
        })
    }

    pub fn only(&self) -> String {
        format!("{SOURCE_COLUMN} = {}", quote(&self.name))
    }

    /// Rows of another table as this writer's.
    pub fn apply(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let ids: Vec<Option<String>> = strings(rows, "_id")
            .into_iter()
            .map(|id| id.map(|id| format!("{}:{id}", self.name)))
            .collect();
        let mut rows = set_column(rows, "_id", str_array(ids), Default::default())?;
        if rows.column_by_name("_pos").is_some() {
            let pos = pos_array(positions(&rows).into_iter().map(|p| self.ranked(&p)));
            rows = set_column(&rows, "_pos", pos, Default::default())?;
        }
        let rows = set_column(
            &rows,
            SOURCE_COLUMN,
            str_array(vec![Some(self.name.clone()); rows.num_rows()]),
            Default::default(),
        )?;
        let mut meta = rows.schema().metadata().clone();
        meta.insert(META_GIVEN_IDS.into(), "1".into());
        let fields = rows.schema().fields().clone();
        replace_schema(rows, Arc::new(Schema::new_with_metadata(fields, meta)))
    }

    pub(crate) fn ranked(&self, p: &[i64]) -> Vec<i64> {
        std::iter::once(self.rank as i64)
            .chain(p.iter().copied())
            .collect()
    }
}

/// Per yield entry: its parent's (or call's) `_id`, position prefix and cell or call key.
pub struct Owner<'a> {
    pub id: &'a str,
    pub pos: &'a [i64],
    pub key: Option<Key>,
    pub is_parent: bool,
}

/// kept: `E/stages/yields.rs:88-175`: one row per entry; `_id` from the key field or
/// `<owner>:<index>` (writer-prefixed), `_pos` = [rank] ++ owner pos ++ [index].
pub(crate) fn rows_from_entries(
    entries: &RecordBatch,
    owners: &[Owner<'_>],
    table: &str,
    job: &str,
    call: Option<&str>,
    scope: Option<&Scope>,
) -> Result<RecordBatch> {
    let (idx, idval) = (u32s(entries, INDEX), strings(entries, IDVAL));
    let (mut ids, mut seen) = (
        Vec::with_capacity(owners.len()),
        HashSet::with_capacity(owners.len()),
    );
    for (k, o) in owners.iter().enumerate() {
        let id = idval[k]
            .clone()
            .unwrap_or_else(|| format!("{}:{}", o.id, idx[k].unwrap_or(0)));
        let id = scope.map_or(id.clone(), |s| format!("{}:{id}", s.name));
        if !seen.insert(id.clone()) {
            return Err(Error::DuplicateId {
                table: table.to_string(),
                ids: vec![id],
            });
        }
        ids.push(id);
    }
    let positions = owners
        .iter()
        .zip(&idx)
        .map(|(o, i)| {
            scope
                .map(|s| s.rank as i64)
                .into_iter()
                .chain(o.pos.iter().copied())
                .chain([i.unwrap_or(0) as i64])
                .collect()
        })
        .collect();
    let keep: Vec<usize> = (0..entries.num_columns())
        .filter(|c| {
            ![ROW, INDEX, IDVAL, KEY_COLUMN].contains(&entries.schema().field(*c).name().as_str())
        })
        .collect();
    let user = entries.project(&keep).map_err(Error::storage)?;
    let parents = owners
        .iter()
        .any(|o| o.is_parent)
        .then(|| owners.iter().map(|o| Some(o.id.to_string())).collect());
    let (job, call, source) = (
        Some(job.to_string()),
        call.map(str::to_string),
        scope.map(|s| s.name.clone()),
    );
    let rows = with_system_columns(
        SystemColumns {
            ids,
            positions,
            job,
            parents,
            call,
            source,
        },
        &user,
    )?;
    set_column(
        &rows,
        KEY_COLUMN,
        key_array(owners.iter().map(|o| o.key)),
        Default::default(),
    )
}

struct ExpandResolved {
    key_base: Key,
    values: Vec<ResolvedValue>,
    args_text: Arc<Vec<(String, String)>>,
}

pub struct ExpandOp {
    node: String,
    parent: String,
    table: String,
    op: Arc<OpSpec>,
    raw_key_base: Key,
    args: Vec<fg_protocol::ArgSpec>,
    #[allow(dead_code)]
    cache: Option<Arc<OpCache>>,
    scope: Option<Scope>,
    given_ids: bool,
    has_downstream: bool,
    /// True when `self.parent` is produced by an unstored node (`store=False` view / unnamed op).
    parent_unstored: bool,
    /// True when this lease observes every parent row (Home split, no `limit=`).
    full_parent_stream: bool,
    /// Fragments of `parent` whose parents may have committed children.
    replace: BTreeSet<u64>,
    /// True when refreshing/rerunning without a per-fragment lease filter (Home mode).
    replace_all: bool,
    /// Parents (`_pos`) whose children this lease already handed to the publisher.
    sent: Mutex<BTreeSet<Vec<i64>>>,
    /// Parent `_id` hashes seen in this lease (used for orphan cleanup when `parent_unstored`).
    seen_parents: Mutex<HashSet<[u8; 16]>>,
    /// Parent `_id` hashes whose committed children were deleted by `orphans()` in this lease;
    /// prevents `split_committed()` from skipping cache-hit rewrites against a stale snapshot.
    orphans_deleted: Mutex<HashSet<[u8; 16]>>,
    hits: Hits,
    computed: Vec<String>,
    root_skip: usize,
    resolved: tokio::sync::OnceCell<ExpandResolved>,
    /// Lightweight per-parent metadata index of `self.table` (`_parent`, `_pos`, `__fg_key`,
    /// `_job`, plus `_rowaddr` only when `has_downstream`), scanned once in parallel across
    /// fragments without reading user columns. Size is `O(num_parents)`.
    committed: tokio::sync::OnceCell<Option<CommittedMeta>>,
    out: Option<Outlets>,
}

/// Uniform-value accumulator across a parent's committed rows (no nested `Option<Option<T>>`).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Tri<T> {
    Empty,
    One(T),
    Mixed,
}

impl<T: PartialEq> Tri<T> {
    fn observe(&mut self, v: Option<T>) {
        match (&*self, v) {
            (Tri::Mixed, _) => {}
            (Tri::Empty, Some(x)) => *self = Tri::One(x),
            (Tri::Empty, None) => *self = Tri::Mixed,
            (Tri::One(cur), Some(x)) if *cur == x => {}
            (Tri::One(_), _) => *self = Tri::Mixed,
        }
    }

    fn merge(&mut self, other: Tri<T>) {
        match (&*self, other) {
            (_, Tri::Empty) | (Tri::Mixed, _) => {}
            (Tri::Empty, o) => *self = o,
            (Tri::One(a), Tri::One(b)) if *a == b => {}
            (Tri::One(_), _) => *self = Tri::Mixed,
        }
    }
}

/// SplitMix64 mixer for order-independent child index multiset fingerprints.
fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

#[derive(Clone, Debug)]
struct ParentMeta {
    count: usize,
    uniform_key: Tri<StoredKey>,
    uniform_job: Tri<String>,
    uniform_pos_prefix: Tri<Vec<i64>>,
    idx_xor: u64,
    idx_sum: u64,
    /// Distinct Lance fragment IDs containing this parent's committed rows (for targeted fallback).
    frags: Vec<u64>,
    /// Committed `_rowaddr`s (populated only when `has_downstream` is true).
    addrs: Vec<u64>,
}

impl Default for ParentMeta {
    fn default() -> Self {
        ParentMeta {
            count: 0,
            uniform_key: Tri::Empty,
            uniform_job: Tri::Empty,
            uniform_pos_prefix: Tri::Empty,
            idx_xor: 0,
            idx_sum: 0,
            frags: Vec::new(),
            addrs: Vec::new(),
        }
    }
}

impl ParentMeta {
    fn observe(
        &mut self,
        frag_id: u64,
        addr: Option<u64>,
        pos: &[i64],
        key: Option<StoredKey>,
        job: Option<&str>,
    ) {
        self.count += 1;
        self.uniform_key.observe(key);
        self.uniform_job.observe(job.map(str::to_string));
        if pos.is_empty() {
            self.uniform_pos_prefix = Tri::Mixed;
        } else {
            let prefix = pos[..pos.len() - 1].to_vec();
            self.uniform_pos_prefix.observe(Some(prefix));
            let m = mix64(pos[pos.len() - 1] as u64);
            self.idx_xor ^= m;
            self.idx_sum = self.idx_sum.wrapping_add(m);
        }
        if self.frags.last() != Some(&frag_id) && !self.frags.contains(&frag_id) {
            self.frags.push(frag_id);
        }
        if let Some(a) = addr {
            self.addrs.push(a);
        }
    }

    fn merge(&mut self, other: ParentMeta) {
        self.count += other.count;
        self.uniform_key.merge(other.uniform_key);
        self.uniform_job.merge(other.uniform_job);
        self.uniform_pos_prefix.merge(other.uniform_pos_prefix);
        self.idx_xor ^= other.idx_xor;
        self.idx_sum = self.idx_sum.wrapping_add(other.idx_sum);
        for f in other.frags {
            if !self.frags.contains(&f) {
                self.frags.push(f);
            }
        }
        self.addrs.extend(other.addrs);
    }

    /// True iff this parent's committed rows in `self.table` are provably identical to its cache
    /// hit: exact child count, `_pos` prefix, child index set, and either matching parent
    /// `__fg_key` or matching immutable `_job` with all deduplicated cache entries.
    fn matches_committed(
        &self,
        expected_prefix: &[i64],
        expected_count: usize,
        cache_idx_xor: u64,
        cache_idx_sum: u64,
        parent_key: Option<&StoredKey>,
        cache_uniform_job: Option<&str>,
    ) -> bool {
        if expected_count == 0 || self.count != expected_count {
            return false;
        }
        if self.idx_xor != cache_idx_xor || self.idx_sum != cache_idx_sum {
            return false;
        }
        if !matches!(&self.uniform_pos_prefix, Tri::One(p) if p.as_slice() == expected_prefix) {
            return false;
        }
        let key_ok = matches!((&self.uniform_key, parent_key), (Tri::One(a), Some(b)) if a == b);
        let job_ok = matches!(
            (&self.uniform_job, cache_uniform_job),
            (Tri::One(a), Some(b)) if a.as_str() == b
        );
        key_ok || job_ok
    }
}

struct CommittedMeta {
    ds: lance::Dataset,
    parents: HashMap<[u8; 16], ParentMeta>,
}

const META_SCAN_CONCURRENCY: usize = 16;

fn id_hash16(id: &str) -> [u8; 16] {
    let h = blake3::hash(id.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&h.as_bytes()[..16]);
    out
}

fn child_content_hash(parent: Option<&str>, pos: &[i64], val_hash: &Key) -> u64 {
    let mut h = blake3::Hasher::new();
    if let Some(p) = parent {
        h.update(&(p.len() as u32).to_le_bytes());
        h.update(p.as_bytes());
    } else {
        h.update(&u32::MAX.to_le_bytes());
    }
    h.update(&(pos.len() as u32).to_le_bytes());
    for &x in pos {
        h.update(&x.to_le_bytes());
    }
    h.update(&val_hash.0);
    u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().expect("8 bytes"))
}

impl ExpandOp {
    pub fn new(ctx: &Arc<Ctx>, spec: &StageSpec, out: Outlets) -> Result<ExpandOp> {
        let not_expand = || Error::Planning(format!("{} is not a 1→N call", spec.node));
        let op = spec.op.clone().ok_or_else(not_expand)?;
        let Some(NodeKind::Call {
            args,
            key_base,
            row_table: Some(parent),
            ..
        }) = ctx.graph.node(&spec.node).map(|n| &n.kind)
        else {
            return Err(not_expand());
        };
        let (Output::Table(table) | Output::Yields(table)) = &spec.output else {
            return Err(Error::Planning(format!(
                "{} has no output table",
                spec.node
            )));
        };
        let cache = if ctx.lease.caches.contains_key(&op.name) {
            Some(ctx.op_cache(&op.name)?)
        } else {
            None
        };
        let index = fg_graph::GraphIndex::new(&ctx.graph)?;
        let scope = Scope::of(&index, &spec.node);
        let has_downstream = ctx.graph.nodes.iter().any(|n| {
            n.id != spec.node
                && (ctx.plan.listed.contains(&n.id)
                    || ctx.lease.sets.iter().any(|s| s.stages.contains(&n.id)))
                && index.inputs(&n.id).iter().any(|i| i.table == *table)
        });
        let parent_unstored = index.producers(parent).iter().any(|p| !index.stored(p));
        let full_parent_stream = ctx.plan.limit.is_none()
            && ctx.lease.sets.iter().any(|s| {
                s.stages.contains(&spec.node) && s.mode == fg_protocol::SplitMode::Home
            });
        let refreshing = ctx.refresh(&op.name) || ctx.lease.rerun;
        let (replace, replace_all): (BTreeSet<u64>, bool) = {
            let from_sets: BTreeSet<u64> = if refreshing {
                ctx.lease
                    .sets
                    .iter()
                    .filter(|s| s.stages.contains(&spec.node))
                    .flat_map(|s| s.fragments.get(parent).cloned().unwrap_or_default())
                    .collect()
            } else {
                BTreeSet::new()
            };
            if !from_sets.is_empty() {
                (from_sets, false)
            } else {
                let entry = ctx.lease.replace_children.get(&op.name);
                let from_plan: BTreeSet<u64> = entry
                    .into_iter()
                    .flatten()
                    .copied()
                    .collect();
                let all = (refreshing && from_plan.is_empty())
                    || entry.is_some_and(|v| v.is_empty());
                (from_plan, all)
            }
        };
        Ok(ExpandOp {
            node: spec.node.clone(),
            parent: parent.clone(),
            table: table.clone(),
            given_ids: op.options.key.is_some(),
            has_downstream,
            parent_unstored,
            full_parent_stream,
            computed: computed_columns(ctx, args),
            root_skip: root_skip(&ctx.graph, &spec.node),
            op,
            raw_key_base: *key_base,
            args: args.clone(),
            cache,
            scope,
            replace,
            replace_all,
            sent: Mutex::default(),
            seen_parents: Mutex::default(),
            orphans_deleted: Mutex::default(),
            hits: Hits::default(),
            resolved: tokio::sync::OnceCell::new(),
            committed: tokio::sync::OnceCell::new(),
            out: Some(out),
        })
    }

    async fn resolve(&self, ctx: &Ctx) -> Result<&ExpandResolved> {
        self.resolved
            .get_or_try_init(|| async move {
                let key_base =
                    init_values_key(ctx, &self.op, ctx.plan.coded(&self.op.name, self.raw_key_base))
                        .await?;
                let (values, key_base) = resolve_value_args(ctx, &self.args, key_base).await?;
                Ok(ExpandResolved {
                    key_base,
                    values,
                    args_text: args_text(ctx, &self.args).await?,
                })
            })
            .await
    }

    /// The children of a unit's parents (`__fg_row` already the unit's row), in (row, index) order,
    /// along with each child's raw `__fg_idval` for cache preservation.
    fn children(
        &self,
        ctx: &Ctx,
        parents: &RecordBatch,
        keys: &[StoredKey],
        chunks: &[YieldChunk],
    ) -> Result<(RecordBatch, Vec<Option<String>>)> {
        let batches: Vec<RecordBatch> = chunks
            .iter()
            .map(|c| c.rows.clone())
            .filter(|r| r.num_rows() > 0)
            .collect();
        if batches.is_empty() {
            return Ok((
                RecordBatch::new_empty(Arc::new(Schema::empty())),
                Vec::new(),
            ));
        }
        let unified = unify(&batches)?;
        let all = arrow::compute::concat_batches(&unified[0].schema(), &unified)
            .map_err(Error::storage)?;
        let (rows, idx) = (u32s(&all, ROW), u32s(&all, INDEX));
        let mut order: Vec<u32> = (0..all.num_rows() as u32)
            .filter(|j| rows[*j as usize].is_some())
            .collect();
        order.sort_by_key(|j| (rows[*j as usize], idx[*j as usize]));
        let raw_idvals = strings(&all, IDVAL);
        let idvals: Vec<Option<String>> = order
            .iter()
            .map(|j| raw_idvals[*j as usize].clone())
            .collect();
        let pids: Vec<String> = strings(parents, "_id")
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect();
        let ppos = positions(parents);
        let owner = |j: &u32| {
            let r = rows[*j as usize].unwrap_or(0) as usize;
            Owner {
                id: &pids[r],
                pos: &ppos[r],
                key: keys.get(r).map(full_key),
                is_parent: true,
            }
        };
        let owners: Vec<Owner<'_>> = order.iter().map(owner).collect();
        let children = rows_from_entries(
            &take_rows(&all, &order)?,
            &owners,
            &self.table,
            &ctx.job,
            None,
            self.scope.as_ref(),
        )?;
        Ok((children, idvals))
    }

    /// `PosRange{lo: P, hi: P⁺}` of each parent that may have committed children (fragment in
    /// `replace`, or sent before by this lease); adjacent ones share a range, a hit breaks it.
    fn replaced(
        &self,
        parents: &RecordBatch,
        fragment: Option<FragmentRef>,
        hit: &[bool],
    ) -> Vec<PosRange> {
        ranges(
            &self.replace,
            self.replace_all,
            &self.sent,
            self.scope.as_ref(),
            parents,
            fragment,
            hit,
        )
    }

    /// Each child of a parent that did not fail as a record under the parent's cell key;
    /// succeeded childless parents get a null sentinel entry (`__fg_index = null`) so they hit cache too.
    fn entries(
        &self,
        ctx: &Ctx,
        unit: &Unit,
        children: &RecordBatch,
        child_idvals: &[Option<String>],
        errors: &[RowError],
    ) -> Result<Option<RecordBatch>> {
        let failed: HashSet<u32> = errors.iter().map(|e| e.row).collect();
        let pids = strings(&unit.rows, "_id");
        let row_of: HashMap<&str, usize> = pids
            .iter()
            .enumerate()
            .filter_map(|(i, p)| p.as_deref().map(|p| (p, i)))
            .collect();
        let (pos, ids) = if children.num_rows() > 0 {
            (positions(children), strings(children, "_id"))
        } else {
            (Vec::new(), Vec::new())
        };
        let (mut keep, mut keys, mut has_child) = (Vec::new(), Vec::new(), HashSet::new());
        if children.num_rows() > 0 {
            for (j, p) in strings(children, "_parent").iter().enumerate() {
                if let Some(&r) = p.as_deref().and_then(|p| row_of.get(p))
                    && !failed.contains(&(r as u32))
                {
                    keep.push(j as u32);
                    keys.push(unit.keys[r]);
                    has_child.insert(r);
                }
            }
        }
        let childless: Vec<usize> = (0..unit.rows.num_rows())
            .filter(|r| !failed.contains(&(*r as u32)) && !has_child.contains(r))
            .collect();
        if keep.is_empty() && childless.is_empty() {
            return Ok(None);
        }
        let (value_arr, value_field, index_arr, id_arr, all_keys): (
            ArrayRef,
            arrow::datatypes::Field,
            UInt32Array,
            StringArray,
            Vec<StoredKey>,
        ) = if !keep.is_empty() {
            let taken = take_rows(children, &keep)?;
            let mut records = row_struct(&taken, &[])?;
            if self.given_ids
                || keep
                    .iter()
                    .any(|j| child_idvals.get(*j as usize).is_some_and(Option::is_some))
            {
                let kept_idvals: Vec<Option<String>> = keep
                    .iter()
                    .map(|j| child_idvals.get(*j as usize).cloned().flatten())
                    .collect();
                records = struct_with_idval(records, kept_idvals)?;
            }
            let vf = arrow::datatypes::Field::new("value", records.data_type().clone(), true);
            if childless.is_empty() {
                let index = UInt32Array::from_iter_values(
                    keep.iter()
                        .map(|j| pos[*j as usize].last().copied().unwrap_or(0) as u32),
                );
                let id_arr = StringArray::from(
                    keep.iter()
                        .map(|j| ids[*j as usize].clone())
                        .collect::<Vec<_>>(),
                );
                (records, vf, index, id_arr, keys)
            } else {
                let nulls = arrow::array::new_null_array(records.data_type(), childless.len());
                let combined = arrow::compute::concat(&[records.as_ref(), nulls.as_ref()])
                    .map_err(Error::storage)?;
                let mut idx_vec: Vec<Option<u32>> = keep
                    .iter()
                    .map(|j| Some(pos[*j as usize].last().copied().unwrap_or(0) as u32))
                    .collect();
                idx_vec.resize(idx_vec.len() + childless.len(), None);
                let mut id_vec: Vec<Option<String>> =
                    keep.iter().map(|j| ids[*j as usize].clone()).collect();
                for &r in &childless {
                    keys.push(unit.keys[r]);
                    id_vec.push(pids[r].clone());
                }
                (
                    combined,
                    vf,
                    UInt32Array::from(idx_vec),
                    StringArray::from(id_vec),
                    keys,
                )
            }
        } else {
            // Only childless parents: store null sentinel entries matching output schema if known.
            let out = output_schema(ctx, &self.table)?;
            let mut user_fields: Vec<Arc<arrow::datatypes::Field>> = out
                .fields()
                .iter()
                .filter(|f| is_user_column(f.name()))
                .cloned()
                .collect();
            if self.given_ids && !user_fields.is_empty() {
                user_fields.push(Arc::new(arrow::datatypes::Field::new(
                    IDVAL,
                    arrow::datatypes::DataType::Utf8,
                    true,
                )));
            }
            let dt = if user_fields.is_empty() {
                arrow::datatypes::DataType::Null
            } else {
                arrow::datatypes::DataType::Struct(user_fields.into())
            };
            let nulls = arrow::array::new_null_array(&dt, childless.len());
            let vf = arrow::datatypes::Field::new("value", dt, true);
            let idx_vec: Vec<Option<u32>> = vec![None; childless.len()];
            let id_vec: Vec<Option<String>> = childless.iter().map(|&r| pids[r].clone()).collect();
            let all_keys: Vec<StoredKey> = childless.iter().map(|&r| unit.keys[r]).collect();
            (
                nulls,
                vf,
                UInt32Array::from(idx_vec),
                StringArray::from(id_vec),
                all_keys,
            )
        };
        OpCache::entries(
            &self.op.name,
            &self.table,
            "",
            &all_keys,
            &id_arr,
            &ctx.job,
            &value_field,
            value_arr,
            Some(&index_arr),
        )
        .map(Some)
    }

    /// Children whose `_parent` is gone, deleted as `PosRange` parts of 1,000.
    // plan gap: the lease does not say which child fragments the parent's change touched, so
    // the whole child table (this writer's rows) is read, one batch of `_parent` at a time.
    async fn orphans(
        ctx: &Ctx,
        parent: &str,
        table: &str,
        scope: Option<&Scope>,
        deleted_parents: &Mutex<HashSet<[u8; 16]>>,
    ) -> Result<Option<RecordBatch>> {
        if ctx.lease.inputs.get(table).is_none_or(|h| h.version == 0) {
            return Ok(None);
        }
        let parents = ctx.open_input(parent).await?;
        let parent_est: usize = parents
            .manifest()
            .fragments
            .iter()
            .map(|f| f.physical_rows.unwrap_or(0))
            .sum();
        let mut live_parents: HashSet<[u8; 16]> = HashSet::with_capacity(parent_est);
        let mut pstream = fg_store::tables::read::scan(
            &parents,
            &["_id".to_string()],
            None,
            fg_store::tables::read::Order::Any,
        )?;
        while let Some(pb) = pstream.next().await {
            ctx.check_cancelled()?;
            let pb = pb.map_err(Error::storage)?;
            for id in strings(&pb, "_id").into_iter().flatten() {
                live_parents.insert(id_hash16(&id));
            }
        }
        ExpandOp::delete_orphans_not_in(ctx, &live_parents, table, scope, deleted_parents).await
    }

    async fn delete_orphans_not_in(
        ctx: &Ctx,
        live_parents: &HashSet<[u8; 16]>,
        table: &str,
        scope: Option<&Scope>,
        deleted_parents: &Mutex<HashSet<[u8; 16]>>,
    ) -> Result<Option<RecordBatch>> {
        if ctx.lease.inputs.get(table).is_none_or(|h| h.version == 0) {
            return Ok(None);
        }
        let children = ctx.open_input(table).await?;
        let mut columns = vec!["_parent".to_string(), "_pos".to_string()];
        if children.schema().field("_id").is_some() {
            columns.push("_id".to_string());
        }
        let filter = scope.map(Scope::only);
        let mut stream = fg_store::tables::read::scan(
            &children,
            &columns,
            filter.as_deref(),
            fg_store::tables::read::Order::Any,
        )?;
        let mut ranges = Vec::new();
        let mut deleted_batches: Vec<RecordBatch> = Vec::new();
        let mut published = false;
        while let Some(b) = stream.next().await {
            ctx.check_cancelled()?;
            let b = b.map_err(Error::storage)?;
            let (ps, pos) = (strings(&b, "_parent"), positions(&b));
            let mut orphan_idx: Vec<u32> = Vec::new();
            for (idx, (p, at)) in ps.iter().zip(&pos).enumerate() {
                if let Some(p) = p.as_ref() {
                    let ph = id_hash16(p);
                    if !live_parents.contains(&ph) {
                        deleted_parents.lock().insert(ph);
                        ranges.push(PosRange {
                            lo: at.clone(),
                            hi: pos_after(at),
                            call: None,
                        });
                        orphan_idx.push(idx as u32);
                    }
                }
            }
            if !orphan_idx.is_empty() {
                deleted_batches.push(take_rows(&b, &orphan_idx)?);
            }
            while ranges.len() >= 1000 {
                let rest = ranges.split_off(1000);
                published = true;
                ctx.publisher.add(
                    new_part(
                        table,
                        PartKind::Delete,
                        Vec::new(),
                        std::mem::replace(&mut ranges, rest),
                        Vec::new(),
                    ),
                    None,
                    None,
                );
            }
        }
        if !ranges.is_empty() {
            published = true;
            ctx.publisher.add(
                new_part(table, PartKind::Delete, Vec::new(), ranges, Vec::new()),
                None,
                None,
            );
        }
        if published {
            // Commit orphan deletes before new parents emit rows so freed `_id`s do not collide.
            ctx.publisher.flush().await?;
        }
        Ok(if deleted_batches.is_empty() {
            None
        } else if deleted_batches.len() == 1 {
            deleted_batches.pop()
        } else {
            let unified = unify(&deleted_batches)?;
            Some(
                arrow::compute::concat_batches(&unified[0].schema(), &unified)
                    .map_err(Error::storage)?,
            )
        })
    }

    fn record_seen_parents(&self, ctx: &Ctx, parents: &RecordBatch) {
        if self.parent_unstored && ctx.lease.orphans.contains(&self.table) {
            let mut seen = self.seen_parents.lock();
            for id in strings(parents, "_id").into_iter().flatten() {
                seen.insert(id_hash16(&id));
            }
        }
    }

    /// Deleted parents (live input): their children ranges as a Delete part.
    // plan gap: a `Deleted` message of `_id`s only has no `_pos`; those are left to the orphan check.
    async fn parents_deleted(&self, ctx: &Ctx, rows: &RecordBatch) -> Result<()> {
        let ranked = |p: Vec<i64>| self.scope.as_ref().map_or(p.clone(), |s| s.ranked(&p));
        let ranges: Vec<PosRange> = positions(rows)
            .into_iter()
            .filter(|p| !p.is_empty())
            .map(|p| {
                let p = ranked(p);
                PosRange {
                    hi: pos_after(&p),
                    lo: p,
                    call: None,
                }
            })
            .collect();
        if ranges.is_empty() {
            return Ok(());
        }
        if let Some(out) = &self.out {
            let downstream = if !out.readers.is_empty() || out.live.is_some() {
                let mut dropped = out.drop_ranges_returning(&self.table, &ranges).await;
                let _ = ctx.publisher.flush().await;
                dropped.extend(committed_matching_ranges(ctx, &self.table, &ranges).await?);
                if dropped.is_empty() {
                    None
                } else {
                    let unified = unify(&dropped)?;
                    Some(
                        arrow::compute::concat_batches(&unified[0].schema(), &unified)
                            .map_err(Error::storage)?,
                    )
                }
            } else {
                None
            };
            out.deletes(ranges, downstream).await?;
        } else {
            ctx.publisher.add(
                new_part(
                    &self.table,
                    PartKind::Delete,
                    Vec::new(),
                    ranges,
                    Vec::new(),
                ),
                None,
                None,
            );
        }
        Ok(())
    }

    /// One `fg.calls` row per parent that ran.
    fn call_events(
        &self,
        ctx: &Ctx,
        unit: &Unit,
        attempts: &[Attempt<YieldChunk>],
        failed: &[RowError],
        children: &RecordBatch,
        started: i64,
        args_text: Arc<Vec<(String, String)>>,
    ) -> Vec<CallEvent> {
        let n = unit.rows.num_rows();
        let failed: HashSet<u32> = failed.iter().map(|e| e.row).collect();
        let pids = strings(&unit.rows, "_id");
        let mut counts: HashMap<String, u64> = HashMap::new();
        for p in strings(children, "_parent").into_iter().flatten() {
            *counts.entry(p).or_default() += 1;
        }
        let gpu = attempts.iter().map(|a| a.resp.gpu_seconds).sum::<f64>() / n.max(1) as f64;
        let (op_key, finished) = (
            ctx.plan.coded(&self.op.name, self.op.op_key).to_hex(),
            now_us(),
        );
        let event = |i: usize| {
            let (attempt, worker) = attempts
                .iter()
                .enumerate()
                .rev()
                .find(|(_, a)| a.rows.contains(&(i as u32)))
                .map_or_else(
                    || (1, String::new()),
                    |(k, a)| ((k + 1) as u32, a.resp.worker.clone()),
                );
            let bad = failed.contains(&(i as u32));
            let out = if bad {
                0
            } else {
                pids[i]
                    .as_ref()
                    .and_then(|p| counts.get(p))
                    .copied()
                    .unwrap_or(0)
            };
            CallEvent {
                id: new_call_id(),
                job: ctx.job.clone(),
                op: self.op.name.clone(),
                op_key: op_key.clone(),
                call_key: unit.keys.get(i).map(|k| k.to_hex()),
                partition: call_partition(ctx, &unit.rows, i),
                worker,
                attempt,
                started,
                finished: Some(finished),
                status: if bad { "failed" } else { "succeeded" }.into(),
                rows_in: 1,
                rows_out: out,
                rows_cached: 0,
                cursor: None,
                gpu_seconds: gpu,
                times: None,
                args: Some(args_text.clone()),
            }
        };
        (0..n).map(event).collect()
    }
    /// Scans ONLY system metadata columns (`_parent`, `_pos`, optional `__fg_key` / `_job`, plus
    /// `_rowaddr` when `has_downstream`) of `self.table` in parallel across fragments once per
    /// lease. Keeps `O(num_parents)` RAM and avoids loading user columns of large output tables.
    async fn committed_meta(&self, ctx: &Ctx) -> Result<Option<&CommittedMeta>> {
        let opt = self
            .committed
            .get_or_try_init(|| async {
                let Ok(ds) = ctx.open_input(&self.table).await else {
                    return Ok::<_, Error>(None);
                };
                if ds.schema().field("_parent").is_none() || ds.schema().field("_pos").is_none() {
                    return Ok(None);
                }
                let has_key = ds.schema().field(KEY_COLUMN).is_some();
                let has_job = ds.schema().field("_job").is_some();
                let mut cols: Vec<&str> = vec!["_parent", "_pos"];
                if has_key {
                    cols.push(KEY_COLUMN);
                }
                if has_job {
                    cols.push("_job");
                }
                let frags: Vec<_> = ds.manifest().fragments.iter().cloned().collect();
                let need_addrs = self.has_downstream;
                let filter = self.scope.as_ref().map(Scope::only);
                let parts: Vec<HashMap<[u8; 16], ParentMeta>> = futures::stream::iter(frags)
                    .map(|frag| {
                        let ds = &ds;
                        let cols = &cols;
                        let filter = filter.as_deref();
                        async move {
                            let frag_id = frag.id;
                            let mut sc = ds.scan();
                            sc.with_fragments(vec![frag]);
                            sc.project(cols).map_err(Error::storage)?;
                            if let Some(f) = filter {
                                sc.filter(f).map_err(Error::storage)?;
                            }
                            if need_addrs {
                                sc.with_row_address();
                            }
                            let mut stream = sc.try_into_stream().await.map_err(Error::storage)?;
                            let mut local: HashMap<[u8; 16], ParentMeta> = HashMap::new();
                            while let Some(b) = stream.next().await {
                                let b = b.map_err(Error::storage)?;
                                let n = b.num_rows();
                                if n == 0 {
                                    continue;
                                }
                                let parents = strings(&b, "_parent");
                                let pos = positions(&b);
                                let jobs = if has_job {
                                    Some(strings(&b, "_job"))
                                } else {
                                    None
                                };
                                let key_col = if has_key {
                                    b.column_by_name(KEY_COLUMN)
                                } else {
                                    None
                                };
                                let addrs = if need_addrs {
                                    Some(
                                        b.column_by_name("_rowaddr")
                                            .ok_or_else(|| {
                                                Error::Storage("scan without row addresses".into())
                                            })?
                                            .as_primitive::<arrow::datatypes::UInt64Type>(),
                                    )
                                } else {
                                    None
                                };
                                for i in 0..n {
                                    let Some(p) = parents[i].as_deref() else {
                                        continue;
                                    };
                                    let k = key_col.and_then(|c| key_at(c.as_ref(), i));
                                    let j = jobs.as_ref().and_then(|js| js[i].as_deref());
                                    let a = addrs.as_ref().map(|aa| aa.value(i));
                                    local
                                        .entry(id_hash16(p))
                                        .or_default()
                                        .observe(frag_id, a, &pos[i], k, j);
                                }
                            }
                            Ok::<_, Error>(local)
                        }
                    })
                    .buffer_unordered(META_SCAN_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut parents: HashMap<[u8; 16], ParentMeta> = HashMap::new();
                for part in parts {
                    for (ph, pm) in part {
                        parents
                            .entry(ph)
                            .and_modify(|e| e.merge(pm.clone()))
                            .or_insert(pm);
                    }
                }
                if need_addrs {
                    for pm in parents.values_mut() {
                        pm.addrs.sort_unstable();
                    }
                }
                Ok(Some(CommittedMeta { ds, parents }))
            })
            .await?;
        Ok(opt.as_ref())
    }

    /// Scans ONLY the fragments `frag_ids` of `meta.ds` and builds `(id_hash, row_addr,
    /// content_hash)` ONLY for rows whose `_parent` hash is in `target_parents`. Never reads
    /// unrelated fragments or loads the full output table's user columns into memory.
    async fn scan_committed_subset(
        &self,
        meta: &CommittedMeta,
        user_cols: &[String],
        target_parents: &HashSet<[u8; 16]>,
        frag_ids: &BTreeSet<u64>,
    ) -> Result<Option<Vec<([u8; 16], u64, u64)>>> {
        if frag_ids.is_empty() || target_parents.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if user_cols
            .iter()
            .any(|c| meta.ds.schema().field(c).is_none())
        {
            return Ok(None);
        }
        let mut cols = vec![
            "_id".to_string(),
            "_parent".to_string(),
            "_pos".to_string(),
        ];
        cols.extend(user_cols.iter().cloned());
        let frags: Vec<_> = meta
            .ds
            .manifest()
            .fragments
            .iter()
            .filter(|f| frag_ids.contains(&f.id))
            .cloned()
            .collect();
        if frags.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let filter = self.scope.as_ref().map(Scope::only);
        let parts: Vec<Vec<([u8; 16], u64, u64)>> = futures::stream::iter(frags)
            .map(|frag| {
                let ds = &meta.ds;
                let cols = &cols;
                let filter = filter.as_deref();
                async move {
                    let mut sc = ds.scan();
                    sc.with_fragments(vec![frag]);
                    sc.project(cols).map_err(Error::storage)?;
                    if let Some(f) = filter {
                        sc.filter(f).map_err(Error::storage)?;
                    }
                    sc.with_row_address();
                    let mut stream = sc.try_into_stream().await.map_err(Error::storage)?;
                    let mut rows = Vec::new();
                    while let Some(b) = stream.next().await {
                        let b = b.map_err(Error::storage)?;
                        let n = b.num_rows();
                        if n == 0 {
                            continue;
                        }
                        let parents = strings(&b, "_parent");
                        let keep_idx: Vec<usize> = (0..n)
                            .filter(|&i| {
                                parents[i]
                                    .as_deref()
                                    .is_some_and(|p| target_parents.contains(&id_hash16(p)))
                            })
                            .collect();
                        if keep_idx.is_empty() {
                            continue;
                        }
                        let ids = strings(&b, "_id");
                        let pos = positions(&b);
                        let addrs = b
                            .column_by_name("_rowaddr")
                            .ok_or_else(|| Error::Storage("scan without row addresses".into()))?
                            .as_primitive::<arrow::datatypes::UInt64Type>();
                        let arrays: Vec<ArrayRef> = user_cols
                            .iter()
                            .filter_map(|c| b.column_by_name(c).cloned())
                            .collect();
                        let val_hashes = fg_store::cache::keys::hash_row_values(&arrays, n);
                        for i in keep_idx {
                            if let Some(id) = ids[i].as_deref() {
                                let ih = id_hash16(id);
                                let ch = child_content_hash(
                                    parents[i].as_deref(),
                                    &pos[i],
                                    &val_hashes[i],
                                );
                                rows.push((ih, addrs.value(i), ch));
                            }
                        }
                    }
                    Ok::<_, Error>(rows)
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        let mut rows: Vec<([u8; 16], u64, u64)> = parts.into_iter().flatten().collect();
        rows.sort_unstable_by_key(|(k, _, _)| *k);
        Ok(Some(rows))
    }

    /// Splits hit `children` into `(to_write, replayed_batches, shrink_ranges)`: parents whose
    /// children already exist identically (and with no extra stale tail rows) in `self.table` are
    /// omitted from `to_write`. If a hit parent has *more* committed rows than its cache hit
    /// (e.g. reverting to a smaller cached version or cleaning stale tail rows), its `[P, P⁺)`
    /// range is returned in `shrink_ranges` and its children are re-written atomically.
    async fn split_committed(
        &self,
        ctx: &Ctx,
        parents: &RecordBatch,
        children: RecordBatch,
    ) -> Result<(RecordBatch, Vec<(FragmentRef, RecordBatch)>, Vec<PosRange>)> {
        self.split_committed_inner(ctx, parents, children, None, true)
            .await
    }

    async fn split_committed_inner(
        &self,
        ctx: &Ctx,
        parents: &RecordBatch,
        children: RecordBatch,
        total_hit_counts: Option<&HashMap<[u8; 16], usize>>,
        emit_shrinks: bool,
    ) -> Result<(RecordBatch, Vec<(FragmentRef, RecordBatch)>, Vec<PosRange>)> {
        let Some(meta) = self.committed_meta(ctx).await? else {
            return Ok((children, Vec::new(), Vec::new()));
        };
        if meta.parents.is_empty() {
            return Ok((children, Vec::new(), Vec::new()));
        }
        let user_cols: Vec<String> = children
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| is_user_column(n))
            .collect();
        let n = children.num_rows();
        let cids = strings(&children, "_id");
        let ch_parents = strings(&children, "_parent");
        let ch_pos = positions(&children);
        let ch_arrays: Vec<ArrayRef> = user_cols
            .iter()
            .filter_map(|c| children.column_by_name(c).cloned())
            .collect();
        let ch_hashes = if n > 0 {
            fg_store::cache::keys::hash_row_values(&ch_arrays, n)
        } else {
            Vec::new()
        };
        let local_counts;
        let hit_counts = match total_hit_counts {
            Some(c) => c,
            None => {
                let mut m: HashMap<[u8; 16], usize> = HashMap::new();
                for p in ch_parents.iter().flatten() {
                    *m.entry(id_hash16(p)).or_insert(0) += 1;
                }
                local_counts = m;
                &local_counts
            }
        };
        let deleted_parents = self.orphans_deleted.lock().clone();
        let mut changed_parents: HashSet<String> = HashSet::new();
        let mut shrink_ranges: Vec<PosRange> = Vec::new();
        let parent_ids = strings(parents, "_id");
        let parent_pos = positions(parents);
        for (pid, ppos) in parent_ids.iter().zip(&parent_pos) {
            let Some(pid) = pid.as_deref() else { continue };
            let ph = id_hash16(pid);
            if deleted_parents.contains(&ph) {
                continue;
            }
            let committed_n = meta.parents.get(&ph).map_or(0, |pm| pm.count);
            let hit_n = hit_counts.get(&ph).copied().unwrap_or(0);
            if committed_n > hit_n && !ppos.is_empty() {
                changed_parents.insert(pid.to_string());
                if emit_shrinks {
                    let lo = self
                        .scope
                        .as_ref()
                        .map_or_else(|| ppos.clone(), |s| s.ranked(ppos));
                    shrink_ranges.push(PosRange {
                        hi: pos_after(&lo),
                        lo,
                        call: None,
                    });
                }
            }
        }
        if n == 0 {
            return Ok((children, Vec::new(), shrink_ranges));
        }
        // Only scan the specific fragments of parents that actually have committed rows in
        // `meta.parents` (and are not already marked changed/deleted).
        let mut target_parents: HashSet<[u8; 16]> = HashSet::new();
        let mut target_frags: BTreeSet<u64> = BTreeSet::new();
        for p in ch_parents.iter().flatten() {
            if changed_parents.contains(p) {
                continue;
            }
            let ph = id_hash16(p);
            if deleted_parents.contains(&ph) {
                continue;
            }
            if let Some(pm) = meta.parents.get(&ph) {
                if target_parents.insert(ph) {
                    target_frags.extend(pm.frags.iter().copied());
                }
            } else {
                changed_parents.insert(p.clone());
            }
        }
        let committed_rows = if target_parents.is_empty() {
            Vec::new()
        } else {
            let Some(rows) = self
                .scan_committed_subset(meta, &user_cols, &target_parents, &target_frags)
                .await?
            else {
                return Ok((children, Vec::new(), shrink_ranges));
            };
            rows
        };
        let mut matched_addr: Vec<Option<u64>> = Vec::with_capacity(n);
        for i in 0..n {
            let parent_skip = ch_parents[i].as_deref().is_some_and(|p| {
                changed_parents.contains(p) || deleted_parents.contains(&id_hash16(p))
            });
            let found = if parent_skip {
                None
            } else {
                cids[i].as_deref().and_then(|id| {
                    let ih = id_hash16(id);
                    let ch =
                        child_content_hash(ch_parents[i].as_deref(), &ch_pos[i], &ch_hashes[i]);
                    let mut p = committed_rows.partition_point(|(k, _, _)| *k < ih);
                    while p < committed_rows.len() && committed_rows[p].0 == ih {
                        if committed_rows[p].2 == ch {
                            return Some(committed_rows[p].1);
                        }
                        p += 1;
                    }
                    None
                })
            };
            matched_addr.push(found);
            if found.is_none()
                && let Some(p) = &ch_parents[i]
            {
                changed_parents.insert(p.clone());
            }
        }
        let mut keep_write: Vec<u32> = Vec::new();
        let mut replay_addrs: Vec<u64> = Vec::new();
        for i in 0..n {
            let changed = ch_parents[i]
                .as_deref()
                .is_none_or(|p| changed_parents.contains(p));
            if changed {
                keep_write.push(i as u32);
            } else if let Some(addr) = matched_addr[i] {
                replay_addrs.push(addr);
            }
        }
        if !keep_write.is_empty() && self.has_downstream {
            // Mixed batch (some hit parents changed, some unchanged) with downstream readers:
            // emit all children together so strict `_pos` order across parents is preserved.
            return Ok((children, Vec::new(), shrink_ranges));
        }
        let to_write = if keep_write.len() == n {
            children
        } else if keep_write.is_empty() {
            children.slice(0, 0)
        } else {
            take_rows(&children, &keep_write)?
        };
        let replayed = if self.has_downstream && !replay_addrs.is_empty() {
            replay_row_addrs(ctx, &meta.ds, &replay_addrs).await?
        } else {
            Vec::new()
        };
        Ok((to_write, replayed, shrink_ranges))
    }
}

async fn replay_row_addrs(
    ctx: &Ctx,
    ds: &lance::Dataset,
    replay_addrs: &[u64],
) -> Result<Vec<(FragmentRef, RecordBatch)>> {
    if replay_addrs.is_empty() {
        return Ok(Vec::new());
    }
    let replay_cols: Vec<&str> = ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.as_str())
        .filter(|name| {
            *name != KEY_COLUMN
                && !name.starts_with("__fg_key_")
                && !name.starts_with("__fg_recipe_")
        })
        .collect();
    let proj = ds.schema().project(&replay_cols).map_err(Error::storage)?;
    const REPLAY_TAKE_ROWS: usize = fg_store::tables::read::TAKE_ROWS_CHUNK;
    let mut ranges: Vec<(u64, usize, usize)> = Vec::new();
    let mut start = 0;
    while start < replay_addrs.len() {
        let frag = replay_addrs[start] >> 32;
        let mut end = start + 1;
        while end < replay_addrs.len()
            && (replay_addrs[end] >> 32) == frag
            && (end - start) < REPLAY_TAKE_ROWS
        {
            end += 1;
        }
        ranges.push((frag, start, end));
        start = end;
    }
    let taken: Vec<(u64, Vec<RecordBatch>)> = futures::stream::iter(ranges)
        .map(|(frag, s, e)| {
            let proj = proj.clone();
            async move {
                let batches =
                    fg_store::tables::read::take_rows_batches(ds, &replay_addrs[s..e], &proj)
                        .await?;
                Ok::<_, Error>((frag, batches))
            }
        })
        .buffered(8)
        .try_collect()
        .await?;
    let step = ctx.config.batch_rows.max(1);
    let mut replayed = Vec::new();
    for (frag, batches) in taken {
        for batch in batches {
            let rows = batch.num_rows();
            let mut off = 0;
            while off < rows {
                let len = step.min(rows - off);
                replayed.push((FragmentRef::Id(frag), batch.slice(off, len)));
                off += len;
            }
        }
    }
    Ok(replayed)
}

fn struct_with_idval(records: ArrayRef, idvals: Vec<Option<String>>) -> Result<ArrayRef> {
    let s = records.as_struct();
    let mut fields: Vec<Arc<arrow::datatypes::Field>> = s.fields().iter().cloned().collect();
    let mut cols: Vec<ArrayRef> = s.columns().to_vec();
    fields.push(Arc::new(arrow::datatypes::Field::new(
        IDVAL,
        arrow::datatypes::DataType::Utf8,
        true,
    )));
    cols.push(Arc::new(StringArray::from(idvals)));
    Ok(Arc::new(
        arrow::array::StructArray::try_new(fields.into(), cols, None).map_err(Error::storage)?,
    ))
}

fn is_consecutive_pos(prev: &[i64], cur: &[i64]) -> bool {
    prev.len() == cur.len()
        && !prev.is_empty()
        && prev[..prev.len() - 1] == cur[..cur.len() - 1]
        && prev[prev.len() - 1].checked_add(1) == Some(cur[cur.len() - 1])
}

fn ranges(
    replace: &BTreeSet<u64>,
    replace_all: bool,
    sent: &Mutex<BTreeSet<Vec<i64>>>,
    scope: Option<&Scope>,
    parents: &RecordBatch,
    fragment: Option<FragmentRef>,
    hit: &[bool],
) -> Vec<PosRange> {
    let in_replace =
        replace_all || matches!(fragment, Some(FragmentRef::Id(f)) if replace.contains(&f));
    let (mut sent, mut out, mut prev_pos) = (sent.lock(), Vec::<PosRange>::new(), None::<Vec<i64>>);
    for (i, p) in positions(parents).iter().enumerate() {
        let p = scope.map_or(p.clone(), |s| s.ranked(p));
        let is_hit = hit.get(i).copied().unwrap_or(false);
        let may = !is_hit && (in_replace || sent.contains(&p));
        if !is_hit {
            sent.insert(p.clone());
        }
        if !may {
            prev_pos = None;
            continue;
        }
        match (out.last_mut(), prev_pos.as_deref()) {
            (Some(r), Some(prev)) if is_consecutive_pos(prev, &p) => r.hi = pos_after(&p),
            _ => out.push(PosRange {
                lo: p.clone(),
                hi: pos_after(&p),
                call: None,
            }),
        }
        prev_pos = Some(p);
    }
    out
}

/// `children` with the ranges and the by-value flag `Outlets` reads.
fn with_ranges(children: RecordBatch, ranges: &[PosRange], given_ids: bool) -> Result<RecordBatch> {
    let mut meta = children.schema().metadata().clone();
    if !ranges.is_empty() {
        meta.insert(
            META_DELETES.into(),
            serde_json::to_string(ranges).map_err(Error::protocol)?,
        );
    }
    if given_ids {
        meta.insert(META_GIVEN_IDS.into(), "1".into());
    }
    let fields = children.schema().fields().clone();
    crate::execution::util::replace_schema(
        children,
        Arc::new(Schema::new_with_metadata(fields, meta)),
    )
}

#[async_trait]
impl Variant for ExpandOp {
    async fn prepare(&self, ctx: &Ctx) -> Result<()> {
        self.resolve(ctx).await?;
        // For stored parents, delete orphaned children before emitting new rows.
        // For unstored parents (`store=False` views), defer to `end()` using the live
        // parent `_id`s actually observed on the stream — never open a stale dropped dataset.
        if !self.parent_unstored
            && ctx.lease.orphans.contains(&self.table)
            && let Some(deleted) = ExpandOp::orphans(
                ctx,
                &self.parent,
                &self.table,
                self.scope.as_ref(),
                &self.orphans_deleted,
            )
            .await?
            && let Some(out) = &self.out
            && (!out.readers.is_empty() || out.live.is_some())
        {
            out.emit(Msg {
                batch: deleted,
                kind: Kind::Deleted,
                fragment: None,
            })
            .await?;
        }
        Ok(())
    }

    async fn replay_covered(&self, ctx: &Ctx, parents: &RecordBatch) -> Result<Option<Produced>> {
        self.record_seen_parents(ctx, parents);
        if !self.has_downstream {
            return Ok(Some(Produced::empty()));
        }
        if self.scope.is_some() {
            return Ok(None);
        }
        let Some(meta) = self.committed_meta(ctx).await? else {
            return Ok(None);
        };
        let mut replay_addrs = Vec::new();
        for pid in strings(parents, "_id").into_iter().flatten() {
            if let Some(pm) = meta.parents.get(&id_hash16(&pid)) {
                replay_addrs.extend_from_slice(&pm.addrs);
            }
        }
        let replayed = replay_row_addrs(ctx, &meta.ds, &replay_addrs).await?;
        Ok(Some(Produced {
            replayed,
            ..Produced::empty()
        }))
    }

    async fn misses(
        &self,
        ctx: &Ctx,
        rows: &RecordBatch,
        keys: &[StoredKey],
    ) -> Result<Vec<Unit>> {
        self.record_seen_parents(ctx, rows);
        Ok(vec![Unit {
            rows: rows.clone(),
            keys: keys.to_vec(),
            kind: UnitKind::Parent,
        }])
    }

    async fn call(&self, ctx: &Ctx, unit: Unit) -> Result<Produced> {
        let res = self.resolve(ctx).await?;
        let (started, wall, n) = (now_us(), Instant::now(), unit.rows.num_rows());
        let (_, input) = call_args(
            &self.node,
            &self.args,
            &unit.rows,
            &self.computed,
            &res.values,
        )?;
        let keys: Vec<Key> = unit.keys.iter().map(full_key).collect();
        let input = set_column(
            &input,
            fg_protocol::SEED,
            seeds(&keys, &(0..n as u32).collect::<Vec<_>>()),
            Default::default(),
        )?;
        let request = |input| RowsRequest {
            job_id: ctx.job.clone(),
            node: self.node.clone(),
            op: self.op.name.clone(),
            input,
            streams: None,
            root_skip: self.root_skip,
        };
        let (attempts, failed) = with_retries(
            &input,
            self.op.options.retries,
            |r: &YieldChunk| &r.errors,
            |_, input| ctx.workers.call_expand(request(input)),
        )
        .await?;
        // A retry's `__fg_row` names a row of that attempt: back to the unit's row; rows of
        // parents that failed this attempt (or every attempt) are left out so partial yields from
        // a failed attempt never collide with a retry's yields.
        let bad: HashSet<u32> = failed.iter().map(|e| e.row).collect();
        let mut chunks = Vec::with_capacity(attempts.len());
        for a in &attempts {
            report_logs(ctx, &self.op.name, &a.resp.worker, &a.resp.logs);
            let attempt_bad: HashSet<u32> = a.resp.errors.iter().map(|e| e.row).collect();
            let raw_rows = u32s(&a.resp.rows, ROW);
            let rows: Vec<Option<u32>> = raw_rows
                .iter()
                .map(|r| r.and_then(|r| a.rows.get(r as usize).copied()))
                .collect();
            let keep: Vec<u32> = (0..rows.len() as u32)
                .filter(|j| {
                    let k = *j as usize;
                    raw_rows[k].is_some_and(|lr| !attempt_bad.contains(&lr))
                        && rows[k].is_some_and(|r| !bad.contains(&r))
                })
                .collect();
            if !keep.is_empty() {
                let fixed = set_column(
                    &a.resp.rows,
                    ROW,
                    Arc::new(UInt32Array::from(rows)) as ArrayRef,
                    Default::default(),
                )?;
                chunks.push(YieldChunk {
                    rows: take_rows(&fixed, &keep)?,
                    ..a.resp.clone()
                });
            }
        }
        let (children, child_idvals) = self.children(ctx, &unit.rows, &unit.keys, &chunks)?;
        let fragment = unit
            .rows
            .schema()
            .metadata()
            .get(META_FRAGMENT)
            .and_then(|j| serde_json::from_str(j).ok());
        let ranges = self.replaced(&unit.rows, fragment, &vec![false; n]);
        let entries = self.entries(ctx, &unit, &children, &child_idvals, &failed)?;
        let events = self.call_events(
            ctx,
            &unit,
            &attempts,
            &failed,
            &children,
            started,
            res.args_text.clone(),
        );
        report_calls(ctx, &events);
        ctx.count(
            &self.op.name,
            Progress {
                done: (n - bad.len()) as u64,
                failed: bad.len() as u64,
                ..Default::default()
            },
        );
        let rows = Some(with_ranges(children, &ranges, self.given_ids)?);
        Ok(Produced {
            cells: None,
            rows,
            replayed: Vec::new(),
            errors: failed,
            seconds: wall.elapsed().as_secs_f64(),
            entries,
            call: None,
        })
    }

    /// Children of hit parents from the probe's entries (`OpCache::probe_all`: every entry of
    /// the parent's key, one per child, in `__fg_index` order); a hit parent sends no range.
    /// Entries of one index written twice (two jobs that both missed the parent) count once.
    /// Null sentinel entries (`__fg_index = null`, childless parent) emit 0 children.
    async fn hits(&self, ctx: &Ctx, rows: &RecordBatch, probe: &Probe) -> Result<Produced> {
        self.record_seen_parents(ctx, rows);
        let n = rows.num_rows() as u64;
        let index_of = u32s(&probe.values, INDEX);
        let values = probe
            .values
            .column_by_name("value")
            .ok_or_else(|| Error::Storage("op cache probe without a value column".into()))?;
        let mut pairs: Vec<(usize, u32)> = Vec::new();
        for p in 0..probe.hits.len() {
            let entries: Vec<u32> = match probe.all.get(p) {
                Some(all) if !probe.all.is_empty() => all.clone(),
                _ => probe.hits[p].into_iter().collect(),
            };
            let mut mine: Vec<(u32, u32)> = entries
                .into_iter()
                .filter_map(|h| {
                    let idx = index_of.get(h as usize).copied().flatten()?;
                    (!values.is_null(h as usize)).then_some((idx, h))
                })
                .collect();
            mine.sort_by_key(|(i, _)| *i);
            mine.dedup_by_key(|(i, _)| *i);
            pairs.extend(mine.into_iter().map(|(_, h)| (p, h)));
        }
        let in_inputs = ctx
            .lease
            .inputs
            .get(&self.table)
            .is_some_and(|h| h.version > 0);
        if pairs.is_empty() {
            self.hits.add(n, 0, n, None);
            if in_inputs {
                let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
                let (_, _, shrink_ranges) = self.split_committed(ctx, rows, empty.clone()).await?;
                if !shrink_ranges.is_empty() {
                    return Ok(Produced {
                        rows: Some(with_ranges(empty, &shrink_ranges, false)?),
                        ..Produced::empty()
                    });
                }
            }
            return Ok(Produced::empty());
        }
        let parents: Vec<usize> = pairs.iter().map(|(p, _)| *p).collect();
        let at = UInt32Array::from_iter_values(pairs.iter().map(|(_, h)| *h));
        let records = arrow::compute::take(values.as_ref(), &at, None).map_err(Error::storage)?;
        let records = records.as_struct_opt().ok_or_else(|| {
            Error::Storage(format!(
                "op cache of {}: entries are not records",
                self.op.name
            ))
        })?;
        let mut entries = RecordBatch::from(records.clone());
        if let Some(index) = probe.values.column_by_name(INDEX) {
            entries = set_column(
                &entries,
                INDEX,
                arrow::compute::take(index.as_ref(), &at, None).map_err(Error::storage)?,
                Default::default(),
            )?;
        }
        let pids: Vec<String> = strings(rows, "_id")
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect();
        let (ppos, keys) = (positions(rows), entry_keys(&probe.values));
        let owner = |(p, h): (&usize, u32)| Owner {
            id: &pids[*p],
            pos: &ppos[*p],
            key: keys
                .get(h as usize)
                .copied()
                .flatten()
                .map(|k| full_key(&k)),
            is_parent: true,
        };
        let owners: Vec<Owner<'_>> = parents
            .iter()
            .zip(at.values().iter().copied())
            .map(owner)
            .collect();
        let children = rows_from_entries(
            &entries,
            &owners,
            &self.table,
            &ctx.job,
            None,
            self.scope.as_ref(),
        )?;
        let total_children = children.num_rows() as u64;
        let table_exists = in_inputs
            || ctx
                .lease
                .outputs
                .get(&self.table)
                .is_some_and(|h| h.schema_version > 0);
        let (children, replayed, shrink_ranges) = if in_inputs {
            self.split_committed(ctx, rows, children).await?
        } else {
            (children, Vec::new(), Vec::new())
        };
        self.hits.add(n, total_children, n, None);
        if children.num_rows() == 0 && replayed.is_empty() && shrink_ranges.is_empty() {
            return Ok(Produced::empty());
        }
        let rows = (children.num_rows() > 0 || !shrink_ranges.is_empty())
            .then(|| with_ranges(children, &shrink_ranges, self.given_ids || table_exists))
            .transpose()?;
        Ok(Produced {
            rows,
            replayed,
            ..Produced::empty()
        })
    }

    /// Bounded-chunk cache-hit materialization for 1→N ops: reads lightweight metadata
    /// (`__fg_index`, `_job`) first, skips `value` reads completely for parents already
    /// identically committed in `self.table` (`CommittedMeta`), and streams `value` batches via
    /// `take_row_batches` only for parents that actually need writing or verification.
    async fn hits_from_addrs(
        &self,
        ctx: &Ctx,
        cache: &OpCache,
        rows: &RecordBatch,
        keys: &[StoredKey],
        addrs: &[Vec<u64>],
    ) -> Result<Vec<Produced>> {
        self.record_seen_parents(ctx, rows);
        let n = rows.num_rows() as u64;
        let mut unique: Vec<u64> = addrs.iter().flatten().copied().collect();
        unique.sort_unstable();
        unique.dedup();
        let mut meta_of: HashMap<u64, (u32, Option<String>)> = HashMap::with_capacity(unique.len());
        let mut off = 0usize;
        for b in cache.take_row_batches(&unique, &[INDEX, "_job"]).await? {
            let idxs = u32s(&b, INDEX);
            let jobs = b.column_by_name("_job").map(|_| strings(&b, "_job"));
            let slice = &unique[off..(off + b.num_rows()).min(unique.len())];
            for (i, addr) in slice.iter().enumerate() {
                if let Some(idx) = idxs.get(i).copied().flatten() {
                    let job = jobs.as_ref().and_then(|js| js.get(i).cloned().flatten());
                    meta_of.insert(*addr, (idx, job));
                }
            }
            off += slice.len();
        }
        let pids: Vec<String> = strings(rows, "_id")
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect();
        let ppos = positions(rows);
        let in_inputs = ctx
            .lease
            .inputs
            .get(&self.table)
            .is_some_and(|h| h.version > 0);
        let committed_meta = if in_inputs {
            self.committed_meta(ctx).await?
        } else {
            None
        };
        let deleted_parents = self.orphans_deleted.lock().clone();

        let mut per_parent: Vec<Vec<(u32, u64, Option<String>)>> = Vec::with_capacity(addrs.len());
        let mut hit_counts: HashMap<[u8; 16], usize> = HashMap::new();
        let mut fast_parents: Vec<usize> = Vec::new();
        let mut fallback_parents: Vec<usize> = Vec::new();
        let mut childless_shrinks: Vec<PosRange> = Vec::new();

        for (p, parent_addrs) in addrs.iter().enumerate() {
            let ph = (!pids[p].is_empty()).then(|| id_hash16(&pids[p]));
            let pm = ph.and_then(|h| committed_meta.and_then(|m| m.parents.get(&h)));
            let prefer_job = pm.and_then(|m| match &m.uniform_job {
                Tri::One(j) => Some(j.as_str()),
                _ => None,
            });
            let mut mine: Vec<(u32, u64, Option<String>)> = parent_addrs
                .iter()
                .filter_map(|&a| {
                    meta_of
                        .get(&a)
                        .map(|(idx, job)| (*idx, a, job.clone()))
                })
                .collect();
            // Sort by `__fg_index`, preferring entries whose `_job` matches `pm.uniform_job`
            // when two jobs wrote duplicate cache entries for the same parent key.
            mine.sort_by(|a, b| {
                a.0.cmp(&b.0).then_with(|| {
                    let am = prefer_job.is_some_and(|j| a.2.as_deref() == Some(j));
                    let bm = prefer_job.is_some_and(|j| b.2.as_deref() == Some(j));
                    bm.cmp(&am)
                })
            });
            mine.dedup_by_key(|(i, _, _)| *i);
            if let Some(h) = ph
                && !mine.is_empty()
            {
                *hit_counts.entry(h).or_insert(0) += mine.len();
            }

            let is_wiped = ph.is_some_and(|h| deleted_parents.contains(&h));
            if mine.is_empty() {
                if !is_wiped
                    && pm.is_some_and(|m| m.count > 0)
                    && !ppos[p].is_empty()
                {
                    let lo = self
                        .scope
                        .as_ref()
                        .map_or_else(|| ppos[p].clone(), |s| s.ranked(&ppos[p]));
                    childless_shrinks.push(PosRange {
                        hi: pos_after(&lo),
                        lo,
                        call: None,
                    });
                }
                per_parent.push(mine);
                continue;
            }

            let mut cache_idx_xor = 0u64;
            let mut cache_idx_sum = 0u64;
            let mut cache_job = Tri::Empty;
            for (idx, _, job) in &mine {
                let m = mix64(*idx as u64);
                cache_idx_xor ^= m;
                cache_idx_sum = cache_idx_sum.wrapping_add(m);
                cache_job.observe(job.clone());
            }
            let expected_prefix = self
                .scope
                .as_ref()
                .map_or_else(|| ppos[p].clone(), |s| s.ranked(&ppos[p]));
            let cache_uniform_job = match &cache_job {
                Tri::One(j) => Some(j.as_str()),
                _ => None,
            };
            let fast_ok = !is_wiped
                && pm.is_some_and(|m| {
                    m.matches_committed(
                        &expected_prefix,
                        mine.len(),
                        cache_idx_xor,
                        cache_idx_sum,
                        keys.get(p),
                        cache_uniform_job,
                    )
                });
            if fast_ok {
                fast_parents.push(p);
            } else {
                fallback_parents.push(p);
            }
            per_parent.push(mine);
        }

        // With downstream consumers, a mixed slice (some fast-path + some fallback) falls back
        // together so strict `_pos` order across parents in the slice is preserved.
        if self.has_downstream && !fallback_parents.is_empty() && !fast_parents.is_empty() {
            fallback_parents.extend(fast_parents.drain(..));
            fallback_parents.sort_unstable();
        }

        let mut total_children: u64 = fast_parents
            .iter()
            .map(|&p| per_parent[p].len() as u64)
            .sum();
        let mut out_prods: Vec<Produced> = Vec::new();

        if !fast_parents.is_empty() && self.has_downstream {
            if let Some(meta) = committed_meta {
                let mut replay_addrs = Vec::new();
                for &p in &fast_parents {
                    if let Some(pm) = meta.parents.get(&id_hash16(&pids[p])) {
                        replay_addrs.extend_from_slice(&pm.addrs);
                    }
                }
                let replayed = replay_row_addrs(ctx, &meta.ds, &replay_addrs).await?;
                if !replayed.is_empty() {
                    out_prods.push(Produced {
                        replayed,
                        ..Produced::empty()
                    });
                }
            }
        }

        if !childless_shrinks.is_empty() && fallback_parents.is_empty() {
            let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
            out_prods.push(Produced {
                rows: Some(with_ranges(empty, &childless_shrinks, false)?),
                ..Produced::empty()
            });
        }

        if fallback_parents.is_empty() {
            self.hits.add(n, total_children, n, None);
            return Ok(out_prods);
        }

        let mut pairs: Vec<(usize, u64)> = Vec::new();
        for &p in &fallback_parents {
            pairs.extend(per_parent[p].iter().map(|(_, a, _)| (p, *a)));
        }
        let pair_addrs: Vec<u64> = pairs.iter().map(|(_, a)| *a).collect();
        let batches = cache
            .take_row_batches(&pair_addrs, &[KEY_COLUMN, "value", INDEX])
            .await?;
        let table_exists = in_inputs
            || ctx
                .lease
                .outputs
                .get(&self.table)
                .is_some_and(|h| h.schema_version > 0);
        let mut off = 0usize;
        let mut emit_shrinks = true;
        let mut fallback_children = 0u64;
        for batch in batches {
            let bn = batch.num_rows();
            let chunk_pairs = &pairs[off..(off + bn).min(pairs.len())];
            off += chunk_pairs.len();
            let values = batch
                .column_by_name("value")
                .ok_or_else(|| Error::Storage("op cache probe without a value column".into()))?;
            let keep: Vec<u32> = (0..chunk_pairs.len() as u32)
                .filter(|&k| !values.is_null(k as usize))
                .collect();
            if keep.is_empty() {
                continue;
            }
            let filtered = if keep.len() == bn {
                batch
            } else {
                take_rows(&batch, &keep)?
            };
            let fvals = filtered
                .column_by_name("value")
                .ok_or_else(|| Error::Storage("op cache probe without a value column".into()))?;
            let records = fvals.as_struct_opt().ok_or_else(|| {
                Error::Storage(format!(
                    "op cache of {}: entries are not records",
                    self.op.name
                ))
            })?;
            let mut entries = RecordBatch::from(records.clone());
            if let Some(index) = filtered.column_by_name(INDEX) {
                entries = set_column(&entries, INDEX, index.clone(), Default::default())?;
            }
            let cached_keys = entry_keys(&filtered);
            let owners: Vec<Owner<'_>> = keep
                .iter()
                .enumerate()
                .map(|(j, &k)| {
                    let p = chunk_pairs[k as usize].0;
                    Owner {
                        id: &pids[p],
                        pos: &ppos[p],
                        key: keys
                            .get(p)
                            .map(full_key)
                            .or_else(|| cached_keys.get(j).copied().flatten().map(|k| full_key(&k))),
                        is_parent: true,
                    }
                })
                .collect();
            let children = rows_from_entries(
                &entries,
                &owners,
                &self.table,
                &ctx.job,
                None,
                self.scope.as_ref(),
            )?;
            fallback_children += children.num_rows() as u64;
            let (children, replayed, shrink_ranges) = if in_inputs {
                let r = self
                    .split_committed_inner(ctx, rows, children, Some(&hit_counts), emit_shrinks)
                    .await?;
                emit_shrinks = false;
                r
            } else {
                (children, Vec::new(), Vec::new())
            };
            if children.num_rows() == 0 && replayed.is_empty() && shrink_ranges.is_empty() {
                continue;
            }
            let prod_rows = (children.num_rows() > 0 || !shrink_ranges.is_empty())
                .then(|| with_ranges(children, &shrink_ranges, self.given_ids || table_exists))
                .transpose()?;
            out_prods.push(Produced {
                rows: prod_rows,
                replayed,
                ..Produced::empty()
            });
        }
        total_children += fallback_children;
        if fallback_children == 0 && in_inputs && emit_shrinks {
            let empty = RecordBatch::new_empty(Arc::new(Schema::empty()));
            let (_, _, shrink_ranges) = self.split_committed(ctx, rows, empty.clone()).await?;
            if !shrink_ranges.is_empty() {
                out_prods.push(Produced {
                    rows: Some(with_ranges(empty, &shrink_ranges, false)?),
                    ..Produced::empty()
                });
            }
        }
        self.hits.add(n, total_children, n, None);
        Ok(out_prods)
    }

    /// Deleted parents of a live input delete their children ranges.
    async fn take(&self, ctx: &Ctx, input: &str, msg: &Msg) -> Result<Option<Vec<Unit>>> {
        if input != self.parent || !matches!(msg.kind, Kind::Deleted) {
            return Ok(None);
        }
        self.parents_deleted(ctx, &msg.batch).await?;
        Ok(Some(Vec::new()))
    }

    /// Records `Hits` and runs deferred orphan cleanup for unstored (`store=False`) parents.
    async fn end(&mut self, ctx: &Ctx, out: &Outlets) -> Result<()> {
        if self.parent_unstored
            && self.full_parent_stream
            && ctx.lease.orphans.contains(&self.table)
            && !*ctx.cancelled.borrow()
        {
            let live = self.seen_parents.lock().clone();
            if let Some(deleted) = ExpandOp::delete_orphans_not_in(
                ctx,
                &live,
                &self.table,
                self.scope.as_ref(),
                &self.orphans_deleted,
            )
            .await?
                && (!out.readers.is_empty() || out.live.is_some())
            {
                out.emit(Msg {
                    batch: deleted,
                    kind: Kind::Deleted,
                    fragment: None,
                })
                .await?;
            }
        }
        let args = self.resolved.get().map(|r| {
            let _ = r.key_base;
            r.args_text.clone()
        });
        self.hits.record(
            ctx,
            &self.op.name,
            ctx.plan.coded(&self.op.name, self.op.op_key),
            args,
        );
        self.out.take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    fn entries(idx: Vec<u32>, idval: Vec<Option<&str>>) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "v",
                Arc::new(Int64Array::from(vec![1i64; idx.len()])) as ArrayRef,
            ),
            (INDEX, Arc::new(UInt32Array::from(idx)) as ArrayRef),
            (IDVAL, Arc::new(StringArray::from(idval)) as ArrayRef),
        ])
        .unwrap()
    }

    #[test]
    fn rows_from_entries_put_children_at_the_parent_position_and_refuse_duplicate_ids() {
        let pos = vec![3i64];
        let owners: Vec<Owner<'_>> = (0..2)
            .map(|_| Owner {
                id: "p",
                pos: &pos,
                key: None,
                is_parent: true,
            })
            .collect();
        let rows = rows_from_entries(
            &entries(vec![0, 1], vec![None, None]),
            &owners,
            "t",
            "j",
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            strings(&rows, "_id"),
            vec![Some("p:0".to_string()), Some("p:1".to_string())]
        );
        assert_eq!(positions(&rows), vec![vec![3, 0], vec![3, 1]]);
        assert_eq!(
            strings(&rows, "_parent"),
            vec![Some("p".to_string()), Some("p".to_string())]
        );
        let dup = rows_from_entries(
            &entries(vec![0, 1], vec![Some("a"), Some("a")]),
            &owners,
            "t",
            "j",
            None,
            None,
        );
        assert!(
            matches!(dup, Err(Error::DuplicateId { table, ids }) if table == "t" && ids == vec!["a"])
        );
        let scope = Scope {
            name: "w".into(),
            rank: 2,
        };
        let rows = rows_from_entries(
            &entries(vec![0], vec![None]),
            &owners[..1],
            "t",
            "j",
            None,
            Some(&scope),
        )
        .unwrap();
        assert_eq!(strings(&rows, "_id"), vec![Some("w:p:0".to_string())]);
        assert_eq!(positions(&rows), vec![vec![2, 3, 0]]);
        // Parent cell key is preserved on 1→N children in `__fg_key` so GC keeps `cache:<op>` live.
        let k = Key::of(b"parent-cell-key");
        let keyed_owner = [Owner {
            id: "p",
            pos: &pos,
            key: Some(k),
            is_parent: true,
        }];
        let keyed = rows_from_entries(
            &entries(vec![0], vec![None]),
            &keyed_owner,
            "t",
            "j",
            None,
            None,
        )
        .unwrap();
        let col = keyed
            .column_by_name(KEY_COLUMN)
            .expect("__fg_key column present");
        assert_eq!(fg_store::tables::columns::key_at(col.as_ref(), 0), Some(StoredKey::from(k)));
    }

    #[test]
    fn adjacent_replaced_parents_share_one_range_and_a_hit_breaks_it() {
        let parents =
            RecordBatch::try_from_iter([("_pos", pos_array([vec![1], vec![2], vec![3], vec![4]]))])
                .unwrap();
        let replace: BTreeSet<u64> = [7].into_iter().collect();
        let r = ranges(
            &replace,
            false,
            &Mutex::default(),
            None,
            &parents,
            Some(FragmentRef::Id(7)),
            &[false, false, true, false],
        );
        assert_eq!(
            r,
            vec![
                PosRange {
                    lo: vec![1],
                    hi: vec![3],
                    call: None
                },
                PosRange {
                    lo: vec![4],
                    hi: vec![5],
                    call: None
                }
            ]
        );
        // Another fragment: only parents this lease already sent children of (a retry).
        let sent = Mutex::default();
        assert!(
            ranges(
                &replace,
                false,
                &sent,
                None,
                &parents,
                Some(FragmentRef::Id(8)),
                &[false; 4]
            )
            .is_empty()
        );
        let r = ranges(
            &replace,
            false,
            &sent,
            None,
            &parents,
            Some(FragmentRef::Id(8)),
            &[false; 4],
        );
        assert_eq!(
            r,
            vec![PosRange {
                lo: vec![1],
                hi: vec![5],
                call: None
            }]
        );
    }

    #[test]
    fn parent_meta_matches_committed_checks_provenance_count_pos_and_indices() {
        let k1 = StoredKey([1u8; 16]);
        let k2 = StoredKey([2u8; 16]);
        let mut pm = ParentMeta::default();
        for idx in 0..3u64 {
            pm.observe(10, Some((10 << 32) | idx), &[4, idx as i64], Some(k1), Some("job-1"));
        }
        let xor = mix64(0) ^ mix64(1) ^ mix64(2);
        let sum = mix64(0).wrapping_add(mix64(1)).wrapping_add(mix64(2));

        // Exact key match succeeds even if job differs (e.g. cache-hit write from a newer job).
        assert!(pm.matches_committed(&[4], 3, xor, sum, Some(&k1), Some("job-other")));
        // Exact job match succeeds even when committed rows have null `__fg_key`.
        let mut legacy = ParentMeta::default();
        for idx in 0..3u64 {
            legacy.observe(10, None, &[4, idx as i64], None, Some("job-1"));
        }
        assert!(legacy.matches_committed(&[4], 3, xor, sum, Some(&k1), Some("job-1")));
        assert!(!legacy.matches_committed(&[4], 3, xor, sum, Some(&k1), Some("job-2")));

        // Any mismatch (key+job, count/shrink, moved _pos prefix, index set, or mixed jobs) rejects.
        assert!(!pm.matches_committed(&[4], 3, xor, sum, Some(&k2), Some("job-2")));
        assert!(!pm.matches_committed(&[4], 2, mix64(0) ^ mix64(1), mix64(0).wrapping_add(mix64(1)), Some(&k1), Some("job-1")));
        assert!(!pm.matches_committed(&[5], 3, xor, sum, Some(&k1), Some("job-1")));
        assert!(!pm.matches_committed(&[4], 3, xor ^ mix64(2) ^ mix64(9), sum, Some(&k1), Some("job-1")));

        // Merging a second fragment with a different job/key marks provenance Mixed.
        let mut other = ParentMeta::default();
        other.observe(11, None, &[4, 3], Some(k2), Some("job-2"));
        pm.merge(other);
        assert_eq!(pm.count, 4);
        assert_eq!(pm.frags, vec![10, 11]);
        assert_eq!(pm.uniform_key, Tri::Mixed);
        assert_eq!(pm.uniform_job, Tri::Mixed);
        assert!(!pm.matches_committed(
            &[4],
            4,
            xor ^ mix64(3),
            sum.wrapping_add(mix64(3)),
            Some(&k1),
            Some("job-1"),
        ));
    }
}
