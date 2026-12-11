//! Lease 1→1 column stages, 1→N expansion specs, coverage, and cache hits.

use crate::batcher::Policy;
use crate::engine::Lease;
use crate::expand::Spec;
use crate::storage::{self, Ref, Run};
use arrow_array::{Array, ArrayRef, new_null_array};
use arrow_schema::Field;
use fg_logic::commit::{CellLoc, Decision, per_row};
use fg_logic::ir::{self, LeaseIr, Name, Node, OpSpec, Param};
use fg_logic::keys;
use fg_model::formats::{CellRun, Loc};
use fg_model::ids::{FileId, FileName, Key};
use fg_model::record::{Coverage, File};
use fg_model::wire::RunRef;
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
type Meta = crate::batcher::Meta;

pub struct Stage {
    pub column: String,
    pub op: OpSpec,
    pub params: Vec<(String, Param)>,
    pub constants: Vec<u8>,
    pub store: ir::Store,
    pub keys: Vec<Key>,
    pub coverage: Vec<Coverage>,
    pub cache: Vec<File>,
    pub slots: usize,
    pub streams: Vec<Key>,
    pub declared: Option<arrow_schema::DataType>,
}

impl Stage {
    pub fn new(column: &str, op: OpSpec, args: Vec<String>) -> Stage {
        let (keys, column, store) = (vec![op.op_key], column.to_owned(), ir::Store::Stored);
        let params =
            args.into_iter().map(|a| (a.clone(), Param::Column { column: a, fields: vec![] })).collect();
        Stage {
            column,
            op,
            params,
            constants: vec![],
            store,
            keys,
            coverage: vec![],
            cache: vec![],
            slots: 1,
            streams: vec![],
            declared: None,
        }
    }

    pub(crate) fn recipe(&self) -> Key {
        let binding = keys::binding(self.params.iter().map(|p| &p.1));
        keys::recipe_at(keys::recipe_key(&self.op.op_key, &self.constants, &binding), &self.streams)
    }

    pub(crate) fn read(&self) -> Key {
        if self.streams.is_empty() { Key::default() } else { self.recipe() }
    }

    pub(crate) fn policy(&self) -> Policy {
        let retries = self.op.exec.retries.max(1);
        let timeout = self.op.exec.timeout_ms.map(std::time::Duration::from_millis);
        Policy { retries, timeout, backoff: Default::default() }
    }
}

pub(crate) fn stages(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Stage>> {
    let mut names: Vec<&Name> = vec![];
    let mut left: Vec<&Name> = ir.run.iter().filter(|n| matches!(n, Name::Column { .. })).collect();
    while !left.is_empty() {
        let ready = |n: &Name| ir.graph.deps(n).iter().all(|d| !left.contains(&d) || d == n);
        let (now, later): (Vec<&Name>, Vec<&Name>) = left.iter().partition(|n| ready(n));
        if now.is_empty() {
            return Err(Error::Invalid("the lease's ops read each other in a cycle".into()));
        }
        (names, left) = ([names, now].concat(), later);
    }
    let state = &lease.state;
    let keeps = |k: Key| state.keeps.iter().chain(&lease.options.keep).filter(move |(n, _)| *n == k);
    let mut by_frag: BTreeMap<FileId, Vec<File>> = BTreeMap::new();
    for f in state.files.iter().filter(|f| f.table_id == lease.table) {
        by_frag.entry(f.fragment).or_default().push(f.clone());
    }
    let mut stages: Vec<Stage> = vec![];
    for name in names {
        let (Name::Column { column, .. }, Some(Node::Column { op, params, constants, store })) =
            (name, ir.graph.nodes.get(name))
        else {
            continue;
        };
        let mut st = Stage::new(column, op.clone(), vec![]);
        st.params = params.clone().into_iter().collect();
        (st.constants, st.store) = (constants.0.to_vec(), *store);
        st.keys.extend(keeps(op.op_key).flat_map(|(_, kept)| kept.iter().copied()));
        st.coverage = state.coverage.iter().filter(|c| c.table_id == lease.table).cloned().collect();
        let mut read = vec![];
        crate::stamp::leaves(&st.params, &mut read);
        let upstream: Vec<BTreeSet<FileId>> =
            stages.iter().filter(|u: &&Stage| read.iter().any(|r| r.0 == u.column)).map(covered).collect();
        let empty = vec![];
        let now = |c: &Coverage| {
            let fs = by_frag.get(&c.fragment).unwrap_or(&empty);
            storage::keep_reads(&c.column_name, c.fragment, &state.recipes, fs)
        };
        let open = |c: &Coverage| upstream.iter().any(|u| !u.contains(&c.fragment)) || c.files_read != now(c);
        st.coverage.retain(|c| c.column_name != *column || !open(c));
        let runs = state.cache.iter().filter(|(k, _)| st.keys.contains(k));
        st.cache = runs.flat_map(|(k, runs)| runs.iter().map(|r| cache_file(r, *k, column))).collect();
        if lease.options.refresh.contains(&op.op_key) {
            (st.coverage, st.cache) = (vec![], vec![]);
        } else if lease.options.keep.iter().any(|(k, _)| *k == op.op_key) {
            st.coverage.clear();
        }
        st.streams = streams(lease, &st.params)?;
        let declared = state
            .declared
            .iter()
            .find(|d| d.0 == lease.table && d.1 == *column)
            .map(|d| fg_store::schema::field_of(column, Some(d.2.as_str())))
            .transpose()?;
        st.declared = declared.map(|f| f.data_type().clone());
        let workers = lease.env.workers.iter().find(|w| w.ops.iter().any(|l| l.op == op.name));
        let default_slots = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8));
        st.slots = workers.map_or(default_slots, |w| w.count.max(1) as usize);
        stages.push(st);
    }
    Ok(stages)
}

fn streams(lease: &Lease, params: &[(String, Param)]) -> Result<Vec<Key>> {
    let at = |t: &str| lease.heads.iter().find(|h| h.0 == t).map(|h| (h.1, h.2));
    keys::streams_at(params.iter().map(|p| &p.1), at)
        .ok_or_else(|| Error::Invalid("the lease has no head of a stream it reads".into()))
}

pub(crate) fn expansions(lease: &Lease, ir: &LeaseIr) -> Result<Vec<Spec>> {
    let mut out = vec![];
    for name in &ir.run {
        let Some(Node::Rows { op, params, constants, over: Some(over), id_field, by: None }) =
            ir.graph.nodes.get(name)
        else {
            continue;
        };
        let over = lease
            .heads
            .iter()
            .find(|h| &h.0 == over)
            .map(|h| h.1)
            .ok_or_else(|| Error::Invalid(format!("the lease has no head of {name:?}'s input")))?;
        let (op, params): (_, Vec<_>) = (op.clone(), params.clone().into_iter().collect());
        let (constants, id_field) = (constants.0.to_vec(), id_field.clone());
        let rank = fg_logic::loops::writer_of(&ir.graph, name).and_then(|w| w.1);
        let name = if let Name::Rows(n) = name { n.clone() } else { String::new() };
        let streams = streams(lease, &params)?;
        out.push(Spec { name, op, params, constants, id_field, over, rank, streams });
    }
    Ok(out)
}

fn cache_file(r: &RunRef, op_key: Key, column: &str) -> File {
    File {
        table_id: r.table,
        id: r.file,
        fragment: r.file,
        column_name: Some(column.to_owned()),
        op_key: Some(op_key),
        value_type: r.value_type.clone(),
        version: 0,
        rows: 0,
        tail_start: r.tail.start,
        tail_end: r.tail.end,
        size: r.size,
        retired: None,
        extra: r
            .edge_keys
            .map(|(edge, group)| {
                serde_json::to_string(&[fg_model::part::TailRun {
                    map: fg_model::part::MapKind::Edge { edge, group },
                    range: 0..0,
                }])
                .unwrap_or_default()
            })
            .unwrap_or_default(),
        span: String::new(),
    }
}

const HIT_BUDGET: usize = 64 << 20;

pub(crate) fn covered(stage: &Stage) -> BTreeSet<FileId> {
    let binding = keys::binding(stage.params.iter().map(|p| &p.1));
    let recipe = |k: &Key| keys::recipe_at(keys::recipe_key(k, &stage.constants, &binding), &stage.streams);
    let recipes: Vec<Key> = stage.keys.iter().map(recipe).collect();
    let ours = |c: &&Coverage| c.column_name == stage.column && recipes.contains(&c.recipe);
    let fragment = |n: &str| match n.parse() {
        Ok(FileName::Fragment(id)) => Some(id),
        _ => None,
    };
    stage
        .coverage
        .iter()
        .filter(ours)
        .filter(|c| {
            let read: Vec<FileId> = c.files_read.split(',').filter_map(fragment).collect();
            per_row(Some((c.op_key, &read)), &[c.fragment], &stage.keys, None) == Decision::Covered
        })
        .map(|c| c.fragment)
        .collect()
}

pub(crate) fn covered_cursor(stage: &Stage, live: &[FileId]) -> crate::cutoff::CoveredCursor {
    let mut cov = covered(stage);
    cov.retain(|f| live.binary_search(f).is_ok());
    crate::cutoff::CoveredCursor::from_set(live, &cov)
}

pub(crate) fn needs_warm(lease: &Lease, stage: &Stage, live: &[FileId], sliced: &BTreeSet<String>) -> bool {
    let live_in = lease.options.follow
        || lease.options.live.contains(&lease.table)
        || lease.inputs.iter().any(|i| i.table == lease.table);
    live_in || !sliced.is_empty() || covered_cursor(stage, live).has_uncovered(live)
}

type Hit = (ArrayRef, Ref, Meta);

pub(crate) struct Hits {
    pub(crate) cache: Vec<File>,
    cache_by_id: std::collections::HashMap<FileId, usize>,
    runs: Vec<Run>,
    pub(crate) read: Mutex<VecDeque<(FileId, Arc<CellRun>)>>,
    pub(crate) budget: usize,
}

impl Hits {
    pub(crate) fn new(_store: &Store, cache: &[File]) -> Hits {
        let run =
            |f: &File| Run { file: f.id, path: storage::file_edge_path(f), tail: f.tail_start..f.tail_end };
        let cache_by_id = cache.iter().enumerate().map(|(i, f)| (f.id, i)).collect();
        Hits {
            cache: cache.to_vec(),
            cache_by_id,
            runs: cache.iter().map(run).collect(),
            read: Mutex::default(),
            budget: HIT_BUDGET,
        }
    }

    pub(crate) async fn probe(&self, store: &Store, keys: &[Key]) -> Result<Vec<Option<CellLoc>>> {
        match self.runs.is_empty() || keys.is_empty() {
            true => Ok(vec![None; keys.len()]),
            false => storage::keymap_lookup::<CellLoc>(store, &self.runs, keys).await,
        }
    }

    pub(crate) async fn values(&self, store: &Store, locs: &[Loc], read: bool) -> Result<Vec<Hit>> {
        let file = |id: FileId| {
            self.cache_by_id
                .get(&id)
                .map(|&i| &self.cache[i])
                .ok_or_else(|| Error::Corrupt(format!("cache entry in unknown file c{}", id.0)))
        };
        let typed = |f: &File| f.value_type.as_deref().and_then(|t| serde_json::from_str::<Field>(t).ok());
        let held_has = |id: FileId| self.read.lock().unwrap().iter().any(|r| r.0 == id);
        let wanted: BTreeMap<FileId, &File> =
            locs.iter().map(|l| Ok((l.file, file(l.file)?))).collect::<Result<_>>()?;
        let wanted: Vec<&File> =
            wanted.into_values().filter(|f| (read || typed(f).is_none()) && !held_has(f.id)).collect();
        let got =
            futures::future::try_join_all(wanted.iter().map(|f| storage::read_cell_run(store, f))).await?;
        let mut held = self.read.lock().unwrap();
        held.extend(wanted.iter().zip(got).map(|(f, run)| (f.id, Arc::new(run))));
        let held_map: std::collections::HashMap<FileId, &Arc<CellRun>> =
            held.iter().map(|(id, r)| (*id, r)).collect();
        let mut types: std::collections::HashMap<FileId, Option<Field>> = Default::default();
        let mut out = Vec::with_capacity(locs.len());
        for l in locs {
            let f = file(l.file)?;
            let at =
                Ref { table: f.table_id, file: f.id, row: l.row, edge: Some(storage::file_edge_keys(f)) };
            let hit = match held_map.get(&l.file) {
                Some(r) => (r.values.slice(l.row as usize, l.n as usize), at, r.value_meta.clone()),
                None => match types.entry(l.file).or_insert_with(|| typed(f)) {
                    Some(t) => (new_null_array(t.data_type(), l.n as usize), at, t.metadata().clone()),
                    None => return Err(Error::Corrupt(format!("run c{} read, not held", f.id.0))),
                },
            };
            out.push(hit);
        }
        let size = |r: &(FileId, Arc<CellRun>)| r.1.values.get_array_memory_size();
        let mut bytes: usize = held.iter().map(size).sum();
        while bytes > self.budget && held.len() > 1 {
            bytes -= held.pop_front().as_ref().map_or(0, size);
        }
        Ok(out)
    }
}

#[derive(Debug)]
pub(crate) struct Probed {
    pub(crate) open: Vec<usize>,
    pub(crate) keys: Vec<Key>,
    pub(crate) hits: Vec<Option<CellLoc>>,
}

impl Probed {
    pub(crate) fn cut(&self, from: usize, per: usize, n: usize) -> (std::ops::Range<usize>, Probed) {
        let at = self.open.partition_point(|r| *r < from);
        let mut misses = self.open[at..].iter().zip(&self.hits[at..]).filter(|(_, h)| h.is_none());
        let end = misses.nth(per.max(1)).map_or(n, |(r, _)| *r);
        (from..end, self.slice(from..end))
    }

    fn slice(&self, r: std::ops::Range<usize>) -> Probed {
        let (a, b) = (self.open.partition_point(|i| *i < r.start), self.open.partition_point(|i| *i < r.end));
        let (open, hits) =
            self.open[a..b].iter().zip(&self.hits[a..b]).map(|(i, h)| (i - r.start, *h)).unzip();
        let keys = self.keys.get(r).map_or(vec![], <[Key]>::to_vec);
        Probed { open, keys, hits }
    }
}

pub(crate) fn unread(c: &crate::cell::Column<'_>, p: &Probed, known: &mut crate::stamp::Known) {
    if !c.read_hits.load(std::sync::atomic::Ordering::Relaxed) {
        let rows = p.open.iter().zip(&p.hits).filter_map(|(r, h)| Some((*r, (*h)?)));
        known.insert(c.stage.column.clone(), rows.collect());
    }
}

pub(crate) async fn fill(
    (columns, c): (&[crate::cell::Column<'_>], &crate::cell::Column<'_>),
    (p, skip): (&Probed, &BTreeSet<usize>),
    known: &mut crate::stamp::Known,
    mut batch: arrow_array::RecordBatch,
) -> Result<arrow_array::RecordBatch> {
    let misses: Vec<usize> = p.open.iter().zip(&p.hits).filter(|h| h.1.is_none()).map(|h| *h.0).collect();
    let mut leaves = vec![];
    crate::stamp::leaves(&c.stage.params, &mut leaves);
    for (column, _) in leaves {
        let Some(rows) = known.get_mut(column) else { continue };
        let want: Vec<(usize, CellLoc)> =
            misses.iter().filter(|r| !skip.contains(r)).filter_map(|r| Some((*r, rows.remove(r)?))).collect();
        let from = columns.iter().find(|x| x.stage.column == column);
        let (Some(from), false) = (from, want.is_empty()) else { continue };
        let locs: Vec<Loc> = want.iter().map(|w| w.1.at).collect();
        let (i, values) =
            (batch.schema().index_of(column)?, from.hits.values(&from.store, &locs, true).await?);
        let old = batch.column(i).clone();
        let cast = values.iter().map(|v| fg_store::schema::cast(column, &v.0, old.data_type()));
        let arrays: Vec<ArrayRef> = std::iter::once(Ok(old.clone())).chain(cast).collect::<Result<_>>()?;
        let mut at: Vec<(usize, usize)> = (0..batch.num_rows()).map(|r| (0, r)).collect();
        want.iter().enumerate().for_each(|(j, w)| at[w.0] = (j + 1, 0));
        let mut out = batch.columns().to_vec();
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        out[i] = lance::deps::datafusion::arrow::compute::interleave(&refs, &at)?;
        batch = arrow_array::RecordBatch::try_new(batch.schema(), out)?;
    }
    Ok(batch)
}

#[cfg(test)]
#[path = "tests/stages.rs"]
mod tests;

pub(crate) fn transitive_cols(
    t: fg_model::ids::TableId,
    reads: &BTreeSet<String>,
    recipes: &[fg_model::record::Recipe],
) -> BTreeSet<String> {
    let mut wanted = reads.clone();
    loop {
        let before = wanted.len();
        for r in recipes.iter().filter(|r| r.table_id == t) {
            if wanted.contains(&r.column_name) {
                wanted.extend(r.args.0.iter().cloned());
            }
        }
        if wanted.len() == before {
            return wanted;
        }
    }
}

pub(crate) fn transitive_ops(
    t: fg_model::ids::TableId,
    reads: &BTreeSet<String>,
    recipes: &[fg_model::record::Recipe],
) -> Vec<Key> {
    let cols = transitive_cols(t, reads, recipes);
    recipes.iter().filter(|r| r.table_id == t && cols.contains(&r.column_name)).map(|r| r.op_key).collect()
}
