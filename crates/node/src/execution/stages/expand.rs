//! A 1→N op over a table: each parent row's call yields child rows (`_parent`, `_pos =
//! parent position ++ index`). The cache entry of a parent is its children, keyed by the
//! parent's cell key.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

use arrow::array::{Array, AsArray, FixedSizeBinaryArray, RecordBatch, StringArray, UInt32Array};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::concat_batches;
use arrow::datatypes::Int64Type;
use fg_core::{Error, Key, Result, SOURCE_COLUMN, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{ArgSpec, NodeKind, NodeSpec, OpSpec, Progress};
use fg_store::cache::{CACHE_KEY, cell_keys, entries_of, entry_keys};
use fg_store::sql::{Params, Snapshot};
use fg_store::system::CallEvent;
use fg_store::tables::{KEY_COLUMN, key_array, key_at};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};

use std::time::Instant;

use super::Waited;
use super::yields::{INDEX, Owner, ROW, Scope, rows_from_entries};
use super::{
    ResolvedValue, call_args, fg_catalog_now, report_errors, report_logs, resolve_value_args,
    with_retries,
};
use crate::execution::commit::Write;
use crate::execution::edge::{Msg, Receiver, Sender};
use crate::execution::runtime::Ctx;
use crate::execution::util::{
    delete_ids, gather, positions, quote, set_column, strings, take_rows, u32s, unify,
};
use crate::execution::worker::{RowsRequest, YieldChunk};

/// When a job deletes the children of parents gone from its input (design §4, validity
/// rule 3). At the start, so a new parent may reuse their ids; a live input's parents can
/// also go during the job. A job with a `limit` read part of its input and deletes none.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Orphans {
    AtStart,
    AtStartAndEnd,
    Kept,
}

pub struct ExpandStage {
    node: String,
    op: OpSpec,
    key_base: Key,
    args: Vec<ArgSpec>,
    parent: String,
    table: String,
    /// Computed columns of the parent table (not part of its rows as records).
    computed: Vec<String>,
    /// `Value` arguments, resolved when the stage starts.
    values: Vec<ResolvedValue>,
    /// The output table had rows of an earlier job: only then can a recomputed parent leave
    /// stale children behind.
    had_rows: bool,
    /// The project's partition count: a parent's call is in its row's partition.
    partitions: u32,
    scope: Option<Scope>,
    /// Parents whose children came from the cache.
    hits: super::Hits,
    /// `fg.calls.args`, set when the stage starts.
    call_args: Arc<fg_store::system::CallArgs>,
}

impl ExpandStage {
    pub fn new(_ctx: &Arc<Ctx>, index: &GraphIndex<'_>, node: &NodeSpec) -> Result<ExpandStage> {
        let NodeKind::Call {
            op,
            key_base,
            args,
            row_table: Some(parent),
            ..
        } = &node.kind
        else {
            return Err(Error::Planning(format!("{} is not a 1→N call", node.id)));
        };
        let table = index
            .table_of(&node.id)
            .ok_or_else(|| Error::Planning(format!("{} has no output table", node.id)))?;
        Ok(ExpandStage {
            node: node.id.clone(),
            op: index.op(op)?.clone(),
            key_base: *key_base,
            args: args.clone(),
            parent: parent.clone(),
            table: table.to_string(),
            computed: index
                .table(parent)
                .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
                .unwrap_or_default(),
            values: Vec::new(),
            had_rows: false,
            partitions: 1,
            scope: Scope::of(index, &node.id),
            hits: Default::default(),
            call_args: Arc::default(),
        })
    }

    pub async fn run(
        mut self,
        ctx: Arc<Ctx>,
        mut input: Receiver,
        out: Option<Sender>,
    ) -> Result<()> {
        let (values, key) = resolve_value_args(&ctx, &self.args, self.key_base)
            .await
            .map_err(|e| Error::Planning(format!("op {}: Value argument: {e}", self.op.name)))?;
        self.values = values;
        self.key_base = key;
        self.call_args = super::args_text(&ctx, &self.args).await?;
        self.partitions = match ctx.plan.partition {
            Some(r) => r.count,
            None => ctx.plan.partitions,
        };
        self.had_rows = !ctx.plan.new_tables.contains(&self.table)
            && ctx.tables.latest(&self.table).await?.is_some();
        // Readers see the declared columns while the first rows are still being computed.
        super::yields::ensure_declared(&ctx, &self.table, &self.op).await?;
        let orphans = match ctx.plan.limit {
            Some(_) => Orphans::Kept,
            None if ctx.plan.fixed.contains_key(&self.parent) => Orphans::AtStart,
            None => Orphans::AtStartAndEnd,
        };
        if orphans != Orphans::Kept {
            self.delete_orphans(&ctx).await?;
            ctx.sink(&self.table).flush().await?;
        }
        let mut in_place = match self.had_rows && !ctx.refresh(&self.op.name) {
            true => InPlace::open(&ctx, &self.table, self.scope.as_ref(), out.is_some()).await?,
            false => None,
        };
        loop {
            let waiting = Instant::now();
            let Some(msg) = input.recv().await? else {
                break;
            };
            Waited::Starved(waiting.elapsed()).report(&ctx, [&self.op.name]);
            ctx.check_cancelled()?;
            if msg.kind.is_deleted() {
                for gone in self.delete_children(&ctx, &msg.batch).await? {
                    if let Some(o) = &out {
                        o.send(Msg::deleted_rows(gone)).await?;
                    }
                }
                continue;
            }
            if let Some(children) = self.process(&ctx, msg, in_place.as_mut()).await?
                && let Some(o) = &out
            {
                let sending = Instant::now();
                o.send(children).await?;
                Waited::Blocked(sending.elapsed()).report(&ctx, [&self.op.name]);
            }
        }
        drop(out);
        let sink = ctx.sink(&self.table);
        sink.finish().await?;
        if orphans == Orphans::AtStartAndEnd {
            self.delete_orphans(&ctx).await?;
            sink.finish().await?;
        }
        ctx.sink(&format!("cache:{}", self.op.name))
            .finish()
            .await?;
        self.hits.record(
            &ctx,
            &self.op.name,
            self.op.op_key,
            Some(self.call_args.clone()),
        );
        Ok(())
    }

    /// Delete the children of `parents`; returns them in full, as they were.
    async fn delete_children(
        &self,
        ctx: &Arc<Ctx>,
        parents: &RecordBatch,
    ) -> Result<Vec<RecordBatch>> {
        let sink = ctx.sink(&self.table);
        sink.flush().await?;
        let Some(ds) = ctx.tables.latest(&self.table).await? else {
            return Ok(Vec::new());
        };
        let list: Vec<String> = strings(parents, "_id")
            .into_iter()
            .flatten()
            .map(|s| quote(&s))
            .collect();
        if list.is_empty() {
            return Ok(Vec::new());
        }
        let filter = Scope::filter(
            self.scope.as_ref(),
            &format!("_parent IN ({})", list.join(",")),
        );
        let gone = ctx
            .tables
            .scan(&ds, None, Some(&filter), ctx.config.batch_rows)
            .await?;
        for b in &gone {
            let ids: Vec<String> = strings(b, "_id")
                .iter()
                .flatten()
                .map(|s| quote(s))
                .collect();
            if !ids.is_empty() {
                sink.write(Write::Delete(format!("_id IN ({})", ids.join(","))))
                    .await?;
            }
        }
        Ok(gone.into_iter().filter(|b| b.num_rows() > 0).collect())
    }

    /// Children whose parent is gone from the version this job read (design §4, validity
    /// rule 3).
    async fn delete_orphans(&self, ctx: &Arc<Ctx>) -> Result<()> {
        if ctx.plan.new_tables.contains(&self.table)
            || ctx.tables.latest(&self.table).await?.is_none()
        {
            return Ok(());
        }
        let mut snap = Snapshot::default();
        if let Some(v) = ctx.plan.fixed.get(&self.parent) {
            if *v == 0 {
                ctx.sink(&self.table)
                    .write(Write::Delete(Scope::filter(self.scope.as_ref(), "true")))
                    .await?;
                return Ok(());
            }
            snap.versions.insert(self.parent.clone(), *v);
        }
        if ctx.tables.latest(&self.parent).await?.is_none() {
            return Ok(());
        }
        let sql = format!(
            "SELECT _id FROM \"{}\" WHERE {}",
            self.table,
            Scope::filter(
                self.scope.as_ref(),
                &format!(
                    "_parent IS NULL OR _parent NOT IN (SELECT _id FROM \"{}\")",
                    self.parent
                )
            )
        );
        let orphans = ctx
            .sql
            .query(&sql, &Params::None, &snap)
            .await?
            .map_err(Error::sql);
        let sink = ctx.sink(&self.table);
        delete_ids(orphans, |p| sink.write(Write::Delete(p))).await?;
        Ok(())
    }

    async fn process(
        &self,
        ctx: &Arc<Ctx>,
        msg: Msg,
        in_place: Option<&mut InPlace>,
    ) -> Result<Option<Msg>> {
        let batch = msg.batch;
        let n = batch.num_rows();
        let (arrays, input) =
            call_args(&self.node, &self.args, &batch, &self.computed, &self.values)?;
        let streams = super::stream::row_feed(ctx, &self.op.name, &self.args).await?;
        // The streams' identity as planned (a listed producer by its node, an unlisted table
        // by its version): a stored view rewritten with the same rows changes no cell key.
        let stream_ids = match (&streams, ctx.plan.calls.get(&self.node)) {
            (Some(_), Some(plan)) => plan.streams.clone(),
            _ => streams.as_ref().map(|s| s.1.clone()).unwrap_or_default(),
        };
        let keys = cell_keys(&self.key_base, &arrays, &stream_ids, n);
        let pids = strings(&batch, "_id");
        let pos = positions(&batch);

        // Probe 1: the parent's children in the output table, in place under its key.
        let found = match (in_place, &self.scope) {
            (Some(s), None) => s.blocks(&pos, &pids, &keys).await?,
            (Some(s), Some(w)) => {
                let at: Vec<Vec<u64>> = pos
                    .iter()
                    .map(|p| std::iter::once(w.rank).chain(p.iter().copied()).collect())
                    .collect();
                s.blocks(&at, &pids, &keys).await?
            }
            (None, _) => Found {
                runs: Vec::new(),
                rows: vec![None; n],
            },
        };
        let rest: Vec<usize> = (0..n).filter(|i| found.rows[*i].is_none()).collect();

        // Probe 2: the op cache: a parent's entries are its children (or one marker row if none).
        let mut from_cache: HashMap<StoredKey, Vec<usize>> = HashMap::new();
        let mut cached: Option<RecordBatch> = None;
        if !ctx.refresh(&self.op.name) && !rest.is_empty() {
            let want: Vec<Key> = rest.iter().map(|i| keys[*i]).collect();
            let found = ctx.op_cache(&self.op.name).await?.lookup(&want).await?;
            if !found.is_empty() {
                let cb = concat_batches(&found[0].schema(), &found).map_err(Error::storage)?;
                let idx = u32s(&cb, INDEX);
                let mut by_key: BTreeMap<StoredKey, Vec<(u32, usize)>> = BTreeMap::new();
                for (j, k) in entry_keys(&cb).into_iter().enumerate() {
                    if let Some(k) = k {
                        by_key
                            .entry(k)
                            .or_default()
                            .push((idx[j].unwrap_or(u32::MAX), j));
                    }
                }
                for (k, mut v) in by_key {
                    v.sort();
                    v.dedup_by_key(|x| x.0);
                    from_cache.insert(
                        k,
                        v.into_iter()
                            .filter(|x| x.0 != u32::MAX)
                            .map(|x| x.1)
                            .collect(),
                    );
                }
                cached = Some(cb);
            }
        }
        let misses: Vec<u32> = rest
            .iter()
            .filter(|i| !from_cache.contains_key(&keys[**i].stored()))
            .map(|i| *i as u32)
            .collect();
        if misses.len() < n {
            let children: usize = (0..n)
                .filter_map(|i| {
                    found.rows[i].or_else(|| from_cache.get(&keys[i].stored()).map(Vec::len))
                })
                .sum();
            let parents = (n - misses.len()) as u64;
            self.hits.add(parents, children as u64, parents, None);
        }
        let mut computed: Option<RecordBatch> = None;
        let mut failed = vec![false; n];
        let started = fg_catalog_now();
        if !misses.is_empty() {
            let input = set_column(
                &take_rows(&input, &misses)?,
                fg_protocol::SEED,
                crate::execution::util::seeds(&keys, &misses),
                Default::default(),
            )?;
            let streams = streams
                .as_ref()
                .map(|s| s.0.clone() as Arc<dyn crate::execution::worker::StreamFeed>);
            let (attempts, errors) = with_retries(
                &input,
                self.op.options.retries,
                |r: &YieldChunk| &r.errors,
                |_, input| {
                    ctx.workers.call_expand(RowsRequest {
                        streams: streams.clone(),
                        job_id: ctx.job_id.clone(),
                        node: self.node.clone(),
                        op: self.op.name.clone(),
                        input,
                        root_skip: crate::execution::worker::root_skip(&ctx.plan.graph, &self.node),
                    })
                },
            )
            .await?;
            let mut chunks = Vec::with_capacity(attempts.len());
            for (k, a) in attempts.into_iter().enumerate() {
                report_logs(ctx, &self.op.name, "default", &a.resp.logs);
                if k == 0 {
                    chunks.push(a.resp.rows);
                    continue;
                }
                let rows: Vec<u32> = u32s(&a.resp.rows, ROW)
                    .into_iter()
                    .map(|r| a.rows[r.unwrap_or(0) as usize])
                    .collect();
                chunks.push(set_column(
                    &a.resp.rows,
                    ROW,
                    Arc::new(UInt32Array::from(rows)),
                    Default::default(),
                )?);
            }
            let miss_ids: Vec<Option<String>> =
                misses.iter().map(|i| pids[*i as usize].clone()).collect();
            report_errors(ctx, &self.op.name, None, &miss_ids, &errors);
            for e in &errors {
                failed[misses[e.row as usize] as usize] = true;
            }
            let resp = match chunks.len() {
                1 => chunks.pop().expect("one attempt"),
                _ => {
                    let chunks = unify(&chunks)?;
                    concat_batches(&chunks[0].schema(), &chunks).map_err(Error::storage)?
                }
            };
            computed = Some(resp);
        }

        // Children of every parent, in parent order, from the cache or the worker.
        let mut sources: Vec<RecordBatch> = Vec::new();
        if let Some(cb) = &cached {
            sources.push(cb.clone());
        }
        let comp_slot = sources.len();
        if let Some(c) = &computed {
            sources.push(c.clone());
        }
        let mut computed_rows: HashMap<u32, Vec<usize>> = HashMap::new();
        if let Some(c) = &computed {
            let rows = u32s(c, ROW);
            let idx = u32s(c, INDEX);
            let mut order: Vec<usize> = (0..c.num_rows()).collect();
            order.sort_by_key(|j| (rows[*j], idx[*j]));
            for j in order {
                if let Some(r) = rows[j] {
                    computed_rows.entry(misses[r as usize]).or_default().push(j);
                }
            }
        }
        // fg.calls for a 1→N op is per parent row: one call each that ran.
        let roots = batch
            .column_by_name("_parent")
            .map(|_| strings(&batch, "_parent"));
        for i in &misses {
            let i = *i as usize;
            let children = computed_rows.get(&(i as u32)).map_or(0, Vec::len) as u64;
            ctx.system.call(CallEvent {
                id: new_call_id(),
                job: ctx.job_id.clone(),
                op: self.op.name.clone(),
                op_key: self.op.op_key.to_hex(),
                call_key: Some(keys[i].to_hex()),
                partition: {
                    let root = roots.as_ref().and_then(|r| r[i].as_deref());
                    let root = root.or(pids[i].as_deref()).unwrap_or("");
                    fg_core::partition_of(root, self.partitions)
                },
                worker: "default".into(),
                attempt: 1,
                started,
                finished: Some(fg_catalog_now()),
                status: if failed[i] { "failed" } else { "succeeded" }.into(),
                rows_in: 1,
                rows_out: if failed[i] { 0 } else { children },
                rows_cached: 0,
                cursor: None,
                gpu_seconds: 0.0,
                times: None,
                args: Some(self.call_args.clone()),
            });
        }
        let mut order = Vec::new();
        let mut owner_of = Vec::new();
        let mut fresh_parents = Vec::new();
        for i in 0..n {
            if failed[i] || found.rows[i].is_some() {
                continue;
            }
            let picks: Vec<(usize, usize)> = match from_cache.get(&keys[i].stored()) {
                Some(rows) => rows.iter().map(|j| (0, *j)).collect(),
                None => {
                    fresh_parents.push(i);
                    computed_rows
                        .get(&(i as u32))
                        .map(|v| v.iter().map(|j| (comp_slot, *j)).collect())
                        .unwrap_or_default()
                }
            };
            for p in picks {
                order.push(p);
                owner_of.push(i);
            }
        }
        let empty_ids: Vec<String> = pids.iter().map(|p| p.clone().unwrap_or_default()).collect();
        let mut children = if order.is_empty() || sources.is_empty() {
            None
        } else {
            let unified = unify(&sources)?;
            let entries = gather(&unified, &order)?;
            let owners: Vec<Owner<'_>> = owner_of
                .iter()
                .map(|i| Owner {
                    id: &empty_ids[*i],
                    pos: &pos[*i],
                    key: Some(keys[*i]),
                    is_parent: true,
                })
                .collect();
            Some(rows_from_entries(
                &entries,
                &owners,
                &self.table,
                &ctx.job_id,
                None,
                self.scope.as_ref(),
            )?)
        };

        // Cache entries for computed parents (a marker row for parents with no children).
        if let Some(c) = &computed {
            let rows = u32s(c, ROW);
            let mut entry_parts = Vec::new();
            let ok: Vec<u32> = (0..c.num_rows() as u32)
                .filter(|j| rows[*j as usize].is_some_and(|r| !failed[misses[r as usize] as usize]))
                .collect();
            if !ok.is_empty() {
                let e = take_rows(c, &ok)?;
                let ks = key_array(
                    ok.iter()
                        .map(|j| Some(keys[misses[rows[*j as usize].unwrap() as usize] as usize])),
                );
                entry_parts.push(set_column(&e, CACHE_KEY, ks, Default::default())?);
            }
            let empty: Vec<Option<Key>> = misses
                .iter()
                .filter(|i| !failed[**i as usize] && !computed_rows.contains_key(*i))
                .map(|i| Some(keys[*i as usize]))
                .collect();
            if !empty.is_empty() {
                entry_parts.push(
                    RecordBatch::try_from_iter([(CACHE_KEY, key_array(empty))])
                        .map_err(Error::storage)?,
                );
            }
            if !entry_parts.is_empty() {
                let sink = ctx.sink(&format!("cache:{}", self.op.name));
                if ctx.refresh(&self.op.name) {
                    let done = misses.iter().filter(|i| !failed[**i as usize]);
                    sink.write(Write::Delete(entries_of(done.map(|i| keys[*i as usize]))))
                        .await?;
                }
                for e in unify(&entry_parts)? {
                    sink.write(Write::Append(e)).await?;
                }
            }
        }

        // Write children to the output table unless it already holds them under these keys.
        // A parent's children are written together, after its old ones are deleted, so they
        // stay one block under one key: what probe 1 finds.
        let mut rewrite = vec![false; n];
        for i in fresh_parents
            .iter()
            .copied()
            .chain((0..n).filter(|i| failed[*i]))
        {
            rewrite[i] = true;
        }
        let mut need: Vec<u32> = Vec::new();
        let mut kept: Option<(RecordBatch, Vec<Option<usize>>)> = None;
        if let Some(ch) = &children {
            let (present, stored) = self.present(ctx, ch).await?;
            let ids = strings(ch, "_id");
            let ks = ch.column_by_name(KEY_COLUMN).unwrap();
            // For each child, the stored row holding it under the same key.
            let mut same: Vec<Option<usize>> = (0..ch.num_rows())
                .map(|j| {
                    present
                        .get(ids[j].as_deref().unwrap_or(""))
                        .filter(|(k, _)| Some(*k) == key_at(ks.as_ref(), j))
                        .map(|(_, r)| *r)
                })
                .collect();
            for (j, s) in same.iter().enumerate() {
                if s.is_none() {
                    rewrite[owner_of[j]] = true;
                }
            }
            for (j, s) in same.iter_mut().enumerate() {
                if rewrite[owner_of[j]] {
                    *s = None;
                }
            }
            need = (0..ch.num_rows() as u32)
                .filter(|j| same[*j as usize].is_none())
                .collect();
            if let Some(stored) = stored
                && same.iter().any(Option::is_some)
            {
                kept = Some((stored, same));
            }
        }
        if self.had_rows {
            let gone: Vec<String> = (0..n)
                .filter(|i| rewrite[*i])
                .map(|i| quote(pids[i].as_deref().unwrap_or("")))
                .collect();
            for chunk in gone.chunks(1000) {
                ctx.sink(&self.table)
                    .write(Write::Delete(Scope::filter(
                        self.scope.as_ref(),
                        &format!("_parent IN ({})", chunk.join(",")),
                    )))
                    .await?;
            }
        }
        let mut wrote = false;
        if let Some(ch) = &children
            && !need.is_empty()
        {
            ctx.sink(&self.table)
                .write(Write::Upsert(take_rows(ch, &need)?))
                .await?;
            wrote = true;
        }
        if let (Some(ch), Some((stored, same))) = (&children, kept) {
            children = Some(with_stored_cells(ch, &stored, &same)?);
        }
        let children = in_order(children, &owner_of, found)?;
        ctx.control.progress(
            &ctx.job_id,
            &self.op.name,
            Progress {
                rows_in: n as u64,
                done: fresh_parents.len() as u64,
                cached: (n - fresh_parents.len() - failed.iter().filter(|f| **f).count()) as u64,
                failed: failed.iter().filter(|f| **f).count() as u64,
                ..Default::default()
            },
        );
        Ok(children
            .filter(|c| c.num_rows() > 0)
            .map(|batch| Msg::rows(batch, wrote || msg.kind.is_fresh())))
    }

    /// These children as the output table already holds them: `_id → (key, row)` and the
    /// rows' stored computed columns with their cell keys, so a rerun's table stage finds
    /// its cells in place instead of copying them from the op cache again.
    async fn present(
        &self,
        ctx: &Arc<Ctx>,
        children: &RecordBatch,
    ) -> Result<(HashMap<String, (StoredKey, usize)>, Option<RecordBatch>)> {
        let Some(ds) = ctx.tables.latest(&self.table).await? else {
            return Ok((HashMap::new(), None));
        };
        if ds.schema().field(KEY_COLUMN).is_none() {
            return Ok((HashMap::new(), None));
        }
        let mut columns = vec!["_id".to_string(), KEY_COLUMN.to_string()];
        for f in ds.schema().fields.iter() {
            if let Some(c) = f.name.strip_prefix("__fg_key_")
                && ds.schema().field(c).is_some()
            {
                columns.push(c.to_string());
                columns.push(f.name.clone());
            }
        }
        let ids = strings(children, "_id");
        let ids: Vec<&str> = ids.iter().flatten().map(String::as_str).collect();
        let Some(stored) = ctx.tables.lookup_ids(&ds, &ids, &columns).await? else {
            return Ok((HashMap::new(), None));
        };
        let i = stored
            .column_by_name("_id")
            .unwrap()
            .as_string::<i32>()
            .clone();
        let k = stored.column_by_name(KEY_COLUMN).unwrap().clone();
        let mut out = HashMap::new();
        for r in 0..stored.num_rows() {
            if let Some(key) = key_at(k.as_ref(), r) {
                out.insert(i.value(r).to_string(), (key, r));
            }
        }
        Ok((out, Some(stored)))
    }
}

/// `children` with the computed columns (and cell keys) of the stored rows `same` points
/// at; children without a stored row get nulls there.
fn with_stored_cells(
    children: &RecordBatch,
    stored: &RecordBatch,
    same: &[Option<usize>],
) -> Result<RecordBatch> {
    let mut fields: Vec<arrow::datatypes::FieldRef> =
        children.schema().fields().iter().cloned().collect();
    let mut columns: Vec<arrow::array::ArrayRef> = children.columns().to_vec();
    let picks: Vec<(usize, usize)> = same.iter().map(|s| s.map_or((1, 0), |r| (0, r))).collect();
    for (f, col) in stored.schema().fields().iter().zip(stored.columns()) {
        if f.name() == "_id"
            || f.name() == KEY_COLUMN
            || children.column_by_name(f.name()).is_some()
        {
            continue;
        }
        let nulls = arrow::array::new_null_array(col.data_type(), 1);
        let sources: [&dyn arrow::array::Array; 2] = [col.as_ref(), nulls.as_ref()];
        columns.push(arrow::compute::interleave(&sources, &picks).map_err(Error::storage)?);
        fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
    }
    RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns)
        .map_err(Error::storage)
}

/// The output table as the job found it, read beside the parents (design §7). A parent's
/// children are one block at the parent's position, written together under its cell key: a
/// parent whose block is there under that key is a hit without the op cache. Batches of
/// parents reach the stage, and their blocks the table, in the order the batches finished:
/// blocks of other batches wait in `pending` (read ahead up to [`AHEAD`] batches for one
/// batch, kept up to [`KEEP`], the oldest dropped first). Parents whose block is outside that
/// window, parents without children and parents recomputed since take the op cache.
struct InPlace {
    scan: BoxStream<'static, Result<RecordBatch>>,
    cur: Option<Scanned>,
    pending: BTreeMap<Vec<i64>, Block>,
    arrived: VecDeque<Vec<i64>>,
    /// A reader downstream gets the children: keep their rows.
    rows: bool,
    batch_rows: usize,
    batches: u64,
}

const AHEAD: usize = 4;
const KEEP: usize = 8;

struct Block {
    parent: Option<String>,
    key: Option<StoredKey>,
    /// One block, indexes 0, 1, … in order, under one parent and key.
    whole: bool,
    len: usize,
    parts: Vec<RecordBatch>,
}

struct Scanned {
    batch: RecordBatch,
    /// `_pos`: row `r` is `values[offsets[r]..offsets[r + 1]]`.
    offsets: OffsetBuffer<i32>,
    values: ScalarBuffer<i64>,
    parent: StringArray,
    key: FixedSizeBinaryArray,
    at: usize,
    seq: u64,
}

/// The block at the scan's current row, for one parent.
enum Here {
    /// Its block, rows `at..end` of the current batch.
    Hit(usize),
    /// A block at its position, but not its children under its key.
    Stale(usize),
    /// The block of an earlier position: one of a batch of parents still to come.
    Earlier,
    /// A block at its position that goes on in the next batch.
    Crosses,
    /// The block of a later position: the parent has none here.
    Later,
}

/// The children found in place: `runs` in parent order, and per parent their count.
struct Found {
    runs: Vec<RecordBatch>,
    rows: Vec<Option<usize>>,
}

impl InPlace {
    async fn open(
        ctx: &Ctx,
        table: &str,
        scope: Option<&Scope>,
        rows: bool,
    ) -> Result<Option<InPlace>> {
        let Some(ds) = ctx.tables.latest(table).await? else {
            return Ok(None);
        };
        let has = |c: &str| ds.schema().field(c).is_some();
        if !has(KEY_COLUMN) || !has("_parent") || (scope.is_some() && !has(SOURCE_COLUMN)) {
            return Ok(None);
        }
        let only = scope.map(Scope::only);
        let columns = ["_pos", "_parent", KEY_COLUMN].map(String::from);
        let columns = (!rows).then_some(&columns[..]);
        let batch_rows = ctx.config.batch_rows;
        let scan = ctx
            .tables
            .scan_stream(&ds, columns, only.as_deref(), batch_rows)
            .await?;
        Ok(Some(InPlace::new(scan, rows, batch_rows)))
    }

    fn new(scan: BoxStream<'static, Result<RecordBatch>>, rows: bool, batch_rows: usize) -> Self {
        InPlace {
            scan,
            cur: None,
            pending: BTreeMap::new(),
            arrived: VecDeque::new(),
            rows,
            batch_rows,
            batches: 0,
        }
    }

    async fn blocks(
        &mut self,
        pos: &[Vec<u64>],
        ids: &[Option<String>],
        keys: &[Key],
    ) -> Result<Found> {
        let mut found = Found {
            runs: Vec::new(),
            rows: vec![None; pos.len()],
        };
        let pos: Vec<Vec<i64>> = pos
            .iter()
            .map(|p| p.iter().map(|v| *v as i64).collect())
            .collect();
        let (Some(lo), Some(hi)) = (pos.iter().min(), pos.iter().max()) else {
            return Ok(found);
        };
        // Read ahead to this batch's blocks, unless they are at the scan or read already.
        let mut ahead = AHEAD * self.batch_rows.max(pos.len());
        while ahead > 0 && self.pending.range(lo.clone()..=hi.clone()).next().is_none() {
            let Some(c) = self.current().await? else {
                break;
            };
            let at = c.prefix(c.at);
            if at >= &lo[..] && at <= &hi[..] {
                break;
            }
            let Some((at, block)) = self.read().await? else {
                break;
            };
            self.keep(at, block);
            ahead -= 1;
        }
        let keep = self.rows;
        let mut last: Option<(u64, usize, usize)> = None;
        for i in 0..pos.len() {
            let (Some(id), key) = (ids[i].as_deref(), keys[i].stored()) else {
                continue;
            };
            if !self.pending.is_empty()
                && let Some(b) = self.pending.remove(&pos[i])
            {
                if b.whole && b.parent.as_deref() == Some(id) && b.key == Some(key) {
                    found.rows[i] = Some(b.len);
                    found.runs.extend(b.parts);
                    last = None;
                }
                continue;
            }
            loop {
                let Some(c) = self.current().await? else {
                    break;
                };
                match c.here(&pos[i], id, key) {
                    Here::Hit(end) => {
                        found.rows[i] = Some(end - c.at);
                        if keep {
                            last = match last {
                                Some((seq, start, e)) if seq == c.seq && e == c.at => {
                                    found.runs.pop();
                                    Some((seq, start, end))
                                }
                                _ => Some((c.seq, c.at, end)),
                            };
                            let (_, start, end) = last.expect("a run");
                            found.runs.push(c.batch.slice(start, end - start));
                        }
                        c.at = end;
                        break;
                    }
                    Here::Stale(end) => {
                        c.at = end;
                        break;
                    }
                    Here::Later => break,
                    Here::Earlier if ahead == 0 => break,
                    Here::Earlier | Here::Crosses => {
                        ahead = ahead.saturating_sub(1);
                        let Some((at, b)) = self.read().await? else {
                            break;
                        };
                        if at != pos[i] {
                            self.keep(at, b);
                            continue;
                        }
                        if b.whole && b.parent.as_deref() == Some(id) && b.key == Some(key) {
                            found.rows[i] = Some(b.len);
                            found.runs.extend(b.parts);
                            last = None;
                        }
                        break;
                    }
                }
            }
        }
        Ok(found)
    }

    fn keep(&mut self, at: Vec<i64>, block: Block) {
        while self.arrived.len() >= KEEP * self.batch_rows {
            if let Some(old) = self.arrived.pop_front() {
                self.pending.remove(&old);
            }
        }
        self.arrived.push_back(at.clone());
        self.pending.insert(at, block);
    }

    /// The next block of the scan: its parent's position and its rows.
    async fn read(&mut self) -> Result<Option<(Vec<i64>, Block)>> {
        let keep = self.rows;
        let mut block: Option<(Vec<i64>, Block)> = None;
        while let Some(c) = self.current().await? {
            let start = c.at;
            let (at, b) = block.get_or_insert_with(|| c.block());
            while c.at < c.batch.num_rows() && c.extends(at, b) {
                c.at += 1;
            }
            if keep && c.at > start {
                b.parts.push(c.batch.slice(start, c.at - start));
            }
            if c.at < c.batch.num_rows() {
                break;
            }
        }
        Ok(block)
    }

    /// The batch holding the next row of the scan, `None` at its end.
    async fn current(&mut self) -> Result<Option<&mut Scanned>> {
        while self.cur.as_ref().is_none_or(|c| c.at >= c.batch.num_rows()) {
            let Some(b) = self.scan.next().await else {
                self.cur = None;
                return Ok(None);
            };
            self.batches += 1;
            self.cur = Scanned::new(b?, self.batches);
            if self.cur.is_none() {
                return Ok(None);
            }
        }
        Ok(self.cur.as_mut())
    }
}

impl Scanned {
    fn new(batch: RecordBatch, seq: u64) -> Option<Scanned> {
        let col = |n: &str| batch.column_by_name(n).cloned();
        let pos = col("_pos")?;
        let pos = pos.as_list_opt::<i32>()?;
        Some(Scanned {
            offsets: pos.offsets().clone(),
            values: pos
                .values()
                .as_primitive_opt::<Int64Type>()?
                .values()
                .clone(),
            parent: col("_parent")?.as_string_opt::<i32>()?.clone(),
            key: col(KEY_COLUMN)?.as_fixed_size_binary_opt()?.clone(),
            batch,
            at: 0,
            seq,
        })
    }

    fn here(&self, pos: &[i64], id: &str, key: StoredKey) -> Here {
        match self.prefix(self.at).cmp(pos) {
            std::cmp::Ordering::Less => return Here::Earlier,
            std::cmp::Ordering::Greater => return Here::Later,
            std::cmp::Ordering::Equal => {}
        }
        let mut whole = true;
        let mut r = self.at;
        while r < self.batch.num_rows() && self.prefix(r) == pos {
            whole &= self.index(r) == Some((r - self.at) as u64)
                && self.parent.is_valid(r)
                && self.parent.value(r) == id
                && self.key.is_valid(r)
                && self.key.value(r) == key.0;
            r += 1;
        }
        match (r == self.batch.num_rows(), whole) {
            (true, _) => Here::Crosses,
            (false, true) => Here::Hit(r),
            (false, false) => Here::Stale(r),
        }
    }

    /// A block starting at the current row.
    fn block(&self) -> (Vec<i64>, Block) {
        let r = self.at;
        let block = Block {
            parent: self
                .parent
                .is_valid(r)
                .then(|| self.parent.value(r).to_string()),
            key: self
                .key
                .is_valid(r)
                .then(|| StoredKey(self.key.value(r).try_into().expect("16-byte key"))),
            whole: true,
            len: 0,
            parts: Vec::new(),
        };
        (self.prefix(r).to_vec(), block)
    }

    /// Whether the current row belongs to the block at `at`, adding it.
    fn extends(&self, at: &[i64], b: &mut Block) -> bool {
        let r = self.at;
        if self.prefix(r) != at {
            return false;
        }
        b.whole &= self.index(r) == Some(b.len as u64)
            && self.parent.is_valid(r)
            && b.parent.as_deref() == Some(self.parent.value(r))
            && self.key.is_valid(r)
            && b.key.is_some_and(|k| k.0 == self.key.value(r));
        b.len += 1;
        true
    }

    /// Row `r`'s position without its last element: its parent's position.
    fn prefix(&self, r: usize) -> &[i64] {
        let (start, end) = (self.offsets[r] as usize, self.offsets[r + 1] as usize);
        &self.values[start..end.max(start + 1) - 1]
    }

    /// Row `r`'s last position element: its index under its parent.
    fn index(&self, r: usize) -> Option<u64> {
        let (start, end) = (self.offsets[r] as usize, self.offsets[r + 1] as usize);
        (end > start).then(|| self.values[end - 1] as u64)
    }
}

/// The children of the batch's parents in parent order: `children` (row `j` is a child of
/// parent `owner_of[j]`) and those found in place.
fn in_order(
    children: Option<RecordBatch>,
    owner_of: &[usize],
    found: Found,
) -> Result<Option<RecordBatch>> {
    let Some(first) = found.runs.first() else {
        return Ok(children);
    };
    let hits = concat_batches(&first.schema(), &found.runs).map_err(Error::storage)?;
    let Some(children) = children else {
        return Ok(Some(hits));
    };
    let mut order = Vec::with_capacity(hits.num_rows() + children.num_rows());
    let (mut h, mut j) = (0, 0);
    for (i, n) in found.rows.iter().enumerate() {
        match n {
            Some(n) => {
                order.extend((h..h + n).map(|r| (0, r)));
                h += n;
            }
            None => {
                while j < owner_of.len() && owner_of[j] == i {
                    order.push((1, j));
                    j += 1;
                }
            }
        }
    }
    Ok(Some(gather(&unify(&[hits, children])?, &order)?))
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, ListArray};

    use super::*;

    /// Child rows `(parent position, parent, key, index)` as the output table holds them.
    fn table(rows: &[(i64, &str, u8, i64)]) -> RecordBatch {
        let pos = ListArray::from_iter_primitive::<Int64Type, _, _>(
            rows.iter().map(|r| Some(vec![Some(r.0), Some(r.3)])),
        );
        let parents = StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>());
        let keys = key_array(rows.iter().map(|r| Some(Key::of(&[r.2]))));
        let v = Int64Array::from(rows.iter().map(|r| r.0 * 10 + r.3).collect::<Vec<_>>());
        RecordBatch::try_from_iter([
            ("_pos", Arc::new(pos) as ArrayRef),
            ("_parent", Arc::new(parents) as ArrayRef),
            (KEY_COLUMN, keys),
            ("v", Arc::new(v) as ArrayRef),
        ])
        .unwrap()
    }

    /// `rows` scanned in batches of `size`.
    fn in_place(rows: &[(i64, &str, u8, i64)], size: usize, batch_rows: usize) -> InPlace {
        let all = table(rows);
        let batches: Vec<Result<RecordBatch>> = (0..all.num_rows())
            .step_by(size)
            .map(|s| Ok(all.slice(s, size.min(all.num_rows() - s))))
            .collect();
        InPlace::new(futures::stream::iter(batches).boxed(), true, batch_rows)
    }

    /// Probe parents `(position, id, key)`; per parent the `v` of its children found.
    async fn probe(s: &mut InPlace, parents: &[(u64, &str, u8)]) -> Vec<Option<Vec<i64>>> {
        let pos: Vec<Vec<u64>> = parents.iter().map(|p| vec![p.0]).collect();
        let ids: Vec<Option<String>> = parents.iter().map(|p| Some(p.1.to_string())).collect();
        let keys: Vec<Key> = parents.iter().map(|p| Key::of(&[p.2])).collect();
        let found = s.blocks(&pos, &ids, &keys).await.unwrap();
        let hits = in_order(
            None,
            &[],
            Found {
                runs: found.runs,
                rows: found.rows.clone(),
            },
        )
        .unwrap();
        let v: Vec<i64> = hits.map_or_else(Vec::new, |h| {
            h.column_by_name("v")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        });
        let mut at = 0;
        found
            .rows
            .iter()
            .map(|n| {
                n.map(|n| {
                    at += n;
                    v[at - n..at].to_vec()
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn blocks_in_place_hit_across_batches_and_skip_parents_without_children() {
        let rows = [
            (0, "a", 1, 0),
            (0, "a", 1, 1),
            (0, "a", 1, 2),
            (2, "c", 3, 0),
            (3, "d", 4, 0),
            (3, "d", 4, 1),
        ];
        let mut s = in_place(&rows, 2, 16);
        let got = probe(
            &mut s,
            &[(0, "a", 1), (1, "b", 2), (2, "c", 3), (3, "d", 9)],
        )
        .await;
        assert_eq!(
            got,
            vec![Some(vec![0, 1, 2]), None, Some(vec![20]), None],
            "d's key differs"
        );
    }

    #[tokio::test]
    async fn blocks_of_batches_that_finished_out_of_order_are_found_ahead_and_behind() {
        // Parents 2 and 3 were written before parents 0 and 1, and arrive after them.
        let rows = [
            (2, "c", 3, 0),
            (3, "d", 4, 0),
            (0, "a", 1, 0),
            (1, "b", 2, 0),
            (1, "b", 2, 1),
        ];
        let mut s = in_place(&rows, 2, 2);
        assert_eq!(
            probe(&mut s, &[(0, "a", 1), (1, "b", 2)]).await,
            vec![Some(vec![0]), Some(vec![10, 11])]
        );
        assert_eq!(
            probe(&mut s, &[(2, "c", 3), (3, "d", 4)]).await,
            vec![Some(vec![20]), Some(vec![30])]
        );
    }

    #[tokio::test]
    async fn broken_blocks_are_misses() {
        let rows = [
            (0, "a", 1, 0),
            (0, "a", 1, 2), // index 1 missing
            (1, "x", 2, 0), // another parent's id at b's position
            (2, "c", 3, 0),
            (2, "c", 4, 1), // two keys
            (3, "d", 4, 0),
        ];
        let mut s = in_place(&rows, 3, 16);
        let got = probe(
            &mut s,
            &[
                (0, "a", 1),
                (1, "b", 2),
                (2, "c", 3),
                (3, "d", 4),
                (4, "e", 5),
            ],
        )
        .await;
        assert_eq!(got, vec![None, None, None, Some(vec![30]), None]);
    }

    #[tokio::test]
    async fn a_parent_reads_at_most_its_window_ahead() {
        // Parent 0's block sits behind 40 blocks of later parents; the window is 4 × 2.
        let mut rows: Vec<(i64, &str, u8, i64)> = (1..=40).map(|p| (p, "z", 9, 0)).collect();
        rows.push((0, "a", 1, 0));
        let mut s = in_place(&rows, 4, 2);
        assert_eq!(probe(&mut s, &[(0, "a", 1)]).await, vec![None]);
        assert!(s.pending.len() <= KEEP * 2);
    }
}
