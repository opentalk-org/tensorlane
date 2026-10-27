//! A 1→N op over a table: each parent row's call yields child rows (`_parent`, `_pos =
//! parent position ++ index`). The cache entry of a parent is its children, keyed by the
//! parent's cell key.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch, UInt32Array};
use arrow::compute::concat_batches;
use fg_cache::{CACHE_KEY, cell_keys, entry_keys};
use fg_core::{Error, Key, Result, StoredKey, new_call_id};
use fg_graph::GraphIndex;
use fg_protocol::{ArgSpec, NodeKind, NodeSpec, OpSpec, Progress};
use fg_sql::{Params, Snapshot};
use fg_system::CallEvent;
use fg_tables::{KEY_COLUMN, key_array, key_at};
use futures::TryStreamExt;

use super::yields::{INDEX, Owner, ROW, rows_from_entries};
use super::{
    ResolvedValue, call_args, fg_catalog_now, report_errors, report_logs, resolve_value_args,
    with_retries,
};
use crate::commit::Write;
use crate::edge::{Msg, Receiver, Sender};
use crate::runtime::Ctx;
use crate::util::{
    delete_ids, gather, positions, quote, set_column, strings, take_rows, u32s, unify,
};
use crate::worker::{RowsRequest, YieldChunk};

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
    /// Parents whose children came from the cache.
    hits: super::Hits,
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
            hits: Default::default(),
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
        self.partitions = match ctx.plan.partition {
            Some(r) => r.count,
            None => ctx.sql.catalog().partitions(None).await?,
        };
        self.had_rows = !ctx.plan.new_tables.contains(&self.table)
            && ctx.tables.latest(&self.table).await?.is_some();
        let orphans = match ctx.plan.limit {
            Some(_) => Orphans::Kept,
            None if ctx.plan.fixed.contains_key(&self.parent) => Orphans::AtStart,
            None => Orphans::AtStartAndEnd,
        };
        if orphans != Orphans::Kept {
            self.delete_orphans(&ctx).await?;
            ctx.sink(&self.table).flush().await?;
        }
        while let Some(msg) = input.recv().await? {
            ctx.check_cancelled()?;
            if msg.kind.is_deleted() {
                let gone = self.delete_children(&ctx, &msg.batch).await?;
                if let Some(o) = &out
                    && !gone.is_empty()
                {
                    o.send(Msg::deleted(gone)).await?;
                }
                continue;
            }
            if let Some(children) = self.process(&ctx, msg).await?
                && let Some(o) = &out
            {
                o.send(children).await?;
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
        self.hits.record(&ctx, &self.op.name, self.op.op_key);
        super::yields::ensure_declared(&ctx, &self.table, &self.op).await
    }

    /// Children of parents deleted from a live input; returns their `_id`s.
    async fn delete_children(&self, ctx: &Arc<Ctx>, parents: &RecordBatch) -> Result<Vec<String>> {
        let sink = ctx.sink(&self.table);
        sink.flush().await?;
        if ctx.tables.latest(&self.table).await?.is_none() {
            return Ok(Vec::new());
        }
        let list: Vec<String> = strings(parents, "_id")
            .into_iter()
            .flatten()
            .map(|s| quote(&s))
            .collect();
        if list.is_empty() {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT _id FROM \"{}\" WHERE _parent IN ({})",
            self.table,
            list.join(",")
        );
        let batches: Vec<RecordBatch> = ctx
            .sql
            .query(&sql, &Params::None, &Snapshot::default())
            .await?
            .try_collect()
            .await
            .map_err(Error::sql)?;
        let gone: Vec<String> = batches
            .iter()
            .flat_map(|b| strings(b, "_id"))
            .flatten()
            .collect();
        for chunk in gone.chunks(1000) {
            let ids: Vec<String> = chunk.iter().map(|s| quote(s)).collect();
            sink.write(Write::Delete(format!("_id IN ({})", ids.join(","))))
                .await?;
        }
        Ok(gone)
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
                    .write(Write::Delete("true".into()))
                    .await?;
                return Ok(());
            }
            snap.versions.insert(self.parent.clone(), *v);
        }
        if ctx.tables.latest(&self.parent).await?.is_none() {
            return Ok(());
        }
        let sql = format!(
            "SELECT _id FROM \"{}\" WHERE _parent IS NULL OR _parent NOT IN (SELECT _id FROM \"{}\")",
            self.table, self.parent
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

    async fn process(&self, ctx: &Arc<Ctx>, msg: Msg) -> Result<Option<Msg>> {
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

        // Probe the cache: a parent's entries are its children (or one marker row if none).
        let mut from_cache: HashMap<StoredKey, Vec<usize>> = HashMap::new();
        let mut cached: Option<RecordBatch> = None;
        if !ctx.refresh(&self.op.name) {
            let found = ctx.op_cache(&self.op.name).await?.lookup(&keys).await?;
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
        let misses: Vec<u32> = (0..n as u32)
            .filter(|i| !from_cache.contains_key(&keys[*i as usize].stored()))
            .collect();
        if misses.len() < n {
            let children: usize = keys
                .iter()
                .filter_map(|k| from_cache.get(&k.stored()))
                .map(Vec::len)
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
                crate::util::seeds(&keys, &misses),
                Default::default(),
            )?;
            let streams = streams
                .as_ref()
                .map(|s| s.0.clone() as Arc<dyn crate::worker::StreamFeed>);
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
            });
        }
        let mut order = Vec::new();
        let mut owner_of = Vec::new();
        let mut fresh_parents = Vec::new();
        for i in 0..n {
            if failed[i] {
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
                for e in unify(&entry_parts)? {
                    ctx.sink(&format!("cache:{}", self.op.name))
                        .write(Write::Append(e))
                        .await?;
                }
            }
        }

        // Write children to the output table unless it already holds them under these keys.
        let mut wrote = false;
        if let Some(ch) = &children.clone() {
            let (present, stored) = self.present(ctx, ch).await?;
            let ids = strings(ch, "_id");
            let ks = ch.column_by_name(KEY_COLUMN).unwrap();
            // For each child, the stored row holding it under the same key.
            let same: Vec<Option<usize>> = (0..ch.num_rows())
                .map(|j| {
                    present
                        .get(ids[j].as_deref().unwrap_or(""))
                        .filter(|(k, _)| Some(*k) == key_at(ks.as_ref(), j))
                        .map(|(_, r)| *r)
                })
                .collect();
            let need: Vec<u32> = (0..ch.num_rows() as u32)
                .filter(|j| same[*j as usize].is_none())
                .collect();
            if !need.is_empty() {
                ctx.sink(&self.table)
                    .write(Write::Upsert(take_rows(ch, &need)?))
                    .await?;
                wrote = true;
            }
            if let Some(stored) = stored
                && same.iter().any(Option::is_some)
            {
                children = Some(with_stored_cells(ch, &stored, &same)?);
            }
        }
        let rewrite: Vec<usize> = fresh_parents
            .iter()
            .copied()
            .chain((0..n).filter(|i| failed[*i]))
            .collect();
        if !rewrite.is_empty() && self.had_rows {
            let pred = rewrite
                .iter()
                .map(|i| {
                    let p = quote(pids[*i].as_deref().unwrap_or(""));
                    if failed[*i] {
                        format!("_parent = {p}")
                    } else {
                        format!(
                            "(_parent = {p} AND {KEY_COLUMN} <> X'{}')",
                            keys[*i].stored().to_hex()
                        )
                    }
                })
                .collect::<Vec<_>>()
                .join(" OR ");
            ctx.sink(&self.table).write(Write::Delete(pred)).await?;
        }
        ctx.control.progress(
            &ctx.job_id,
            &self.op.name,
            Progress {
                rows_in: n as u64,
                done: fresh_parents.len() as u64,
                cached: (n - fresh_parents.len() - failed.iter().filter(|f| **f).count()) as u64,
                failed: failed.iter().filter(|f| **f).count() as u64,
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
