//! Planning streaming calls and feedback loops (design §3.4, §3.5, §3.10): `CallPlan`s with
//! call keys known before the run, DDP group sizes, loops as one node, call hits and resume
//! points from committed state. Call keys (`Identities`) and the planning refusals (`check`)
//! live in fg-graph.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use arrow_array::{Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringArray, StructArray};
use fg_core::{Error, Hasher, Key, Result};
use fg_graph::streaming::{
    CallCursor, Position, PrevCall, ReadOrder, Resume, RewindPoint, YieldRead, resume_rule,
};
use fg_graph::{GraphIndex, Identities, Inputs};
use fg_protocol::{
    ArgValue, BY_BUCKETS, CallPlan, CallStatus, LoopPlan, NodeKind, NodeSpec, Shape, TableSource,
    YieldPoint,
};
use fg_store::catalog::records::CallRow;
use fg_store::tables::Head;
use fg_store::tables::read::{
    Changes, Order, by_ids_batches, changed_ids, existing_rows, last_yield_of_type, pos_bounds,
    scan,
};
use futures::TryStreamExt;
use lance::Dataset;

use crate::host::ProjectHost;

/// What planning adds for streaming calls and loops.
pub(crate) struct StreamingPlan {
    pub calls: BTreeMap<String, CallPlan>,
    pub loops: Vec<LoopPlan>,
    /// (table, column or "" for its rows, identity, code_key) of what the listed nodes write.
    pub identities: Vec<(String, String, Key, Key)>,
    /// Loop keys whose previous run succeeded with identical inputs (cache hit).
    pub hit_loops: Vec<Key>,
    /// Node ids belonging to a hit loop.
    pub hit_loop_nodes: BTreeSet<String>,
    /// Node id -> cached row count (`rows_out.max(1)`) of single-call streaming hits.
    pub hit_rows: BTreeMap<String, u64>,
}

/// Call keys, DDP group sizes, loops as one node. Errors: Planning. Requests: none.
pub(crate) fn plan(
    index: &GraphIndex<'_>,
    inputs: &Inputs,
    listed: &BTreeSet<String>,
    live_tables: &BTreeSet<String>,
) -> Result<StreamingPlan> {
    let _ = live_tables; // live tables reach the keys through `inputs.live_tables`
    let mut ids = Identities::new(index, inputs);
    let loops = loop_plans(index, listed, &mut ids);
    let mut calls = BTreeMap::new();
    for id in listed {
        let node = index.try_node(id)?;
        let NodeKind::Call {
            op,
            shape,
            key_base,
            args,
            ..
        } = &node.kind
        else {
            continue;
        };
        let o = index.op(op)?;
        if !(shape.is_single_call()
            || *shape == Shape::Source
            || matches!(shape, Shape::RowStream | Shape::ExpandStream | Shape::Actor))
        {
            continue;
        }
        let by = o.options.by.is_some().then(|| worker_count(index, op));
        // changed: fg-graph's `Identities` has no per-column table identity in its public
        // API, so a stream of one column is keyed by its whole table's identity.
        let streams: Vec<Key> = args
            .iter()
            .filter_map(|a| match &a.value {
                ArgValue::Stream { table, .. } => Some(ids.table(table)),
                _ => None,
            })
            .collect();
        calls.insert(
            id.clone(),
            CallPlan {
                call_key: ids.node(id),
                base: *key_base,
                ranks: ranks(index, node),
                by,
                streams,
                resume: BTreeMap::new(),
                replaces: None,
                hits: BTreeSet::new(),
            },
        );
    }
    let mut identities = Vec::new();
    for t in &index.spec.tables {
        if let TableSource::Node { node } = &t.source
            && listed.contains(node)
        {
            identities.push((
                t.name.clone(),
                String::new(),
                ids.node(node),
                ids.code_key(node),
            ));
        }
        if let TableSource::Writers { writers } = &t.source {
            let producers = index.producers(&t.name).to_vec();
            let foreign = inputs
                .written_by
                .get(&t.name)
                .is_some_and(|names| names.iter().any(|n| !writers.iter().any(|w| &w.name == n)));
            if !producers.is_empty() && !foreign && producers.iter().all(|p| listed.contains(p)) {
                // The same hash as fg-graph's private `writers_key`: a later job reading the
                // table unlisted gets the identity its listed readers saw.
                let mut key = Hasher::new("fg-writers");
                let mut code = Hasher::new("fg-writers-code");
                for p in &producers {
                    key.raw(&ids.node(p).0);
                    code.raw(&ids.code_key(p).0);
                }
                identities.push((t.name.clone(), String::new(), key.finish(), code.finish()));
            }
        }
        for c in &t.columns {
            if listed.contains(&c.node) && !c.name.starts_with('~') {
                identities.push((
                    t.name.clone(),
                    c.name.clone(),
                    ids.node(&c.node),
                    ids.code_key(&c.node),
                ));
            }
        }
    }
    Ok(StreamingPlan {
        calls,
        loops,
        identities,
        hit_loops: Vec::new(),
        hit_loop_nodes: BTreeSet::new(),
        hit_rows: BTreeMap::new(),
    })
}

/// `count` of the worker serving an op (1 on the default worker).
fn worker_count(index: &GraphIndex<'_>, op: &str) -> u32 {
    index
        .spec
        .workers
        .iter()
        .find(|w| w.ops.iter().any(|o| o == op))
        .map(|w| w.count.max(1))
        .unwrap_or(1)
}

/// DDP group size of a node (UC014, US026): fg-graph's one rule.
pub(crate) fn ranks(index: &GraphIndex<'_>, node: &NodeSpec) -> u32 {
    fg_graph::ranks(index, &node.id)
}

/// A node's own definition without what it reads: fg-graph's `code_key`.
// changed: `definition` (C/streaming.rs:70) moved to fg-graph `keys.rs` with the call keys;
// this file calls it through `Identities::code_key` instead of keeping a second copy.
pub(crate) fn code_key(index: &GraphIndex<'_>, node: &NodeSpec) -> Key {
    let none = Inputs::default();
    Identities::new(index, &none).code_key(&node.id)
}

/// The op key in `fg.ops`, with the DDP group size (`fg_graph::group_op_key`).
pub(crate) fn recorded_op_key(index: &GraphIndex<'_>, op: &str, op_key: Key) -> Key {
    let group = index
        .spec
        .nodes
        .iter()
        .filter(|n| matches!(&n.kind, NodeKind::Call { op: o, .. } if o == op))
        .map(|n| ranks(index, n))
        .max()
        .unwrap_or(1);
    fg_graph::group_op_key(&op_key, group)
}

/// Loop plans of the listed SCCs (`GraphIndex::loops`), each with its loop key.
fn loop_plans(
    index: &GraphIndex<'_>,
    listed: &BTreeSet<String>,
    ids: &mut Identities<'_>,
) -> Vec<LoopPlan> {
    index
        .loops()
        .into_iter()
        .filter(|l| l.iter().any(|n| listed.contains(n)))
        .map(|nodes| {
            let members: Vec<String> = nodes.iter().cloned().collect();
            LoopPlan {
                key: ids.loop_key(&members),
                nodes,
            }
        })
        .collect()
}

impl ProjectHost {
    /// Call hits at planning: `Catalog::find_call` per call key; `CallPlan.hits` lists the
    /// buckets whose key hit (3.37; nodes hold no catalog). Requests: catalog reads.
    pub(crate) async fn call_hits(
        &self,
        index: &GraphIndex<'_>,
        sp: &mut StreamingPlan,
    ) -> Result<()> {
        sp.hit_rows.clear();
        for (id, c) in sp.calls.iter_mut() {
            c.hits.clear();
            if matches!(
                index.try_node(id).ok().map(|n| &n.kind),
                Some(NodeKind::Call {
                    shape: Shape::Actor,
                    ..
                })
            ) {
                continue;
            }
            if c.by.is_some() {
                // Avoid 4096 catalog queries: probe the latest succeeded call for this base,
                // then match that job's succeeded bucket keys in memory.
                if let Some(prev) = self.catalog.latest_call(&self.name, &c.base).await? {
                    let base_hex = c.base.to_hex();
                    let succeeded: HashSet<String> = self
                        .catalog
                        .calls(&self.name, &prev.job)
                        .await?
                        .into_iter()
                        .filter(|r| {
                            r.status == "succeeded" && r.base.as_deref() == Some(base_hex.as_str())
                        })
                        .map(|r| r.call_key)
                        .collect();
                    for b in 0..BY_BUCKETS {
                        let bk = fg_graph::derive(&c.call_key, b, BY_BUCKETS).to_hex();
                        if succeeded.contains(&bk) {
                            c.hits.insert(b);
                        }
                    }
                }
                if c.hits.is_empty()
                    && let Some(row) = self.catalog.find_call(&self.name, &c.call_key).await?
                    && row.status == "succeeded"
                {
                    c.hits.insert(0);
                }
                continue;
            }
            if let Some(row) = self.catalog.find_call(&self.name, &c.call_key).await?
                && row.status == "succeeded"
            {
                c.hits.insert(0);
                sp.hit_rows.insert(id.clone(), row.rows_out.max(1) as u64);
            }
        }
        Ok(())
    }

    /// Loop hits at planning: a listed loop with no refreshed member whose `LoopPlan.key` has a
    /// succeeded call in the catalog is a whole-loop cache hit.
    pub(crate) async fn loop_hits(
        &self,
        index: &GraphIndex<'_>,
        sp: &mut StreamingPlan,
        follow: bool,
        limit: Option<u64>,
        refresh: &[String],
    ) -> Result<()> {
        sp.hit_loops.clear();
        sp.hit_loop_nodes.clear();
        if follow || limit.is_some() {
            return Ok(());
        }
        let refreshed = |id: &str| {
            refresh.iter().any(|r| r == "*")
                || index.op_of(id).is_some_and(|o| refresh.contains(&o.name))
        };
        for lp in &sp.loops {
            if lp.nodes.iter().any(|n| refreshed(n)) {
                continue;
            }
            if let Some(row) = self.catalog.find_call(&self.name, &lp.key).await?
                && row.status == "succeeded"
            {
                sp.hit_loops.push(lp.key);
                sp.hit_loop_nodes.extend(lp.nodes.iter().cloned());
            }
        }
        Ok(())
    }

    /// `CallPlan.resume` per bucket from committed state (`Catalog::find_call` / `latest_call`),
    /// table diffs (`changed_ids`) and `fg_graph::streaming::resume_rule`; recomputed on every
    /// re-lease and restart (3.37, 6.46); `Resume::New` over a previous call with committed
    /// yields sets `CallPlan.replaces` (6.42).
    pub(crate) async fn resume_points(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
        calls: &mut BTreeMap<String, CallPlan>,
        heads: &BTreeMap<String, Head>,
        refresh: &[String],
    ) -> Result<()> {
        let is_refreshed = |id: &str| {
            refresh.iter().any(|r| r == "*")
                || index.op_of(id).is_some_and(|o| refresh.contains(&o.name))
        };
        for (id, c) in calls.iter_mut() {
            c.resume.clear();
            c.replaces = None;
            let Ok(node) = index.try_node(id) else {
                continue;
            };
            let NodeKind::Call {
                op, shape, args, ..
            } = &node.kind
            else {
                continue;
            };
            let same_table = |prev: &CallRow| {
                index
                    .table_of(id)
                    .is_some_and(|t| prev.table.as_deref() == Some(t))
            };
            let is_actor = *shape == Shape::Actor;
            if is_actor {
                let prev = match self.catalog.find_call(&self.name, &c.call_key).await? {
                    Some(row) if row.rows_out > 0 && row.status != "succeeded" => Some(row),
                    _ => self.catalog.latest_call(&self.name, &c.base).await?,
                };
                if let Some(prev) = prev
                    && prev.rows_out > 0
                    && prev.call_key != c.call_key.to_hex()
                    && same_table(&prev)
                {
                    c.replaces = Some((prev.id, vec![i64::MIN], vec![i64::MAX]));
                }
                continue;
            }
            if is_refreshed(id) {
                c.hits.clear();
                if c.by.is_none()
                    && let Some(prev) = self.catalog.latest_call(&self.name, &c.base).await?
                    && prev.rows_out > 0
                    && same_table(&prev)
                {
                    c.replaces = Some((prev.id, vec![i64::MIN], vec![i64::MAX]));
                }
                continue;
            }
            if c.by.is_none() && c.hits.contains(&0) {
                continue;
            }
            let Ok(op_spec) = index.op(op) else {
                continue;
            };
            let resume_type = op_spec.options.resume.as_ref().and_then(|r| {
                op_spec
                    .params
                    .iter()
                    .find(|p| &p.name == r)
                    .and_then(|p| p.annotation.clone())
            });
            let stream_args: Vec<(String, String)> = args
                .iter()
                .filter_map(|a| match &a.value {
                    ArgValue::Stream { table, .. } => Some((a.param.clone(), table.clone())),
                    _ => None,
                })
                .collect();
            let has_value_or_init = !op_spec.init_values.is_empty()
                || args
                    .iter()
                    .any(|a| matches!(a.value, ArgValue::Value { .. }));

            if let Some(by_col) = op_spec.options.by.as_deref()
                && c.by.is_some()
            {
                self.resume_by_buckets(
                    index,
                    listed,
                    id,
                    c,
                    by_col,
                    resume_type.as_deref(),
                    &stream_args,
                    has_value_or_init,
                    heads,
                )
                .await?;
                continue;
            }

            // Single-call (bucket 0): check an interrupted attempt of the same call_key first
            // (re-lease / restart), then fall back to the newest succeeded call at this site.
            let prev = match self.catalog.find_call(&self.name, &c.call_key).await? {
                Some(row) if row.rows_out > 0 && row.status != "succeeded" => Some(row),
                _ => self.catalog.latest_call(&self.name, &c.base).await?,
            };
            if let Some(prev) = prev {
                let table = prev.table.as_deref().or_else(|| index.table_of(id));
                let same_key = prev.call_key == c.call_key.to_hex();
                let Some(rt) = resume_type.as_deref() else {
                    if prev.rows_out > 0 && same_table(&prev) {
                        c.replaces = Some((prev.id, vec![i64::MIN], vec![i64::MAX]));
                    }
                    continue;
                };
                let cursor = prev.cursor.as_deref().and_then(CallCursor::from_json);
                let (grew, changed_before, any_stream_changed, force_new) = if same_key {
                    (false, Vec::new(), false, false)
                } else if stream_args.is_empty() {
                    (false, Vec::new(), false, prev.status == "succeeded")
                } else if let Some(cur) = &cursor {
                    self.diff_single_call(index, listed, &prev, cur, heads)
                        .await?
                } else {
                    (false, Vec::new(), false, true)
                };
                if force_new {
                    if prev.rows_out > 0 && same_table(&prev) {
                        c.replaces = Some((prev.id, vec![i64::MIN], vec![i64::MAX]));
                    }
                } else {
                    let yields = match table {
                        Some(t) => {
                            let mut wanted = HashMap::new();
                            wanted.insert(prev.id.as_str(), 0u32);
                            self.committed_yields(t, &wanted, rt, &stream_args)
                                .await?
                                .remove(&prev.id)
                                .unwrap_or_default()
                        }
                        None => Vec::new(),
                    };
                    let (prev_key, now_key) = if same_key {
                        (c.call_key, c.call_key)
                    } else if any_stream_changed && !has_value_or_init {
                        (c.base, c.base)
                    } else {
                        (
                            Key::from_hex(&prev.call_key).unwrap_or(Key([0; 32])),
                            c.call_key,
                        )
                    };
                    let prev_call = PrevCall {
                        call_key: prev_key,
                        status: CallStatus::parse(&prev.status),
                        cursor,
                        resume: true,
                        yields,
                    };
                    match resume_rule(Some(&prev_call), &now_key, grew, &changed_before) {
                        Resume::Hit => {
                            c.hits.insert(0);
                        }
                        Resume::Continue { from } | Resume::Rewind { to: from } => {
                            c.resume.insert(0, from);
                        }
                        Resume::New => {
                            if prev.rows_out > 0 && same_table(&prev) {
                                c.replaces = Some((prev.id, vec![i64::MIN], vec![i64::MAX]));
                            }
                        }
                    }
                }
            }
            // A killed run may have committed checkpoints to its yields table before writing a
            // catalog `calls` row: recover the latest resume-type yield if its job had the same
            // call identity and did not succeed.
            if c.resume.is_empty()
                && c.hits.is_empty()
                && let Some(rt) = resume_type.as_deref()
                && let Some(table) = index.table_of(id)
                && let Ok(head) = self.tables.head(table).await
                && let Some((_, call_id, job_id, pos)) =
                    last_yield_of_type(&head.dataset, rt, None).await?
                && self
                    .catalog
                    .job(&self.name, &job_id)
                    .await?
                    .is_none_or(|j| j.status != "succeeded")
            {
                let same_key = self
                    .catalog
                    .identities(&self.name, Some(&job_id))
                    .await?
                    .iter()
                    .any(|i| i.table == table && i.part.is_empty() && i.key == c.call_key.to_hex());
                if same_key {
                    let mut cap: Option<u64> = None;
                    for n in &index.spec.nodes {
                        if let NodeKind::Of {
                            table: base,
                            type_name,
                            ..
                        } = &n.kind
                            && base == table
                            && type_name == rt
                            && let Some(of_table) = index.table_of(&n.id)
                            && let Ok(of_head) = self.tables.head(of_table).await
                            && let Some(hi) = max_call_pos(&of_head.dataset, &call_id).await?
                        {
                            cap = Some(cap.map_or(hi, |m| m.min(hi)));
                        }
                    }
                    let chosen = match cap {
                        Some(limit) if pos > limit => {
                            let mut wanted = HashMap::new();
                            wanted.insert(call_id.as_str(), 0u32);
                            self.committed_yields(table, &wanted, rt, &stream_args)
                                .await?
                                .remove(&call_id)
                                .unwrap_or_default()
                                .into_iter()
                                .filter(|y| y.point.pos <= limit)
                                .map(|y| y.point.pos)
                                .max()
                        }
                        _ => Some(pos),
                    };
                    if let Some(pos) = chosen {
                        c.replaces = None;
                        c.resume.insert(
                            0,
                            YieldPoint {
                                call: call_id,
                                bucket: 0,
                                pos,
                                yields_version: head.version,
                                fragment: None,
                            },
                        );
                    }
                }
            } else if c.replaces.is_none()
                && c.resume.is_empty()
                && c.hits.is_empty()
                && resume_type.is_none()
                && let Some(table) = index.table_of(id)
                && let Ok(head) = self.tables.head(table).await
                && let Some((call_id, job_id)) = last_unwritten_call(&head.dataset).await?
                && self
                    .catalog
                    .job(&self.name, &job_id)
                    .await?
                    .is_none_or(|j| j.status != "succeeded")
            {
                let same_key = self
                    .catalog
                    .identities(&self.name, Some(&job_id))
                    .await?
                    .iter()
                    .any(|i| i.table == table && i.part.is_empty() && i.key == c.call_key.to_hex());
                if same_key {
                    c.replaces = Some((call_id, vec![i64::MIN], vec![i64::MAX]));
                }
            }
        }
        Ok(())
    }

    async fn resolve_old_version(
        &self,
        job_id: &str,
        table: &str,
        cursor_version: u64,
    ) -> Result<Option<u64>> {
        if cursor_version > 0 {
            return Ok(Some(cursor_version));
        }
        let Some(job) = self.catalog.job(&self.name, job_id).await? else {
            return Ok(None);
        };
        let from_json = |text: &str| {
            serde_json::from_str::<serde_json::Value>(text)
                .ok()
                .and_then(|v| v.get(table)?.as_u64())
                .filter(|&v| v > 0)
        };
        Ok(from_json(&job.outputs).or_else(|| from_json(&job.inputs)))
    }

    /// Compares a single non-`by=` call's previous stream reads against the current committed
    /// tables. Returns `(grew, changed_before, any_stream_changed, force_new)`.
    async fn diff_single_call(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
        prev: &CallRow,
        cursor: &CallCursor,
        heads: &BTreeMap<String, Head>,
    ) -> Result<(bool, Vec<(String, u64)>, bool, bool)> {
        let mut grew = false;
        let mut changed_before = Vec::new();
        let mut any_stream_changed = false;
        if cursor.streams.is_empty() {
            return Ok((false, Vec::new(), false, true));
        }
        let skipped: HashSet<&str> = cursor.skipped.iter().map(String::as_str).collect();
        for sr in &cursor.streams {
            let Some(pass0) = sr.passes.first() else {
                return Ok((false, Vec::new(), true, true));
            };
            if pass0.order == ReadOrder::Arrival {
                any_stream_changed = true;
                changed_before.push((sr.param.clone(), 0));
                continue;
            }
            if index
                .producers(&sr.table)
                .iter()
                .any(|p| listed.contains(p))
            {
                return Ok((false, Vec::new(), true, true));
            }
            let now_head = match heads.get(&sr.table) {
                Some(h) => h.clone(),
                None => match self.tables.head(&sr.table).await {
                    Ok(h) => h,
                    Err(_) => return Ok((false, Vec::new(), true, true)),
                },
            };
            let Some(old_v) = self
                .resolve_old_version(&prev.job, &sr.table, pass0.version)
                .await?
            else {
                return Ok((false, Vec::new(), true, true));
            };
            if old_v == now_head.version {
                continue;
            }
            any_stream_changed = true;
            let Ok(old_ds) = self.tables.at(&sr.table, old_v, 0).await else {
                return Ok((false, Vec::new(), true, true));
            };
            match changed_ids(&old_ds, &now_head.dataset).await? {
                Changes::TooMany => {
                    changed_before.push((sr.param.clone(), 0));
                }
                Changes::Rows { changed, deleted } => {
                    if changed.is_empty() && deleted.is_empty() {
                        continue;
                    }
                    let changed_refs: Vec<&str> = changed.iter().map(String::as_str).collect();
                    let in_old = existing_rows(&old_ds, &changed_refs).await?;
                    let in_new = existing_rows(&now_head.dataset, &changed_refs).await?;
                    if deleted.is_empty() && in_old.is_empty() {
                        let old_frags: Vec<u64> =
                            old_ds.manifest().fragments.iter().map(|f| f.id).collect();
                        let old_max = pos_bounds(&old_ds, &old_frags)
                            .await?
                            .into_iter()
                            .map(|(_, _, hi)| hi)
                            .max();
                        if old_max
                            .as_ref()
                            .is_none_or(|max| in_new.values().all(|(_, o)| o.pos > *max))
                        {
                            grew = true;
                            continue;
                        }
                    }
                    let min_inserted_pos: Option<Vec<i64>> = in_new
                        .iter()
                        .filter(|(id, _)| !in_old.contains_key(id.as_str()))
                        .map(|(_, (_, o))| o.pos.clone())
                        .min();
                    let bad_ids: HashSet<&str> = deleted
                        .iter()
                        .chain(in_old.keys())
                        .map(String::as_str)
                        .collect();
                    let first = first_changed_offset(
                        &old_ds,
                        &bad_ids,
                        min_inserted_pos.as_deref(),
                        &skipped,
                    )
                    .await?;
                    if let Some(m) = first {
                        changed_before.push((sr.param.clone(), m));
                    } else if !in_new.is_empty() {
                        grew = true;
                    }
                }
            }
        }
        Ok((grew, changed_before, any_stream_changed, false))
    }

    /// Per-bucket hit, continue, rewind, or replace decisions for a `by=` streaming op.
    #[allow(clippy::too_many_arguments)]
    async fn resume_by_buckets(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
        id: &str,
        c: &mut CallPlan,
        by_col: &str,
        resume_type: Option<&str>,
        stream_args: &[(String, String)],
        has_value_or_init: bool,
        heads: &BTreeMap<String, Head>,
    ) -> Result<()> {
        if has_value_or_init || stream_args.is_empty() {
            return Ok(());
        }
        let Some(latest) = self.catalog.latest_call(&self.name, &c.base).await? else {
            return Ok(());
        };
        let yields_table = latest.table.as_deref().or_else(|| index.table_of(id));
        let Some(yt) = yields_table else {
            return Ok(());
        };
        // Collect all jobs that wrote `yt`, newest first, starting with `latest.job`.
        let mut jobs: Vec<String> = vec![latest.job.clone()];
        let mut seen_jobs: HashSet<String> = HashSet::from([latest.job.clone()]);
        for v in self.catalog.versions(&self.name, Some(yt)).await?.into_iter().rev() {
            for j in v.jobs.into_iter().rev() {
                if seen_jobs.insert(j.clone()) {
                    jobs.push(j);
                }
            }
        }
        let base_hex = c.base.to_hex();
        let mut bucket_prev: BTreeMap<u32, CallRow> = BTreeMap::new();
        for job in jobs {
            let job_calls: Vec<CallRow> = self
                .catalog
                .calls(&self.name, &job)
                .await?
                .into_iter()
                .filter(|r| r.status == "succeeded" && r.base.as_deref() == Some(base_hex.as_str()))
                .collect();
            if job_calls.is_empty() {
                continue;
            }
            let Some(k_old) = self
                .catalog
                .identities(&self.name, Some(&job))
                .await?
                .into_iter()
                .find(|i| i.table == yt && i.part.is_empty())
                .and_then(|i| Key::from_hex(&i.key))
            else {
                continue;
            };
            let mut key_to_bucket: HashMap<String, u32> = HashMap::with_capacity(BY_BUCKETS as usize);
            for b in 0..BY_BUCKETS {
                key_to_bucket.insert(fg_graph::derive(&k_old, b, BY_BUCKETS).to_hex(), b);
            }
            for row in job_calls {
                if let Some(&b) = key_to_bucket.get(&row.call_key) {
                    bucket_prev.entry(b).or_insert(row);
                }
            }
        }
        if bucket_prev.is_empty() {
            return Ok(());
        }
        for (_, table) in stream_args {
            if index.producers(table).iter().any(|p| listed.contains(p)) {
                return Ok(());
            }
        }
        let mut cursors: BTreeMap<u32, Option<CallCursor>> = BTreeMap::new();
        let mut resolved_versions: BTreeMap<(u32, String), u64> = BTreeMap::new();
        // Unique (table, old_v) pairs -> buckets referencing them.
        let mut version_groups: BTreeMap<(String, u64), BTreeSet<u32>> = BTreeMap::new();
        for (&b, prev) in &bucket_prev {
            if c.hits.contains(&b) {
                continue;
            }
            let cur = prev.cursor.as_deref().and_then(CallCursor::from_json);
            if let Some(cur) = &cur {
                for sr in &cur.streams {
                    if let Some(p0) = sr.passes.first()
                        && let Some(old_v) = self
                            .resolve_old_version(&prev.job, &sr.table, p0.version)
                            .await?
                    {
                        resolved_versions.insert((b, sr.param.clone()), old_v);
                        version_groups
                            .entry((sr.table.clone(), old_v))
                            .or_default()
                            .insert(b);
                    }
                }
            }
            cursors.insert(b, cur);
        }

        // Diff each unique (table, old_v) against current head ONCE.
        struct BucketDiff {
            grew: bool,
            first_change: Option<u64>,
        }
        let mut diffs: HashMap<(String, u64, u32), BucketDiff> = HashMap::new();
        let mut too_many: HashSet<(String, u64)> = HashSet::new();
        let root_by = by_col.split('.').next().unwrap_or(by_col);

        for ((table, old_v), group_buckets) in &version_groups {
            let now_head = match heads.get(table) {
                Some(h) => h.clone(),
                None => match self.tables.head(table).await {
                    Ok(h) => h,
                    Err(_) => {
                        too_many.insert((table.clone(), *old_v));
                        continue;
                    }
                },
            };
            if *old_v == now_head.version {
                continue;
            }
            let Ok(old_ds) = self.tables.at(table, *old_v, 0).await else {
                too_many.insert((table.clone(), *old_v));
                continue;
            };
            match changed_ids(&old_ds, &now_head.dataset).await? {
                Changes::TooMany => {
                    too_many.insert((table.clone(), *old_v));
                }
                Changes::Rows { changed, deleted } => {
                    if changed.is_empty() && deleted.is_empty() {
                        continue;
                    }
                    let cols = vec!["_id".into(), "_pos".into(), root_by.to_string()];
                    if old_ds.schema().field(root_by).is_none()
                        || now_head.dataset.schema().field(root_by).is_none()
                    {
                        too_many.insert((table.clone(), *old_v));
                        continue;
                    }
                    let mut affected: BTreeSet<u32> = BTreeSet::new();
                    let mut bad_by_bucket: HashMap<u32, HashSet<String>> = HashMap::new();
                    let mut min_ins_by_bucket: HashMap<u32, Vec<i64>> = HashMap::new();
                    let mut grew_buckets: HashSet<u32> = HashSet::new();

                    if !deleted.is_empty() {
                        let del_arr = StringArray::from(deleted.clone());
                        for (batch, _) in by_ids_batches(&old_ds, &del_arr, &cols).await? {
                            if let Some((ids, _, buckets)) = batch_id_pos_bucket(&batch, by_col) {
                                for (id_s, b) in ids.into_iter().zip(buckets) {
                                    affected.insert(b);
                                    bad_by_bucket.entry(b).or_default().insert(id_s);
                                }
                            }
                        }
                    }
                    if !changed.is_empty() {
                        let changed_refs: Vec<&str> = changed.iter().map(String::as_str).collect();
                        let in_old = existing_rows(&old_ds, &changed_refs).await?;
                        if !in_old.is_empty() {
                            let old_ids: Vec<String> = in_old.keys().cloned().collect();
                            let old_arr = StringArray::from(old_ids);
                            for (batch, _) in by_ids_batches(&old_ds, &old_arr, &cols).await? {
                                if let Some((ids, _, buckets)) = batch_id_pos_bucket(&batch, by_col)
                                {
                                    for (id_s, b) in ids.into_iter().zip(buckets) {
                                        affected.insert(b);
                                        bad_by_bucket.entry(b).or_default().insert(id_s);
                                    }
                                }
                            }
                        }
                        let chg_arr = StringArray::from(changed.clone());
                        for (batch, _) in by_ids_batches(&now_head.dataset, &chg_arr, &cols).await?
                        {
                            if let Some((ids, poss, buckets)) = batch_id_pos_bucket(&batch, by_col)
                            {
                                for ((id_s, pos), b) in ids.into_iter().zip(poss).zip(buckets) {
                                    affected.insert(b);
                                    if in_old.contains_key(&id_s) {
                                        bad_by_bucket.entry(b).or_default().insert(id_s);
                                    } else {
                                        grew_buckets.insert(b);
                                        let entry = min_ins_by_bucket
                                            .entry(b)
                                            .or_insert_with(|| pos.clone());
                                        if pos < *entry {
                                            *entry = pos;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // Only scan old_ds for buckets that exist in `group_buckets` AND were affected.
                    let need_scan: BTreeSet<u32> = affected
                        .intersection(group_buckets)
                        .copied()
                        .collect();
                    if need_scan.is_empty() {
                        continue;
                    }
                    // Fast path: if every affected existing bucket only has pure appends past old_max.
                    let any_bad = need_scan
                        .iter()
                        .any(|b| bad_by_bucket.get(b).is_some_and(|s| !s.is_empty()));
                    let pure_append = if !any_bad {
                        let old_frags: Vec<u64> =
                            old_ds.manifest().fragments.iter().map(|f| f.id).collect();
                        let old_max = pos_bounds(&old_ds, &old_frags)
                            .await?
                            .into_iter()
                            .map(|(_, _, hi)| hi)
                            .max();
                        old_max.as_ref().is_none_or(|max| {
                            need_scan.iter().all(|b| {
                                min_ins_by_bucket
                                    .get(b)
                                    .is_none_or(|p| p > max)
                            })
                        })
                    } else {
                        false
                    };
                    if pure_append {
                        for b in need_scan {
                            diffs.insert(
                                (table.clone(), *old_v, b),
                                BucketDiff {
                                    grew: grew_buckets.contains(&b),
                                    first_change: None,
                                },
                            );
                        }
                        continue;
                    }

                    let mut counts: HashMap<u32, u64> = HashMap::new();
                    let mut first_change: HashMap<u32, u64> = HashMap::new();
                    let mut stream = scan(&old_ds, &cols, None, Order::Pos)?;
                    while let Some(batch) = stream.try_next().await.map_err(Error::sql)? {
                        let Some((ids, poss, buckets)) = batch_id_pos_bucket(&batch, by_col) else {
                            continue;
                        };
                        for ((id_s, pos), b) in ids.into_iter().zip(poss).zip(buckets) {
                            if !need_scan.contains(&b) {
                                continue;
                            }
                            if cursors
                                .get(&b)
                                .and_then(|o| o.as_ref())
                                .is_some_and(|cur| cur.skipped.iter().any(|s| *s == id_s))
                            {
                                continue;
                            }
                            let idx = counts.entry(b).or_insert(0);
                            if !first_change.contains_key(&b) {
                                let is_bad = bad_by_bucket
                                    .get(&b)
                                    .is_some_and(|s| s.contains(&id_s));
                                let before_ins = min_ins_by_bucket
                                    .get(&b)
                                    .is_some_and(|mp| pos >= *mp);
                                if is_bad || before_ins {
                                    first_change.insert(b, *idx);
                                }
                            }
                            *idx += 1;
                        }
                    }
                    for b in need_scan {
                        diffs.insert(
                            (table.clone(), *old_v, b),
                            BucketDiff {
                                grew: grew_buckets.contains(&b),
                                first_change: first_change.get(&b).copied(),
                            },
                        );
                    }
                }
            }
        }

        // Partition buckets into immediate hits vs buckets needing resume_rule + yields lookup.
        struct BucketCandidate<'a> {
            bucket: u32,
            prev: &'a CallRow,
            cursor: Option<CallCursor>,
            grew: bool,
            changed_before: Vec<(String, u64)>,
        }
        let mut need_decision: Vec<BucketCandidate<'_>> = Vec::new();
        for (&b, prev) in &bucket_prev {
            if c.hits.contains(&b) {
                continue;
            }
            let cur = cursors.remove(&b).flatten();
            let Some(cur_ref) = &cur else {
                if prev.rows_out > 0 && c.replaces.is_none() {
                    c.replaces = Some((prev.id.clone(), vec![i64::MIN], vec![i64::MAX]));
                }
                continue;
            };
            if cur_ref.streams.is_empty() {
                if prev.rows_out > 0 && c.replaces.is_none() {
                    c.replaces = Some((prev.id.clone(), vec![i64::MIN], vec![i64::MAX]));
                }
                continue;
            }
            let mut grew = false;
            let mut changed_before = Vec::new();
            let mut missing_ver = false;
            for sr in &cur_ref.streams {
                let Some(p0) = sr.passes.first() else {
                    missing_ver = true;
                    break;
                };
                if p0.order == ReadOrder::Arrival {
                    changed_before.push((sr.param.clone(), 0));
                    continue;
                }
                let Some(&old_v) = resolved_versions.get(&(b, sr.param.clone())) else {
                    missing_ver = true;
                    break;
                };
                if too_many.contains(&(sr.table.clone(), old_v)) {
                    changed_before.push((sr.param.clone(), 0));
                    continue;
                }
                if let Some(d) = diffs.get(&(sr.table.clone(), old_v, b)) {
                    if let Some(m) = d.first_change {
                        changed_before.push((sr.param.clone(), m));
                    } else if d.grew {
                        grew = true;
                    }
                }
            }
            if missing_ver {
                if prev.rows_out > 0 && c.replaces.is_none() {
                    c.replaces = Some((prev.id.clone(), vec![i64::MIN], vec![i64::MAX]));
                }
                continue;
            }
            if !grew && changed_before.is_empty() && prev.status == "succeeded" {
                c.hits.insert(b);
                continue;
            }
            need_decision.push(BucketCandidate {
                bucket: b,
                prev,
                cursor: cur,
                grew,
                changed_before,
            });
        }

        if need_decision.is_empty() {
            return Ok(());
        }
        let mut yields_by_call = if let Some(rt) = resume_type {
            let wanted: HashMap<&str, u32> = need_decision
                .iter()
                .map(|cand| (cand.prev.id.as_str(), cand.bucket))
                .collect();
            self.committed_yields(yt, &wanted, rt, stream_args).await?
        } else {
            HashMap::new()
        };
        for cand in need_decision {
            let yields = yields_by_call.remove(&cand.prev.id).unwrap_or_default();
            let prev_call = PrevCall {
                call_key: c.base,
                status: CallStatus::parse(&cand.prev.status),
                cursor: cand.cursor,
                resume: resume_type.is_some(),
                yields,
            };
            match resume_rule(Some(&prev_call), &c.base, cand.grew, &cand.changed_before) {
                Resume::Hit => {
                    c.hits.insert(cand.bucket);
                }
                Resume::Continue { from } | Resume::Rewind { to: from } => {
                    c.resume.insert(cand.bucket, from);
                }
                Resume::New => {
                    if cand.prev.rows_out > 0 && c.replaces.is_none() {
                        c.replaces = Some((cand.prev.id.clone(), vec![i64::MIN], vec![i64::MAX]));
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads committed resume-type yields of `wanted` (`call_id -> bucket`) from `table` in one scan.
    async fn committed_yields(
        &self,
        table: &str,
        wanted: &HashMap<&str, u32>,
        resume_type: &str,
        stream_args: &[(String, String)],
    ) -> Result<HashMap<String, Vec<RewindPoint>>> {
        let mut out: HashMap<String, Vec<RewindPoint>> = HashMap::new();
        if wanted.is_empty() {
            return Ok(out);
        }
        let Ok(head) = self.tables.head(table).await else {
            return Ok(out);
        };
        let ds = &head.dataset;
        for col in ["_pos", "_call", "type"] {
            if ds.schema().field(col).is_none() {
                return Ok(out);
            }
        }
        let has_cursor = ds.schema().field("_cursor").is_some();
        let proj: Vec<&str> = if has_cursor {
            vec!["_pos", "_call", "type", "_cursor"]
        } else {
            vec!["_pos", "_call", "type"]
        };
        let mut s = ds.scan();
        s.project(&proj).map_err(|e| Error::Storage(e.to_string()))?;
        let mut stream = s
            .try_into_stream()
            .await
            .map_err(|e| Error::Storage(e.to_string()))?;
        while let Some(b) = stream
            .try_next()
            .await
            .map_err(|e| Error::Storage(e.to_string()))?
        {
            let (Some(pos_col), Some(call_col), Some(type_col)) = (
                b.column(0).as_any().downcast_ref::<ListArray>(),
                b.column(1).as_any().downcast_ref::<StringArray>(),
                b.column(2).as_any().downcast_ref::<StringArray>(),
            ) else {
                continue;
            };
            for i in 0..b.num_rows() {
                if pos_col.is_null(i) || call_col.is_null(i) || type_col.is_null(i) {
                    continue;
                }
                if type_col.value(i) != resume_type {
                    continue;
                }
                let cid = call_col.value(i);
                let Some(&bucket) = wanted.get(cid) else {
                    continue;
                };
                let p = pos_at(pos_col, i);
                let Some(&first) = p.first() else { continue };
                if first < 0 {
                    continue;
                }
                let pos = first as u64;
                let positions = if has_cursor {
                    cursor_positions(b.column(3), i, stream_args)
                } else {
                    Vec::new()
                };
                out.entry(cid.to_string()).or_default().push(RewindPoint {
                    point: YieldPoint {
                        call: cid.to_string(),
                        bucket,
                        pos,
                        yields_version: head.version,
                        fragment: None,
                    },
                    read: YieldRead {
                        index: pos,
                        is_resume_type: true,
                        positions,
                    },
                });
            }
        }
        for v in out.values_mut() {
            v.sort_by_key(|y| y.read.index);
        }
        Ok(out)
    }
}

async fn first_changed_offset(
    old_ds: &Dataset,
    bad_ids: &HashSet<&str>,
    min_inserted_pos: Option<&[i64]>,
    skipped: &HashSet<&str>,
) -> Result<Option<u64>> {
    let cols = vec!["_id".into(), "_pos".into()];
    let mut stream = scan(old_ds, &cols, None, Order::Pos)?;
    let mut offset = 0u64;
    while let Some(b) = stream.try_next().await.map_err(Error::sql)? {
        let (Some(ids), Some(poss)) = (
            b.column_by_name("_id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
            b.column_by_name("_pos")
                .and_then(|c| c.as_any().downcast_ref::<ListArray>()),
        ) else {
            continue;
        };
        for i in 0..b.num_rows() {
            if ids.is_null(i) {
                continue;
            }
            let id = ids.value(i);
            if skipped.contains(id) {
                continue;
            }
            let pos = pos_at(poss, i);
            if bad_ids.contains(id)
                || min_inserted_pos.is_some_and(|mp| pos.as_slice() >= mp)
            {
                return Ok(Some(offset));
            }
            offset += 1;
        }
    }
    Ok(None)
}

fn bucket_of(h: &Key) -> u32 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&h.0[..8]);
    (u64::from_le_bytes(bytes) % BY_BUCKETS as u64) as u32
}

fn extract_col(batch: &RecordBatch, path: &str) -> Option<ArrayRef> {
    let mut parts = path.split('.');
    let root = parts.next()?;
    let mut col = batch.column_by_name(root)?.clone();
    for field in parts {
        let s = col.as_any().downcast_ref::<StructArray>()?;
        col = s.column_by_name(field)?.clone();
    }
    Some(col)
}

fn batch_id_pos_bucket(
    batch: &RecordBatch,
    by_col: &str,
) -> Option<(Vec<String>, Vec<Vec<i64>>, Vec<u32>)> {
    if batch.num_rows() == 0 {
        return Some((Vec::new(), Vec::new(), Vec::new()));
    }
    let ids = batch
        .column_by_name("_id")?
        .as_any()
        .downcast_ref::<StringArray>()?;
    let poss = batch
        .column_by_name("_pos")?
        .as_any()
        .downcast_ref::<ListArray>()?;
    let by = extract_col(batch, by_col)?;
    let hashes = fg_store::cache::keys::hash_row_values(&[by], batch.num_rows());
    let mut out_ids = Vec::with_capacity(batch.num_rows());
    let mut out_pos = Vec::with_capacity(batch.num_rows());
    let mut out_buckets = Vec::with_capacity(batch.num_rows());
    for (i, h) in hashes.iter().enumerate() {
        if ids.is_null(i) || poss.is_null(i) {
            continue;
        }
        out_ids.push(ids.value(i).to_string());
        out_pos.push(pos_at(poss, i));
        out_buckets.push(bucket_of(h));
    }
    Some((out_ids, out_pos, out_buckets))
}

fn pos_at(list: &ListArray, i: usize) -> Vec<i64> {
    let vals = list.value(i);
    match vals.as_any().downcast_ref::<Int64Array>() {
        Some(a) => a.values().to_vec(),
        None => Vec::new(),
    }
}

async fn max_call_pos(ds: &Dataset, call_id: &str) -> Result<Option<u64>> {
    if ds.schema().field("_pos").is_none() || ds.schema().field("_call").is_none() {
        return Ok(None);
    }
    let mut s = ds.scan();
    s.project(&["_pos", "_call"])
        .map_err(|e| Error::Storage(e.to_string()))?;
    let mut stream = s
        .try_into_stream()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?;
    let mut best: Option<u64> = None;
    while let Some(b) = stream
        .try_next()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?
    {
        let (Some(pos_col), Some(call_col)) = (
            b.column(0).as_any().downcast_ref::<ListArray>(),
            b.column(1).as_any().downcast_ref::<StringArray>(),
        ) else {
            continue;
        };
        for i in 0..b.num_rows() {
            if pos_col.is_null(i) || call_col.is_null(i) || call_col.value(i) != call_id {
                continue;
            }
            let p = pos_at(pos_col, i);
            if let Some(&last) = p.last()
                && last >= 0
            {
                let u = last as u64;
                best = Some(best.map_or(u, |m| m.max(u)));
            }
        }
    }
    Ok(best)
}

/// Last committed `(_call, _job)` in `ds`, used when a killed non-resumable call committed
/// rows before writing a catalog `calls` row (so its re-lease replaces those partial rows).
async fn last_unwritten_call(ds: &lance::Dataset) -> Result<Option<(String, String)>> {
    if ds.schema().field("_call").is_none() || ds.schema().field("_job").is_none() {
        return Ok(None);
    }
    let mut scan = ds.scan();
    scan.project(&["_call", "_job"])
        .map_err(|e| Error::Storage(e.to_string()))?;
    let mut stream = scan
        .try_into_stream()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?;
    let mut last: Option<(String, String)> = None;
    while let Some(b) = stream
        .try_next()
        .await
        .map_err(|e| Error::Storage(e.to_string()))?
    {
        let (Some(call_col), Some(job_col)) = (
            b.column(0).as_any().downcast_ref::<StringArray>(),
            b.column(1).as_any().downcast_ref::<StringArray>(),
        ) else {
            continue;
        };
        for i in (0..b.num_rows()).rev() {
            if !call_col.is_null(i) && !job_col.is_null(i) {
                last = Some((call_col.value(i).to_string(), job_col.value(i).to_string()));
                break;
            }
        }
    }
    Ok(last)
}

/// Drops single-call cache hits whose output table has no committed version yet when another
/// listed non-hit stage in the same job reads that table (e.g. a hit recorded under a different
/// table name whose unnamed yields table was never materialized).
pub(crate) fn drop_missing_hits(
    index: &GraphIndex<'_>,
    listed: &BTreeSet<String>,
    sp: &mut StreamingPlan,
    heads: &BTreeMap<String, Head>,
    follow: bool,
    limit: Option<u64>,
    refresh: &[String],
) {
    if follow || limit.is_some() {
        return;
    }
    let refreshed = |id: &str| {
        refresh.iter().any(|r| r == "*")
            || index.op_of(id).is_some_and(|o| refresh.contains(&o.name))
    };
    let is_hit_stage = |id: &str, sp: &StreamingPlan| -> bool {
        if sp.hit_loop_nodes.contains(id) {
            return true;
        }
        if let Some(cp) = sp.calls.get(id)
            && cp.by.is_none()
            && cp.hits.contains(&0)
            && !refreshed(id)
        {
            return true;
        }
        if let Ok(node) = index.try_node(id)
            && let NodeKind::Of { table, .. } = &node.kind
        {
            let prods = index.producers(table);
            let all_hit = !prods.is_empty()
                && prods.iter().all(|p| {
                    sp.hit_loop_nodes.contains(p)
                        || (sp
                            .calls
                            .get(p)
                            .is_some_and(|cp| cp.by.is_none() && cp.hits.contains(&0))
                            && !refreshed(p))
                });
            if all_hit
                && index
                    .table_of(id)
                    .and_then(|t| heads.get(t))
                    .is_some_and(|h| h.version > 0)
            {
                return true;
            }
        }
        false
    };
    loop {
        let needed: BTreeSet<String> = listed
            .iter()
            .filter(|id| !is_hit_stage(id, sp))
            .flat_map(|id| index.inputs(id))
            .map(|i| i.table)
            .collect();
        let mut changed = false;
        for (id, cp) in &mut sp.calls {
            if cp.by.is_some() || !cp.hits.contains(&0) {
                continue;
            }
            let Some(table) = index.table_of(id) else {
                continue;
            };
            let missing = heads.get(table).is_none_or(|h| h.version == 0);
            if missing && needed.contains(table) {
                cp.hits.clear();
                cp.resume.clear();
                sp.hit_rows.remove(id);
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
}

fn cursor_positions(col: &ArrayRef, row: usize, streams: &[(String, String)]) -> Vec<Position> {
    let Some(list) = col.as_any().downcast_ref::<ListArray>() else {
        return Vec::new();
    };
    if list.is_null(row) {
        return Vec::new();
    }
    let items = list.value(row);
    let Some(s) = items.as_any().downcast_ref::<StructArray>() else {
        return Vec::new();
    };
    let (Some(param), Some(table), Some(pass), Some(offset)) = (
        s.column(0).as_any().downcast_ref::<StringArray>(),
        s.column(1).as_any().downcast_ref::<StringArray>(),
        s.column(3).as_any().downcast_ref::<Int64Array>(),
        s.column(4).as_any().downcast_ref::<Int64Array>(),
    ) else {
        return Vec::new();
    };
    (0..s.len())
        .filter_map(|i| {
            let p = param.value(i);
            let t = table.value(i);
            if !streams.iter().any(|(sp, st)| sp == p && st == t) {
                return None;
            }
            Some(Position {
                param: p.to_string(),
                pass: pass.value(i) as u64,
                offset: offset.value(i) as u64,
            })
        })
        .collect()
}
