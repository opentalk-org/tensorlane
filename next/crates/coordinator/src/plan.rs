//! Planning (spec §6 "Files": plan.rs): `submit`, `replan` (6.27 step 3, 6.32 step 4) and every `LeaseSpec`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array, ListArray, RecordBatch, StringArray};
use bytes::Bytes;
use datafusion::sql::parser::Statement;
use fg_core::{Error, Hasher, Key, Result};
use fg_graph::{GraphIndex, Inputs, PlanError, Recorded, RecordedColumn, StaleStep, ViewFacts};
use fg_protocol::{
    ArgValue, Body, BodyBuilder, BodyIdx, CacheHead, GraphSpec, InputHead, JobPlan, LeaseRoute,
    LeaseSpec, LeasedRange, LeasedSet, NodeKind, NodeSpec, OutputHead, Params, Placement,
    Resources, RunRequest, SetRange, Shape, SliceSpec, SplitMode, StoreUse, TableSource, Target,
};
use fg_store::auth::registry::Access;
use fg_store::catalog::records::{Identity, JobRow, OpRow, RecipeRow, ViewRow, Writer, WriterCode};
use fg_store::tables::Head;
use fg_store::{TableKind, VersionKind};
use futures::TryStreamExt;
use lance::index::DatasetIndexExt;
use serde_json::Value;
use tokio::sync::watch;

use crate::host::ProjectHost;
use crate::streaming::StreamingPlan;

pub struct Planned {
    pub plan: JobPlan,
    pub work: Option<Uncovered>,
    pub hits: BTreeMap<String, u64>,
    // changed: `JobPlan` holds no graph (3.37); `lease_local` needs the (keep=-rewritten) graph.
    pub graph: Arc<GraphSpec>,
    // changed: `jobs.inputs` values (6.43) for `JobRecords::start` and `JobEntry.inputs`.
    pub inputs: BTreeMap<String, Value>,
    /// Validated stored views that can be restored instead of recomputed (`node_id -> version`).
    pub restorable_views: BTreeMap<String, u64>,
}

pub struct Uncovered {
    pub fragments: BTreeMap<String, Vec<u64>>,
    pub stages: Vec<String>,
}

/// Running calls (6.4): a later job with the same call key waits for the call's end, then plans again.
#[derive(Default)]
pub struct RunningCalls {
    calls: Mutex<HashMap<Key, watch::Sender<bool>>>,
}

impl RunningCalls {
    pub fn claim(&self, keys: &[Key]) -> Option<watch::Receiver<bool>> {
        let mut calls = self.calls.lock().unwrap();
        if let Some(tx) = keys.iter().find_map(|k| calls.get(k)) {
            return Some(tx.subscribe());
        }
        for k in keys {
            calls.insert(*k, watch::channel(false).0);
        }
        None
    }

    pub fn end(&self, keys: &[Key]) {
        let mut calls = self.calls.lock().unwrap();
        for tx in keys.iter().filter_map(|k| calls.remove(k)) {
            let _ = tx.send(true);
        }
    }
}

pub(crate) struct LeaseShape {
    pub generation: u64,
    pub sets: Vec<LeasedSet>,
    pub routes: Vec<LeaseRoute>,
    pub positions: BTreeMap<String, Vec<LeasedRange>>,
    pub placement: Vec<Placement>,
    pub rerun: bool,
    pub send_graph: bool,
    pub seal_key: [u8; 32],
}

pub(crate) struct LeaseShared {
    orphans: BTreeSet<String>,
    read: BTreeSet<String>,
    writes: BTreeSet<String>,
    heads: BTreeMap<String, Head>,
    caches: Vec<(String, CacheHead, Bytes)>,
    blobs_head: Option<(CacheHead, Bytes)>,
    credentials: Option<BTreeMap<String, String>>,
    store_credentials: BTreeMap<String, BTreeMap<String, String>>,
    values: BTreeMap<String, Key>,
    secret_names: BTreeSet<String>,
    bundle_bytes: Option<Vec<u8>>,
    entry_bytes: Option<Vec<u8>>,
}

// plan gap: no rule sizes a lease's `_pos` range; 2^32 per table leaves 256 leases per 2^40 block.
const LOCAL_POSITIONS: u64 = 1 << 32;
const ROWS_IN_LEASE: usize = 256 << 10;

impl ProjectHost {
    pub async fn plan(&self, req: RunRequest, body: Option<RecordBatch>) -> Result<Planned> {
        self.plan_as(&Access::Local, req, body).await
    }

    pub(crate) async fn plan_as(
        &self,
        access: &Access,
        req: RunRequest,
        body: Option<RecordBatch>,
    ) -> Result<Planned> {
        let mut pending_blobs = Vec::new();
        if let Some(h) = self.pending_bundles.lock().unwrap().remove(&req.bundle) {
            pending_blobs.push(h);
        }
        if let Some(batch) = body {
            let body = Body::from_batch(batch)?;
            for (hash, idx) in &req.blobs {
                if let Some(k) = Key::from_hex(hash)
                    && self.blobs.known(&[k]).await?.first() == Some(&true)
                {
                    continue;
                }
                self.put_blob_bytes(body.get(*idx)?.to_vec()).await?;
            }
            // Agreed wire contract: row 0 carries pickled call sites under `req.code.entry`
            // when not already listed in `req.blobs`. `build_lease` sends `entry` inline from
            // local cache, so persist it to `blobs.lance` in the background (awaited at job end).
            if !req.code.entry.is_empty()
                && !req.blobs.contains_key(&req.code.entry)
                && !req.blobs.values().any(|idx| *idx == BodyIdx(0))
                && let Ok(bytes) = body.get(BodyIdx(0))
            {
                let known = Key::from_hex(&req.code.entry)
                    .map(|k| async move {
                        self.blobs
                            .known(&[k])
                            .await
                            .map(|v| v.first() == Some(&true))
                    });
                let already = match known {
                    Some(fut) => fut.await?,
                    None => false,
                };
                if !already
                    && let Some(h) = self.put_blob_bytes_bg(bytes.to_vec()).await?
                {
                    pending_blobs.push(h);
                }
            }
        }
        let job = fg_core::new_job_id();
        let (mut planned, sp, real, call_keys) = loop {
            let (mut planned, sp, real) = self.plan_at(access, &req, None).await?;
            planned.plan.job_id = job.clone();
            let keys: Vec<Key> = sp.calls.values().map(|c| c.call_key).collect();
            match self.running_calls.claim(&keys) {
                None => break (planned, sp, real, keys),
                Some(mut ended) => drop(ended.wait_for(|e| *e).await),
            }
        };
        let new_defined = {
            let index = GraphIndex::new(&planned.graph)?;
            defined_recipes(&index, &planned.plan.listed)
        };
        let recorded = async {
            self.jobs.check_recipe_conflict(&new_defined)?;
            let restored = self.restore_views(&planned).await?;
            if !restored.is_empty() {
                let index = GraphIndex::new(&planned.graph)?;
                for (id, table, did_restore) in &restored {
                    planned.plan.listed.remove(id);
                    planned.plan.live_tables.remove(table);
                    if let Some(w) = &mut planned.work {
                        w.stages.retain(|s| s != id);
                        let needed = w.stages.iter().any(|s| {
                            index.table_of(s) == Some(table.as_str())
                                || index.reads(index.node(s)).iter().any(|(t, _)| *t == table)
                        });
                        if needed
                            && let Ok(head) = self.tables.head(table).await
                        {
                            planned.plan.fixed.insert(table.clone(), head.version);
                            if *did_restore || !w.fragments.contains_key(table) {
                                w.fragments.insert(table.clone(), fragment_ids(&head));
                            }
                        }
                    }
                }
            }
            if planned.work.as_ref().is_some_and(|w| w.stages.is_empty()) {
                planned.work = None;
            }
            self.record_plan(&req, &planned, &sp, &real).await
        };
        if let Err(e) = recorded.await {
            self.running_calls.end(&call_keys);
            return Err(e);
        }
        let index = GraphIndex::new(&planned.graph)?;
        let outputs = outputs(&index, &planned.plan);
        let col_writers = job_column_writers(&index, &planned.plan);
        let of_bases = job_of_bases(&index, &planned.plan, &outputs, planned.work.as_ref());
        if let Some(w) = &planned.work {
            let active: BTreeSet<&str> = w.stages.iter().map(String::as_str).collect();
            planned.plan.listed.retain(|id| active.contains(id.as_str()));
        }
        self.jobs.start(
            Arc::new(planned.plan.clone()),
            outputs,
            planned.inputs.clone(),
            call_keys,
            planned.hits.clone(),
            planned.work.is_none(),
        );
        self.jobs.set_defined_recipes(&job, new_defined);
        self.jobs.add_pending_blobs(&job, pending_blobs);
        if !sp.hit_loops.is_empty() {
            self.jobs.set_hit_loops(&job, sp.hit_loops.clone());
        }
        if planned.work.is_some() && !col_writers.is_empty() {
            self.publisher.set_job_column_writers(&job, col_writers);
        }
        if !of_bases.is_empty() {
            self.publisher.set_job_of_bases(&job, of_bases);
        }
        let job_codes: Vec<(String, String, String)> = sp
            .identities
            .iter()
            .map(|(t, c, _, code)| (t.clone(), c.clone(), code.to_hex()))
            .collect();
        if !job_codes.is_empty() || req.limit.is_some() {
            self.publisher
                .set_job_codes(&job, job_codes, req.limit.is_some());
        }
        Ok(planned)
    }

    // plan gap: `replan` gets no job id; the caller sets `planned.plan.job_id = entry.job`.
    pub(crate) async fn replan(
        &self,
        req: &RunRequest,
        inputs: &BTreeMap<String, Value>,
    ) -> Result<Planned> {
        Ok(self.plan_at(&Access::Local, req, Some(inputs)).await?.0)
    }

    // changed: also returns the keep= map (op → its own code key) for `record_plan`.
    async fn plan_at(
        &self,
        access: &Access,
        req: &RunRequest,
        inputs: Option<&BTreeMap<String, Value>>,
    ) -> Result<(Planned, StreamingPlan, BTreeMap<String, Key>)> {
        let mut req = req.clone();
        fg_store::sql::writers::resolve_writers(&self.catalog, &self.name, &mut req.graph).await?;
        let real = self.kept_keys(&mut req).await?;
        let graph = Arc::new(req.graph.clone());
        let index = GraphIndex::new(&graph)?.with_views(view_facts(&graph)?);
        let (listed, mut live_tables) = index.listed(&req.targets)?;
        if req.follow || req.limit.is_some() {
            live_tables.extend(index.editable_reads(&listed));
            live_tables.extend(self.reopened_editable_reads(&index, &listed).await?);
        }
        let mut tables: BTreeSet<String> = graph.tables.iter().map(|t| t.name.clone()).collect();
        tables.extend(
            listed
                .iter()
                .flat_map(|id| index.inputs(id))
                .map(|i| i.table),
        );
        tables.retain(|t| store_table(t));
        let heads = self.read_heads(&tables, inputs).await?;
        let version = |t: &str| heads.get(t).map_or(0, |h| h.version);
        // Unlisted inputs at the version committed now (rule 4).
        let mut fixed = BTreeMap::new();
        for i in listed.iter().flat_map(|id| index.inputs(id)) {
            let produced = index.producers(&i.table).iter().any(|p| listed.contains(p));
            if !produced && !live_tables.contains(&i.table) && !i.table.starts_with("fg.") {
                let v = if fg_store::sql::engine::project_table(&i.table).is_some() {
                    self.sibling_table_version(access, &i.table)
                        .await
                        .unwrap_or(0)
                } else {
                    version(&i.table)
                };
                fixed.insert(i.table.clone(), v);
            }
        }
        let mut external = BTreeMap::new();
        self.external_inputs(&index, &listed, access, &mut external)
            .await?;
        let mut keys_in = Inputs {
            limit: req.limit,
            listed: listed.clone(),
            live_tables: live_tables.clone(),
            ..Default::default()
        };
        keys_in.versions = fixed
            .iter()
            .chain(&external)
            .map(|(t, v)| (t.clone(), *v))
            .collect();
        keys_in
            .versions
            .extend(live_tables.iter().map(|t| (t.clone(), version(t))));
        for t in graph
            .tables
            .iter()
            .filter(|t| matches!(t.source, TableSource::Writers { .. }))
        {
            let names = self
                .catalog
                .sources(&self.name, &t.name)
                .await?
                .into_iter()
                .map(|s| s.name)
                .collect();
            keys_in.written_by.insert(t.name.clone(), names);
        }
        for op in &graph.ops {
            for (name, counter) in [
                (op.name.clone(), format!("tombstone:{}", op.name)),
                (
                    format!("refresh:{}", op.name),
                    format!("refresh:{}", op.name),
                ),
            ] {
                if let Some(v) = self.catalog.counter(&self.name, &counter).await? {
                    keys_in.tombstones.insert(name, v);
                }
            }
        }
        for t in fixed.keys().chain(
            live_tables
                .iter()
                .filter(|t| !index.producers(t).iter().any(|p| listed.contains(p))),
        ) {
            if fg_store::sql::engine::project_table(t).is_some() {
                continue;
            }
            let Some(&v) = keys_in.versions.get(t) else {
                continue;
            };
            let listed_cols: BTreeSet<String> = listed
                .iter()
                .filter_map(|id| index.column_of(id))
                .filter(|(ct, _)| ct == t)
                .map(|(_, c)| c.to_string())
                .collect();
            let (content_v, ids) = self.fixed_table_state(t, v, &listed_cols).await?;
            keys_in.versions.insert(t.clone(), content_v);
            if !ids.is_empty() {
                keys_in.recorded.insert(t.clone(), ids);
            }
        }
        let mut sp = crate::streaming::plan(&index, &keys_in, &listed, &live_tables)?;
        self.call_hits(&index, &mut sp).await?;
        let refreshed = |id: &str| {
            req.refresh.iter().any(|r| r == "*")
                || index
                    .op_of(id)
                    .is_some_and(|o| req.refresh.contains(&o.name))
        };
        for (id, c) in &mut sp.calls {
            if refreshed(id) {
                c.hits.clear();
                sp.hit_rows.remove(id);
            }
        }
        self.loop_hits(&index, &mut sp, req.follow, req.limit, &req.refresh)
            .await?;
        self.resume_points(&index, &listed, &mut sp.calls, &heads, &req.refresh)
            .await?;
        crate::streaming::drop_missing_hits(
            &index,
            &listed,
            &mut sp,
            &heads,
            req.follow,
            req.limit,
            &req.refresh,
        );
        let mut recipes = self.current_recipes().await?;
        recipes.extend(defined_recipes(&index, &listed));
        let mut job_inputs: BTreeMap<String, Value> = fixed
            .iter()
            .chain(&external)
            .map(|(t, v)| (t.clone(), Value::from(*v)))
            .collect();
        job_inputs.extend(
            live_tables
                .iter()
                .map(|t| (t.clone(), Value::from(version(t)))),
        );
        for id in &listed {
            let NodeKind::Call { op, args, .. } = &index.node(id).kind else {
                continue;
            };
            let mut val_nodes: Vec<String> = args
                .iter()
                .filter_map(|a| match &a.value {
                    ArgValue::Value { node } => Some(node.clone()),
                    _ => None,
                })
                .collect();
            if let Ok(o) = index.op(op) {
                val_nodes.extend(o.init_values.iter().map(|iv| iv.node.clone()));
            }
            for node in val_nodes {
                let node = node.as_str();
                let reuse = !listed.contains(node)
                    || (sp
                        .calls
                        .get(node)
                        .is_some_and(|c| c.by.is_none() && c.hits.contains(&0))
                        && !refreshed(node));
                if !reuse {
                    continue;
                }
                if let Ok(NodeSpec {
                    kind: NodeKind::Call { key_base, .. },
                    ..
                }) = index.try_node(node)
                    && let Some(c) = self.catalog.latest_call(&self.name, key_base).await?
                {
                    job_inputs.insert(
                        node.to_string(),
                        serde_json::json!({
                            "value": c.id,
                            "blob": c.result_blob,
                        }),
                    );
                }
            }
        }
        let mut stores: BTreeMap<String, StoreUse> = BTreeMap::new();
        let datasets = tables
            .iter()
            .cloned()
            .chain(graph.ops.iter().map(|o| format!("cache:{}", o.name)));
        for ds in datasets {
            if let Some(other) = self.tables.store_of(&ds)? {
                let entry = match stores.get_mut(&other.root) {
                    Some(e) => e,
                    None => {
                        let id = other.store_id().await?;
                        stores.entry(other.root.clone()).or_insert_with(|| StoreUse {
                            id,
                            datasets: BTreeSet::new(),
                        })
                    }
                };
                entry.datasets.insert(ds);
            }
        }
        let slices = self.evaluate_slices(access, &graph, &req.slices).await?;
        let view_keys: BTreeMap<String, Key> = listed
            .iter()
            .filter_map(|id| {
                let (NodeKind::View { store: true, .. }, Some(table)) =
                    (&index.node(id).kind, index.table_of(id))
                else {
                    return None;
                };
                let (.., key, _) = sp
                    .identities
                    .iter()
                    .find(|(t, c, ..)| t == table && c.is_empty())?;
                Some((id.clone(), *key))
            })
            .collect();
        let mut plan = JobPlan {
            job_id: fg_core::new_job_id(),
            listed,
            live_tables,
            fixed,
            recipes,
            refresh: req.refresh.iter().cloned().collect(),
            slices,
            limit: req.limit,
            follow: req.follow,
            calls: sp.calls.clone(),
            loops: sp.loops.clone(),
            bundle: req.bundle,
            code: Some(req.code.clone()),
            idle_ms: req.idle_ms,
            stores,
            declared: self.declared(&graph).await?,
            view_keys,
            incremental_views: BTreeSet::new(),
            replay_views: BTreeSet::new(),
        };
        self.check_upstream(&index, &plan, &heads).await?;
        let orphans = self.orphans(&index, &plan).await?;
        let mut restorable_views: BTreeMap<String, u64> = BTreeMap::new();
        if !plan.follow && plan.limit.is_none() {
            let drops = self.catalog.drops(&self.name).await?;
            for (id, key) in &plan.view_keys {
                if upstream_refreshed(&index, &plan, id) {
                    continue;
                }
                let Some(table) = index.table_of(id) else {
                    continue;
                };
                if let Some(v) = self
                    .restorable_view_version(&index, id, table, key, &drops, &heads)
                    .await?
                {
                    restorable_views.insert(id.clone(), v);
                }
            }
        }
        let restorable_ids: BTreeSet<String> = restorable_views.keys().cloned().collect();
        let (coverage_map, hits) = self.coverage_of(
            &index,
            &plan,
            &heads,
            &orphans,
            &sp.hit_loops,
            &sp.hit_loop_nodes,
            &sp.hit_rows,
        );
        plan.incremental_views = self
            .incremental_views(
                &index,
                &plan,
                &heads,
                &orphans,
                &restorable_ids,
                &coverage_map,
            )
            .await?;
        let explicit: BTreeSet<String> = req
            .targets
            .iter()
            .flat_map(|t| match t {
                Target::Table { table } => {
                    let mut nodes: Vec<String> = index.producers(table).to_vec();
                    if let Ok(spec) = index.table(table) {
                        nodes.extend(
                            spec.columns
                                .iter()
                                .filter(|c| !c.name.starts_with('~'))
                                .map(|c| c.node.clone()),
                        );
                    }
                    nodes
                }
                Target::Column { table, column } => index
                    .column_node(table, column)
                    .map(|n| vec![n.id.clone()])
                    .unwrap_or_default(),
                Target::Node { node } => vec![node.clone()],
            })
            .collect();
        // plan gap: the combined-writer choice has no field in `JobPlan`/`LeaseSpec`; the node picks it (5.25 rule 3).
        let (work, replay_views) = self.uncovered(
            &index,
            &plan,
            &heads,
            &orphans,
            &restorable_ids,
            &sp.hit_loop_nodes,
            &explicit,
            &coverage_map,
        );
        if let Some(w) = &work {
            for s in &w.stages {
                restorable_views.remove(s);
            }
        }
        plan.replay_views = replay_views;
        let hits = match &work {
            None => hits,
            Some(w) => self.skipped_hits(
                &index,
                &plan,
                &heads,
                &coverage_map,
                w,
                &sp.hit_loops,
                &sp.hit_loop_nodes,
                &sp.hit_rows,
            ),
        };
        Ok((
            Planned {
                plan,
                work,
                hits,
                graph,
                inputs: job_inputs,
                restorable_views,
            },
            sp,
            real,
        ))
    }

    pub(crate) async fn lease_spec(
        &self,
        plan: &JobPlan,
        shape: LeaseShape,
    ) -> Result<(LeaseSpec, Body)> {
        // plan gap: no graph is passed and `JobPlan` holds none; the one `record_plan` wrote is read back.
        let text = self
            .catalog
            .job_graph(&self.name, &plan.job_id)
            .await?
            .unwrap_or_default();
        let graph: GraphSpec = serde_json::from_str(&text)
            .map_err(|e| Error::Protocol(format!("graph of job {}: {e}", plan.job_id)))?;
        self.build_lease(plan, &graph, shape).await
    }

    pub async fn lease_local(
        &self,
        planned: &Planned,
        seal_key: &[u8; 32],
    ) -> Result<(LeaseSpec, Body)> {
        let plan = &planned.plan;
        let Some(generations) = &self.generations else {
            return Err(Error::Protocol(
                "lease_local: this host has no generation counter".into(),
            ));
        };
        let generation = generations.take(1).await?.start;
        let work_frags = planned
            .work
            .as_ref()
            .map(|w| w.fragments.clone())
            .unwrap_or_default();
        let active: Option<BTreeSet<&str>> = planned
            .work
            .as_ref()
            .map(|w| w.stages.iter().map(String::as_str).collect());
        let sets: Vec<LeasedSet> = fg_graph::stage_sets(&planned.graph, plan, &[])
            .into_iter()
            .filter_map(|(set, (mut stages, _))| {
                if let Some(a) = &active {
                    stages.retain(|s| a.contains(s.as_str()));
                }
                (!stages.is_empty()).then(|| LeasedSet {
                    set,
                    stages,
                    mode: SplitMode::Home,
                    fragments: work_frags.clone(),
                })
            })
            .collect();
        let top = self.partitions.saturating_sub(1);
        let ranges = sets
            .iter()
            .map(|s| SetRange {
                set: s.set.clone(),
                lo: 0,
                hi: top,
                after: None,
                row_mode: false,
            })
            .collect();
        let routes = vec![LeaseRoute {
            node: "local".into(),
            generation,
            address: String::new(),
            sets: ranges,
        }];
        let writes = outputs(&GraphIndex::new(&planned.graph)?, plan);
        let mut positions = BTreeMap::new();
        for t in &writes {
            let range = self.positions.take(LOCAL_POSITIONS).await?;
            positions.insert(
                t.clone(),
                vec![LeasedRange {
                    producer: format!("g{generation}"),
                    committed: range.start,
                    range,
                }],
            );
        }
        // plan gap: no producer id rule (one lease = producer `g<generation>`) and no test-mode placement step.
        let local = |w: fg_protocol::WorkerSpec| Placement {
            worker: w.name,
            node: "local".into(),
            host: String::new(),
            addr: None,
            count: w.count.max(1),
            unplaced: None,
            start: false,
            devices: Vec::new(),
        };
        let placement = fg_protocol::worker_specs(&planned.graph)
            .into_iter()
            .map(local)
            .collect();
        self.publisher
            .lease(&plan.job_id, generation, &writes, &positions);
        let shape = LeaseShape {
            generation,
            sets,
            routes,
            positions,
            placement,
            rerun: false,
            send_graph: true,
            seal_key: *seal_key,
        };
        self.build_lease(plan, &planned.graph, shape).await
    }

    pub(crate) async fn prepare_lease(
        &self,
        plan: &JobPlan,
        graph: &GraphSpec,
    ) -> Result<LeaseShared> {
        let index = GraphIndex::new(graph)?;
        let pinned: BTreeMap<String, Value> = plan
            .fixed
            .iter()
            .map(|(t, v)| (t.clone(), Value::from(*v)))
            .collect();
        let orphans = self.orphans(&index, plan).await?;
        let mut read: BTreeSet<String> = plan
            .listed
            .iter()
            .flat_map(|id| index.inputs(id))
            .map(|i| i.table)
            .collect();
        read.extend(orphans.iter().cloned());
        read.extend(
            expand_calls(&index, plan)
                .into_iter()
                .map(|(_, (_, children))| children),
        );
        read.extend(
            plan.incremental_views
                .iter()
                .filter_map(|id| index.table_of(id).map(str::to_string)),
        );
        read.retain(|t| store_table(t) && !index.producers(t).iter().any(|p| !index.stored(p)));
        let writes = outputs(&index, plan);
        let all_tables: BTreeSet<String> = read.union(&writes).cloned().collect();
        let heads_fut = self.read_heads(&all_tables, Some(&pinned));
        let caches_fut = futures::future::try_join_all(
            graph
                .ops
                .iter()
                .map(|op| async { Ok::<_, Error>((op.name.clone(), self.cache_head(&op.name).await?)) }),
        );
        let blobs_fut = async {
            if let Ok(head) = self.tables.head("blobs.lance").await {
                let mut unindexed = fragment_ids(&head);
                if let Ok(indices) = head.dataset.load_indices().await {
                    for b in indices
                        .iter()
                        .filter(|m| m.name == fg_store::tables::indexes::BLOB_HASH_INDEX)
                        .filter_map(|m| m.fragment_bitmap.as_ref())
                    {
                        unindexed.retain(|f| !b.contains(*f as u32));
                    }
                }
                Ok::<_, Error>(Some((
                    CacheHead {
                        version: head.version,
                        manifest_size: manifest_size(&head),
                        unindexed,
                        tail: Vec::new(),
                        manifest: None,
                    },
                    head.manifest.clone(),
                )))
            } else {
                Ok(None)
            }
        };
        let creds_fut = self.store_options();
        let (heads, fetched, blobs_head, credentials) =
            tokio::try_join!(heads_fut, caches_fut, blobs_fut, creds_fut)?;
        let mut store_credentials = BTreeMap::new();
        for uri in plan.stores.keys() {
            if let Some(opts) = self.store_options_for(uri).await? {
                store_credentials.insert(uri.clone(), opts);
            }
        }
        let caches: Vec<(String, CacheHead, Bytes)> = fetched
            .into_iter()
            .filter_map(|(name, c)| c.map(|(ch, m)| (name, ch, m)))
            .collect();
        let (mut secret_names, mut values) = (BTreeSet::new(), BTreeMap::new());
        for id in &plan.listed {
            let NodeKind::Call { op, args, .. } = &index.node(id).kind else {
                continue;
            };
            for a in args {
                if let ArgValue::Secret { name } = &a.value {
                    secret_names.insert(name.clone());
                }
            }
            let mut val_nodes: Vec<String> = args
                .iter()
                .filter_map(|a| match &a.value {
                    ArgValue::Value { node } => Some(node.clone()),
                    _ => None,
                })
                .collect();
            if let Ok(o) = index.op(op) {
                secret_names.extend(o.init_secrets.iter().cloned());
                val_nodes.extend(o.init_values.iter().map(|iv| iv.node.clone()));
            }
            for node in val_nodes {
                let node = node.as_str();
                let reuse = !plan.listed.contains(node)
                    || (plan
                        .calls
                        .get(node)
                        .is_some_and(|c| c.by.is_none() && c.hits.contains(&0))
                        && !index.op_of(node).is_some_and(|o| plan.refreshes(&o.name)));
                if reuse
                    && let Ok(NodeSpec {
                        kind: NodeKind::Call { key_base, .. },
                        ..
                    }) = index.try_node(node)
                    && let Some(c) = self.catalog.latest_call(&self.name, key_base).await?
                    && let Some(blob) = c.result_blob.as_deref().and_then(Key::from_hex)
                {
                    values.insert(node.to_string(), blob);
                    values.insert(key_base.to_hex(), blob);
                }
            }
        }
        let bundle_bytes = match self.blob_path(&plan.bundle.to_hex()).await {
            Ok(p) => std::fs::read(p).ok(),
            Err(_) => None,
        };
        let entry_bytes = match plan
            .code
            .as_ref()
            .map(|c| c.entry.as_str())
            .filter(|e| !e.is_empty())
        {
            Some(h) => match self.blob_path(h).await {
                Ok(p) => std::fs::read(p).ok(),
                Err(_) => None,
            },
            None => None,
        };
        Ok(LeaseShared {
            orphans,
            read,
            writes,
            heads,
            caches,
            blobs_head,
            credentials,
            store_credentials,
            values,
            secret_names,
            bundle_bytes,
            entry_bytes,
        })
    }

    async fn build_lease(
        &self,
        plan: &JobPlan,
        graph: &GraphSpec,
        shape: LeaseShape,
    ) -> Result<(LeaseSpec, Body)> {
        let shared = self.prepare_lease(plan, graph).await?;
        self.build_lease_with(plan, graph, shape, &shared).await
    }

    pub(crate) async fn build_lease_with(
        &self,
        plan: &JobPlan,
        graph: &GraphSpec,
        shape: LeaseShape,
        shared: &LeaseShared,
    ) -> Result<(LeaseSpec, Body)> {
        let index = GraphIndex::new(graph)?;
        let mut body = Body::builder();
        let replay_tables: BTreeSet<&str> = plan
            .replay_views
            .iter()
            .filter_map(|id| index.table_of(id))
            .collect();
        let mut inputs = BTreeMap::new();
        for t in &shared.read {
            let Some(head) = shared.heads.get(t) else {
                continue;
            };
            let reads_t = |s: &LeasedSet| {
                s.fragments.contains_key(t)
                    || s.stages
                        .iter()
                        .any(|st| index.inputs(st).iter().any(|i| i.table == *t))
            };
            let mut frags: Option<Vec<u64>> = None;
            if !replay_tables.contains(t.as_str()) {
                let mut filtered: Option<Vec<u64>> = Some(Vec::new());
                let mut any = false;
                for s in shape.sets.iter().filter(|s| reads_t(s)) {
                    any = true;
                    match &mut filtered {
                        Some(v) if s.fragments.contains_key(t) => {
                            v.extend(s.fragments.get(t).into_iter().flatten())
                        }
                        _ => filtered = None,
                    }
                }
                if any {
                    frags = filtered;
                }
            }
            let filtered = frags
                .as_ref()
                .is_some_and(|v| !v.is_empty() && v.len() < head.dataset.manifest().fragments.len());
            let mut ih = self.input_head(head, frags.as_deref(), &mut body)?;
            if !filtered {
                ih.rows = self.rows_in_lease(t).map(|rows| body.push(rows));
            }
            inputs.insert(t.clone(), ih);
        }
        let mut outputs_heads = BTreeMap::new();
        for t in &shared.writes {
            let (schema, schema_version) = match shared.heads.get(t) {
                Some(h) => (ipc_schema(&h.schema)?, h.schema_version),
                None => (Vec::new(), 0),
            };
            outputs_heads.insert(
                t.clone(),
                OutputHead {
                    schema: body.push(schema),
                    schema_version,
                },
            );
        }
        let mut caches = BTreeMap::new();
        for (name, c, manifest) in &shared.caches {
            let mut c = c.clone();
            if !self.test_mode && !manifest.is_empty() && manifest.len() <= 256 << 10 {
                c.manifest = Some(body.push(manifest.clone()));
            }
            caches.insert(name.clone(), c);
        }
        if let Some((c, manifest)) = &shared.blobs_head {
            let mut c = c.clone();
            if !self.test_mode && !manifest.is_empty() && manifest.len() <= 256 << 10 {
                c.manifest = Some(body.push(manifest.clone()));
            }
            caches.insert("blobs.lance".into(), c);
        }
        let secrets = crate::secrets::SecretStore::open(self.catalog.clone(), &self.name)?;
        let secrets = secrets
            .seal_for(&shared.secret_names, &shape.seal_key, &mut body)
            .await?;
        let bundle = match shape.send_graph {
            true => {
                let bytes = match &shared.bundle_bytes {
                    Some(b) => b.clone(),
                    None => std::fs::read(self.blob_path(&plan.bundle.to_hex()).await?)?,
                };
                Some(body.push(bytes))
            }
            false => None,
        };
        let entry = shared.entry_bytes.as_ref().map(|b| body.push(b.clone()));
        let credentials = shared.credentials.clone();
        let values = shared.values.clone();
        let mut blobs: Vec<Key> = values.values().copied().collect();
        if let Some(entry) = plan.code.as_ref().and_then(|c| Key::from_hex(&c.entry)) {
            blobs.push(entry);
        }
        blobs.sort_unstable();
        blobs.dedup();
        let mut lease_plan = plan.clone();
        for (node_id, cp) in &mut lease_plan.calls {
            if cp.resume.values().all(|yp| yp.fragment.is_some()) {
                continue;
            }
            let Some(table) = index.table_of(node_id) else {
                continue;
            };
            let head = match shared.heads.get(table) {
                Some(h) => h.clone(),
                None => match self.tables.head(table).await {
                    Ok(h) => h,
                    Err(_) => continue,
                },
            };
            let ids = fragment_ids(&head);
            let Ok(bounds) = fg_store::tables::read::pos_bounds(&head.dataset, &ids).await else {
                continue;
            };
            let mut frag_entries: HashMap<u64, BodyIdx> = HashMap::new();
            for yp in cp.resume.values_mut() {
                if yp.fragment.is_some() {
                    continue;
                }
                let target = vec![yp.pos as i64];
                let mut candidates: Vec<u64> = bounds
                    .iter()
                    .filter(|(_, lo, hi)| lo <= &target && &target <= hi)
                    .map(|(id, _, _)| *id)
                    .collect();
                if candidates.is_empty() {
                    candidates = bounds
                        .iter()
                        .filter(|(_, lo, hi)| {
                            lo.first().copied().unwrap_or(i64::MAX) <= yp.pos as i64
                                && yp.pos as i64 <= hi.first().copied().unwrap_or(i64::MIN)
                        })
                        .map(|(id, _, _)| *id)
                        .collect();
                }
                let fid = if candidates.len() <= 1 {
                    candidates.first().copied()
                } else {
                    find_yield_fragment(&head.dataset, &candidates, &yp.call, yp.pos).await
                };
                if let Some(fid) = fid {
                    let idx = match frag_entries.get(&fid) {
                        Some(&idx) => Some(idx),
                        None => fg_store::tables::open::fragment_entry(&head, fid).map(|entry| {
                            let idx = body.push(entry);
                            frag_entries.insert(fid, idx);
                            idx
                        }),
                    };
                    yp.fragment = idx;
                }
            }
        }
        let mut spec = LeaseSpec {
            project: self.name.clone(),
            store: self.store_uri().to_string(),
            job: plan.job_id.clone(),
            generation: shape.generation,
            plan: Box::new(lease_plan),
            graph_hash: graph_hash(graph, plan),
            graph: shape.send_graph.then(|| Box::new(graph.clone())),
            bundle,
            entry,
            sets: shape.sets,
            partitions: self.partitions,
            routes: shape.routes,
            inputs,
            outputs: outputs_heads,
            // plan gap: the filtered manifests in `inputs` name every file of the leased fragments; `files` empty.
            files: BTreeMap::new(),
            caches,
            coverage: self
                .coverage_of(
                    &index,
                    plan,
                    &shared.heads,
                    &shared.orphans,
                    &[],
                    &BTreeSet::new(),
                    &BTreeMap::new(),
                )
                .0,
            positions: shape.positions,
            rerun: shape.rerun,
            replace_children: replace_children(&index, plan, &shared.heads),
            placement: Vec::new(),
            credentials,
            store_credentials: shared.store_credentials.clone(),
            secrets,
            values,
            blobs,
            orphans: shared.orphans.clone(),
        };
        let mut placement = shape.placement;
        crate::placement::mark_start(&mut placement, plan, graph, &spec);
        spec.placement = placement;
        Ok((spec, body.finish()))
    }

    /// keep= (4.10): refusals in the spec's order, then each kept op and its calls run under the kept key.
    async fn kept_keys(&self, req: &mut RunRequest) -> Result<BTreeMap<String, Key>> {
        let kept: BTreeMap<(String, String), Key> = self
            .catalog
            .kept(&self.name)
            .await?
            .into_iter()
            .filter_map(|k| Some(((k.name, k.op_key), Key::from_hex(&k.keeps)?)))
            .collect();
        let mut keeps: BTreeMap<String, Key> = BTreeMap::new();
        if !req.keep.is_empty() {
            let index = GraphIndex::new(&req.graph)?;
            let (listed, _) = index.listed(&req.targets)?;
            for name in &req.keep {
                let op = name.clone();
                let calls: Vec<&NodeSpec> = req
                    .graph
                    .nodes
                    .iter()
                    .filter(|n| matches!(&n.kind, NodeKind::Call { op: o, .. } if o == name))
                    .collect();
                let refusal = if req.refresh.contains(name) {
                    PlanError::KeepAndRefresh { op }
                } else if !runs_op(&index, &listed, name) {
                    PlanError::KeepNotRun { op }
                } else if calls.iter().any(|n| fg_graph::ranks(&index, &n.id) > 1) {
                    PlanError::KeepGroup { op }
                } else if calls.iter().any(|n| {
                    !matches!(
                        &n.kind,
                        NodeKind::Call {
                            shape: Shape::Row,
                            ..
                        }
                    )
                }) {
                    PlanError::KeepNotPerRow { op }
                } else if let Some(k) = self
                    .stored_op_key(&index, name)
                    .await?
                    .filter(|k| index.op(name).map_or(true, |o| o.op_key != *k))
                {
                    keeps.insert(name.clone(), k);
                    continue;
                } else {
                    PlanError::KeepNoOtherCode { op }
                };
                return Err(refusal.into());
            }
        }
        let mut real = BTreeMap::new();
        for op in &mut req.graph.ops {
            let Some(to) = keeps
                .get(&op.name)
                .or_else(|| kept.get(&(op.name.clone(), op.op_key.to_hex())))
                .copied()
            else {
                continue;
            };
            if to == op.op_key {
                continue;
            }
            real.insert(op.name.clone(), op.op_key);
            op.op_key = to;
            for n in &mut req.graph.nodes {
                if let NodeKind::Call {
                    op: o,
                    key_rest,
                    key_base,
                    ..
                } = &mut n.kind
                    && *o == op.name
                {
                    let rest = key_rest.as_deref().ok_or_else(|| {
                        Error::Planning(format!(
                            "op {:?} keeps earlier cells, but this client sends no key_rest",
                            op.name
                        ))
                    })?;
                    *key_base = Key::call_base(&to, rest);
                }
            }
        }
        Ok(real)
    }

    async fn stored_op_key(&self, index: &GraphIndex<'_>, name: &str) -> Result<Option<Key>> {
        for t in &index.spec.tables {
            for c in t.columns.iter().filter(|c| c.stored) {
                if !matches!(&index.node(&c.node).kind, NodeKind::Call { op, .. } if op == name) {
                    continue;
                }
                let Some((job, _)) = self
                    .catalog
                    .latest_code(&self.name, &t.name, &c.name)
                    .await?
                else {
                    continue;
                };
                let Some(text) = self.catalog.job_graph(&self.name, &job).await? else {
                    continue;
                };
                let old: GraphSpec =
                    serde_json::from_str(&text).map_err(|e| Error::Protocol(e.to_string()))?;
                return Ok(old.ops.iter().find(|o| o.name == name).map(|o| o.op_key));
            }
        }
        Ok(None)
    }

    async fn check_upstream(
        &self,
        index: &GraphIndex<'_>,
        plan: &JobPlan,
        heads: &BTreeMap<String, Head>,
    ) -> Result<()> {
        for id in &plan.listed {
            let NodeKind::View { sql, params, .. } = &index.node(id).kind else {
                continue;
            };
            let Ok(mut stmt) = fg_store::sql::engine::parse(sql) else {
                continue;
            };
            if fg_store::sql::rewrite::bind_params(
                &mut stmt,
                &fg_protocol::Params::Named(params.clone()),
            )
            .is_err()
            {
                continue;
            }
            for (t, vref) in fg_store::sql::rewrite::rewrite_versions(&mut stmt)? {
                if fg_store::sql::external::parse_external(&t).is_some()
                    || fg_store::sql::engine::project_table(&t).is_some()
                {
                    continue;
                }
                match vref {
                    fg_protocol::VersionRef::Job(job) => {
                        fg_store::sql::refs::resolve_job_ref(
                            &self.catalog,
                            &self.name,
                            &job,
                            &t,
                            None,
                        )
                        .await?;
                    }
                    fg_protocol::VersionRef::Version(n) => {
                        let ok = self
                            .catalog
                            .versions(&self.name, Some(&t))
                            .await?
                            .iter()
                            .any(|r| r.version == n);
                        if !ok {
                            return Err(Error::VersionGone(format!("{t} at version {n}")));
                        }
                    }
                    _ => {}
                }
            }
        }
        let mut recorded = Recorded::default();
        let limited = self.catalog.limited(&self.name).await?;
        let tables: BTreeSet<&str> = index
            .spec
            .nodes
            .iter()
            .flat_map(|n| index.reads(n))
            .map(|(t, _)| t)
            .collect();
        for t in tables
            .into_iter()
            .filter(|t| !t.starts_with("fg.") && !plan.live_tables.contains(*t))
        {
            let writers = self.catalog.writers(&self.name, t).await?;
            if let Some(w) = writers.first() {
                let (job, code_key, same) =
                    stored_code(&writers).unwrap_or((w.job.clone(), Key::of(b"unrecorded"), true));
                let mixed_with = (!w.complete && !same)
                    .then(|| {
                        writers
                            .iter()
                            .skip(1)
                            .find(|o| {
                                matches!(
                                    &o.code,
                                    WriterCode::Recorded(c) if Key::from_hex(c) != Some(code_key)
                                )
                            })
                            .map(|o| o.job.clone())
                    })
                    .flatten();
                let rc = RecordedColumn {
                    code_key,
                    job,
                    limited: w.limited,
                    complete: w.complete && same,
                    mixed_with,
                };
                recorded.columns.insert((t.to_string(), String::new()), rc);
            }
            let Ok(spec) = index.table(t) else { continue };
            for c in spec.columns.iter().filter(|c| !c.name.starts_with('~')) {
                let writers = self.catalog.writers_of(&self.name, t, &c.name).await?;
                let Some(w) = writers.first() else {
                    continue;
                };
                let (job, code_key, same) =
                    stored_code(&writers).unwrap_or((w.job.clone(), Key::of(b"unrecorded"), true));
                let mixed_with = (!w.complete && !same)
                    .then(|| {
                        writers
                            .iter()
                            .skip(1)
                            .find(|o| {
                                matches!(
                                    &o.code,
                                    WriterCode::Recorded(c) if Key::from_hex(c) != Some(code_key)
                                )
                            })
                            .map(|o| o.job.clone())
                    })
                    .flatten();
                let rc = RecordedColumn {
                    code_key,
                    limited: w.limited || limited.contains(&job),
                    job,
                    complete: w.complete && same,
                    mixed_with,
                };
                recorded.columns.insert((t.to_string(), c.name.clone()), rc);
            }
        }
        for o in self.catalog.ops(&self.name).await? {
            if let Some(k) = Key::from_hex(&o.op_key) {
                recorded.ops_run.entry(o.name).or_default().insert(k);
            }
        }
        // plan gap: `Recorded.endless` has no catalog source, and `WorkerTooBig` is checked at lease (6.39).
        let schemas = heads
            .iter()
            .map(|(t, h)| (t.clone(), h.schema.clone()))
            .collect();
        let mut errors = fg_graph::check(index, plan, &recorded, &schemas, &Resources::default());
        let (mut uncomputed, readers) = {
            let cov = self.coverage.lock().unwrap();
            uncomputed_and_readers(index, plan, &recorded, heads, &cov)
        };
        let mut current_recipes: BTreeMap<(String, String), String> = BTreeMap::new();
        for r in self.catalog.recipes(&self.name).await? {
            let removed = r.removed();
            let key = (r.table_name, r.column);
            if removed {
                current_recipes.remove(&key);
            } else {
                current_recipes.insert(key, r.version);
            }
        }
        let mut undef_seen = BTreeSet::new();
        for n in &index.spec.nodes {
            let view_sql = match &n.kind {
                NodeKind::View { sql, sources, .. } if sources.is_empty() => Some(sql.as_str()),
                _ => None,
            };
            for (t, cols) in index.reads(n) {
                if t.starts_with("fg.") || plan.live_tables.contains(t) {
                    continue;
                }
                let mut col_names: Vec<String> = match cols {
                    Some(cs) => cs.into_iter().map(str::to_string).collect(),
                    None => current_recipes
                        .keys()
                        .filter(|(tbl, _)| tbl == t)
                        .map(|(_, c)| c.clone())
                        .collect(),
                };
                if let Some(sql) = view_sql {
                    for (tbl, c) in current_recipes.keys() {
                        if tbl == t
                            && fg_graph::sql_reads_column(sql, c)
                            && !col_names.contains(c)
                        {
                            col_names.push(c.clone());
                        }
                    }
                }
                for c in col_names {
                    if c.starts_with('~')
                        || index.column_node(t, &c).is_some()
                        || !undef_seen.insert((t.to_string(), c.clone()))
                    {
                        continue;
                    }
                    let Some(ver) = current_recipes.get(&(t.to_string(), c.clone())) else {
                        continue;
                    };
                    let Some(k) = Key::from_hex(ver) else {
                        continue;
                    };
                    let mut h = Hasher::new("fg-code");
                    h.raw(&k.0);
                    let want = h.finish();
                    let writers = self.catalog.writers_of(&self.name, t, &c).await?;
                    let Some(w) = writers.first() else {
                        continue;
                    };
                    let Some((job, code_key, same)) = stored_code(&writers) else {
                        continue;
                    };
                    let suffix = "; this script does not define it: list it to run its current definition, or define it here";
                    let what = if !w.complete
                        && !same
                        && let Some(older) = writers.iter().skip(1).find(|o| {
                            matches!(
                                &o.code,
                                WriterCode::Recorded(c) if Key::from_hex(c) != Some(code_key)
                            )
                        })
                    {
                        format!(
                            "job {job}, which did not complete, computed part of it with other code than job {}{suffix}",
                            older.job
                        )
                    } else if code_key != want {
                        format!(
                            "its current definition changed since job {job} computed it{suffix}"
                        )
                    } else {
                        continue;
                    };
                    uncomputed.push(StaleStep {
                        step: format!("{t}.{c}"),
                        what,
                        job: Some(job),
                        rows: None,
                    });
                }
            }
        }
        if !uncomputed.is_empty() {
            if let Some(PlanError::Stale { steps, .. }) = errors
                .iter_mut()
                .find(|e| matches!(e, PlanError::Stale { .. }))
            {
                for u in uncomputed {
                    if !steps.iter().any(|s| s.step == u.step) {
                        steps.push(u);
                    }
                }
            } else {
                errors.push(PlanError::Stale {
                    steps: uncomputed,
                    run: String::new(),
                });
            }
        }
        if errors.is_empty() {
            return Ok(());
        }
        for e in &mut errors {
            let PlanError::Stale { steps, run } = e else {
                continue;
            };
            for s in steps.iter_mut() {
                let node = match s.step.split_once('.') {
                    Some((t, c)) => index.column_node(t, c),
                    None => index
                        .producers(&s.step)
                        .first()
                        .and_then(|p| index.try_node(p).ok()),
                };
                if s.what == "has rows no job computed" && s.job.is_none() {
                    s.what = "no job has computed it".into();
                } else if let Some(n) = node {
                    match &n.kind {
                        NodeKind::Call { op, .. } => {
                            let prefix = format!("op {op:?} ");
                            if let Some(rest) = s.what.strip_prefix(&prefix) {
                                s.what = format!("op '{op}' {rest}");
                            }
                        }
                        NodeKind::View { .. } => {
                            let vname = index.table_of(&n.id).unwrap_or(&n.id);
                            let prefix = format!("view {vname:?} ");
                            if let Some(rest) = s.what.strip_prefix(&prefix) {
                                s.what = format!("view {rest}");
                            }
                        }
                        _ => {}
                    }
                }
                s.rows = node.map(|n| {
                    index
                        .reads(n)
                        .iter()
                        .filter_map(|(t, _)| heads.get(*t))
                        .map(|h| h.rows)
                        .sum()
                });
            }
            let mut fix: Vec<String> = steps.iter().map(|s| s.step.clone()).collect();
            let mut i = 0;
            while i < fix.len() {
                let key = fix[i].clone();
                if let Some(rs) = readers.get(&key) {
                    for r in rs {
                        if !fix.contains(r) {
                            fix.push(r.clone());
                        }
                    }
                }
                i += 1;
            }
            let tables: BTreeSet<String> =
                fix.iter().filter(|n| !n.contains('.')).cloned().collect();
            fix.retain(|n| n.split_once('.').is_none_or(|(t, _)| !tables.contains(t)));
            for s in plan.listed.iter().map(|id| step_name(index, id)) {
                if !fix.contains(&s) {
                    fix.push(s);
                }
            }
            *run = fix.join(", ");
        }
        Err(Error::Planning(
            errors
                .iter()
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
                .join("\n"),
        ))
    }

    async fn declared(&self, graph: &GraphSpec) -> Result<BTreeMap<String, String>> {
        let mut by_op: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (worker, op, code) in self.catalog.declared_code(&self.name).await? {
            if graph
                .workers
                .iter()
                .any(|w| w.name == worker && w.ops.contains(&op))
            {
                by_op.entry(op).or_default().insert(code);
            }
        }
        let mut out = BTreeMap::new();
        for (op, versions) in by_op {
            if versions.len() > 1 {
                let e = format!(
                    "op {op:?}: its workers declare different code versions {versions:?}; its key would depend on routing"
                );
                return Err(Error::Planning(e));
            }
            out.extend(versions.into_iter().map(|v| (op.clone(), v)));
        }
        Ok(out)
    }

    async fn reopened_editable_reads(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for (t, _) in listed.iter().flat_map(|id| index.reads(index.node(id))) {
            let existing = index
                .table(t)
                .is_ok_and(|s| matches!(s.source, TableSource::Existing));
            if existing
                && !out.contains(t)
                && self
                    .catalog
                    .table(&self.name, t)
                    .await?
                    .is_some_and(|r| r.kind == TableKind::Editable)
            {
                out.insert(t.to_string());
            }
        }
        Ok(out)
    }

    async fn external_inputs(
        &self,
        index: &GraphIndex<'_>,
        listed: &BTreeSet<String>,
        access: &Access,
        versions: &mut BTreeMap<String, u64>,
    ) -> Result<()> {
        for n in index.spec.nodes.iter().filter(|n| listed.contains(&n.id)) {
            let NodeKind::View { store, .. } = &n.kind else {
                continue;
            };
            for (table, pinned, _) in &index.view(&n.id).external {
                match pinned.as_deref().and_then(|p| p.parse::<u64>().ok()) {
                    Some(v) => drop(versions.insert(table.clone(), v)),
                    None if *store => {
                        let snapshot = fg_store::sql::external::current_snapshot(table, access, &[])
                            .await
                            .map_or("<snapshot>".into(), |s| s.to_string());
                        return Err(PlanError::ExternalUnversioned {
                            table: table.clone(),
                            snapshot,
                        }
                        .into());
                    }
                    None => {}
                }
            }
        }
        Ok(())
    }

    async fn read_heads(
        &self,
        tables: &BTreeSet<String>,
        inputs: Option<&BTreeMap<String, Value>>,
    ) -> Result<BTreeMap<String, Head>> {
        let fetched = futures::future::try_join_all(tables.iter().map(|t| async move {
            if self.test_mode
                && let Some(held) = self.tables.held(t)
                && let Ok(vs) = self.tables.versions(t).await
                && vs.iter().any(|v| v.version > held.version)
            {
                self.tables.forget_head(t);
            }
            if !self.test_mode
                && self.tables.held(t).is_none()
                && self.catalog.table(&self.name, t).await?.is_none()
            {
                return Ok::<_, Error>(None);
            }
            let Ok(mut head) = self.tables.head(t).await else {
                return Ok(None);
            };
            let pinned = inputs
                .and_then(|i| i.get(t))
                .and_then(|v| v.as_u64())
                .filter(|v| *v > 0 && *v != head.version);
            if let Some(v) = pinned {
                // plan gap: fg-store builds a `Head` only for the latest version; the pinned one keeps its `schema_version`.
                let size = self
                    .catalog
                    .versions(&self.name, Some(t))
                    .await?
                    .iter()
                    .rev()
                    .find(|r| r.version == v)
                    .map_or(0, |r| r.manifest_size);
                let ds = self.tables.at(t, v, size).await?;
                head.rows = ds
                    .manifest()
                    .fragments
                    .iter()
                    .map(|f| f.num_rows().unwrap_or(0) as u64)
                    .sum();
                head.schema = Arc::new(arrow_schema::Schema::from(ds.schema()));
                (head.version, head.manifest, head.dataset) = (v, Bytes::new(), ds);
            }
            Ok(Some((t.clone(), head)))
        }))
        .await?;
        Ok(fetched.into_iter().flatten().collect())
    }

    async fn incremental_views(
        &self,
        index: &GraphIndex<'_>,
        plan: &JobPlan,
        heads: &BTreeMap<String, Head>,
        orphans: &BTreeSet<String>,
        restorable_views: &BTreeSet<String>,
        coverage: &BTreeMap<String, Vec<u64>>,
    ) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        if plan.follow || plan.limit.is_some() || !orphans.is_empty() {
            return Ok(out);
        }
        for id in &plan.listed {
            if restorable_views.contains(id) {
                continue;
            }
            let (
                NodeKind::View {
                    sql,
                    params,
                    store: true,
                    ..
                },
                Some(name),
            ) = (&index.node(id).kind, index.table_of(id))
            else {
                continue;
            };
            if plan.refreshes(name) || upstream_refreshed(index, plan, id) {
                continue;
            }
            if !heads.get(name).is_some_and(|h| {
                h.version > 0 && fg_store::tables::refs::RefTarget::of(&h.dataset).is_none()
            }) {
                continue;
            }
            let ins = index.inputs(id);
            if ins.len() != 1 {
                continue;
            }
            let t = &ins[0].table;
            if t.starts_with("fg.") || fg_store::sql::external::parse_external(t).is_some() {
                continue;
            }
            let Some(in_head) = heads.get(t).filter(|h| h.version > 0) else {
                continue;
            };
            let prods = index.producers(t);
            if prods.is_empty()
                || !prods
                    .iter()
                    .all(|p| plan.listed.contains(p) && consumer(index, plan, p).is_some())
            {
                continue;
            }
            let Ok(spec) = index.table(t) else {
                continue;
            };
            let read_cols = index
                .reads(index.node(id))
                .into_iter()
                .find(|(rt, _)| *rt == t.as_str())
                .and_then(|(_, cs)| cs);
            let cols_covered = spec.columns.iter().all(|c| {
                if !plan.listed.contains(&c.node) {
                    return true;
                }
                if read_cols
                    .as_ref()
                    .is_some_and(|cs| !cs.contains(&c.name.as_str()))
                {
                    return true;
                }
                coverage
                    .get(&coverage_key(t, &c.name))
                    .is_some_and(|m| m.is_empty())
            });
            if !cols_covered {
                continue;
            }
            let Ok(mut stmt) = fg_store::sql::parse(sql) else {
                continue;
            };
            let bound_sql = if params.is_empty() {
                sql.clone()
            } else if fg_store::sql::rewrite::bind_params(&mut stmt, &Params::Named(params.clone()))
                .is_ok()
            {
                stmt.to_string()
            } else {
                continue;
            };
            if fg_store::sql::classify::reads_unversioned(&stmt) {
                continue;
            }
            let Ok(fg_store::sql::classify::ViewShape::RowLocal {
                arms,
                union: false,
                monotone: true,
            }) = fg_store::sql::classify::classify(&stmt)
            else {
                continue;
            };
            if arms.len() != 1
                || !arms[0].parents.is_empty()
                || !arms[0].lookups.is_empty()
                || arms[0].inputs.len() != 1
                || arms[0].inputs[0] != *t
            {
                continue;
            }
            let Some(call) = self.catalog.latest_view_call(&self.name, name).await? else {
                continue;
            };
            let Some(cur) = call
                .cursor
                .as_deref()
                .and_then(|c| serde_json::from_str::<Value>(c).ok())
            else {
                continue;
            };
            let my_sql_key = Hasher::new("fg-view")
                .field(bound_sql.as_bytes())
                .finish()
                .to_hex();
            if cur.get("sql_key").and_then(|v| v.as_str()) != Some(my_sql_key.as_str()) {
                continue;
            }
            let Some(prev_v) = cur
                .get("inputs")
                .and_then(|m| m.get(t))
                .and_then(|v| v.as_u64())
                .filter(|&v| v > 0 && v <= in_head.version)
            else {
                continue;
            };
            if prev_v < in_head.version {
                let versions = self.catalog.versions(&self.name, Some(t)).await?;
                let same_job = versions
                    .iter()
                    .filter(|vr| vr.version > prev_v && vr.version <= in_head.version)
                    .all(|vr| {
                        vr.jobs.contains(&call.job)
                            || matches!(
                                vr.kind,
                                VersionKind::Compact | VersionKind::Index | VersionKind::Records
                            )
                    });
                if !same_job {
                    continue;
                }
            }
            out.insert(id.clone());
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn uncovered(
        &self,
        index: &GraphIndex<'_>,
        plan: &JobPlan,
        heads: &BTreeMap<String, Head>,
        _orphans: &BTreeSet<String>,
        restorable_views: &BTreeSet<String>,
        hit_loop_nodes: &BTreeSet<String>,
        explicit: &BTreeSet<String>,
        coverage: &BTreeMap<String, Vec<u64>>,
    ) -> (Option<Uncovered>, BTreeSet<String>) {
        let is_skipped = |id: &str| -> bool {
            if hit_loop_nodes.contains(id) || restorable_views.contains(id) {
                return true;
            }
            if !plan.follow
                && plan.limit.is_none()
                && let Some(cp) = plan.calls.get(id)
                && cp.by.is_none()
                && cp.hits.contains(&0)
                && !index.op_of(id).is_some_and(|o| plan.refreshes(&o.name))
            {
                return true;
            }
            if !plan.follow
                && plan.limit.is_none()
                && let NodeKind::Of { table, .. } = &index.node(id).kind
            {
                let prods = index.producers(table);
                let all_hit = !prods.is_empty()
                    && prods.iter().all(|p| {
                        hit_loop_nodes.contains(p)
                            || (plan
                                .calls
                                .get(p)
                                .is_some_and(|cp| cp.by.is_none() && cp.hits.contains(&0))
                                && !index.op_of(p).is_some_and(|o| plan.refreshes(&o.name)))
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
        let mut stage_frags: BTreeMap<String, BTreeMap<String, BTreeSet<u64>>> = BTreeMap::new();
        let mut stage_set: BTreeSet<String> = BTreeSet::new();
        let mut replay_views: BTreeSet<String> = BTreeSet::new();
        for id in &plan.listed {
            if is_skipped(id) || plan.incremental_views.contains(id) {
                continue;
            }
            let mut frags: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
            match consumer(index, plan, id).filter(|_| !plan.follow && plan.limit.is_none()) {
                Some((table, column, _)) => match coverage.get(&coverage_key(table, column)) {
                    Some(missing) if missing.is_empty() => continue,
                    Some(missing) => frags
                        .entry(table.to_string())
                        .or_default()
                        .extend(missing),
                    None => index
                        .inputs(id)
                        .into_iter()
                        .filter_map(|i| Some((heads.get(&i.table)?, i.table)))
                        .for_each(|(h, t)| frags.entry(t).or_default().extend(fragment_ids(h))),
                },
                None => index
                    .inputs(id)
                    .into_iter()
                    .filter_map(|i| Some((heads.get(&i.table)?, i.table)))
                    .for_each(|(h, t)| frags.entry(t).or_default().extend(fragment_ids(h))),
            }
            stage_frags.insert(id.clone(), frags);
            stage_set.insert(id.clone());
        }
        // Fixed-point propagation:
        // 1. Downstream: a listed stage reading a table whose listed producer (or needed column
        //    writer) is running must also run so live rows/columns flow through it. A view in
        //    `restorable_views` is NOT kept skipped when one of its upstream stages runs.
        // 2. Upstream: a running stage that needs existing fragments of a live table needs that
        //    live table's listed producer (and its inputs' fragments) to replay them.
        loop {
            let mut changed = false;
            for id in &plan.listed {
                if stage_set.contains(id) || (is_skipped(id) && !restorable_views.contains(id)) {
                    continue;
                }
                let mut need = false;
                let mut extra: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
                for (t, cols) in index.reads(index.node(id)) {
                    if index
                        .producers(t)
                        .iter()
                        .any(|p| plan.listed.contains(p) && stage_set.contains(p))
                    {
                        need = true;
                    }
                    if let Ok(spec) = index.table(t) {
                        for c in &spec.columns {
                            if cols.as_ref().is_none_or(|cs| cs.contains(&c.name.as_str()))
                                && plan.listed.contains(&c.node)
                                && stage_set.contains(&c.node)
                            {
                                need = true;
                                if let Some(fs) =
                                    stage_frags.get(&c.node).and_then(|m| m.get(t))
                                {
                                    extra.entry(t.to_string()).or_default().extend(fs);
                                }
                            }
                        }
                    }
                }
                if need {
                    stage_frags.insert(id.clone(), extra);
                    stage_set.insert(id.clone());
                    changed = true;
                }
            }
            let active: Vec<String> = stage_set.iter().cloned().collect();
            for s in active {
                let needed_tables: Vec<String> = stage_frags
                    .get(&s)
                    .map(|m| {
                        m.iter()
                            .filter(|(t, fs)| {
                                !fs.is_empty()
                                    && (plan.live_tables.contains(*t)
                                        || index
                                            .producers(t)
                                            .iter()
                                            .any(|p| plan.listed.contains(p)))
                            })
                            .map(|(t, _)| t.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                for t in needed_tables {
                    for p in index.producers(&t) {
                        if !plan.listed.contains(p) || is_skipped(p) {
                            continue;
                        }
                        if stage_set.insert(p.clone()) {
                            changed = true;
                        }
                        if plan.incremental_views.contains(p) {
                            replay_views.insert(p.clone());
                            continue;
                        }
                        let pf = stage_frags.entry(p.clone()).or_default();
                        for i in index.inputs(p) {
                            if let Some(h) = heads.get(&i.table) {
                                let entry = pf.entry(i.table).or_default();
                                let before = entry.len();
                                entry.extend(fragment_ids(h));
                                if entry.len() != before {
                                    changed = true;
                                }
                            }
                        }
                    }
                }
            }
            if !changed {
                break;
            }
        }
        let mut stages: Vec<String> = plan
            .listed
            .iter()
            .filter(|id| stage_set.contains(*id))
            .cloned()
            .collect();
        // Drop unstored producers whose every reader is already covered/hit.
        loop {
            let needed: BTreeSet<&str> = stages
                .iter()
                .flat_map(|s| index.deps(index.node(s)))
                .collect();
            let before = stages.len();
            stages.retain(|s| index.stored(s) || explicit.contains(s) || needed.contains(s.as_str()));
            if stages.len() == before {
                break;
            }
        }
        let mut fragments: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        for s in &stages {
            if let Some(sf) = stage_frags.remove(s) {
                for (t, fs) in sf {
                    fragments.entry(t).or_default().extend(fs);
                }
            }
        }
        let fragments = fragments
            .into_iter()
            .map(|(t, f)| (t, f.into_iter().collect()))
            .collect();
        (
            (!stages.is_empty()).then_some(Uncovered { fragments, stages }),
            replay_views,
        )
    }

    // plan gap: no rule names the consumers: see `consumer`. Key: `coverage_key`. Returns (coverage, hits).
    #[allow(clippy::too_many_arguments)]
    fn coverage_of(
        &self,
        index: &GraphIndex<'_>,
        plan: &JobPlan,
        heads: &BTreeMap<String, Head>,
        orphans: &BTreeSet<String>,
        hit_loops: &[Key],
        hit_loop_nodes: &BTreeSet<String>,
        hit_rows: &BTreeMap<String, u64>,
    ) -> (BTreeMap<String, Vec<u64>>, BTreeMap<String, u64>) {
        let coverage = self.coverage.lock().unwrap();
        let (mut out_sets, mut hits) = (
            BTreeMap::<String, BTreeSet<u64>>::new(),
            BTreeMap::<String, u64>::new(),
        );
        if !hit_loops.is_empty() {
            *hits.entry("loop".into()).or_default() += hit_loops.len() as u64;
        }
        let mut consumers: Vec<(&str, &str, &str, &str)> = Vec::new();
        for id in &plan.listed {
            if hit_loop_nodes.contains(id) {
                continue;
            }
            if let Some(cp) = plan.calls.get(id)
                && cp.by.is_none()
                && cp.hits.contains(&0)
                && let Some(op) = index.op_of(id)
                && !plan.refreshes(&op.name)
            {
                *hits.entry(op.name.clone()).or_default() +=
                    hit_rows.get(id).copied().unwrap_or(1);
            }
            let (Some((table, name, base)), Some(op)) =
                (consumer(index, plan, id), index.op_of(id))
            else {
                continue;
            };
            if index.column_of(id).is_none() {
                let Some(out_table) = index.table_of(id) else {
                    continue;
                };
                if !heads.get(out_table).is_some_and(|h| h.version > 0)
                    || orphans.contains(out_table)
                {
                    continue;
                }
            }
            let Some(head) = heads.get(table) else {
                continue;
            };
            let frag_ids = fragment_ids(head);
            let missing: BTreeSet<u64> = coverage
                .uncovered(table, name, &base, head.version, &frag_ids)
                .into_iter()
                .collect();
            out_sets.insert(coverage_key(table, name), missing);
            consumers.push((id.as_str(), table, name, op.name.as_str()));
        }
        // If a listed column `(table, col)` has uncovered fragments (or is not a coverage consumer),
        // any consumer on `table` that reads `col` must also treat those fragments as uncovered.
        loop {
            let mut changed = false;
            for &(id, table, name, _) in &consumers {
                let Some(head) = heads.get(table) else {
                    continue;
                };
                let Ok(spec) = index.table(table) else {
                    continue;
                };
                let mut add = Vec::new();
                for (rt, cols) in index.reads(index.node(id)) {
                    if rt != table {
                        continue;
                    }
                    for c in &spec.columns {
                        if c.node == id || !plan.listed.contains(&c.node) {
                            continue;
                        }
                        if cols.as_ref().is_none_or(|cs| cs.contains(&c.name.as_str())) {
                            match out_sets.get(&coverage_key(table, &c.name)) {
                                Some(m) => add.extend(m.iter().copied()),
                                None => add.extend(fragment_ids(head)),
                            }
                        }
                    }
                }
                if !add.is_empty()
                    && let Some(entry) = out_sets.get_mut(&coverage_key(table, name))
                {
                    let before = entry.len();
                    entry.extend(add);
                    if entry.len() != before {
                        changed = true;
                    }
                }
            }
            if !changed {
                break;
            }
        }
        let mut out = BTreeMap::new();
        for (_, table, name, op_name) in consumers {
            let key = coverage_key(table, name);
            let Some(missing) = out_sets.remove(&key) else {
                continue;
            };
            if let Some(head) = heads.get(table) {
                let frags = head
                    .dataset
                    .manifest()
                    .fragments
                    .iter()
                    .filter(|f| !missing.contains(&f.id));
                *hits.entry(op_name.to_string()).or_default() +=
                    frags.map(|f| f.num_rows().unwrap_or(0) as u64).sum::<u64>();
            }
            out.insert(key, missing.into_iter().collect());
        }
        (out, hits)
    }

    #[allow(clippy::too_many_arguments)]
    fn skipped_hits(
        &self,
        index: &GraphIndex<'_>,
        plan: &JobPlan,
        heads: &BTreeMap<String, Head>,
        coverage: &BTreeMap<String, Vec<u64>>,
        work: &Uncovered,
        hit_loops: &[Key],
        hit_loop_nodes: &BTreeSet<String>,
        hit_rows: &BTreeMap<String, u64>,
    ) -> BTreeMap<String, u64> {
        let mut hits: BTreeMap<String, u64> = BTreeMap::new();
        if !hit_loops.is_empty() {
            *hits.entry("loop".into()).or_default() += hit_loops.len() as u64;
        }
        let running: BTreeSet<&str> = work.stages.iter().map(String::as_str).collect();
        let replay_tables: BTreeSet<&str> = plan
            .replay_views
            .iter()
            .filter_map(|id| index.table_of(id))
            .collect();
        for id in &plan.listed {
            if hit_loop_nodes.contains(id) {
                continue;
            }
            if !running.contains(id.as_str())
                && let Some(cp) = plan.calls.get(id)
                && cp.by.is_none()
                && cp.hits.contains(&0)
                && let Some(op) = index.op_of(id)
                && !plan.refreshes(&op.name)
            {
                *hits.entry(op.name.clone()).or_default() +=
                    hit_rows.get(id).copied().unwrap_or(1);
            }
            if plan.follow || plan.limit.is_some() {
                continue;
            }
            let (Some((table, name, _)), Some(op)) =
                (consumer(index, plan, id), index.op_of(id))
            else {
                continue;
            };
            if !coverage.contains_key(&coverage_key(table, name)) {
                continue;
            }
            let Some(head) = heads.get(table) else {
                continue;
            };
            let skipped: u64 = if !running.contains(id.as_str()) {
                head.dataset
                    .manifest()
                    .fragments
                    .iter()
                    .map(|f| f.num_rows().unwrap_or(0) as u64)
                    .sum()
            } else if !replay_tables.contains(table)
                && !index
                    .producers(table)
                    .iter()
                    .any(|p| running.contains(p.as_str()))
                && let Some(read_frags) = work.fragments.get(table)
                && !read_frags.is_empty()
            {
                let read: BTreeSet<u64> = read_frags.iter().copied().collect();
                head.dataset
                    .manifest()
                    .fragments
                    .iter()
                    .filter(|f| !read.contains(&f.id))
                    .map(|f| f.num_rows().unwrap_or(0) as u64)
                    .sum()
            } else {
                0
            };
            if skipped > 0 {
                *hits.entry(op.name.clone()).or_default() += skipped;
            }
        }
        hits
    }

    // changed: takes the graph index. plan gap (7.2): versions have no part kind; an `Edit` or `Drop` counts.
    async fn orphans(&self, index: &GraphIndex<'_>, plan: &JobPlan) -> Result<BTreeSet<String>> {
        let mut out = BTreeSet::new();
        for (_, (parent, children)) in expand_calls(index, plan) {
            let Some(job) = self
                .catalog
                .versions(&self.name, Some(&children))
                .await?
                .into_iter()
                .rev()
                .find(|v| v.kind == VersionKind::Job)
                .and_then(|v| v.jobs.last().cloned())
            else {
                continue;
            };
            let Some(row) = self.catalog.job(&self.name, &job).await? else {
                continue;
            };
            let inputs: Value = serde_json::from_str(&row.inputs).unwrap_or_default();
            // When the immediate parent is a `store=False` view (or other unstored producer),
            // never inspect stale historical versions under the view's own name (e.g. a prior
            // Drop from when it used to be `store=True`); check its stored ancestor tables instead.
            let stored_parents = stored_ancestors(index, &parent);
            let mut needs_orphan_scan = false;
            for src in stored_parents {
                let read = inputs.get(&src).and_then(|v| v.as_u64()).unwrap_or(0);
                let edited = self.catalog.versions(&self.name, Some(&src)).await?;
                let has_edit = edited.iter().any(|v| {
                    v.version > read && matches!(v.kind, VersionKind::Edit | VersionKind::Drop)
                });
                if !has_edit {
                    continue;
                }
                // A pure append adds new fragments without altering or deleting any existing
                // fragment of `src`; only actual deletes/updates/drops can orphan children.
                let pure_append = if read > 0
                    && !edited
                        .iter()
                        .any(|v| v.version > read && v.kind == VersionKind::Drop)
                    && let Ok(cur_head) = self.tables.head(&src).await
                {
                    let size = edited
                        .iter()
                        .rev()
                        .find(|v| v.version == read)
                        .map_or(0, |v| v.manifest_size);
                    if let Ok(old_ds) = self.tables.at(&src, read, size).await {
                        let cur_frags: BTreeMap<u64, Option<u64>> = cur_head
                            .dataset
                            .manifest()
                            .fragments
                            .iter()
                            .map(|f| (f.id, f.deletion_file.as_ref().map(|d| d.id)))
                            .collect();
                        old_ds.manifest().fragments.iter().all(|f| {
                            cur_frags.get(&f.id) == Some(&f.deletion_file.as_ref().map(|d| d.id))
                        })
                    } else {
                        false
                    }
                } else {
                    false
                };
                if !pure_append {
                    needs_orphan_scan = true;
                    break;
                }
            }
            if needs_orphan_scan {
                out.insert(children);
            }
        }
        Ok(out)
    }

    // changed: takes the request (job row fields), `Planned` (graph, inputs) and the keep= map.
    async fn record_plan(
        &self,
        req: &RunRequest,
        planned: &Planned,
        sp: &StreamingPlan,
        real: &BTreeMap<String, Key>,
    ) -> Result<()> {
        let (plan, graph) = (&planned.plan, &*planned.graph);
        let index = GraphIndex::new(graph)?;
        let (job, now) = (plan.job_id.clone(), fg_store::catalog::db::now_micros());
        let row = JobRow {
            id: job.clone(),
            name: req.name.clone(),
            status: "running".into(),
            submitted: now,
            started: None,
            finished: None,
            git_commit: req.git_commit.clone(),
            git_dirty_hash: req.git_dirty_hash.clone(),
            bundle: Some(req.bundle.to_hex()),
            client_host: Some(req.client_host.clone()),
            targets: json(&req.targets.iter().map(target_name).collect::<Vec<_>>()),
            pinned: false,
            inputs: json(&planned.inputs),
            outputs: "{}".into(),
            error: None,
        };
        let current = self.current_recipes().await?;
        let mut tx = self.catalog.begin().await?;
        tx.insert_job(&self.name, &row).await?;
        if req.limit.is_some() {
            tx.mark_limited(&self.name, &job).await?;
        }
        tx.set_job_graph(&self.name, &job, &json(graph)).await?;
        tx.set_job_code(&self.name, &job, &json(&req.code)).await?;
        for t in graph
            .tables
            .iter()
            .filter(|t| !matches!(t.source, TableSource::Existing))
        {
            let kind = match (
                &t.source,
                index
                    .producers(&t.name)
                    .first()
                    .map(|n| &index.node(n).kind),
            ) {
                (_, None) => TableKind::Editable,
                (TableSource::Writers { .. }, _) => TableKind::Output,
                (
                    _,
                    Some(NodeKind::View {
                        sql, params, store, ..
                    }),
                ) => {
                    let v = ViewRow {
                        name: t.name.clone(),
                        sql: sql.clone(),
                        params: json(params),
                        stored: *store,
                    };
                    tx.define_view(&self.name, &v).await?;
                    TableKind::View
                }
                (_, Some(NodeKind::Of { .. })) => TableKind::Of,
                (
                    _,
                    Some(NodeKind::Call {
                        shape: Shape::Actor,
                        ..
                    }),
                ) => TableKind::Actor,
                _ => TableKind::Output,
            };
            tx.ensure_table(&self.name, &t.name, kind).await?;
            if let Some(d) = &t.doc {
                tx.set_table_doc(&self.name, &t.name, d).await?;
            }
        }
        for (name, doc) in &req.docs {
            if let Some(d) = doc {
                tx.set_table_doc(&self.name, name, d).await?;
            }
        }
        for (col, version) in defined_recipes(&index, &plan.listed) {
            let Some((t, c)) = col
                .split_once('.')
                .filter(|_| current.get(&col) != Some(&version))
            else {
                continue;
            };
            let Some(op_key) = index
                .column_node(t, c)
                .and_then(|n| recipe_op_key(&index, n, real))
            else {
                continue;
            };
            let (table_name, column, op_key) = (t.to_string(), c.to_string(), op_key.to_hex());
            tx.define_recipe(
                &self.name,
                &RecipeRow {
                    table_name,
                    column,
                    op_key,
                    version,
                    job: Some(job.clone()),
                    defined: now,
                },
            )
            .await?;
        }
        for op in &graph.ops {
            let code = real.get(&op.name).copied().unwrap_or(op.op_key);
            if req.keep.contains(&op.name) && code != op.op_key {
                tx.keep_cells(&self.name, &op.name, &code.to_hex(), &op.op_key.to_hex())
                    .await?;
            }
            let mut args = Vec::new();
            for n in graph.nodes.iter().filter(|n| plan.listed.contains(&n.id)) {
                let NodeKind::Call { op: o, args: a, .. } = &n.kind else {
                    continue;
                };
                args.extend(
                    a.iter()
                        .filter(|_| *o == op.name)
                        .filter_map(|a| match &a.value {
                            ArgValue::Const { text, .. } => Some(format!("{}={text}", a.param)),
                            ArgValue::Secret { name } => {
                                Some(format!("{}=secret('{name}')", a.param))
                            }
                            _ => None,
                        }),
                );
            }
            let r = OpRow {
                name: op.name.clone(),
                op_key: crate::streaming::recorded_op_key(&index, &op.name, code).to_hex(),
                code_hash: op.code_hash.clone(),
                packages: json(&op.packages),
                reaches: json(&op.reaches),
                init: op.init.clone(),
                args: json(&args),
                defined_in_job: Some(job.clone()),
                doc: op.doc.clone(),
                keeps: None,
            };
            tx.record_op(&self.name, &r).await?;
        }
        let ids: Vec<Identity> = sp
            .identities
            .iter()
            .map(|(t, c, k, code)| Identity {
                table: t.clone(),
                part: c.clone(),
                key: k.to_hex(),
                code: code.to_hex(),
            })
            .collect();
        tx.record_identities(&self.name, &job, &ids).await?;
        tx.record_codes(
            &self.name,
            &job,
            &ids.into_iter()
                .map(|i| (i.table, i.part, i.code))
                .collect::<Vec<_>>(),
        )
        .await?;
        fg_store::sql::writers::record_writers(&mut tx, &self.name, graph, &job).await?;
        // plan gap: `txns` is private to host.rs; this unsynced txn commits before `plan` returns.
        tx.commit().await?;
        self.reload_definitions().await
    }

    fn input_head(
        &self,
        head: &Head,
        fragments: Option<&[u64]>,
        body: &mut BodyBuilder,
    ) -> Result<InputHead> {
        match self.test_mode {
            true => Ok(InputHead {
                version: head.version,
                manifest: None,
                manifest_size: manifest_size(head),
                index_section: None,
                rows: None,
            }),
            false => self.tables.input_head(head, fragments, None, body),
        }
    }

    // changed: async, no body, None without a cache. plan gap: no memory of tail keys; `tail` empty.
    async fn cache_head(&self, op: &str) -> Result<Option<(CacheHead, Bytes)>> {
        let name = format!("cache:{op}");
        if self.test_mode
            && let Some(held) = self.tables.held(&name)
            && let Ok(vs) = self.tables.versions(&name).await
            && vs.iter().any(|v| v.version > held.version)
        {
            self.tables.forget_head(&name);
        }
        let head = match self.tables.held(&name) {
            Some(h) => h,
            None => {
                if self.catalog.table(&self.name, &name).await?.is_none() {
                    return Ok(None);
                }
                let Ok(h) = self.tables.head(&name).await else {
                    return Ok(None);
                };
                h
            }
        };
        let indices = head
            .dataset
            .load_indices()
            .await
            .map_err(|e| Error::Storage(e.to_string()))?;
        let mut unindexed = fragment_ids(&head);
        for b in indices
            .iter()
            .filter(|m| m.name == fg_store::cache::store::CACHE_INDEX)
            .filter_map(|m| m.fragment_bitmap.as_ref())
        {
            unindexed.retain(|f| !b.contains(*f as u32));
        }
        Ok(Some((
            CacheHead {
                version: head.version,
                manifest_size: manifest_size(&head),
                unindexed,
                tail: Vec::new(),
                manifest: None,
            },
            head.manifest.clone(),
        )))
    }

    // changed: no fragments. plan gap: no edit rows are kept after commit; only `fg.calls` rows ride (6.35).
    fn rows_in_lease(&self, table: &str) -> Option<Bytes> {
        (table == "fg.calls")
            .then(|| self.publisher.pending_records())
            .flatten()
            .filter(|b| b.len() <= ROWS_IN_LEASE)
    }

    /// Returns the restorable version `v` of stored view `table` for `key` if a succeeded call
    /// of this same view recorded `v`, the table currently exists on disk, neither `table` nor
    /// any transitive upstream table was dropped since that call, `v` is still present in version
    /// history, and every direct stored input is still at the version recorded in `cursor.inputs`
    /// (allowing only non-row-changing maintenance or unread-column-only commits).
    async fn restorable_view_version(
        &self,
        index: &GraphIndex<'_>,
        id: &str,
        table: &str,
        key: &Key,
        drops: &BTreeMap<String, i64>,
        heads: &BTreeMap<String, Head>,
    ) -> Result<Option<u64>> {
        if !heads.contains_key(table) {
            return Ok(None);
        }
        let Some(call) = self
            .catalog
            .find_view_call(&self.name, table, key)
            .await?
            .filter(|c| c.status == "succeeded")
        else {
            return Ok(None);
        };
        let call_ts = call.finished.unwrap_or(call.started);
        for u in upstream_tables(index, id) {
            if drops.get(&u).is_some_and(|&d| d >= call_ts) {
                return Ok(None);
            }
        }
        let cursor: Value = call
            .cursor
            .as_deref()
            .and_then(|c| serde_json::from_str(c).ok())
            .unwrap_or_default();
        let Some(v) = cursor
            .get("version")
            .and_then(|v| v.as_u64())
            .filter(|&v| v > 0)
        else {
            return Ok(None);
        };
        let has_v = self
            .catalog
            .versions(&self.name, Some(table))
            .await?
            .iter()
            .any(|vr| vr.version == v);
        if !has_v {
            return Ok(None);
        }
        let recorded_inputs = cursor.get("inputs").and_then(|m| m.as_object());
        for (in_tbl, read_cols) in index.reads(index.node(id)) {
            if in_tbl.starts_with("fg.")
                || fg_store::sql::external::parse_external(in_tbl).is_some()
                || fg_store::sql::engine::project_table(in_tbl).is_some()
            {
                continue;
            }
            let rec_v = recorded_inputs
                .and_then(|m| m.get(in_tbl))
                .and_then(|x| x.as_u64());
            let cur_v = heads.get(in_tbl).map(|h| h.version).unwrap_or(0);
            if cur_v == 0 {
                if rec_v.is_some_and(|rv| rv > 0) {
                    return Ok(None);
                }
                continue;
            }
            let Some(rv) = rec_v.filter(|&rv| rv > 0) else {
                return Ok(None);
            };
            if cur_v < rv {
                return Ok(None);
            }
            if cur_v > rv {
                let versions = self.catalog.versions(&self.name, Some(in_tbl)).await?;
                let unchanged = versions
                    .iter()
                    .filter(|vr| vr.version > rv && vr.version <= cur_v)
                    .all(|vr| {
                        matches!(
                            vr.kind,
                            VersionKind::Compact
                                | VersionKind::Index
                                | VersionKind::Widen
                                | VersionKind::Move
                                | VersionKind::Records
                        ) || (vr.kind == VersionKind::Job
                            && !vr.columns.is_empty()
                            && read_cols.as_ref().is_some_and(|cs| {
                                vr.columns.iter().all(|c| !cs.contains(&c.as_str()))
                            }))
                    });
                if !unchanged {
                    return Ok(None);
                }
            }
        }
        Ok(Some(v))
    }

    /// 6.41: a listed stored view whose call key has a `Succeeded` call naming version v is restored to v.
    async fn restore_views(&self, planned: &Planned) -> Result<Vec<(String, String, bool)>> {
        if planned.plan.follow || planned.plan.limit.is_some() || planned.restorable_views.is_empty()
        {
            return Ok(Vec::new());
        }
        let index = GraphIndex::new(&planned.graph)?;
        let mut out = Vec::new();
        for (id, &v) in &planned.restorable_views {
            let Some(table) = index.table_of(id) else {
                continue;
            };
            let head = match self.tables.head(table).await {
                Ok(h) => h,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            let held_v = head.version;
            let already_at_v = held_v == v
                || (held_v > v
                    && self
                        .catalog
                        .versions(&self.name, Some(table))
                        .await?
                        .iter()
                        .filter(|vr| vr.version > v && vr.version <= held_v)
                        .all(|vr| !vr.columns.is_empty()));
            if !already_at_v {
                let mut batch = fg_store::CommitBatch::maintenance(
                    table,
                    fg_store::commit::Maintenance::Restore(v),
                );
                batch.jobs = vec![planned.plan.job_id.clone()];
                self.publisher.submit_batch(batch).await.map_err(|_| {
                    Error::Storage(format!(
                        "restoring {table} version {v}: the commit queue ended"
                    ))
                })??;
            }
            out.push((id.clone(), table.to_string(), !already_at_v));
        }
        Ok(out)
    }

    async fn current_recipes(&self) -> Result<BTreeMap<String, String>> {
        let drops = self.catalog.drops(&self.name).await?;
        let mut out = BTreeMap::new();
        for r in self.catalog.recipes(&self.name).await? {
            let key = format!("{}.{}", r.table_name, r.column);
            let dropped = drops.get(&r.table_name).is_some_and(|d| *d >= r.defined);
            match r.removed() || dropped {
                true => drop(out.remove(&key)),
                false => drop(out.insert(key, r.version)),
            }
        }
        Ok(out)
    }

    async fn fixed_table_state(
        &self,
        table: &str,
        v: u64,
        listed_cols: &BTreeSet<String>,
    ) -> Result<(u64, BTreeMap<String, Key>)> {
        let versions = self.catalog.versions(&self.name, Some(table)).await?;
        let mut ids: BTreeMap<String, Key> = BTreeMap::new();
        let mut seen_jobs: BTreeSet<String> = BTreeSet::new();
        let mut row_change_seen = false;
        for row in versions.iter().rev().filter(|r| r.version <= v) {
            let is_col_only = row.kind == VersionKind::Job && !row.columns.is_empty();
            if !is_col_only
                && !matches!(
                    row.kind,
                    VersionKind::Compact
                        | VersionKind::Index
                        | VersionKind::Widen
                        | VersionKind::Move
                        | VersionKind::Records
                )
            {
                if row_change_seen {
                    break;
                }
                row_change_seen = true;
            }
            if row.kind != VersionKind::Job {
                continue;
            }
            if let [job] = row.jobs.as_slice()
                && seen_jobs.insert(job.clone())
                && self
                    .catalog
                    .job(&self.name, job)
                    .await?
                    .map(|j| j.status)
                    .as_deref()
                    == Some("succeeded")
            {
                for i in self
                    .catalog
                    .identities(&self.name, Some(job))
                    .await?
                    .into_iter()
                    .filter(|i| i.table == table)
                {
                    if let Some(k) = Key::from_hex(&i.key) {
                        ids.entry(i.part).or_insert(k);
                    }
                }
            }
        }
        let content_v = versions
            .iter()
            .rev()
            .filter(|r| r.version <= v)
            .find(|r| match r.kind {
                VersionKind::Compact
                | VersionKind::Index
                | VersionKind::Widen
                | VersionKind::Move
                | VersionKind::Records => false,
                VersionKind::Job if !r.columns.is_empty() => {
                    !r.columns
                        .iter()
                        .all(|c| listed_cols.contains(c) || ids.contains_key(c))
                }
                _ => true,
            })
            .map_or(v, |r| r.version);
        Ok((content_v, ids))
    }

    async fn sibling_table_version(&self, access: &Access, name: &str) -> Option<u64> {
        let (proj_ref, tbl) = fg_store::sql::engine::project_table(name)?;
        let (org, proj) = match proj_ref.split_once('.') {
            Some((o, p)) => (o.to_string(), p.to_string()),
            None => (
                fg_store::auth::registry::org_of(&self.name).to_string(),
                proj_ref.to_string(),
            ),
        };
        let qual = format!("{org}.{proj}");
        if let Ok(vs) = self.catalog.versions(&qual, Some(tbl)).await
            && let Some(v) = vs.last().map(|r| r.version)
            && v > 0
        {
            return Some(v);
        }
        let batch = self.fleet_projects(access)?;
        let names = batch
            .column_by_name("name")?
            .as_any()
            .downcast_ref::<StringArray>()?;
        let orgs = batch
            .column_by_name("org")?
            .as_any()
            .downcast_ref::<StringArray>()?;
        let stores = batch
            .column_by_name("store")?
            .as_any()
            .downcast_ref::<StringArray>()?;
        let uri = (0..batch.num_rows())
            .find(|&i| {
                !names.is_null(i)
                    && !orgs.is_null(i)
                    && !stores.is_null(i)
                    && orgs.value(i) == org
                    && names.value(i) == proj
            })
            .map(|i| stores.value(i).to_string())?;
        let creds = self.credentials_for(&uri).await.ok().flatten();
        let store = fg_store::Store::open(&uri, creds.as_ref(), self.store.cache.clone())
            .await
            .ok()?;
        let tables = fg_store::Tables::new(Arc::new(store));
        tables.head(tbl).await.ok().map(|h| h.version)
    }

    async fn evaluate_slices(
        &self,
        access: &Access,
        graph: &GraphSpec,
        specs: &BTreeMap<String, SliceSpec>,
    ) -> Result<BTreeMap<String, Vec<String>>> {
        if specs.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut views = self.catalog.views(&self.name).await?;
        for n in &graph.nodes {
            if let NodeKind::View {
                sql, params, store, ..
            } = &n.kind
                && let Some(t) = graph
                    .tables
                    .iter()
                    .find(|t| matches!(&t.source, TableSource::Node { node } if node == &n.id))
            {
                let row = ViewRow {
                    name: t.name.clone(),
                    sql: sql.clone(),
                    params: json(params),
                    stored: *store,
                };
                if let Some(slot) = views.iter_mut().find(|v| v.name == row.name) {
                    *slot = row;
                } else {
                    views.push(row);
                }
            }
        }
        let mut ctx = fg_store::sql::engine::SqlContext::with_access(access.clone());
        ctx.views = views;
        let mut out = BTreeMap::new();
        for (op, spec) in specs {
            let params = match &spec.params {
                Value::Array(a) => Params::Positional(a.clone()),
                Value::Object(m) => Params::Named(
                    m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                ),
                _ => Params::Positional(Vec::new()),
            };
            let mut stream = self.sql.sql_with(&spec.sql, &params, &ctx).await?;
            let mut ids = Vec::new();
            while let Some(batch) = stream.try_next().await.map_err(Error::sql)? {
                let col = batch
                    .column_by_name("_id")
                    .ok_or_else(|| {
                        Error::Planning(format!(
                            "refresh slice for op {op:?} must select a string _id column"
                        ))
                    })?
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        Error::Planning(format!(
                            "refresh slice for op {op:?}: _id column must be string"
                        ))
                    })?;
                for i in 0..col.len() {
                    if !col.is_null(i) {
                        ids.push(col.value(i).to_string());
                    }
                }
            }
            out.insert(op.clone(), ids);
        }
        Ok(out)
    }
}

// changed: replaces `Stored`: (newest job, its code, all writers same code); None when any is unrecorded.
fn stored_code(writers: &[Writer]) -> Option<(String, Key, bool)> {
    let mut codes: Vec<(&str, Key)> = Vec::new();
    for w in writers {
        match &w.code {
            WriterCode::Recorded(c) => codes.push((&w.job, Key::from_hex(c)?)),
            WriterCode::NotComputed => {}
            WriterCode::Unrecorded => return None,
        }
    }
    let (job, code) = *codes.first()?;
    Some((job.to_string(), code, codes.iter().all(|(_, c)| *c == code)))
}

// changed: walks the AST's relations (5.47): `referenced_tables` leaves external names out.
fn external_reads(stmt: &Statement) -> Vec<(String, Option<u64>)> {
    use datafusion::sql::sqlparser::ast::{ObjectName, ObjectNamePart, visit_relations};
    let Statement::Statement(s) = stmt else {
        return Vec::new();
    };
    let mut out: Vec<(String, Option<u64>)> = Vec::new();
    let _ = visit_relations(&**s, |r: &ObjectName| {
        let part = |p: &ObjectNamePart| match p {
            ObjectNamePart::Identifier(i) => i.value.clone(),
            other => other.to_string(),
        };
        let name = r.0.iter().map(part).collect::<Vec<_>>().join(".");
        let read = match fg_store::sql::rewrite::split_versioned(&name) {
            Some((t, fg_protocol::VersionRef::Version(n))) => Some((t, Some(n))),
            Some(_) => None,
            None => Some((name, None)),
        };
        if let Some((t, v)) =
            read.filter(|(t, _)| fg_store::sql::external::parse_external(t).is_some())
            && !out.iter().any(|(o, _)| *o == t)
        {
            out.push((t, v));
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    out
}

fn view_facts(graph: &GraphSpec) -> Result<BTreeMap<String, ViewFacts>> {
    use datafusion::sql::sqlparser::ast;
    let mut out = BTreeMap::new();
    for n in &graph.nodes {
        let NodeKind::View { sql, params, .. } = &n.kind else {
            continue;
        };
        let mut stmt = match fg_store::sql::engine::parse(sql) {
            Ok(s) => s,
            Err(e) => {
                out.insert(
                    n.id.clone(),
                    ViewFacts {
                        sql_error: Some(e.to_string()),
                        ..Default::default()
                    },
                );
                continue;
            }
        };
        if !matches!(&stmt, Statement::Statement(s) if matches!(**s, ast::Statement::Query(_))) {
            out.insert(
                n.id.clone(),
                ViewFacts {
                    sql_error: Some(
                        "only SELECT queries are allowed: SQL over Fieldgraph is read-only".into(),
                    ),
                    ..Default::default()
                },
            );
            continue;
        }
        if let Err(e) = fg_store::sql::rewrite::bind_params(
            &mut stmt,
            &fg_protocol::Params::Named(params.clone()),
        ) {
            out.insert(
                n.id.clone(),
                ViewFacts {
                    sql_error: Some(e.to_string()),
                    ..Default::default()
                },
            );
            continue;
        }
        let shape = fg_store::sql::refs::ref_shape(&stmt);
        let (set_based, sql_error) = match fg_store::sql::classify::classify(&stmt) {
            Ok(fg_store::sql::classify::ViewShape::SetBased { reason }) => (Some(reason), None),
            Ok(_) => (None, None),
            Err(e) => (None, Some(e.to_string())),
        };
        let facts = ViewFacts {
            normalized: fg_store::sql::rewrite::normalized_sql(&stmt),
            passes_through: params.is_empty()
                && shape.is_some_and(|r| r.columns.is_none() && r.filter.is_none()),
            set_based,
            reads: fg_store::sql::rewrite::identifiers(&stmt),
            sql_error,
            external: external_reads(&stmt)
                .into_iter()
                .map(|(t, v)| (t, v.map(|v| v.to_string()), None))
                .collect(),
        };
        out.insert(n.id.clone(), facts);
    }
    Ok(out)
}

fn step_name(index: &GraphIndex<'_>, id: &str) -> String {
    match (index.column_of(id), index.table_of(id)) {
        (Some((t, c)), _) => format!("{t}.{c}"),
        (None, Some(t)) => t.to_string(),
        (None, None) => id.to_string(),
    }
}

fn uncomputed_and_readers(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
    recorded: &Recorded,
    heads: &BTreeMap<String, Head>,
    coverage: &fg_store::Coverage,
) -> (Vec<StaleStep>, BTreeMap<String, BTreeSet<String>>) {
    let in_loops: BTreeSet<String> = index.loops().into_iter().flatten().collect();
    let mut readers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut uncomputed = Vec::new();
    let mut seen = BTreeSet::new();
    let mut visited: BTreeSet<String> = plan.listed.iter().cloned().collect();
    let mut todo: Vec<String> = plan.listed.iter().cloned().collect();
    while let Some(id) = todo.pop() {
        let reader = (!plan.listed.contains(&id)).then(|| step_name(index, &id));
        for (table, columns) in index.reads(index.node(&id)) {
            if table.starts_with("fg.") || plan.live_tables.contains(table) {
                continue;
            }
            let writers = matches!(
                index.table(table).map(|s| &s.source),
                Ok(TableSource::Writers { .. })
            );
            let mut parts: Vec<(String, Option<String>)> = Vec::new();
            if !writers
                || !index
                    .producers(table)
                    .iter()
                    .any(|p| plan.listed.contains(p))
            {
                parts.push((String::new(), index.producers(table).first().cloned()));
            }
            for p in index.producers(table).iter().filter(|_| writers) {
                if !plan.listed.contains(p) && index.stored(p) && visited.insert(p.clone()) {
                    todo.push(p.clone());
                }
            }
            if let Ok(spec) = index.table(table) {
                let read = |c: &str| {
                    !c.starts_with('~') && columns.as_ref().is_none_or(|cs| cs.contains(&c))
                };
                parts.extend(
                    spec.columns
                        .iter()
                        .filter(|c| read(&c.name))
                        .map(|c| (c.name.clone(), Some(c.node.clone()))),
                );
            }
            for (part, n) in parts {
                if let Some(n) = &n {
                    if plan.listed.contains(n) || !index.stored(n) {
                        continue;
                    }
                    if visited.insert(n.clone()) {
                        todo.push(n.clone());
                    }
                }
                let step = if part.is_empty() {
                    table.to_string()
                } else {
                    format!("{table}.{part}")
                };
                if let Some(r) = &reader {
                    readers.entry(step.clone()).or_default().insert(r.clone());
                }
                if !seen.insert(step.clone()) {
                    continue;
                }
                if let Some(rec) = recorded
                    .columns
                    .get(&(table.to_string(), part.clone()))
                {
                    if !part.is_empty()
                        && columns.is_some()
                        && let Some(n) = &n
                        && !in_loops.contains(n)
                        && let Some(head) = heads.get(table)
                        && let Some((t, col, base)) = consumer(index, plan, n)
                        && !coverage
                            .uncovered(t, col, &base, head.version, &fragment_ids(head))
                            .is_empty()
                    {
                        uncomputed.push(StaleStep {
                            step,
                            what: "has rows no job computed".into(),
                            job: Some(rec.job.clone()),
                            rows: None,
                        });
                    }
                    continue;
                }
                let named = index.table(table).is_ok_and(|s| s.named);
                if let Some(n) = &n
                    && !in_loops.contains(n)
                    && ((part.is_empty() && named)
                        || (!part.is_empty()
                            && columns.is_some()
                            && heads.get(table).is_some_and(|h| h.rows > 0)))
                {
                    uncomputed.push(StaleStep {
                        step,
                        what: "no job has computed it".into(),
                        job: None,
                        rows: None,
                    });
                }
            }
        }
    }
    (uncomputed, readers)
}

fn target_name(t: &Target) -> String {
    match t {
        Target::Table { table } => table.clone(),
        Target::Column { table, column } => format!("{table}.{column}"),
        Target::Node { node } => node.clone(),
    }
}

fn defined_recipes(index: &GraphIndex<'_>, listed: &BTreeSet<String>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for t in &index.spec.tables {
        for c in t
            .columns
            .iter()
            .filter(|c| c.stored && listed.contains(&c.node))
        {
            if let NodeKind::Call { key_base, .. } = &index.node(&c.node).kind {
                out.insert(format!("{}.{}", t.name, c.name), key_base.to_hex());
            }
        }
    }
    out
}

fn runs_op(index: &GraphIndex<'_>, listed: &BTreeSet<String>, op: &str) -> bool {
    listed
        .iter()
        .any(|id| matches!(&index.node(id).kind, NodeKind::Call { op: o, .. } if o == op))
}

fn recipe_op_key(
    index: &GraphIndex<'_>,
    node: &NodeSpec,
    keys: &BTreeMap<String, Key>,
) -> Option<Key> {
    let NodeKind::Call { op, .. } = &node.kind else {
        return None;
    };
    let code = keys.get(op).copied().unwrap_or(index.op(op).ok()?.op_key);
    Some(crate::streaming::recorded_op_key(index, op, code))
}

/// The key of `LeaseSpec.coverage`: "<table>/<consumer>" (uncovered fragments per (table,
/// consumer)); a column's consumer is its column name. The node's
/// `execution::stage::coverage_key` is the same.
pub(crate) fn coverage_key(table: &str, consumer: &str) -> String {
    format!("{table}/{consumer}")
}

/// A coverage consumer: a listed stored 1→1 column or single-writer 1→N expand with plain
/// arguments, outside loops, not refreshed.
fn consumer<'a>(
    index: &GraphIndex<'a>,
    plan: &JobPlan,
    id: &str,
) -> Option<(&'a str, &'a str, Key)> {
    if let Some((table, column)) = index.column_of(id) {
        let NodeKind::Call {
            op,
            shape: Shape::Row,
            key_base,
            args,
            ..
        } = &index.node(id).kind
        else {
            return None;
        };
        let plain = args
            .iter()
            .all(|a| !matches!(a.value, ArgValue::Stream { .. } | ArgValue::Value { .. }));
        let o = index.op(op).ok()?;
        let simple = plain
            && o.options.store
            && o.init_values.is_empty()
            && !plan.refreshes(op)
            && !upstream_refreshed(index, plan, id)
            && plan.loop_of(id).is_none();
        return simple.then(|| (table, column, plan.coded(op, *key_base)));
    }
    let NodeKind::Call {
        op,
        shape: Shape::Expand,
        row_table: Some(parent),
        key_base,
        args,
        ..
    } = &index.node(id).kind
    else {
        return None;
    };
    let out_table = index.table_of(id)?;
    if index.producers(out_table).len() != 1 {
        return None;
    }
    let plain = args
        .iter()
        .all(|a| !matches!(a.value, ArgValue::Stream { .. } | ArgValue::Value { .. }));
    let o = index.op(op).ok()?;
    let simple = plain
        && o.options.store
        && o.init_values.is_empty()
        && !plan.refreshes(op)
        && !upstream_refreshed(index, plan, id)
        && plan.loop_of(id).is_none();
    simple.then(|| {
        (
            parent.as_str(),
            index.node(id).id.as_str(),
            plan.coded(op, *key_base),
        )
    })
}

fn upstream_refreshed(index: &GraphIndex<'_>, plan: &JobPlan, id: &str) -> bool {
    if plan.refresh.is_empty() && plan.slices.is_empty() {
        return false;
    }
    let mut visited = BTreeSet::new();
    let mut stack = vec![id.to_string()];
    while let Some(cur) = stack.pop() {
        let Ok(node) = index.try_node(&cur) else {
            continue;
        };
        for (table, cols) in index.reads(node) {
            for p in index.producers(table) {
                if plan.listed.contains(p) && visited.insert(p.clone()) {
                    if index.op_of(p).is_some_and(|o| plan.refreshes(&o.name)) {
                        return true;
                    }
                    stack.push(p.clone());
                }
            }
            if let Ok(spec) = index.table(table) {
                for c in &spec.columns {
                    if cols.as_ref().is_none_or(|cs| cs.contains(&c.name.as_str()))
                        && plan.listed.contains(&c.node)
                        && visited.insert(c.node.clone())
                    {
                        if index.op_of(&c.node).is_some_and(|o| plan.refreshes(&o.name)) {
                            return true;
                        }
                        stack.push(c.node.clone());
                    }
                }
            }
        }
    }
    false
}

/// Every table name read transitively upstream of `id`, plus `id`'s own output table.
fn upstream_tables(index: &GraphIndex<'_>, id: &str) -> BTreeSet<String> {
    let mut tables = BTreeSet::new();
    if let Some(t) = index.table_of(id) {
        tables.insert(t.to_string());
    }
    let mut visited = BTreeSet::new();
    let mut stack = vec![id.to_string()];
    while let Some(cur) = stack.pop() {
        let Ok(node) = index.try_node(&cur) else {
            continue;
        };
        for (table, cols) in index.reads(node) {
            tables.insert(table.to_string());
            for p in index.producers(table) {
                if visited.insert(p.clone()) {
                    stack.push(p.clone());
                }
            }
            if let Ok(spec) = index.table(table) {
                for c in &spec.columns {
                    if cols.as_ref().is_none_or(|cs| cs.contains(&c.name.as_str()))
                        && visited.insert(c.node.clone())
                    {
                        stack.push(c.node.clone());
                    }
                }
            }
        }
    }
    tables
}

fn expand_calls(index: &GraphIndex<'_>, plan: &JobPlan) -> Vec<(String, (String, String))> {
    let mut out = Vec::new();
    for id in &plan.listed {
        let NodeKind::Call {
            op,
            shape: Shape::Expand | Shape::ExpandStream,
            row_table: Some(parent),
            ..
        } = &index.node(id).kind
        else {
            continue;
        };
        if let Some(children) = index.table_of(id) {
            out.push((op.clone(), (parent.clone(), children.to_string())));
        }
    }
    out
}

/// Stored tables feeding `table`: `[table]` when stored, else walks upstream through any
/// unstored producers (`store=False` views / unnamed ops).
fn stored_ancestors(index: &GraphIndex<'_>, table: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    let mut stack = vec![table.to_string()];
    while let Some(t) = stack.pop() {
        if !seen.insert(t.clone()) {
            continue;
        }
        let prods = index.producers(&t);
        if prods.iter().any(|p| !index.stored(p)) {
            for p in prods {
                if !index.stored(p) {
                    for inp in index.inputs(p) {
                        stack.push(inp.table);
                    }
                }
            }
        } else {
            out.push(t);
        }
    }
    out
}

// changed: free fn over the index. plan gap (5.19): every parent fragment counts once children exist.
fn replace_children(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
    heads: &BTreeMap<String, Head>,
) -> BTreeMap<String, Vec<u64>> {
    let mut out = BTreeMap::new();
    for (op, (parent, children)) in expand_calls(index, plan) {
        if !heads.get(&children).is_some_and(|c| c.rows > 0) {
            continue;
        }
        let parent_live = index
            .producers(&parent)
            .iter()
            .any(|p| !index.stored(p) || plan.listed.contains(p));
        if !parent_live
            && let Some(p) = heads.get(&parent)
        {
            out.insert(op, fragment_ids(p));
        } else {
            // Unstored view or live-produced parent: batches have no static FragmentRef::Id,
            // so signal `ExpandOp` (`empty vec`) to emit `[P, P⁺)` deletes on recomputed parents.
            out.insert(op, Vec::new());
        }
    }
    out
}

pub(crate) fn outputs(index: &GraphIndex<'_>, plan: &JobPlan) -> BTreeSet<String> {
    let table = |id: &String| {
        index
            .table_of(id)
            .or_else(|| index.column_of(id).map(|(t, _)| t))
    };
    plan.listed
        .iter()
        .filter_map(table)
        .map(str::to_string)
        .collect()
}

pub(crate) fn job_column_writers(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
) -> Vec<(String, String, Option<Key>)> {
    plan.listed
        .iter()
        .filter_map(|id| {
            let (t, c) = index.column_of(id)?;
            let base = consumer(index, plan, id).map(|(_, _, b)| b);
            Some((t.to_string(), c.to_string(), base))
        })
        .collect()
}

pub(crate) fn job_of_bases(
    index: &GraphIndex<'_>,
    plan: &JobPlan,
    outputs: &BTreeSet<String>,
    work: Option<&Uncovered>,
) -> HashMap<String, String> {
    let Some(w) = work else {
        return HashMap::new();
    };
    let active: BTreeSet<&str> = w.stages.iter().map(String::as_str).collect();
    plan.listed
        .iter()
        .filter_map(|id| {
            let NodeKind::Of { table: base, .. } = &index.node(id).kind else {
                return None;
            };
            let of_table = index.table_of(id)?;
            if outputs.contains(base)
                && index
                    .producers(base)
                    .iter()
                    .any(|p| active.contains(p.as_str()))
            {
                Some((of_table.to_string(), base.clone()))
            } else {
                None
            }
        })
        .collect()
}

fn store_table(t: &str) -> bool {
    (!t.starts_with("fg.") || fg_graph::APPENDED_TABLES.contains(&t))
        && fg_store::sql::engine::project_table(t).is_none()
}

fn json<T: serde::Serialize + ?Sized>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_default()
}

fn fragment_ids(head: &Head) -> Vec<u64> {
    head.dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| f.id)
        .collect()
}

fn manifest_size(head: &Head) -> u64 {
    if head.manifest.is_empty() {
        head.dataset.manifest_location().size.unwrap_or(0)
    } else {
        head.manifest.len() as u64
    }
}

fn ipc_schema(schema: &arrow_schema::SchemaRef) -> Result<Vec<u8>> {
    let e = |e: arrow_schema::ArrowError| Error::Protocol(e.to_string());
    let mut w = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), schema).map_err(e)?;
    w.finish().map_err(e)?;
    w.into_inner().map_err(e)
}

fn graph_hash(graph: &GraphSpec, plan: &JobPlan) -> Key {
    let mut h = Hasher::new("fg-graph");
    h.field(json(graph).as_bytes())
        .field(json(&plan.code).as_bytes());
    h.finish()
}

/// Disambiguates overlapping `_pos` fragments when locating a committed yield row.
async fn find_yield_fragment(
    ds: &lance::Dataset,
    candidates: &[u64],
    call: &str,
    pos: u64,
) -> Option<u64> {
    if ds.schema().field("_pos").is_none() || ds.schema().field("_call").is_none() {
        return candidates.first().copied();
    }
    let want = pos as i64;
    for &fid in candidates {
        let Some(frag) = ds.get_fragment(fid as usize) else {
            continue;
        };
        let mut s = ds.scan();
        s.with_fragments(vec![frag.metadata().clone()]);
        if s.project(&["_pos", "_call"]).is_err() {
            continue;
        }
        let Ok(mut stream) = s.try_into_stream().await else {
            continue;
        };
        while let Ok(Some(b)) = stream.try_next().await {
            let (Some(pos_col), Some(call_col)) = (
                b.column(0).as_any().downcast_ref::<ListArray>(),
                b.column(1).as_any().downcast_ref::<StringArray>(),
            ) else {
                continue;
            };
            for i in 0..b.num_rows() {
                if pos_col.is_null(i) || call_col.is_null(i) || call_col.value(i) != call {
                    continue;
                }
                let vals = pos_col.value(i);
                if vals
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .and_then(|a| a.values().first().copied())
                    == Some(want)
                {
                    return Some(fid);
                }
            }
        }
    }
    candidates.first().copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_running_call_key_makes_a_later_claim_wait_until_it_ends() {
        let rc = RunningCalls::default();
        let (a, b) = (Key::of(b"a"), Key::of(b"b"));
        assert!(rc.claim(&[a]).is_none());
        let rx = rc.claim(&[b, a]).expect("a is running");
        assert!(!*rx.borrow());
        rc.end(&[a]);
        assert!(*rx.borrow());
        assert!(
            rc.claim(&[b, a]).is_none(),
            "b was not claimed by the refused claim"
        );
    }

    #[test]
    fn target_names_follow_the_run_syntax() {
        assert_eq!(
            target_name(&Target::Column {
                table: "t".into(),
                column: "c".into()
            }),
            "t.c"
        );
        assert_eq!(target_name(&Target::Table { table: "t".into() }), "t");
    }

    #[test]
    fn stored_code_tells_one_code_from_mixed_and_unrecorded() {
        let w = |job: &str, code: WriterCode| Writer {
            job: job.into(),
            complete: true,
            code,
            limited: false,
        };
        let (k, other) = (Key::of(b"k").to_hex(), Key::of(b"o").to_hex());
        let same = [
            w("j2", WriterCode::Recorded(k.clone())),
            w("j1", WriterCode::Recorded(k.clone())),
        ];
        assert!(matches!(stored_code(&same), Some((job, _, true)) if job == "j2"));
        let mixed = [
            w("j2", WriterCode::Recorded(k)),
            w("j1", WriterCode::Recorded(other)),
        ];
        assert!(matches!(stored_code(&mixed), Some((_, _, false))));
        assert!(stored_code(&[w("j", WriterCode::Unrecorded)]).is_none());
    }

    #[test]
    fn external_reads_list_pinned_and_unpinned_external_tables() {
        let sql = "SELECT * FROM iceberg.db.events FOR VERSION AS OF 7 JOIN docs ON true JOIN parquet.\"/d\" ON true";
        let reads = external_reads(&fg_store::sql::engine::parse(sql).unwrap());
        assert!(reads.contains(&("iceberg.db.events".to_string(), Some(7))));
        assert!(
            reads
                .iter()
                .any(|(t, v)| t.starts_with("parquet.") && v.is_none())
        );
        assert!(!reads.iter().any(|(t, _)| t == "docs"));
    }
}
