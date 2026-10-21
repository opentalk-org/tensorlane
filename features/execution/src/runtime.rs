//! The node runtime: turns a `JobPlan` into stages connected by edges and runs them
//! (design §7, "read → probe cache → queue misses → Batch → Result → commit").

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use fg_core::{Config, Error, Result};
use fg_graph::{GraphIndex, InputKind};
use fg_protocol::{ControlPlane, JobPlan, NodeKind, Shape, TableSource};
use fg_sql::SqlEngine;
use fg_system::SystemWriter;
use fg_tables::Tables;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::commit::CommitSink;
use crate::edge::{EdgeKind, Receiver, Sender, edge};
use crate::stages::{expand, of, source, table, view};
use crate::worker::{RowsResponse, WorkerPool};
use fg_batching::Batcher;

/// Everything a stage of one job shares.
pub struct Ctx {
    pub job_id: String,
    pub plan: JobPlan,
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub control: Arc<dyn ControlPlane>,
    pub system: Arc<SystemWriter>,
    pub workers: Arc<dyn WorkerPool>,
    pub config: Config,
    sinks: Mutex<HashMap<String, Arc<CommitSink>>>,
    batchers: Mutex<HashMap<String, Batcher<RowsResponse>>>,
    done: Mutex<HashMap<String, watch::Receiver<bool>>>,
}

impl Ctx {
    /// The commit sink of a table (`cache:<op>` for an op's cache), created on first use.
    pub fn sink(self: &Arc<Self>, table: &str) -> Arc<CommitSink> {
        self.sinks
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_insert_with(|| Arc::new(CommitSink::spawn(table.to_string(), self.clone())))
            .clone()
    }

    /// The dynamic batching queue named `key`, created on first use.
    pub(crate) fn batcher(
        &self,
        key: &str,
        make: impl FnOnce() -> Batcher<RowsResponse>,
    ) -> Batcher<RowsResponse> {
        self.batchers
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_insert_with(make)
            .clone()
    }

    pub fn has_sink(&self, table: &str) -> bool {
        self.sinks.lock().unwrap().contains_key(table)
    }

    /// Wait until a table this job writes is complete and committed.
    pub async fn wait_done(&self, table: &str) -> Result<()> {
        let rx = self.done.lock().unwrap().get(table).cloned();
        if let Some(mut rx) = rx {
            rx.wait_for(|d| *d)
                .await
                .map_err(|_| Error::Planning(format!("{table} never completed")))?;
        }
        Ok(())
    }

    pub fn check_cancelled(&self) -> Result<()> {
        if self.control.is_cancelled(&self.job_id) {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    /// The recipe version this job pinned for a column.
    pub fn recipe(&self, table: &str, column: &str) -> Option<&str> {
        self.plan.recipe(table, column)
    }

    pub fn refresh(&self, op: &str) -> bool {
        self.plan.refresh.contains(op)
    }
}

/// One machine's runtime. Holds no per-job state between jobs.
pub struct NodeRuntime {
    pub tables: Arc<Tables>,
    pub sql: Arc<SqlEngine>,
    pub workers: Arc<dyn WorkerPool>,
    pub config: Config,
}

impl NodeRuntime {
    /// Run a job to its end. Errors from any stage cancel the others.
    pub async fn run(&self, plan: JobPlan, control: Arc<dyn ControlPlane>) -> Result<()> {
        let index = GraphIndex::new(&plan.graph)?;
        let wiring = Wiring::new(&index, &plan)?;
        let ctx = Arc::new(Ctx {
            job_id: plan.job_id.clone(),
            plan: plan.clone(),
            tables: self.tables.clone(),
            sql: self.sql.clone(),
            control,
            system: Arc::new(SystemWriter::new(self.tables.clone())),
            workers: self.workers.clone(),
            config: self.config.clone(),
            sinks: Mutex::default(),
            batchers: Mutex::default(),
            done: Mutex::default(),
        });

        // Edges: every consumer of a table stage gets its own; producers feed their table.
        let mut table_out: BTreeMap<String, Vec<Sender>> = BTreeMap::new();
        let mut consumer_in: HashMap<String, Receiver> = HashMap::new();
        for (t, consumers) in &wiring.consumers {
            for c in consumers {
                let kind = if wiring.stored(&index, c) {
                    EdgeKind::Stored
                } else {
                    EdgeKind::Bounded
                };
                let (tx, rx) = edge(kind, self.config.edge_batches);
                table_out.entry(t.clone()).or_default().push(tx);
                consumer_in.insert(format!("{c}<{t}"), rx);
            }
        }
        let mut table_in: HashMap<String, Receiver> = HashMap::new();
        let mut producer_out: HashMap<String, Sender> = HashMap::new();
        for t in &wiring.tables {
            if let Some(p) = wiring.listed_producer.get(t) {
                let (tx, rx) = edge(EdgeKind::Stored, self.config.edge_batches);
                producer_out.insert(p.clone(), tx);
                table_in.insert(t.clone(), rx);
            }
        }
        let mut done_tx = HashMap::new();
        for t in &wiring.tables {
            let (tx, rx) = watch::channel(false);
            ctx.done.lock().unwrap().insert(t.clone(), rx);
            done_tx.insert(t.clone(), tx);
        }

        let mut set: JoinSet<Result<()>> = JoinSet::new();
        for t in &wiring.tables {
            let stage = table::TableStage::new(
                &ctx,
                &index,
                t,
                wiring.columns.get(t).cloned().unwrap_or_default(),
            )?;
            let input = table_in.remove(t);
            let outs = table_out.remove(t).unwrap_or_default();
            let done = done_tx.remove(t).unwrap();
            let ctx2 = ctx.clone();
            set.spawn(async move {
                let r = stage.run(ctx2, input, outs).await;
                let _ = done.send(r.is_ok());
                r
            });
        }
        for id in &plan.listed {
            let node = index.node(id)?;
            let out = producer_out.remove(id);
            match &node.kind {
                NodeKind::Call {
                    shape: Shape::Expand,
                    row_table: Some(parent),
                    ..
                } => {
                    let input = consumer_in
                        .remove(&format!("{id}<{parent}"))
                        .ok_or_else(|| Error::Planning(format!("{id} has no input")))?;
                    let stage = expand::ExpandStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(async move { stage.run(ctx2, input, out).await });
                }
                NodeKind::Call {
                    shape: Shape::Source,
                    ..
                } => {
                    let stage = source::SourceStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(async move { stage.run(ctx2, out).await });
                }
                NodeKind::Call {
                    shape: Shape::Row, ..
                } => {}
                NodeKind::Call { shape, .. } => {
                    return Err(Error::Planning(format!(
                        "node {id}: {shape:?} calls (streaming, N→1, row+stream) are not implemented yet"
                    )));
                }
                NodeKind::Of { table: base, .. } => {
                    let input = consumer_in
                        .remove(&format!("{id}<{base}"))
                        .ok_or_else(|| Error::Planning(format!("{id} has no input")))?;
                    let stage = of::OfStage::new(&ctx, &index, node)?;
                    let ctx2 = ctx.clone();
                    set.spawn(async move { stage.run(ctx2, input, out).await });
                }
                NodeKind::View { .. } => {
                    let stage = view::ViewStage::new(&ctx, &index, node)?;
                    let mut edges = Vec::new();
                    for t in view::streams(&index, &plan, node)? {
                        let rx = consumer_in
                            .remove(&format!("{id}<{t}"))
                            .ok_or_else(|| Error::Planning(format!("{id} has no input {t}")))?;
                        edges.push((t, rx));
                    }
                    let ctx2 = ctx.clone();
                    set.spawn(async move { stage.run(ctx2, edges, out).await });
                }
                NodeKind::Graph { .. } => {}
            }
        }
        drop(consumer_in);
        drop(producer_out);

        let mut first_err: Option<Error> = None;
        while let Some(r) = set.join_next().await {
            let r = r
                .map_err(|e| Error::Worker(format!("stage panicked: {e}")))
                .and_then(|r| r);
            if let Err(e) = r
                && first_err.is_none()
            {
                first_err = Some(e);
                set.abort_all();
            }
        }
        // Batching queues hold the context through their dispatch: dropping them ends them.
        ctx.batchers.lock().unwrap().clear();
        let sinks: Vec<(String, Arc<CommitSink>)> = ctx.sinks.lock().unwrap().drain().collect();
        for (name, sink) in sinks {
            let r = match Arc::try_unwrap(sink) {
                Ok(s) => s.close().await.map(|_| ()),
                Err(s) => s.flush().await,
            };
            if let Err(e) = r {
                first_err.get_or_insert(e);
            }
            if let Some(op) = name.strip_prefix("cache:")
                && let Err(e) = fg_cache::OpCache::new(self.tables.clone(), op)
                    .optimize()
                    .await
            {
                tracing::warn!("cache index for {op}: {e}");
            }
        }
        if let Err(e) = ctx.system.flush().await {
            first_err.get_or_insert(e);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// Which stages a job has and how they connect.
struct Wiring {
    /// Tables with a table stage.
    tables: BTreeSet<String>,
    /// Listed per-row column nodes per table.
    columns: BTreeMap<String, Vec<String>>,
    /// Table → listed node producing its rows.
    listed_producer: BTreeMap<String, String>,
    /// Table → listed nodes reading its rows through an edge.
    consumers: BTreeMap<String, Vec<String>>,
}

impl Wiring {
    fn new(index: &GraphIndex<'_>, plan: &JobPlan) -> Result<Wiring> {
        let mut w = Wiring {
            tables: BTreeSet::new(),
            columns: BTreeMap::new(),
            listed_producer: BTreeMap::new(),
            consumers: BTreeMap::new(),
        };
        for id in &plan.listed {
            let node = index.node(id)?;
            if let Some(t) = index.table_of(id) {
                w.tables.insert(t.to_string());
                w.listed_producer.insert(t.to_string(), id.clone());
            }
            if let NodeKind::Call {
                shape: Shape::Row,
                row_table,
                ..
            } = &node.kind
            {
                let t = index
                    .column_of(id)
                    .map(|(t, _)| t.to_string())
                    .or_else(|| row_table.clone())
                    .ok_or_else(|| Error::Planning(format!("column node {id} has no table")))?;
                w.tables.insert(t.clone());
                w.columns.entry(t).or_default().push(id.clone());
            }
            if let NodeKind::View { .. } = &node.kind {
                for t in view::streams(index, plan, node)? {
                    w.tables.insert(t.clone());
                    let c = w.consumers.entry(t).or_default();
                    if !c.contains(id) {
                        c.push(id.clone());
                    }
                }
            }
            for input in index.inputs(node) {
                if !index.has_table(&input.table) {
                    continue;
                }
                w.tables.insert(input.table.clone());
                let through_edge = matches!(
                    (&node.kind, input.kind),
                    (
                        NodeKind::Call {
                            shape: Shape::Expand,
                            ..
                        },
                        InputKind::Rows
                    ) | (NodeKind::Of { .. }, InputKind::Of)
                );
                if through_edge {
                    let c = w.consumers.entry(input.table.clone()).or_default();
                    if !c.contains(id) {
                        c.push(id.clone());
                    }
                }
            }
        }
        for t in &plan.live_tables {
            w.tables.insert(t.clone());
        }
        // A table stage over a table nobody listed and nobody computes on needs no stage.
        let needed: BTreeSet<String> = w
            .tables
            .iter()
            .filter(|t| {
                w.listed_producer.contains_key(*t)
                    || w.columns.contains_key(*t)
                    || w.consumers.contains_key(*t)
                    || plan.live_tables.contains(*t)
            })
            .cloned()
            .collect();
        w.tables = needed;
        for t in &w.tables {
            if let Ok(spec) = index.table(t)
                && let TableSource::Node { node } = &spec.source
                && !plan.listed.contains(node)
                && w.listed_producer.contains_key(t)
            {
                return Err(Error::Planning(format!("{t} has an unlisted producer")));
            }
        }
        Ok(w)
    }

    fn stored(&self, index: &GraphIndex<'_>, node: &str) -> bool {
        index.node(node).map(|n| index.stores(n)).unwrap_or(true)
    }
}
