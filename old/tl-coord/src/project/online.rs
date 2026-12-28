//! Online actor/op serving pools, bounded QPS/concurrency enforcement,
//! asynchronous shadow-logging, and runtime/loop telemetry snapshots.
mod pool;
mod telemetry;

use super::{
    Project,
    edit::resolve_root,
    streaming::{StreamingState, compile_for_branch},
};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use pool::OnlinePool;
pub use pool::{OnlineCallGuard, OnlineSessionGuard, select_nodes_by_labels, select_serving_nodes};
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use telemetry::{ShadowFlushFn, ShadowRow, TelemetryState};
use tl_api::{
    LoopMetricPoint, NodeCapacity, OnlineServiceConfig, OnlineServiceStats, ShadowLogConfig, TelemetryReport,
};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::Schema;
use tl_pack::ArtifactReader;
use tl_repo::{GitRepository, Repository};
use tl_run::{Caller, GitRun};
use tl_store::{Edit, Editable, Store, StreamingStore};

#[derive(Clone, Default)]
pub(super) struct OnlineState {
    pool: OnlinePool,
    pub(super) telemetry: TelemetryState,
}

struct OnceStream<T>(Option<Result<T>>);

impl<T: Unpin> futures_core::Stream for OnceStream<T> {
    type Item = Result<T>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take())
    }
}

fn build_shadow_batch(rows: &[ShadowRow], schema: &Schema) -> Result<RecordBatch> {
    let arrow = tl_sql::arrow_schema(schema)?;
    let mut columns = Vec::with_capacity(schema.len());
    for field in schema {
        let col: ArrayRef = match field.name.as_str() {
            "request_id" => {
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.request_id.as_str())))
            }
            "timestamp_ms" => {
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.timestamp_ms as i64)))
            }
            "actor_rev" => Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.actor_rev.as_str()))),
            "inputs" => Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.inputs.to_string()))),
            "outputs" => Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.outputs.to_string()))),
            "latency_ms" => Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.latency_ms))),
            "error" => Arc::new(StringArray::from_iter(rows.iter().map(|r| r.error.as_deref()))),
            other => return Err(invalid(format!("unsupported shadow-log column '{other}'"))),
        };
        columns.push(col);
    }
    RecordBatch::try_new(arrow, columns).map_err(runtime)
}

#[allow(clippy::too_many_arguments)]
fn store_shadow_flusher<S>(
    store: Store<S>,
    streaming: StreamingState,
    directory: PathBuf,
    storage: PathBuf,
    syntax: tl_leaf::PythonSyntax,
    cfg: ShadowLogConfig,
    telemetry: TelemetryState,
) -> ShadowFlushFn
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + Sync + 'static,
{
    Arc::new(move |rows: Vec<ShadowRow>| {
        let store = store.clone();
        let streaming = streaming.clone();
        let directory = directory.clone();
        let storage = storage.clone();
        let syntax = syntax.clone();
        let cfg = cfg.clone();
        let telemetry = telemetry.clone();
        Box::pin(async move {
            let count = rows.len();
            if count == 0 {
                return Ok(0);
            }
            let (path, name) = cfg
                .target_table
                .split_once(':')
                .ok_or_else(|| invalid("shadow_log target_table must be '<file>.tlane:<table>'"))?;
            let (path, name) = (path.to_owned(), name.to_owned());
            let (st_c, str_c, dir_c, syn_c, br_c) =
                (store.clone(), streaming.clone(), directory.clone(), syntax.clone(), cfg.branch.clone());
            let (target, schema) = tokio::task::spawn_blocking(move || {
                let (_, compiled, _) = compile_for_branch(&st_c, &str_c, &dir_c, &syn_c, &br_c, None)?;
                let compilation =
                    compiled.ok_or_else(|| invalid("shadow_log branch has no compiled schema"))?;
                resolve_root(compilation.as_ref().clone(), &path, &name)
            })
            .await
            .map_err(|_| runtime("shadow-log target resolution task failed"))??;
            let batch = build_shadow_batch(&rows, &schema)?;
            for attempt in 0..4 {
                let snapshot = store.history().read_branch(&cfg.branch)?;
                let base = snapshot.base();
                let head = base.head(cfg.branch.clone());
                let parent_id = base.destination.clone();
                let parent_sha = base.manifest.git.git_sha.clone();
                let staged = store
                    .stage_edit(
                        head,
                        target.clone(),
                        schema.clone(),
                        Edit::Append(OnceStream(Some(Ok(batch.clone())))),
                    )
                    .await?;
                let publish_res = if let Some(parent) = parent_id.filter(|_| !parent_sha.is_empty()) {
                    store.publish_edit_reusing_parent(staged, &parent)
                } else {
                    let store_c = store.clone();
                    let dir_c = directory.clone();
                    let stg_c = storage.clone();
                    tokio::task::spawn_blocking(move || {
                        let repo = GitRepository::open(&dir_c)?;
                        let preview = repo.working_tree(&Map::new())?.preview();
                        let assigned = repo.assign_edit(&stg_c, &preview)?;
                        let captured = repo.capture_edit(&assigned)?;
                        let git = GitRun {
                            git_sha: captured.revision.as_str().into(),
                            base_git_sha: captured.base.map(|sha| sha.as_str().into()),
                            dirty_worktree: captured.dirty,
                            ..Default::default()
                        };
                        if repo.bare() {
                            store_c.admin().archive_edit(&git, || {
                                repo.pack_source(&tl_run::Preview::Commit(captured.revision))
                            })?;
                        }
                        store_c.publish_edit(staged, git)
                    })
                    .await
                    .map_err(|_| runtime("shadow-log git publication task failed"))?
                };
                drop(snapshot);
                match publish_res {
                    Ok(commit_id) => {
                        streaming.notify_head(&cfg.branch, commit_id);
                        telemetry.record_commit(1);
                        return Ok(count);
                    }
                    Err(Error::PlanStale) if attempt < 3 => continue,
                    Err(err) => return Err(err),
                }
            }
            Err(Error::PlanStale)
        })
    })
}

impl<S> Project<S>
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + Sync + 'static,
{
    /// Register an online actor/op service on a serving pool (isolated from
    /// `"training"`), capping `max_in_flight <= 64` and wiring optional
    /// asynchronous shadow-logging into the target `external` table.
    pub fn register_online_service(&self, caller: &Caller, cfg: OnlineServiceConfig) -> Result<()> {
        self.authorize(caller)?;
        let flusher = cfg.shadow_log.clone().map(|scfg| {
            store_shadow_flusher(
                self.store.clone(),
                self.streaming.clone(),
                self.repository.clone(),
                self.store_directory.clone(),
                self.syntax.clone(),
                scfg,
                self.online.telemetry.clone(),
            )
        });
        self.online.pool.register(cfg, flusher)
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    /// Register an online service with an explicit asynchronous shadow-log sink.
    pub fn register_online_service_with_sink<F, Fut>(
        &self,
        caller: &Caller,
        cfg: OnlineServiceConfig,
        flush: F,
    ) -> Result<()>
    where
        F: Fn(Vec<serde_json::Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<usize>> + Send + 'static,
    {
        self.authorize(caller)?;
        let flusher: Option<ShadowFlushFn> = cfg.shadow_log.as_ref().map(|_| {
            let flush = Arc::new(flush);
            Arc::new(move |rows: Vec<ShadowRow>| {
                let flush = Arc::clone(&flush);
                let values = rows
                    .into_iter()
                    .map(|r| {
                        serde_json::json!({
                            "request_id": r.request_id,
                            "timestamp_ms": r.timestamp_ms,
                            "actor_rev": r.actor_rev,
                            "inputs": r.inputs,
                            "outputs": r.outputs,
                            "latency_ms": r.latency_ms,
                            "error": r.error,
                        })
                    })
                    .collect();
                Box::pin(flush(values)) as Pin<Box<dyn Future<Output = Result<usize>> + Send>>
            }) as ShadowFlushFn
        });
        self.online.pool.register(cfg, flusher)
    }

    /// Admit one online call with bounded QPS, `in_flight <= 64`, and
    /// `retained_bytes <= 64 MiB`. Records latency and shadow-log on finish/drop.
    pub fn admit_online_call(
        &self,
        caller: &Caller,
        service: &str,
        payload_bytes: u64,
    ) -> Result<OnlineCallGuard> {
        self.known(caller)?;
        caller.scope.call(service)?;
        self.online.pool.admit(service, payload_bytes)
    }

    pub fn open_online_session(&self, caller: &Caller, service: &str) -> Result<OnlineSessionGuard> {
        self.known(caller)?;
        caller.scope.call(service)?;
        self.online.pool.open_session(service)
    }

    pub fn scale_online_service(&self, caller: &Caller, name: &str, replicas: u32) -> Result<()> {
        self.authorize(caller)?;
        self.online.pool.scale(name, replicas)
    }

    pub fn drain_online_service(&self, caller: &Caller, name: &str) -> Result<()> {
        self.authorize(caller)?;
        self.online.pool.drain(name)
    }

    /// Gracefully drain and shut down an online service's shadow-logger with a
    /// bounded timeout so stalled flush sinks can never hang coordinator shutdown.
    pub async fn shutdown_online_service(
        &self,
        caller: &Caller,
        name: &str,
        timeout: Duration,
    ) -> Result<()> {
        self.authorize(caller)?;
        self.online.pool.shutdown_service(name, timeout).await
    }

    pub fn online_services(&self, caller: &Caller) -> Result<Vec<OnlineServiceStats>> {
        self.known(caller)?;
        let mut services = self.online.pool.list_stats()?;
        services.retain(|service| caller.scope.offers(&service.name));
        Ok(services)
    }

    /// Record a batched per-iteration/per-batch loop metric point into the
    /// bounded drop-oldest ring buffer (never per-row DB writes).
    pub fn record_loop_metrics(&self, point: LoopMetricPoint) {
        self.online.telemetry.record_loop_metrics(point);
    }

    /// Update atomic runtime telemetry counters (`commit`, `cache_hit`,
    /// `cache_miss`, `gc_reclaimed_bytes`, `pending_uploads`).
    pub fn record_telemetry_event(&self, event: &str, value: u64) -> Result<()> {
        self.online.telemetry.record_event(event, value)
    }

    pub fn record_commit(&self, count: u64) {
        self.online.telemetry.record_commit(count);
    }

    pub fn record_cache_lookup(&self, hits: u64, misses: u64) {
        self.online.telemetry.record_cache_lookup(hits, misses);
    }

    pub fn record_gc_reclaimed(&self, bytes: u64) {
        self.online.telemetry.record_gc_reclaimed(bytes);
    }

    pub fn set_pending_uploads(&self, count: u64) {
        self.online.telemetry.set_pending_uploads(count);
    }

    /// Snapshot live store health, runtime counters, online service stats, and
    /// recent in-flight `LoopMetricPoint` summaries for Prometheus/OTLP export.
    pub fn telemetry(&self, caller: &Caller) -> Result<TelemetryReport> {
        self.authorize(caller)?;
        let health = self.state.borrow().clone();
        let services = self.online.pool.list_stats()?;
        let latest_commit_s = self
            .store
            .history_page("main", None, 1)
            .ok()
            .and_then(|mut page| page.pop().map(|m| m.created_at));
        let node_pending = self
            .inventory
            .as_ref()
            .and_then(|inv| inv().ok())
            .map(|nodes| nodes.values().map(|n| n.usage.pending_uploads).sum::<u64>())
            .unwrap_or(0);
        Ok(self.online.telemetry.report(health, latest_commit_s, node_pending, services))
    }

    /// Pure pool-isolation selector separating `"serving"` nodes from `"training"`/`"batch"` nodes.
    pub fn select_serving_nodes(pool_label: &str, nodes: &Map<String, NodeCapacity>) -> Vec<String> {
        select_serving_nodes(pool_label, nodes)
    }

    /// Pure pool-isolation selector using explicit heartbeat label sets.
    pub fn select_serving_nodes_by_labels(
        pool_label: &str,
        nodes: &Map<String, NodeCapacity>,
        labels: &Map<String, Set<String>>,
    ) -> Vec<String> {
        select_nodes_by_labels(pool_label, nodes, labels)
    }

    pub fn register_node_labels(&self, caller: &Caller, node: String, labels: Set<String>) -> Result<()> {
        self.authorize(caller)?;
        self.online.pool.register_node_labels(node, labels)
    }

    pub fn serving_nodes(&self, caller: &Caller, pool_label: &str) -> Result<Vec<String>> {
        self.authorize(caller)?;
        let nodes = self.inventory.as_ref().map(|inv| inv()).transpose()?.unwrap_or_default();
        let labels = self.online.pool.node_labels()?;
        Ok(select_nodes_by_labels(pool_label, &nodes, &labels))
    }
}
