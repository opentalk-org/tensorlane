//! Test mode: one `ProjectHost` and one `NodeRuntime` in this process over one `Tables`
//! (spec 3.36), and the in-process actor route.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use bytes::Bytes;
use fg_coordinator::{JobOutcome, ProjectHost};
use fg_core::{Config, Error, Result};
use fg_node::execution::{ActorCall, ActorMsg, LeaseEnd, NodeRuntime, PublishTo, Reply};
use fg_protocol::RunRequest;
use futures::future::BoxFuture;
use pyo3::prelude::*;
use tokio::sync::oneshot;

use crate::actor::{Call, Route};
use crate::{guarded, to_py};

const START: Duration = Duration::from_secs(120);

pub(crate) struct Local {
    pub(crate) host: Arc<ProjectHost>,
    node: Arc<NodeRuntime>,
    pub(crate) rt: Arc<tokio::runtime::Runtime>,
    /// `lease_local` seals the job's secrets under it (spec 6.47).
    seal_key: [u8; 32],
}

// plan gap: `NodeRuntime::new` takes a `Dial`; test mode has one node and no `NodeHost`.
struct NoPeers;

impl fg_node::execution::Dial for NoPeers {
    fn dial<'a>(
        &'a self,
        node: &'a str,
        _addr: &'a str,
    ) -> BoxFuture<'a, Result<Arc<fg_protocol::transport::Peer>>> {
        Box::pin(async move {
            Err(Error::Protocol(format!(
                "test mode runs one node; no peer {node} to dial"
            )))
        })
    }
}

/// `FG_CATALOG`, else SQLite next to a local store, else in the cache directory.
fn catalog_url(project: &str, store: &str, cache_dir: &Path) -> Result<String> {
    if let Ok(c) = std::env::var("FG_CATALOG") {
        return Ok(c);
    }
    let (dir, file) = match store
        .strip_prefix("file://")
        .or((!store.contains("://")).then_some(store))
    {
        Some(d) => (PathBuf::from(d), "_catalog.sqlite".to_string()),
        None => (cache_dir.to_path_buf(), format!("{project}.sqlite")),
    };
    std::fs::create_dir_all(&dir)?;
    Ok(format!("sqlite://{}", dir.join(file).display()))
}

impl Local {
    pub(crate) fn open(
        py: Python<'_>,
        project: String,
        store: String,
        cache_dir: String,
        worker: Py<PyAny>,
    ) -> PyResult<Arc<Local>> {
        let (rt, budget, cache) = (
            new_tokio()?,
            fg_core::Budget::of_machine(),
            PathBuf::from(&cache_dir),
        );
        let mut seal_key = [0u8; 32];
        for part in seal_key.chunks_mut(8) {
            part.copy_from_slice(&crate::random_u64().to_le_bytes());
        }
        let pool =
            crate::workers::pool(py, rt.clone(), worker, &project, budget.clone(), seal_key)?;
        let host = guarded(py, &rt, async {
            let catalog =
                Arc::new(fg_store::Catalog::open(&catalog_url(&project, &store, &cache)?).await?);
            let host =
                ProjectHost::open(&project, &store, &cache, catalog, None, budget.clone()).await?;
            host.fail_orphans().await?;
            Ok(host)
        })?;
        drop(rt.block_on(async { host.retain() }).map_err(to_py)?);
        let mut config = Config::test_mode();
        if let Some(ms) = std::env::var("FG_COMMIT_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
        {
            config.commit_interval = Duration::from_millis(ms);
        }
        let node = NodeRuntime::new(
            host.tables.clone(),
            host.sql.clone(),
            pool,
            budget,
            config,
            Arc::new(NoPeers),
        );
        let local = Arc::new(Local {
            host,
            node,
            rt,
            seal_key,
        });
        crate::register(Arc::downgrade(&local) as std::sync::Weak<dyn crate::Shutdown>);
        Ok(local)
    }
}

pub(crate) fn new_tokio() -> PyResult<Arc<tokio::runtime::Runtime>> {
    new_tokio_threads(fg_core::tokio_worker_threads())
}

pub(crate) fn new_tokio_threads(threads: usize) -> PyResult<Arc<tokio::runtime::Runtime>> {
    let threads = threads.max(1);
    let mut b = tokio::runtime::Builder::new_multi_thread();
    b.enable_all()
        .worker_threads(threads)
        .max_blocking_threads(threads.max(4))
        .thread_name("fg-runtime")
        .thread_stack_size(fg_core::thread_stack().unwrap_or(2 << 20));
    Ok(Arc::new(b.build().map_err(|e| to_py(Error::Io(e)))?))
}

/// Plans through the host and runs the one home lease on the local node; the job id.
// plan gap: `start` takes the `Local` (for the seal key), not (host, node).
pub(crate) async fn start(l: &Local, req: RunRequest, body: Option<RecordBatch>) -> Result<String> {
    let planned = l.host.plan(req, body).await?;
    let (graph, job) = (planned.graph.clone(), planned.plan.job_id.clone());
    let owner = l.host.own(&job)?;
    if planned.work.is_none() {
        l.host.finish(&job, JobOutcome::Succeeded).await?;
        return Ok(job);
    }
    let (lease, lease_body) = l.host.lease_local(&planned, &l.seal_key).await?;
    let (host, node, id) = (l.host.clone(), l.node.clone(), job.clone());
    tokio::spawn(async move {
        let _owner = owner;
        let control = host.control();
        let outcome = match node
            .run(
                Arc::new(lease),
                Arc::new(lease_body),
                graph,
                control.clone(),
                PublishTo::Control(control),
            )
            .await
        {
            Ok(LeaseEnd::Done) => JobOutcome::Succeeded,
            Ok(LeaseEnd::Cancelled) | Err(Error::Cancelled) => JobOutcome::Cancelled,
            Ok(LeaseEnd::Moved) => return,
            Err(e) => JobOutcome::Failed(e.to_string()),
        };
        if let Err(e) = host.finish(&id, outcome).await {
            tracing::error!("recording the end of {id}: {e}");
        }
    });
    Ok(job)
}

pub(crate) struct LocalRoute {
    local: Arc<Local>,
    name: String,
    request: RunRequest,
    bundle: Mutex<Option<((String, Bytes), bool)>>,
    call_sites: Bytes,
}

impl LocalRoute {
    pub(crate) fn new(
        l: &Arc<Local>,
        name: String,
        request: RunRequest,
        bundle: ((String, Bytes), bool),
        call_sites: Bytes,
    ) -> LocalRoute {
        LocalRoute {
            local: l.clone(),
            name,
            request,
            bundle: Mutex::new(Some(bundle)),
            call_sites,
        }
    }

    fn gone(&self) -> Error {
        Error::NotFound(format!("actor {:?} is not running", self.name))
    }

    async fn send<T>(
        &self,
        msg: impl FnOnce(oneshot::Sender<T>) -> ActorMsg,
    ) -> Result<oneshot::Receiver<T>> {
        let (_, tx) = self
            .local
            .node
            .actors()
            .get(&self.name)
            .ok_or_else(|| self.gone())?;
        let (reply, rx) = oneshot::channel();
        tx.send(msg(reply)).await.map_err(|_| self.gone())?;
        Ok(rx)
    }
}

impl Route for LocalRoute {
    fn open(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let (host, actors) = (&self.local.host, self.local.node.actors());
            if actors.get(&self.name).is_some() {
                return Ok(());
            }
            let held = self.bundle.lock().unwrap_or_else(|p| p.into_inner()).take();
            if let Some(((hash, bytes), true)) = held {
                host.upload_bundle(&hash, bytes).await?;
            }
            let body = (!self.call_sites.is_empty())
                .then(|| crate::client::one_row(self.call_sites.clone()).into_batch());
            let job = start(&self.local, self.request.clone(), body).await?;
            tokio::select! {
                tx = actors.wait(&self.name, Some(&job), START) => tx.map(|_| ()).ok_or_else(|| {
                    Error::Worker(format!("actor {:?} did not start within {}s", self.name, START.as_secs()))
                }),
                status = host.wait(&job, None) => {
                    let s = status?;
                    Err(Error::Worker(format!("actor {:?} ended ({}) before taking calls: {}", self.name, s.status, s.error.unwrap_or_default())))
                }
            }
        })
    }

    fn call(&self, c: Call) -> BoxFuture<'_, Result<BoxFuture<'static, Result<Reply>>>> {
        Box::pin(async move {
            let args = c.args()?;
            let (handle, client, index, method, hash) =
                (c.handle, c.client, c.index, c.method, c.hash);
            let rx = self
                .send(|reply| {
                    ActorMsg::Call(ActorCall {
                        handle,
                        client,
                        index,
                        method,
                        args,
                        hash,
                        reply,
                    })
                })
                .await?;
            let gone = self.gone();
            Ok(Box::pin(async move { rx.await.map_err(|_| gone)? }) as BoxFuture<'static, _>)
        })
    }

    /// A stopped actor counts as stopped.
    fn stop(&self, handle: &str) -> BoxFuture<'_, Result<()>> {
        let handle = handle.to_string();
        Box::pin(async move {
            match self.send(|reply| ActorMsg::Stop { handle, reply }).await {
                Ok(rx) => rx.await.unwrap_or(Ok(())),
                Err(_) => Ok(()),
            }
        })
    }

    fn flush(&self) -> BoxFuture<'_, Result<u64>> {
        Box::pin(async move {
            self.send(|reply| ActorMsg::Flush { reply })
                .await?
                .await
                .map_err(|_| self.gone())?
        })
    }

    fn detach(&self, handle: &str) {
        if let Some((_, tx)) = self.local.node.actors().get(&self.name) {
            let _ = tx.try_send(ActorMsg::Detach {
                handle: handle.to_string(),
            });
        }
    }
}

/// atexit: waits for catalog transactions in flight (spec 6.23, 8.3).
// plan gap: the tokio runtime is shared by `Arc` with the `Backend`, so it is not shut down here.
impl crate::Shutdown for Local {
    fn shutdown(&self) {
        if let Ok(Err(e)) = crate::caught(&self.rt, self.host.close()) {
            tracing::error!("closing project {}: {e}", self.host.name);
        }
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_err() {
            crate::Shutdown::shutdown(self);
        }
    }
}
