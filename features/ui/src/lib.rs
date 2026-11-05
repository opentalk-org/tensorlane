//! `fg ui`: the graph `fg diagram` draws, as a page served on 127.0.0.1 with live
//! counters per op (docs/features/ui.md). The page fetches the graph once per job, polls the
//! counters and estimates throughput itself; the server only reads what `fg diagram`,
//! `job.progress()` and `fg sql` read.

mod http;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use fg_catalog::Catalog;
use fg_core::{Error, Result};
use fg_protocol::{Frame, Message, Progress};
use fg_sql::{Params, Snapshot, SqlEngine};
use fg_tables::Tables;
use fg_transport::{Address, Peer};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};

pub use http::{Reach, serve, token};

/// Sample rows shown in each stored table's box.
const SAMPLE_ROWS: usize = 3;

/// Where the page's data comes from: a local store, or a cluster's coordinator.
pub trait Backend: Send + Sync {
    /// `fg_jobs::graph` of the definitions (`job` None) or of what `job` ran.
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, Result<Value>>;
    /// `{"status", "error", "ops": {op: Progress}}` of a job.
    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>>;
    /// A read-only query, as `fg sql` runs it.
    fn sql(&self, query: String, params: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>>;
    /// `Tables::sizes` of `tables`.
    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, Result<Value>>;
    /// `Tables::storage`: everything the project's store holds.
    fn storage(&self) -> BoxFuture<'_, Result<Value>>;
    /// `Tables::sample` of `table`.
    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, Result<Value>>;
    /// The bytes of the blob `hash`.
    fn blob(&self, hash: String) -> BoxFuture<'_, Result<Vec<u8>>>;
}

fn progress_json(status: &str, error: Option<&str>, ops: &BTreeMap<String, Progress>) -> Value {
    json!({"status": status, "error": error, "ops": ops})
}

/// A project in a local store: the catalog the Python client's test mode writes, read by
/// this process. A running job's counters are as of its last commit.
pub struct Local {
    catalog: Catalog,
    tables: Arc<Tables>,
    sql: Arc<SqlEngine>,
}

impl Local {
    pub fn new(catalog: Catalog, tables: Arc<Tables>, sql: Arc<SqlEngine>) -> Local {
        Local {
            catalog,
            tables,
            sql,
        }
    }
}

impl Backend for Local {
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            fg_jobs::graph(&self.catalog, &self.sql, job.as_deref(), SAMPLE_ROWS).await
        })
    }

    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let row = self
                .catalog
                .job(&job)
                .await?
                .ok_or_else(|| Error::NotFound(format!("job {job}")))?;
            let ops: BTreeMap<String, Progress> = match self.catalog.job_progress(&job).await? {
                Some(s) => serde_json::from_str(&s).map_err(Error::protocol)?,
                None => BTreeMap::new(),
            };
            Ok(progress_json(&row.status, row.error.as_deref(), &ops))
        })
    }

    fn sql(&self, query: String, params: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            let params = Params::from_json(Some(&params.to_string()))?;
            let stream = self
                .sql
                .query(&query, &params, &Snapshot::default())
                .await?;
            stream.try_collect().await.map_err(Error::storage)
        })
    }

    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move { self.tables.sizes(&tables).await })
    }

    fn storage(&self) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move { self.tables.storage().await })
    }

    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move { self.tables.sample(&table, columns).await })
    }

    fn blob(&self, hash: String) -> BoxFuture<'_, Result<Vec<u8>>> {
        Box::pin(async move { self.tables.store().blobs().read(&hash).await })
    }
}

/// A project on a cluster: the graph and counters from the coordinator (live while a job
/// runs), queries on the node runtime it names, as for `fg sql`.
pub struct Cluster {
    coord: Arc<Peer>,
    address: Address,
    ca: String,
    project: String,
    data: tokio::sync::Mutex<Option<Arc<Peer>>>,
}

impl Cluster {
    pub fn new(coord: Arc<Peer>, address: Address, ca: String, project: String) -> Cluster {
        Cluster {
            coord,
            address,
            ca,
            project,
            data: tokio::sync::Mutex::default(),
        }
    }

    /// The data connection, opened again after it dropped.
    async fn data(&self) -> Result<Arc<Peer>> {
        let mut data = self.data.lock().await;
        if let Some(p) = data.as_ref()
            && !p.is_closed()
        {
            return Ok(p.clone());
        }
        let p = fg_jobs::data_peer(&self.coord, &self.address, &self.ca, &self.project).await?;
        *data = Some(p.clone());
        Ok(p)
    }
}

impl Backend for Cluster {
    fn graph(&self, job: Option<String>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            self.coord
                .call("graph", json!({"job": job, "rows": SAMPLE_ROWS}))
                .await
        })
    }

    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let status = self.coord.call("status", json!({"job": job})).await?;
            let ops = self.coord.call("progress", json!({"job": job})).await?;
            let ops: BTreeMap<String, Progress> =
                serde_json::from_str(ops.as_str().unwrap_or("{}")).map_err(Error::protocol)?;
            Ok(progress_json(
                status[0].as_str().unwrap_or(""),
                status[1].as_str(),
                &ops,
            ))
        })
    }

    fn sql(&self, query: String, params: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            let peer = self.data().await?;
            let msg = Message::Request {
                seq: peer.seq(),
                method: "sql".into(),
                args: json!({"query": query, "params": params}),
            };
            let mut replies = peer.request_stream(Frame::new(msg)).await?;
            let mut out = Vec::new();
            loop {
                let f = replies.next().await?;
                if let Message::SqlRows { end: true, .. } = f.message {
                    return Ok(out);
                }
                out.extend(f.body);
            }
        })
    }

    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let peer = self.data().await?;
            peer.call("sizes", json!({"tables": tables})).await
        })
    }

    fn storage(&self) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move { self.data().await?.call("storage", json!({})).await })
    }

    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let args = json!({"table": table, "columns": columns});
            self.data().await?.call("sample", args).await
        })
    }

    fn blob(&self, hash: String) -> BoxFuture<'_, Result<Vec<u8>>> {
        Box::pin(async move {
            let peer = self.data().await?;
            let msg = Message::Fetch {
                seq: peer.seq(),
                hash,
                offset: 0,
                len: None,
            };
            let frame = peer.request(Frame::new(msg)).await?;
            fg_jobs::batch_bytes(frame.body.as_ref())
        })
    }
}
