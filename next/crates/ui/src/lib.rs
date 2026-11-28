//! `fg ui`: the graph `fg graph` prints, as a page with live counters per op (docs/features/ui.md).

mod http;

use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use fg_core::{Error, Key, Result};
use fg_protocol::transport::{Address, DataConn, Peer};
use fg_protocol::{Body, BodyIdx, CacheHead, Frame, InputHead, Message, Params, VersionRef};
use fg_store::auth::registry::Access;
use fg_store::blobs::BlobRange;
use fg_store::sql::refs;
use fg_store::system::{Definitions, Fleet};
use fg_store::{Catalog, CatalogView, SqlContext, SqlEngine, Tables};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use serde_json::{Value, json};

pub use http::{Reach, serve, token};

pub(crate) const SAMPLE_ROWS: usize = 3;

pub trait Backend: Send + Sync {
    fn graph<'a>(&'a self, job: Option<&'a str>, rows: usize) -> BoxFuture<'a, Result<Value>>;
    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>>;
    fn sql(&self, query: String, params: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>>;
    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, Result<Value>>;
    fn storage(&self) -> BoxFuture<'_, Result<Value>>;
    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, Result<Value>>;
    fn blob(&self, hash: String) -> BoxFuture<'_, Result<Vec<u8>>>;
}

fn params(v: Value) -> Result<Params> {
    match v {
        Value::Null => Ok(Params::Positional(vec![])),
        Value::Array(a) => Ok(Params::Positional(a)),
        Value::Object(o) => Ok(Params::Named(o.into_iter().collect())),
        _ => Err(Error::Sql("params must be a list or a dict".into())),
    }
}

fn blob_key(hash: &str) -> Result<Key> {
    Key::from_hex(hash).ok_or_else(|| Error::NotFound(format!("not a blob hash: {hash}")))
}

/// Decodes a coordinator catalog-only `sql` reply body (one Arrow IPC stream per body row).
fn decode_body_batches(batch: Option<RecordBatch>) -> Result<Vec<RecordBatch>> {
    let Some(batch) = batch else {
        return Ok(Vec::new());
    };
    let n = batch.num_rows();
    let body = Body::from_batch(batch)?;
    let mut out = Vec::new();
    for i in 0..n {
        let reader = arrow::ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(body.get(BodyIdx(i as u32))?),
            None,
        )
        .map_err(Error::protocol)?;
        for b in reader {
            out.push(b.map_err(Error::protocol)?);
        }
    }
    Ok(out)
}

pub struct Local {
    catalog: Arc<Catalog>,
    project: String,
    tables: Arc<Tables>,
    sql: Arc<SqlEngine>,
    local_catalog: Option<Arc<LocalCatalog>>,
}

impl Local {
    pub fn new(
        catalog: Arc<Catalog>,
        project: String,
        tables: Arc<Tables>,
        sql: Arc<SqlEngine>,
    ) -> Local {
        Local {
            catalog,
            project,
            tables,
            sql,
            local_catalog: None,
        }
    }

    pub async fn open(
        catalog: Arc<Catalog>,
        project: String,
        tables: Arc<Tables>,
    ) -> Result<Local> {
        let (local_catalog, sql) =
            LocalCatalog::new(catalog.clone(), tables.clone(), &project).await?;
        Ok(Local {
            catalog,
            project,
            tables,
            sql: Arc::new(sql),
            local_catalog: Some(local_catalog),
        })
    }

    async fn refresh(&self) -> Result<()> {
        if let Some(cat) = &self.local_catalog {
            cat.refresh().await?;
        }
        Ok(())
    }
}

impl Backend for Local {
    fn graph<'a>(&'a self, job: Option<&'a str>, rows: usize) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            self.refresh().await?;
            fg_coordinator::graph(&self.catalog, &self.project, &self.sql, job, rows).await
        })
    }

    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move {
            let row = self
                .catalog
                .job(&self.project, &job)
                .await?
                .ok_or_else(|| Error::NotFound(format!("job {job}")))?;
            let stored = self.catalog.job_progress(&self.project, &job).await?;
            Ok(fg_coordinator::job_progress_json(
                &row,
                stored.as_deref(),
                None,
            ))
        })
    }

    fn sql(&self, query: String, p: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            self.refresh().await?;
            self.sql
                .sql_with(&query, &params(p)?, &SqlContext::local())
                .await?
                .try_collect()
                .await
                .map_err(Error::storage)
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
        Box::pin(async move {
            let key = blob_key(&hash)?;
            let blobs = Arc::new(fg_store::Blobs::new(self.tables.store().clone(), None));
            if let Ok(path) = blobs.path(&key).await {
                return Ok(tokio::fs::read(path).await?);
            }
            for refresh in [false, true] {
                if refresh {
                    self.tables.forget_head("blobs.lance");
                }
                let Ok(bh) = self.tables.head("blobs.lance").await else {
                    break;
                };
                let unindexed: Vec<u64> = bh
                    .dataset
                    .manifest()
                    .fragments
                    .iter()
                    .map(|f| f.id)
                    .collect();
                let ch = CacheHead {
                    version: bh.version,
                    manifest_size: bh.manifest.len() as u64,
                    unindexed,
                    tail: Vec::new(),
                    manifest: None,
                };
                blobs.set_head(&ch, &Body::empty())?;
                if let Some(loc) = blobs.locate(&[key]).await?.pop().flatten() {
                    let bytes = blobs
                        .fetch(&[])
                        .call(BlobRange {
                            hash: key,
                            loc: Some(loc.clone()),
                            offset: 0,
                            len: loc.len,
                        })
                        .await?;
                    return Ok(bytes.to_vec());
                }
            }
            Err(Error::NotFound(format!("blob {hash}")))
        })
    }
}

pub struct Cluster {
    coord: Arc<Peer>,
    data: DataConn,
    cache: PathBuf,
}

impl Cluster {
    pub fn new(
        coord: Arc<Peer>,
        address: Address,
        ca: String,
        project: String,
        cache: PathBuf,
    ) -> Cluster {
        Cluster {
            data: DataConn::new(
                Arc::new(parking_lot::Mutex::new(coord.clone())),
                address,
                ca,
                project,
            ),
            coord,
            cache,
        }
    }

    async fn data_peer(&self) -> Result<Arc<Peer>> {
        if self.coord.is_closed() {
            return Err(Error::Transient {
                status: None,
                message: "coordinator connection closed".into(),
            });
        }
        self.data.get().await
    }

    async fn data_call(&self, method: &str, args: Value) -> Result<Value> {
        self.data_peer().await?.call(method, &args).await
    }
}

impl Backend for Cluster {
    fn graph<'a>(&'a self, job: Option<&'a str>, rows: usize) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            self.coord
                .call("graph", &json!({"job": job, "rows": rows}))
                .await
        })
    }

    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>> {
        Box::pin(async move { self.coord.call("progress", &json!({"job": job})).await })
    }

    fn sql(&self, query: String, p: Value) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            let sql_params = params(p)?;
            if fg_store::sql::catalog_only(&fg_store::sql::parse(&query)?) {
                let args = json!({"query": query, "sql_params": sql_params, "recipes": []});
                let frame = self.coord.call_frame("sql", &args, None).await?;
                return decode_body_batches(frame.body);
            }
            let peer = self.data_peer().await?;
            let args = fg_protocol::to_raw(&json!({"query": query, "sql_params": sql_params}))?;
            let msg = Message::Request {
                seq: peer.seq(),
                method: "sql".into(),
                args,
                env: None,
            };
            let mut replies = peer.request_stream(Frame::new(msg)).await?;
            let mut out = Vec::new();
            loop {
                let f = replies.next().await?;
                match f.message {
                    Message::SqlRows { end: true, .. } => return Ok(out),
                    _ => out.extend(f.body),
                }
            }
        })
    }

    fn sizes(&self, tables: Vec<String>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(self.data_call("sizes", json!({"tables": tables})))
    }

    fn storage(&self) -> BoxFuture<'_, Result<Value>> {
        Box::pin(self.data_call("storage", json!({})))
    }

    fn sample(&self, table: String, columns: Option<Vec<String>>) -> BoxFuture<'_, Result<Value>> {
        Box::pin(self.data_call("sample", json!({"table": table, "columns": columns})))
    }

    fn blob(&self, hash: String) -> BoxFuture<'_, Result<Vec<u8>>> {
        Box::pin(async move {
            let path = fg_protocol::transport::fetch_to(
                self.data_peer().await?,
                &blob_key(&hash)?,
                &self.cache,
            )
            .await?;
            Ok(tokio::fs::read(path).await?)
        })
    }
}

fn edges_schema() -> SchemaRef {
    let list_of = |t: DataType| DataType::List(Arc::new(Field::new("item", t, true)));
    Arc::new(Schema::new(vec![
        Field::new("job", DataType::Utf8, false),
        Field::new("upstream", DataType::Utf8, true),
        Field::new("downstream", DataType::Utf8, false),
        Field::new("op", DataType::Utf8, true),
        Field::new("label", list_of(DataType::Utf8), true),
        Field::new("rows_in", DataType::UInt64, true),
        Field::new("queued", DataType::UInt64, true),
        Field::new("read", DataType::UInt64, true),
        Field::new("starved_s", DataType::Float64, true),
        Field::new("saturated_s", DataType::Float64, true),
        Field::new("blocked_s", DataType::Float64, true),
        Field::new("_id", DataType::Utf8, true),
        Field::new("_pos", list_of(DataType::Int64), true),
    ]))
}

pub struct LocalCatalog {
    catalog: Arc<Catalog>,
    tables: Arc<Tables>,
    project: String,
    definitions: RwLock<Arc<Definitions>>,
    refresh_on_read: bool,
}

impl LocalCatalog {
    async fn load_definitions(catalog: &Catalog, project: &str) -> Result<Arc<Definitions>> {
        Ok(Arc::new(Definitions {
            recipes: catalog.recipes(project).await?,
            views: catalog.views(project).await?,
            writers: Default::default(),
        }))
    }

    pub async fn refresh(&self) -> Result<()> {
        let defs = Self::load_definitions(&self.catalog, &self.project).await?;
        *self.definitions.write() = defs;
        Ok(())
    }

    pub async fn new(
        catalog: Arc<Catalog>,
        tables: Arc<Tables>,
        project: &str,
    ) -> Result<(Arc<LocalCatalog>, SqlEngine)> {
        let defs = Self::load_definitions(&catalog, project).await?;
        let me = Arc::new(LocalCatalog {
            catalog: catalog.clone(),
            tables: tables.clone(),
            project: project.into(),
            definitions: RwLock::new(defs),
            refresh_on_read: false,
        });
        let engine = SqlEngine::new(tables, me.clone(), project).with_system(catalog, me.clone());
        Ok((me, engine))
    }

    pub async fn engine(
        catalog: Arc<Catalog>,
        tables: Arc<Tables>,
        project: &str,
    ) -> Result<SqlEngine> {
        let defs = Self::load_definitions(&catalog, project).await?;
        let me = Arc::new(LocalCatalog {
            catalog: catalog.clone(),
            tables: tables.clone(),
            project: project.into(),
            definitions: RwLock::new(defs),
            refresh_on_read: true,
        });
        Ok(SqlEngine::new(tables, me.clone(), project).with_system(catalog, me))
    }
}

impl CatalogView for LocalCatalog {
    fn head(
        &self,
        table: &str,
        at: Option<&VersionRef>,
    ) -> BoxFuture<'_, Result<(InputHead, Body)>> {
        let (table, at) = (table.to_string(), at.cloned());
        Box::pin(async move {
            let (version, manifest_size) = match &at {
                None => match self.tables.versions(&table).await?.pop() {
                    Some(v) => (v.version, v.manifest_size),
                    None => return Err(Error::NotFound(format!("table {table}"))),
                },
                Some(VersionRef::Job(j)) => {
                    refs::resolve_job_ref(&self.catalog, &self.project, j, &table, None).await?
                }
                Some(VersionRef::Call(c)) => {
                    let (v, size, _) =
                        refs::resolve_call_ref(&self.catalog, &self.project, c, &table).await?;
                    (v, size)
                }
                Some(VersionRef::Version(v)) => {
                    let size = self
                        .tables
                        .versions(&table)
                        .await?
                        .into_iter()
                        .find(|r| r.version == *v)
                        .map_or(0, |r| r.manifest_size);
                    (*v, size)
                }
                Some(other) => return Err(Error::Sql(format!("{table}: no head for {other:?}"))),
            };
            Ok((
                InputHead {
                    version,
                    manifest: None,
                    manifest_size,
                    index_section: None,
                    rows: None,
                },
                Body::empty(),
            ))
        })
    }

    fn job_status(&self, job: &str) -> BoxFuture<'_, Result<Option<String>>> {
        let job = job.to_string();
        Box::pin(async move {
            Ok(self
                .catalog
                .job(&self.project, &job)
                .await?
                .map(|j| j.status))
        })
    }

    fn call_rows(&self, table: &str, call: &str) -> BoxFuture<'_, Result<Option<u64>>> {
        let (table, call) = (table.to_string(), call.to_string());
        Box::pin(async move {
            match refs::resolve_call_ref(&self.catalog, &self.project, &call, &table).await {
                Ok((_, _, rows)) => Ok(rows),
                Err(Error::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            }
        })
    }
}

impl Fleet for LocalCatalog {
    fn edges(&self, _: &Access) -> RecordBatch {
        RecordBatch::new_empty(edges_schema())
    }
    fn projects(&self, _: &Access) -> RecordBatch {
        fg_store::system::projects_batch(&[])
    }
    fn nodes(&self, _: &Access) -> RecordBatch {
        fg_store::system::nodes_batch(&[])
    }
    fn definitions(&self, _: &Access, _: &str) -> Arc<Definitions> {
        if self.refresh_on_read
            && let Ok(handle) = tokio::runtime::Handle::try_current()
            && handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            && let Ok(defs) = tokio::task::block_in_place(|| {
                handle.block_on(Self::load_definitions(&self.catalog, &self.project))
            })
        {
            *self.definitions.write() = defs.clone();
            return defs;
        }
        self.definitions.read().clone()
    }
}
