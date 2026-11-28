//! Local and cluster query backends for `fg sql` and `fg graph`.

use std::sync::{Arc, RwLock};

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use fg_core::{Error, Result};
use fg_protocol::transport::{Address, DataConn, Peer};
use fg_protocol::{Body, BodyIdx, Frame, InputHead, Message, Params, VersionRef};
use fg_store::auth::registry::Access;
use fg_store::sql::refs;
use fg_store::system::{Definitions, Fleet};
use fg_store::{Catalog, CatalogView, SqlContext, SqlEngine, Tables};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use serde_json::{Value, json};

pub(crate) trait Backend: Send + Sync {
    fn graph<'a>(&'a self, job: Option<&'a str>, rows: usize) -> BoxFuture<'a, Result<Value>>;
    fn progress(&self, job: String) -> BoxFuture<'_, Result<Value>>;
    fn sql(&self, query: String) -> BoxFuture<'_, Result<Vec<RecordBatch>>>;
}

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

pub(crate) struct Local {
    catalog: Arc<Catalog>,
    project: String,
    sql: Arc<SqlEngine>,
    local_catalog: Arc<LocalCatalog>,
}

impl Local {
    pub(crate) async fn open(
        catalog: Arc<Catalog>,
        project: String,
        tables: Arc<Tables>,
    ) -> Result<Local> {
        let defs = LocalCatalog::load_definitions(&catalog, &project).await?;
        let local_catalog = Arc::new(LocalCatalog {
            catalog: catalog.clone(),
            tables: tables.clone(),
            project: project.clone(),
            definitions: RwLock::new(defs),
        });
        let sql = Arc::new(
            SqlEngine::new(tables, local_catalog.clone(), &project)
                .with_system(catalog.clone(), local_catalog.clone()),
        );
        Ok(Local {
            catalog,
            project,
            sql,
            local_catalog,
        })
    }
}

impl Backend for Local {
    fn graph<'a>(&'a self, job: Option<&'a str>, rows: usize) -> BoxFuture<'a, Result<Value>> {
        Box::pin(async move {
            self.local_catalog.refresh().await?;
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

    fn sql(&self, query: String) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            self.local_catalog.refresh().await?;
            self.sql
                .sql_with(&query, &Params::Positional(vec![]), &SqlContext::local())
                .await?
                .try_collect()
                .await
                .map_err(Error::storage)
        })
    }
}

pub(crate) struct Cluster {
    coord: Arc<Peer>,
    data: DataConn,
}

impl Cluster {
    pub(crate) fn new(coord: Arc<Peer>, address: Address, ca: String, project: String) -> Cluster {
        Cluster {
            data: DataConn::new(
                Arc::new(parking_lot::Mutex::new(coord.clone())),
                address,
                ca,
                project,
            ),
            coord,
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

    fn sql(&self, query: String) -> BoxFuture<'_, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            let sql_params = Params::Positional(vec![]);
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

struct LocalCatalog {
    catalog: Arc<Catalog>,
    tables: Arc<Tables>,
    project: String,
    definitions: RwLock<Arc<Definitions>>,
}

impl LocalCatalog {
    async fn load_definitions(catalog: &Catalog, project: &str) -> Result<Arc<Definitions>> {
        Ok(Arc::new(Definitions {
            recipes: catalog.recipes(project).await?,
            views: catalog.views(project).await?,
            writers: Default::default(),
        }))
    }

    async fn refresh(&self) -> Result<()> {
        let defs = Self::load_definitions(&self.catalog, &self.project).await?;
        *self.definitions.write().expect("lock") = defs;
        Ok(())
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
        self.definitions.read().expect("lock").clone()
    }
}
