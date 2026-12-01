//! The serve layer: SQL under a grant, as a stream. A request is authorized before any data is
//! read, so a refused peer gets only the error; results go out batch by batch.

use crate::auth::{Access, Grant, authorize};
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::sql::{self, Params};
use arrow_array::RecordBatch;
use fg_model::Result;
use fg_model::fleet::Project;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::Query;
use fg_model::rpc::TokenKind;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

/// The organization of a store without a `projects` row (local mode).
pub const LOCAL_ORG: &str = "local";

/// The organization owning the catalog's project.
pub async fn org(cat: &Catalog) -> Result<String> {
    let q = Query { order: Some("id".into()), limit: Some(1), ..Default::default() };
    let project = cat.rows::<Project>(q).await?.pop();
    Ok(project.map_or_else(|| LOCAL_ORG.to_owned(), |p| p.org))
}

/// One lease a node holds, as `fg.nodes.leases` lists it: the coordinator's live leases, passed
/// in when it serves SQL and never stored.
#[derive(Clone, Debug, Serialize)]
pub struct NodeLease {
    #[serde(skip)]
    pub node: String,
    pub org: String,
    pub project: String,
    pub job: JobId,
    pub generation: u64,
    pub sets: Vec<LeaseSet>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LeaseSet {
    pub set: String,
    pub lo: u32,
    pub hi: u32,
}

/// What a SQL session sees: `org` scopes the fleet tables (`None`: no token or an owner token,
/// which see everything); `leases` fill `fg.nodes.leases`; `pending` is read by this query only;
/// `fleet` holds the cluster's other projects (`None`: a project alone).
#[derive(Clone, Debug, Default)]
pub(crate) struct Session {
    pub(crate) org: Option<String>,
    pub(crate) leases: Vec<NodeLease>,
    pub(crate) pending: Pending,
    pub(crate) fleet: Option<Arc<dyn Fleet>>,
}

/// A client handle's definitions no run submitted: `columns` `(table, column, op key)`, read as
/// current recipes; `views` `(name, SQL, params JSON)` not in the catalog, planned if they can be.
#[derive(Clone, Debug, Default)]
pub struct Pending {
    pub columns: Vec<(TableId, String, Key)>,
    pub views: Vec<(String, String, String)>,
}

/// The projects of a cluster, for SQL that names another one (`project.t`, `org.project.t`) and
/// for `fg.projects`.
pub trait Fleet: Send + Sync + std::fmt::Debug {
    /// The cluster's catalog, whose `projects` rows list every project.
    fn catalog(&self) -> &Catalog;
    /// The store and catalog of project `name` of `org`, opened on first use; `None` when the
    /// cluster has no such project.
    fn project<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<Option<(Store, Catalog)>>>;
    /// Removes project `name` of `org`: its row, its coordinator and every object of its store.
    fn remove<'a>(&'a self, org: &'a str, name: &'a str) -> BoxFuture<'a, Result<()>>;
    /// A join URI a new node joins the cluster with (`fg cluster token`).
    fn join(&self) -> BoxFuture<'_, Result<String>>;
    /// Stops admitting the node whose certificate's common name is `cert` (`fg cluster rm`).
    fn forget<'a>(&'a self, cert: &'a str) -> BoxFuture<'a, Result<()>>;
    /// `fg update VERSION`: installs it, then the cluster restarts on it.
    fn update<'a>(&'a self, version: &'a str) -> BoxFuture<'a, Result<String>>;
}

/// Runs `q` for `grant`, streaming its batches; `leases` are the coordinator's live ones. A
/// column of a `pending` recipe reads its stored cells of that op key and null elsewhere;
/// nothing is written to the catalog.
pub async fn serve_sql(
    (store, cat): (&Store, &Catalog),
    grant: &Grant,
    q: &str,
    p: &Params,
    leases: &[NodeLease],
    pending: &Pending,
    fleet: Option<&Arc<dyn Fleet>>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    authorize(grant, &Access::Sql { org: &org(cat).await?, shared: &[] })?;
    let org = grant.org.clone().filter(|_| grant.kind != TokenKind::Owner);
    let (leases, pending, fleet) = (leases.to_vec(), pending.clone(), fleet.cloned());
    let session = Session { org, leases, pending, fleet };
    Ok(sql::stream_as(store, cat, &session, q, p).await?.map(|b| b.and_then(sql::blob_hashes)).boxed())
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;

/// The visible data columns of table `of` at its head, as `fg.tables.columns` lists them:
/// `{name, type}` from the Lance schema, leaving out `_`-prefixed system and unnamed columns; and
/// its live rows there (`fg.tables.rows`; cell-only rounds write no manifest and add no row).
pub(crate) async fn data_columns(store: &Store, c: &Catalog, of: &str) -> Result<(Vec<Value>, Option<u64>)> {
    let Some(t) = c.table_id(of).await? else { return Ok((vec![], None)) };
    let Some(head) = c.head_row(t).await?.filter(|h| h.lance > 0) else { return Ok((vec![], None)) };
    let manifest = store.manifest(t, head.lance).await?;
    let rows = manifest.fragments.iter().map(|f| f.num_rows().map(|n| n as u64)).sum::<Option<u64>>();
    let schema = arrow_schema::Schema::from(&manifest.schema);
    let visible = schema.fields().iter().filter(|f| !f.name().starts_with('_'));
    let typed = visible.map(|f| match serde_json::to_value(f.data_type()) {
        Ok(Value::String(ty)) => serde_json::json!({ "name": f.name(), "type": ty }),
        _ => serde_json::json!({ "name": f.name(), "type": f.data_type().to_string() }),
    });
    Ok((typed.collect(), rows))
}
