//! The serve layer: SQL and blob reads under a grant, as streams. A request is authorized before
//! any data is read, so a refused peer gets only the error; results go out batch by batch and
//! blob ranges in pieces of at most `PIECE` bytes, never whole.

use crate::auth::{Access, Grant, authorize};
use crate::blobs::pack_path;
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::sql::{self, Params};
use arrow_array::RecordBatch;
use bytes::Bytes;
use fg_model::Result;
use fg_model::fleet::Project;
use fg_model::formats::Span;
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::Query;
use fg_model::rpc::TokenKind;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use serde::Serialize;
use std::ops::Range;
use std::sync::Arc;

/// The organization of a store without a `projects` row (local mode).
pub const LOCAL_ORG: &str = "local";

/// The largest piece of a blob range read in one GET.
pub const PIECE: u64 = 256 << 10;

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
/// which see everything); `leases` fill `fg.nodes.leases`; `pending` are the client's pending
/// column definitions, `(table, column, op key)`, read as current recipes by this query only;
/// `fleet` holds the cluster's other projects (`None`: a project alone).
#[derive(Clone, Debug, Default)]
pub(crate) struct Session {
    pub(crate) org: Option<String>,
    pub(crate) leases: Vec<NodeLease>,
    pub(crate) pending: Vec<(TableId, String, Key)>,
    pub(crate) fleet: Option<Arc<dyn Fleet>>,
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
    pending: &[(TableId, String, Key)],
    fleet: Option<&Arc<dyn Fleet>>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    authorize(grant, &Access::Sql { org: &org(cat).await?, shared: &[] })?;
    let org = grant.org.clone().filter(|_| grant.kind != TokenKind::Owner);
    let (leases, pending, fleet) = (leases.to_vec(), pending.to_vec(), fleet.cloned());
    let session = Session { org, leases, pending, fleet };
    Ok(sql::stream_as(store, cat, &session, q, p).await?.map(|b| b.and_then(sql::blob_hashes)).boxed())
}

/// Bytes `r` of the blob at `at` (its pack location, O-D3), for `grant` reading as `org`;
/// the range is clipped to the blob.
pub async fn serve_blob(
    store: &Store,
    grant: &Grant,
    org: &str,
    at: Span,
    r: Range<u64>,
) -> Result<BoxStream<'static, Result<Bytes>>> {
    authorize(grant, &Access::Blob { org, shared: &[] })?;
    let (start, end) = (r.start.min(at.len), r.end.min(at.len));
    let (store, path) = (store.clone(), pack_path(at.pack));
    let pieces = (start..end).step_by(PIECE as usize).map(move |s| at.off + s..at.off + end.min(s + PIECE));
    let reads = pieces.map(move |range| {
        let (store, path) = (store.clone(), path.clone());
        async move { store.get(&path, range).await }
    });
    Ok(futures::stream::iter(reads).buffered(4).boxed())
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;

/// The visible data columns of table `name` at its head, as `fg.tables.columns` lists them:
/// `{name, type}` from the Lance schema, leaving out `_`-prefixed system and unnamed columns.
pub(crate) async fn data_columns(store: &Store, cat: &Catalog, name: &str) -> Result<Vec<serde_json::Value>> {
    let Some(t) = cat.table_id(name).await? else { return Ok(vec![]) };
    let Some(head) = cat.head_row(t).await?.filter(|h| h.lance > 0) else { return Ok(vec![]) };
    let schema = arrow_schema::Schema::from(&store.manifest(t, head.lance).await?.schema);
    let visible = schema.fields().iter().filter(|f| !f.name().starts_with('_'));
    let typed = visible.map(|f| match serde_json::to_value(f.data_type()) {
        Ok(serde_json::Value::String(ty)) => serde_json::json!({ "name": f.name(), "type": ty }),
        _ => serde_json::json!({ "name": f.name(), "type": f.data_type().to_string() }),
    });
    Ok(typed.collect())
}
