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
use fg_model::record::Query;
use fg_model::rpc::TokenKind;
use futures::StreamExt;
use futures::stream::BoxStream;
use std::ops::Range;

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

/// Runs `q` for `grant`, streaming its batches.
pub async fn serve_sql(
    store: &Store,
    cat: &Catalog,
    grant: &Grant,
    q: &str,
    p: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    authorize(grant, &Access::Sql { org: &org(cat).await?, shared: &[] })?;
    let scope = (grant.kind != TokenKind::Owner).then_some(grant.org.as_deref()).flatten();
    sql::stream_as(store, cat, scope, q, p).await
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
