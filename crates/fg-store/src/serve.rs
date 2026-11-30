//! The serve layer: SQL and blob reads under a grant. Owner: S-cat.

use crate::auth::Grant;
use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::sql::Params;
use arrow_array::RecordBatch;
use bytes::Bytes;
use fg_model::Result;
use futures::stream::BoxStream;
use std::ops::Range;

pub async fn serve_sql(
    _store: &Store,
    _cat: &Catalog,
    _grant: &Grant,
    _q: &str,
    _p: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    todo!("S-cat")
}

pub async fn serve_blob(
    _store: &Store,
    _grant: &Grant,
    _hash: &str,
    _r: Range<u64>,
) -> Result<BoxStream<'static, Result<Bytes>>> {
    todo!("S-cat")
}
