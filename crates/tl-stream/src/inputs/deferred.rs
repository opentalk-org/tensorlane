//! Columns of a closed temporary producer, held by checksum on its worker.
use arrow_array::RecordBatch;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use serde::{Deserialize, Serialize};
use tl_columns::count_batch;
use tl_core::{Hash, Result, invalid, runtime};
use tl_pack::RetainedColumn;

#[derive(Clone, Serialize, Deserialize)]
pub struct DeferredColumn {
    pub hash: Hash,
    pub files: bool,
    pub len: usize,
    /// The retained bytes, found on this worker.
    #[serde(skip)]
    pub cached: Option<RetainedColumn>,
}

/// Row counts of each block and its one projected column.
pub type DeferredProjection = Vec<(usize, Option<DeferredColumn>)>;

pub(crate) fn open(name: String, pages: DeferredProjection) -> BoxStream<'static, Result<RecordBatch>> {
    stream::iter(pages)
        .then(move |(rows, column)| {
            let name = name.clone();
            async move {
                let Some(column) = column else {
                    return count_batch(rows);
                };
                let data = column.cached.ok_or_else(|| runtime("temporary column evicted"))?.read().await?;
                if data.len() != column.len || blake3::hash(&data).to_hex().as_str() != column.hash {
                    return Err(invalid("temporary column checksum mismatch"));
                }
                let array = tl_columns::decode_column(data).await?;
                if array.len() != rows {
                    return Err(invalid("invalid temporary column"));
                }
                RecordBatch::try_from_iter([(name, array)]).map_err(runtime)
            }
        })
        .boxed()
}
