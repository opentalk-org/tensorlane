//! Blobs between the client and the store: the `{hash: path}` files a request uploads, as rows
//! marked `rpc::BLOBS`, and ranged reads of a stored blob over one `blob/<n>` stream of the client's
//! link (contracts.md `GetBlob`: the coordinator answers as a node answers its peers).

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch, StringArray};
use fg_embed::Client;
use fg_model::rpc::BLOBS;
use fg_model::wire::{BlobGet, Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use pyo3::prelude::*;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// `{hash: path}` as a run's blob rows (`hash` utf8, `bytes` large_binary), each file read once.
pub(crate) fn blob_rows(blobs: Option<&Bound<pyo3::types::PyDict>>) -> PyResult<Vec<RecordBatch>> {
    let Some(blobs) = blobs.filter(|b| !b.is_empty()) else { return Ok(vec![]) };
    let (mut hashes, mut bytes) = (vec![], vec![]);
    for (hash, path) in blobs.iter() {
        hashes.push(hash.extract::<String>()?);
        bytes.push(std::fs::read(path.str()?.to_str()?)?);
    }
    let hash: ArrayRef = Arc::new(StringArray::from(hashes));
    let bytes: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(bytes));
    let rows = RecordBatch::try_from_iter([("hash", hash), ("bytes", bytes)]).and_then(|b| {
        let marked = b.schema().as_ref().clone().with_metadata([(BLOBS.into(), String::new())].into());
        b.with_schema(Arc::new(marked))
    });
    Ok(vec![rows.map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?])
}

/// Where blob `hash` is stored (its pack location) and its length.
pub(crate) async fn locate(client: &Client, hash: String) -> Result<([u8; 16], u64)> {
    match client.rpc(Rpc::GetBlob { hash }, vec![]).await?.0 {
        Reply::Blob(b) => Ok((b.at, b.len)),
        other => Err(fg_embed::unexpected(&other)),
    }
}

/// Bytes `range` of blob `hash` stored at `at` (`None`: the coordinator locates it), and its length.
pub(crate) async fn read(
    client: &Client,
    hash: String,
    at: Option<[u8; 16]>,
    range: Range<u64>,
) -> Result<(Vec<u8>, u64)> {
    let n = client.next.fetch_add(1, Relaxed);
    let stream = client.link().open(&format!("blob/{n}")).await?;
    let mut data = Vec::with_capacity(range.end.saturating_sub(range.start).min(64 << 20) as usize);
    stream.send(Msg::BlobGet(BlobGet { hash: hash.clone(), at, range })).await?;
    stream.close().await;
    let mut len = None;
    loop {
        match stream.recv().await? {
            Some(Msg::BlobInfo(info)) => len = Some(info.len),
            Some(Msg::Batch(b)) => {
                let pieces = b.column(0).as_binary_opt::<i32>();
                let pieces =
                    pieces.ok_or_else(|| Error::Invalid(format!("blob {hash}: a piece is not binary")))?;
                pieces.iter().flatten().for_each(|p| data.extend_from_slice(p));
            }
            Some(Msg::Mark(Mark::End)) => break,
            Some(Msg::Failed(f)) => return Err(f.into()),
            _ => return Err(Error::Failed(format!("blob {hash}: the answer ended early"))),
        }
    }
    let len = len.ok_or_else(|| Error::Failed(format!("blob {hash}: no BlobInfo")))?;
    Ok((data, len))
}
