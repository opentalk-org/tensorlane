//! Blobs between the client and the store: the `{hash: path}` files a request uploads, as rows
//! marked `rpc::BLOBS`, and ranged reads of a stored blob over one `blob/<n>` stream of the client's
//! link (contracts.md `GetBlob`: the coordinator answers as a node answers its peers).

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, cast::AsArray,
};
use fg_embed::Client;
use fg_model::wire::{BlobGet, Mark, Msg, Reply, Rpc};
use fg_model::{Error, Result};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString, PyTuple};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// Builds a 1-row `RecordBatch` for plain positional scalar args, or `None` to fall back to PyArrow.
pub(crate) fn plain_args(args: &Bound<'_, PyTuple>) -> Option<RecordBatch> {
    if args.is_empty() {
        return None;
    }
    let mut cols: Vec<(String, ArrayRef)> = Vec::with_capacity(args.len());
    for (i, v) in args.iter().enumerate() {
        let arr: ArrayRef = if v.is_none() {
            Arc::new(arrow_array::NullArray::new(1))
        } else if v.is_instance_of::<PyBool>() {
            Arc::new(BooleanArray::from(vec![v.extract::<bool>().ok()?]))
        } else if v.is_instance_of::<PyInt>() {
            Arc::new(Int64Array::from(vec![v.extract::<i64>().ok()?]))
        } else if v.is_instance_of::<PyFloat>() {
            Arc::new(Float64Array::from(vec![v.extract::<f64>().ok()?]))
        } else if v.is_instance_of::<PyString>() {
            Arc::new(StringArray::from(vec![v.extract::<String>().ok()?]))
        } else {
            return None;
        };
        cols.push((format!("_{i}"), arr));
    }
    RecordBatch::try_from_iter(cols).ok()
}

/// `{hash: path}` as `(hash, path)` pairs to stream into an RPC.
pub(crate) fn blob_paths(blobs: Option<&Bound<pyo3::types::PyDict>>) -> PyResult<Vec<(String, PathBuf)>> {
    let Some(blobs) = blobs.filter(|b| !b.is_empty()) else { return Ok(vec![]) };
    let mut out = Vec::with_capacity(blobs.len());
    for (hash, path) in blobs.iter() {
        out.push((hash.extract::<String>()?, PathBuf::from(path.str()?.to_str()?)));
    }
    Ok(out)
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
