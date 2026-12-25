//! Two workers each read a disjoint side. Retain the local hash bucket,
//! exchange its complement over the authenticated peer lane, then let
//! DataFusion evaluate the original statement over the two local buckets.
use super::{Lane, Limited, Payload, StreamWriter};
use crate::peers::Cache;
use arrow_array::{Array, Int64Array, RecordBatch, UInt32Array};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{ArrowError, SchemaRef};
use arrow_select::take::take_record_batch;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use std::{io::Cursor, time::Duration};
use tl_core::{Error, Hash, Map, Result, digest, invalid, runtime};
use tl_net::PeerStream;
use tl_pack::{Observed, QueryGrants};
use tl_sql::CatalogView;
use tl_work::Scan;

/// Decoded bytes each worker may retain, and encoded bytes it may send,
/// for one side. The planner proves fixed widths fit. Variable widths are
/// known only after decoding, so exceeding either bound reports PlanStale
/// before any row is emitted and the owner reruns the statement on one node.
const BUDGET: usize = 24 << 20;

pub(super) struct Buckets(Map<Hash, Vec<RecordBatch>>);
impl Buckets {
    pub fn scan(&self, scan: Scan<'_>) -> stream::BoxStream<'static, Result<RecordBatch>> {
        let Some(pages) = self.0.get(scan.root) else {
            return stream::once(async { Err(invalid("missing SQL partition")) }).boxed();
        };
        let columns = scan.projection.to_vec();
        stream::iter(pages.clone()).map(move |page| page.project(&columns).map_err(runtime)).boxed()
    }
}

/// Split pages by one deterministic high bit of a multiplicative key hash.
/// Equal Int64 keys always meet on the same worker, including duplicates.
/// The opposite bucket is one Arrow IPC stream of the scanned pages, so
/// strings, nulls, lists and records cross unchanged in scan order.
pub(super) struct Split {
    key: usize,
    first: bool,
    local: Vec<RecordBatch>,
    retained: usize,
    out: Option<(SchemaRef, StreamWriter<Limited<Vec<u8>>>)>,
}

fn overflow(error: ArrowError) -> Error {
    match error {
        // The only I/O sink is the budgeted in-memory buffer.
        ArrowError::IoError(..) => Error::PlanStale,
        error => runtime(error),
    }
}

impl Split {
    pub fn new(key: usize, first: bool) -> Self {
        Self { key, first, local: Vec::new(), retained: 0, out: None }
    }

    pub fn push(&mut self, page: &RecordBatch) -> Result<()> {
        let values = page
            .column(self.key)
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|values| values.null_count() == 0)
            .ok_or_else(|| invalid("SQL shuffle key must be a non-null Int"))?;
        let (mut keep, mut send) = (Vec::new(), Vec::new());
        for (i, k) in values.values().iter().enumerate() {
            let lower = (*k as u64).wrapping_mul(0x9e3779b97f4a7c15) >> 63 == 0;
            if lower == self.first { keep.push(i as u32) } else { send.push(i as u32) }
        }
        if !keep.is_empty() {
            let part = take_record_batch(page, &UInt32Array::from(keep)).map_err(runtime)?;
            self.retained += part.get_array_memory_size();
            if self.retained > BUDGET {
                return Err(Error::PlanStale);
            }
            self.local.push(part);
        }
        if !send.is_empty() {
            let part = take_record_batch(page, &UInt32Array::from(send)).map_err(runtime)?;
            let (schema, out) = match &mut self.out {
                Some(out) => out,
                none => none.insert((page.schema(), Self::writer(page.schema_ref())?)),
            };
            // IPC carries buffers only, under the stream's single schema.
            if schema != page.schema_ref() {
                return Err(invalid("SQL shuffle pages changed schema"));
            }
            out.write(&part).map_err(overflow)?;
        }
        Ok(())
    }

    fn writer(schema: &SchemaRef) -> Result<StreamWriter<Limited<Vec<u8>>>> {
        StreamWriter::try_new(Limited { out: Vec::new(), remaining: BUDGET }, schema).map_err(overflow)
    }

    /// The retained bucket and the encoded opposite bucket. Without a sent
    /// page, the stream holds only the bound schema and decodes no rows.
    pub fn finish(self, schema: &SchemaRef) -> Result<(Vec<RecordBatch>, Bytes)> {
        let mut out = match self.out {
            Some((_, out)) => out,
            None => Self::writer(schema)?,
        };
        out.finish().map_err(overflow)?;
        Ok((self.local, out.into_inner().map_err(runtime)?.out.into()))
    }
}

pub(super) fn decode(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    if bytes.len() > BUDGET {
        return Err(invalid("SQL shuffle bucket exceeds byte budget"));
    }
    StreamReader::try_new(Cursor::new(bytes), None)
        .map_err(runtime)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(runtime)
}

pub(super) async fn exchange(
    lane: &Lane,
    cache: &Cache,
    id: &str,
    views: &[CatalogView],
    grants: &QueryGrants,
    observed: &Observed,
) -> Result<Buckets> {
    let bad = || invalid("invalid SQL shuffle assignment");
    let (own, key) = grants.shuffle().ok_or_else(bad)?;
    let fields = views
        .iter()
        .flat_map(|v| v.tables.values())
        .map(|(root, schema)| (root, schema))
        .collect::<Map<_, _>>();
    let schema = &fields.get(own).ok_or_else(bad)?.fields;
    let other = fields.keys().copied().find(|r| *r != own).ok_or_else(bad)?;
    let (first, last) = grants.stream_boundaries();
    if first == last || fields.len() != 2 || *key >= schema.len() {
        return Err(bad());
    }
    let projection = (0..schema.len()).collect::<Vec<_>>();
    let mut scans = grants.scan(Scan { root: own, projection: &projection, schema }, observed);
    let mut split = Split::new(*key, first);
    while let Some(page) = scans.try_next().await? {
        split.push(&page)?;
    }
    let (local, body) = split.finish(&tl_sql::arrow_schema(schema)?)?;
    let checksum =
        |root: &str, bytes: &[u8]| digest("sql-shuffle-v1", [id.as_bytes(), root.as_bytes(), bytes]);
    let hash = checksum(own, &body);
    let incoming = cache.shuffle(id, hash.clone(), body);
    let mut receipt = vec![0];
    receipt.extend_from_slice(hash.as_bytes());
    lane.send(Payload::Bytes(receipt.into())).await?;
    let (proof, bytes) =
        tokio::time::timeout(Duration::from_secs(60), incoming).await.map_err(runtime)?.map_err(runtime)?;
    if bytes.len() > BUDGET || checksum(other, &bytes) != proof {
        return Err(invalid("SQL shuffle receipt mismatch"));
    }
    let remote = decode(bytes)?;
    Ok(Buckets(Map::from([(own.clone(), local), (other.clone(), remote)])))
}

#[cfg(test)]
#[path = "../../tests/shuffle/mod.rs"]
mod tests;
