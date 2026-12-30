//! Results of earlier calls with equal arguments, found through the reuse index of the store.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, UInt64Array};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use tl_columns::{count_batch, visible_bytes};
use tl_core::{Hash, Map, Result, invalid, raw_hash, runtime};
use tl_exec::{ValueEntry, ValueIndex, ValueKey};
use tl_storage::Storage;
use tl_tables::{ReuseHit, ReuseQuery, ReuseSegment, TableStore, Tables, reuse_segments};
use tl_types::{Extent, RawHash};
use tokio::sync::{Mutex, oneshot};

use super::source::decode_ipc;
use super::tee::Extras;

/// Exact arguments of each stored result, which rule out a hash collision.
const KEY: &str = "__tl_arguments";
/// Results that wait for a common write.
const BUFFERED_ENTRIES: usize = 16_384;
const BUFFERED_BYTES: usize = 16 << 20;

/// Stands for arguments, and finds what one row costs to compute. Real ones are never hashed under this name.
const COST: &str = "value-cost";

/// A chunk on its way into a pack, and the arguments of its rows.
type Placed = (oneshot::Receiver<Extent>, Vec<RawHash>);

#[derive(Default)]
struct Buffer {
    entries: Map<Hash, Vec<ValueEntry>>,
    count: usize,
    bytes: usize,
    placed: Map<Hash, Vec<Placed>>,
    /// Index entries on their way into the same packs.
    listed: Vec<(ReuseSegment, oneshot::Receiver<Extent>)>,
    /// Whether some results have to be found again.
    required: bool,
}

/// New results go into the packs of the stage's own output, and are listed once those are durable.
pub(super) struct StoredValues {
    tables: TableStore,
    scope: String,
    /// Names the store and the scope, whose units may share results in flight.
    flight: String,
    /// The operation that computes the results. Their keys also stand for what all rows of a call share.
    op_hash: Hash,
    extras: Extras,
    most_bytes: usize,
    buffer: Mutex<Buffer>,
}

fn raw(digest: &str) -> Result<RawHash> {
    let byte = |i: usize| digest.get(2 * i..2 * i + 2).and_then(|pair| u8::from_str_radix(pair, 16).ok());
    let bytes: Option<Vec<u8>> = (0..32).map(byte).collect();
    let bytes = bytes.filter(|_| digest.len() == 64).ok_or_else(|| invalid("a value key is no digest"))?;
    bytes.try_into().map_err(|_| invalid("a value key is no digest"))
}

/// One chunk for entries with the same columns. A lost entry has no columns apart from its key.
fn encode(entries: &[&ValueEntry]) -> Result<Bytes> {
    let first = entries.first().ok_or_else(|| invalid("no values to store"))?;
    let values = if first.batch.num_rows() == 0 {
        count_batch(entries.len())?
    } else {
        concat_batches(first.batch.schema_ref(), entries.iter().map(|entry| &entry.batch)).map_err(runtime)?
    };
    let mut fields = vec![Arc::new(Field::new(KEY, DataType::Binary, false))];
    fields.extend(values.schema_ref().fields().iter().cloned());
    let keys: ArrayRef = Arc::new(BinaryArray::from_iter_values(entries.iter().map(|entry| &entry.key)));
    let columns = std::iter::once(keys).chain(values.columns().iter().cloned()).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(runtime)?;
    let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).map_err(runtime)?;
    writer.write(&batch).map_err(runtime)?;
    Ok(writer.into_inner().map_err(runtime)?.into())
}

/// The result at `row`, if its arguments are `key`.
fn decode(chunk: &RecordBatch, row: u64, key: &[u8]) -> Result<Option<RecordBatch>> {
    let keys = chunk.columns().first().and_then(|column| column.as_binary_opt::<i32>());
    let keys = keys.ok_or_else(|| invalid("stored values without their arguments"))?;
    let row = usize::try_from(row).ok().filter(|row| *row < keys.len());
    let row = row.ok_or_else(|| invalid("the reuse index points behind its values"))?;
    if keys.value(row) != key {
        return Ok(None);
    }
    if chunk.num_columns() == 1 {
        return count_batch(0).map(Some);
    }
    let columns: Vec<_> = (1..chunk.num_columns()).collect();
    Ok(Some(chunk.project(&columns).map_err(runtime)?.slice(row, 1)))
}

fn cost_key() -> ValueKey {
    ValueKey { digest: tl_core::digest(COST, [COST]), key: COST.as_bytes().into() }
}

impl StoredValues {
    /// Up to `bytes` of results wait for a common chunk. `store` names the store within this process.
    pub fn new(
        tables: TableStore,
        store: u64,
        scope: String,
        op_hash: Hash,
        extras: Extras,
        bytes: u64,
    ) -> Self {
        let most_bytes = usize::try_from(bytes).unwrap_or(BUFFERED_BYTES).min(BUFFERED_BYTES);
        let flight = format!("{store}/{scope}");
        Self { tables, scope, flight, op_hash, extras, most_bytes, buffer: Mutex::default() }
    }

    async fn add(&self, op_hash: &str, entries: &[ValueEntry], required: bool) -> Result<()> {
        let mut buffer = self.buffer.lock().await;
        buffer.required |= required;
        buffer.count += entries.len();
        buffer.bytes += entries.iter().map(|e| e.key.len() + visible_bytes(&e.batch)).sum::<usize>();
        buffer.entries.entry(op_hash.to_owned()).or_default().extend_from_slice(entries);
        if buffer.count >= BUFFERED_ENTRIES || buffer.bytes >= self.most_bytes {
            self.place(&mut buffer).await?;
        }
        Ok(())
    }

    /// Hand what is left to the writer of the output, with the index of it all. Has to happen before the output
    /// ends.
    pub async fn flush(&self) -> Result<()> {
        let mut buffer = self.buffer.lock().await;
        self.place(&mut buffer).await?;
        for (key, chunks) in std::mem::take(&mut buffer.placed) {
            let mut hits = Vec::new();
            for (place, inputs) in chunks {
                // Without a place the output has failed, which its end reports.
                let Ok(extent) = place.await else { return Ok(()) };
                let hit = |(row_idx, input_hash)| ReuseHit { input_hash, extent: extent.clone(), row_idx };
                hits.extend((0..).zip(inputs).map(hit));
            }
            for segment in reuse_segments(&key, "", &hits)? {
                let segment = segment.computed_by(&self.op_hash);
                let place = self.extras.push(segment.data.clone(), segment.hash).await;
                buffer.listed.push((segment, place));
            }
        }
        Ok(())
    }

    async fn place(&self, buffer: &mut Buffer) -> Result<()> {
        (buffer.count, buffer.bytes) = (0, 0);
        for (op_hash, entries) in std::mem::take(&mut buffer.entries) {
            // Entries with the same columns share a chunk.
            let mut chunks: Vec<Vec<&ValueEntry>> = Vec::new();
            for entry in &entries {
                let same =
                    |chunk: &&mut Vec<&ValueEntry>| chunk[0].batch.schema_ref() == entry.batch.schema_ref();
                match chunks.iter_mut().find(same) {
                    Some(chunk) => chunk.push(entry),
                    None => chunks.push(vec![entry]),
                }
            }
            for chunk in chunks {
                let inputs = chunk.iter().map(|entry| raw(&entry.digest)).collect::<Result<_>>()?;
                let data = encode(&chunk)?;
                let hash = raw_hash(&data);
                let place = self.extras.push(data, hash).await;
                buffer.placed.entry(op_hash.clone()).or_default().push((place, inputs));
            }
        }
        Ok(())
    }

    /// List the results of an output that is durable now. The index only saves work: without an entry, later
    /// runs compute again. Only what `commit_batch` promised is an error.
    pub async fn record(self) -> Result<()> {
        let Buffer { listed, required, .. } = self.buffer.into_inner();
        let mut segments = Vec::with_capacity(listed.len());
        for (segment, place) in listed {
            segments.push((segment, place.await.map_err(runtime)?));
        }
        let recorded = self.tables.list_reuse(&self.scope, segments).await;
        if required && !recorded? {
            return Err(runtime("other writers kept changing the reuse index"));
        }
        Ok(())
    }

    /// The index covers the whole store. Only what this scope wrote may be read here.
    fn is_own(&self, extent: &Extent) -> bool {
        extent.origin == 0 && extent.key.split('/').nth(1) == Some(&self.scope)
    }

    async fn probe(&self, op_hash: &str, keys: &[ValueKey]) -> Result<Vec<Option<RecordBatch>>> {
        let input_hashes = keys.iter().map(|key| raw(&key.digest)).collect::<Result<_>>()?;
        let query = ReuseQuery { op_hash: op_hash.to_owned(), answer_mark: String::new(), input_hashes };
        let mut hits = self.tables.probe_reuse(&query).await?;
        hits.iter_mut().for_each(|hit| *hit = hit.take().filter(|hit| self.is_own(&hit.extent)));
        let mut places: HashMap<(u64, String, u64), usize> = HashMap::new();
        let mut extents: Vec<Extent> = Vec::new();
        for ReuseHit { extent, .. } in hits.iter().flatten() {
            places.entry((extent.origin, extent.key.clone(), extent.offset)).or_insert_with(|| {
                extents.push(extent.clone());
                extents.len() - 1
            });
        }
        let chunks = self.tables.storage().read(&extents).await?;
        let chunks = chunks.into_iter().map(decode_ipc).collect::<Result<Vec<_>>>()?;
        let found = |(hit, key): (Option<ReuseHit>, &ValueKey)| {
            let Some(ReuseHit { extent, row_idx, .. }) = hit else { return Ok(None) };
            decode(&chunks[places[&(extent.origin, extent.key, extent.offset)]], row_idx, &key.key)
        };
        hits.into_iter().zip(keys).map(found).collect()
    }
}

impl ValueIndex for StoredValues {
    fn probe_batch<'a>(
        &'a self,
        op_hash: &'a str,
        keys: &'a [ValueKey],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        Box::pin(self.probe(op_hash, keys))
    }

    fn record_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.add(op_hash, entries, false))
    }

    /// The unit fails if one of them cannot be listed in the end.
    fn commit_batch<'a>(&'a self, op_hash: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.add(op_hash, entries, true))
    }

    fn flight_scope(&self) -> Option<&str> {
        Some(&self.flight)
    }

    fn measured<'a>(&'a self, op_hash: &'a str) -> BoxFuture<'a, Option<u64>> {
        Box::pin(async move {
            // Without it, the call is only measured again.
            let found = self.probe(op_hash, &[cost_key()]).await.ok()?.pop()??;
            let nanos = found.column(0).as_primitive_opt::<UInt64Type>()?;
            nanos.values().first().copied()
        })
    }

    fn remember<'a>(&'a self, op_hash: &'a str, ns: u64) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let column: ArrayRef = Arc::new(UInt64Array::from(vec![ns]));
            let ValueKey { digest, key } = cost_key();
            if let Ok(batch) = RecordBatch::try_from_iter([("ns", column)]) {
                let _lost = self.add(op_hash, &[ValueEntry { digest, key, batch }], false).await;
            }
        })
    }
}
