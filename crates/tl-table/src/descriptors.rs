//! Catalog-backed descriptor work: refresh location hints in one snapshot
//! and resolve stored bytes for local readers.
use arrow_array::{Array, ArrayRef, cast::AsArray};
use std::sync::Arc;
use tl_columns::{blob_leaves, walk_blobs};
use tl_core::{Error, Map, Result, invalid};
use tl_owner::Owner;
use tl_pack::References;
use tl_storage::ObjectStore;

// Arrow equality includes every descriptor byte. Resolve hints across the
// projected block in a single authorized snapshot before exposing its values.
pub fn refresh_descriptors<S: ObjectStore>(store: &Owner<S>, columns: &mut [ArrayRef]) -> Result<()> {
    let mut visible = columns
        .iter()
        .flat_map(blob_leaves)
        .enumerate()
        .flat_map(|(leaf, (values, rows))| rows.map(move |i| (leaf, i, values)))
        .peekable();
    if visible.peek().is_none() {
        return Ok(());
    }
    let mut replacements = store.read(move |tx, fence| {
        let mut replacements = Map::new();
        let mut batch = Vec::new();
        while visible.peek().is_some() {
            let mut refs = References::default();
            for (column, i, values) in visible.by_ref().take(4096) {
                let slot = refs.insert_descriptor(values.value(i))?;
                batch.push((column, i, values, slot));
            }
            let hints = tl_owner::blob_hints(&refs, tx, fence.id())?;
            for (column, i, values, slot) in batch.drain(..) {
                let hint = hints[slot].ok_or_else(|| Error::VersionGone("missing artifact".into()))?;
                if values.value(i)[32..44] != hint {
                    let bytes = replacements.entry(column).or_insert_with(|| values.value_data().to_vec());
                    bytes[i * 52 + 32..i * 52 + 44].copy_from_slice(&hint);
                }
            }
        }
        Ok(replacements)
    })?;
    if !replacements.is_empty() {
        let mut next = 0;
        for column in columns {
            if let Some(updated) = walk_blobs(column, &mut Vec::new(), &mut |_, _| {
                let bytes = replacements.remove(&next);
                next += 1;
                bytes
            }) {
                *column = updated;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/descriptor_hints.rs"]
mod descriptor_hints;

/// Most resolved content one batch carries when a reader expects bytes.
const RESOLVED: u64 = 64 << 20;

/// A `bytes` column keeps values above the inline limit as descriptors.
/// Local readers (SQL, worker inputs) receive the content instead, split so
/// a batch holds at most `RESOLVED` resolved bytes (at least one row).
/// Byte values nested in lists or records stay descriptors: workers resolve
/// them lazily, and SQL rejects the layout rather than reading descriptors.
pub(crate) async fn resolve_bytes<S: ObjectStore>(
    store: &Owner<S>,
    schema: &tl_graph::Schema,
    projection: &[usize],
    batch: arrow_array::RecordBatch,
) -> Result<Vec<arrow_array::RecordBatch>> {
    use tl_graph::TypeSpec;
    let stored = projection
        .iter()
        .enumerate()
        .filter(|&(j, &i)| {
            schema.get(i).is_some_and(|f| {
                matches!(&f.ty, TypeSpec::Bytes)
                    || matches!(&f.ty, TypeSpec::Nullable(inner) if **inner == TypeSpec::Bytes)
            }) && matches!(batch.column(j).data_type(), arrow_schema::DataType::FixedSizeBinary(52))
        })
        .map(|(j, _)| j)
        .collect::<Vec<_>>();
    if stored.is_empty() {
        return Ok(vec![batch]);
    }
    let size = |row: usize| -> u64 {
        stored
            .iter()
            .map(|&j| {
                let column = batch.column(j).as_fixed_size_binary();
                if column.is_null(row) {
                    0
                } else {
                    u64::from_le_bytes(column.value(row)[44..].try_into().unwrap())
                }
            })
            .sum()
    };
    let mut out = Vec::new();
    let mut start = 0;
    while start < batch.num_rows() {
        let mut end = start + 1;
        let mut bytes = size(start);
        while end < batch.num_rows() && bytes + size(end) <= RESOLVED {
            bytes += size(end);
            end += 1;
        }
        // Binary offsets are i32: one value past that cannot be delivered
        // as content by SQL or a scan (workers still read it lazily).
        if bytes > i32::MAX as u64 {
            return Err(invalid(format!(
                "a stored bytes value of {bytes} bytes exceeds the 2 GiB limit for scanned content"
            )));
        }
        let part = batch.slice(start, end - start);
        let mut columns = part.columns().to_vec();
        for &j in &stored {
            let column = part.column(j).as_fixed_size_binary();
            let wanted = (0..column.len())
                .filter(|&r| column.is_valid(r))
                .map(|r| column.value(r).try_into().map_err(|_| Error::PlanStale))
                .collect::<Result<Vec<[u8; 52]>>>()?;
            let mut values = store.read_blobs(&wanted).await?.into_iter();
            let resolved = (0..column.len())
                .map(|r| {
                    if column.is_valid(r) {
                        values.next().map(Some).ok_or(Error::PlanStale)
                    } else {
                        Ok(None)
                    }
                })
                .collect::<Result<Vec<Option<bytes::Bytes>>>>()?;
            columns[j] = Arc::new(arrow_array::BinaryArray::from_iter(resolved.iter().map(|v| v.as_deref())));
        }
        let fields = part
            .schema()
            .fields()
            .iter()
            .zip(&columns)
            .map(|(f, a)| Arc::new(f.as_ref().clone().with_data_type(a.data_type().clone())))
            .collect::<Vec<_>>();
        let schema = Arc::new(arrow_schema::Schema::new(fields));
        out.push(arrow_array::RecordBatch::try_new(schema, columns).map_err(tl_core::runtime)?);
        start = end;
    }
    Ok(out)
}
