use crate::{blobs::*, tables::tables};
use arrow_array::{
    ArrayRef, BinaryArray, RecordBatch,
    builder::{FixedSizeBinaryBuilder, ListBuilder},
};
use std::sync::Arc;
use tl_graph::{Field, LineageId, TypeSpec};

fn lists(rows: &[Vec<Option<[u8; 52]>>]) -> RecordBatch {
    let mut list = ListBuilder::new(FixedSizeBinaryBuilder::new(52));
    for row in rows {
        for value in row {
            if let Some(value) = value {
                list.values().append_value(value).unwrap();
            } else {
                list.values().append_null();
            }
        }
        list.append(true);
    }
    RecordBatch::try_from_iter([("audio", Arc::new(list.finish()) as ArrayRef)]).unwrap()
}

fn schema() -> Vec<Field> {
    let item = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    vec![Field::new("audio", TypeSpec::List(Box::new(item)))]
}

#[tokio::test]
async fn list_references_follow_visible_slices_and_omit_repeated_children() -> Result<()> {
    let (_dir, owner) = store()?;
    let data: Vec<_> = (0..3).map(|v| Bytes::from(vec![v; 65537])).collect();
    let values = owner.blobs(&data).await?;
    let get = |idx: usize| match values[idx] {
        Blob::Descriptor(d) => Some(d),
        _ => panic!(),
    };
    let batch = lists(&[vec![get(0)], vec![get(1), None, get(2), get(1)], vec![], vec![get(0)]]).slice(1, 2);
    tables(&owner).ingest(&LineageId("list".into()), &schema(), &batch).await?;
    for (bytes, expected) in data.iter().zip([0, 1, 1]) {
        let edges = owner.read(|tx, _| tx.page(Relation::Link, &format!("{}:", id(bytes)), ""))?;
        assert_eq!(edges.len(), expected, "missing or extraneous nested reference");
    }
    assert_eq!(owner.traffic().gets, 0);
    Ok(())
}

#[tokio::test]
async fn list_blob_identity_ignores_hints_but_preserves_boundaries_and_nulls() -> Result<()> {
    let (_dir, owner) = store()?;
    let Blob::Descriptor(d) = owner.blobs(&[Bytes::from(vec![7; 65537])]).await?[0] else { panic!() };
    let mut moved = d;
    moved[32..44].fill(0);
    let key = LineageId("clips".into());
    let initial = lists(&[vec![Some(d), None], vec![Some(d)]]);
    let first = tables(&owner).ingest(&key, &schema(), &initial).await?;
    let writes = owner.traffic().puts;
    let revised = lists(&[vec![Some(moved), None], vec![Some(d)]]);
    let next = tables(&owner).ingest(&key, &schema(), &revised).await?;
    assert_eq!(first, next, "nested physical hints changed logical identity");
    assert_eq!(owner.traffic().puts, writes);
    let before = owner.stats();
    let updated = tables(&owner).replace_column(&first, 0, 0, &[0], &revised.column(0).slice(0, 1)).await?;
    assert_eq!(updated, first);
    assert_eq!(owner.stats().writes - before.writes, 1, "rewrote hint-only change");
    assert_eq!(owner.traffic().puts, writes);
    let split = lists(&[vec![Some(d)], vec![None, Some(d)]]);
    assert_ne!(first, tables(&owner).ingest(&key, &schema(), &split).await?);
    let swapped = lists(&[vec![None, Some(d)], vec![Some(d)]]);
    assert_ne!(first, tables(&owner).ingest(&key, &schema(), &swapped).await?);
    Ok(())
}

#[tokio::test]
async fn conflicting_lengths_in_a_list_never_attach_a_prefix() -> Result<()> {
    let (_dir, owner) = store()?;
    let values = [Bytes::from(vec![7; 65537])];
    let Blob::Descriptor(d) = owner.blobs(&values).await?[0] else { panic!() };
    let mut bad = d;
    bad[45] ^= 1;
    let batch = lists(&[vec![Some(d), Some(bad)]]);
    let result = tables(&owner).ingest(&LineageId("corrupt".into()), &schema(), &batch).await;
    assert!(matches!(result, Err(Error::PlanStale)), "accepted conflicting descriptor lengths");
    let edges = owner.read(|tx, _| tx.page(Relation::Link, &format!("{}:", id(&values[0])), ""))?;
    assert!(edges.is_empty());
    Ok(())
}

#[tokio::test]
async fn inline_blob_limit_does_not_limit_bytes_columns() -> Result<()> {
    let (_dir, owner) = store()?;
    let binary = |len| {
        let bytes = vec![3; len];
        let payload = BinaryArray::from_iter_values([bytes]);
        RecordBatch::try_from_iter([("data", Arc::new(payload) as ArrayRef)]).unwrap()
    };
    let blob = vec![Field::new("data", TypeSpec::Blob)];
    let key = LineageId("audio".into());
    tables(&owner).ingest(&key, &blob, &binary(65_536)).await?;
    let requests = owner.traffic().requests;
    let large = binary(65_537);
    let result = tables(&owner).ingest(&key, &blob, &large).await;
    assert!(matches!(result, Err(Error::Schema(_))), "accepted oversized inline blob");
    assert_eq!(owner.traffic().requests, requests);
    tables(&owner).ingest(&key, &vec![Field::new("data", TypeSpec::Bytes)], &large).await?;
    Ok(())
}

#[tokio::test]
async fn null_binary_padding_is_not_a_visible_blob() -> Result<()> {
    use arrow_array::Array;
    let (_dir, owner) = store()?;
    let payload = BinaryArray::from_iter_values([vec![7; 65_537], vec![8; 1]]);
    let raw = payload.to_data().into_builder().nulls(Some(vec![false, true].into())).build().unwrap();
    let data = RecordBatch::try_from_iter([("v", Arc::new(BinaryArray::from(raw)) as ArrayRef)]).unwrap();
    let fields = vec![Field::new("v", TypeSpec::Nullable(Box::new(TypeSpec::Blob)))];
    let key = LineageId("padding".into());
    let root = tables(&owner).ingest(&key, &fields, &data).await?;
    let trimmed = BinaryArray::from(vec![None, Some(&[8][..])]);
    let clean = RecordBatch::try_from_iter([("v", Arc::new(trimmed) as ArrayRef)]).unwrap();
    assert_eq!(root, tables(&owner).ingest(&key, &fields, &clean).await?);
    Ok(())
}

#[tokio::test]
async fn scans_resolve_stored_bytes_in_bounded_batches() -> Result<()> {
    // Regression: SQL over a `bytes` column holding stored values failed with
    // "expected Binary, got FixedSizeBinary(52)".
    use arrow_array::{FixedSizeBinaryArray, cast::AsArray};
    let (_dir, owner) = store()?;
    let values: Vec<Bytes> = (0..3u8).map(|i| Bytes::from(vec![i; 30 << 20])).collect();
    let mut stored: Vec<Option<[u8; 52]>> = owner
        .blobs(&values)
        .await?
        .into_iter()
        .map(|b| match b {
            tl_pack::Blob::Descriptor(d) => Some(d),
            tl_pack::Blob::Inline(_) => None,
        })
        .collect();
    assert!(stored.iter().all(Option::is_some));
    stored.insert(1, None);
    let column = FixedSizeBinaryArray::try_from_sparse_iter_with_size(stored.into_iter(), 52).unwrap();
    let batch =
        RecordBatch::try_from_iter_with_nullable([("v", Arc::new(column) as ArrayRef, true)]).unwrap();
    let schema = vec![Field::new("v", TypeSpec::Nullable(Box::new(TypeSpec::Bytes)))];
    let parts = crate::descriptors::resolve_bytes(&owner, &schema, &[0], batch.clone()).await?;
    // 30 MiB values: two (or a value and a null) fit in 64 MiB, three never do.
    assert_eq!(parts.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [3, 1]);
    let read: Vec<Option<Vec<u8>>> = parts
        .iter()
        .flat_map(|p| {
            p.column(0).as_binary::<i32>().iter().map(|v| v.map(<[u8]>::to_vec)).collect::<Vec<_>>()
        })
        .collect();
    let want = [Some(values[0].to_vec()), None, Some(values[1].to_vec()), Some(values[2].to_vec())];
    assert_eq!(read, want);

    // One value beyond Binary's i32 offsets fails explicitly, never panics.
    let mut huge = [9u8; 52];
    huge[44..].copy_from_slice(&(3u64 << 30).to_le_bytes());
    let column = FixedSizeBinaryArray::try_from_iter([huge].into_iter()).unwrap();
    let batch = RecordBatch::try_from_iter([("v", Arc::new(column) as ArrayRef)]).unwrap();
    let schema = vec![Field::new("v", TypeSpec::Bytes)];
    let result = crate::descriptors::resolve_bytes(&owner, &schema, &[0], batch).await;
    assert!(matches!(&result, Err(Error::Definition(m)) if m.contains("2 GiB")), "{result:?}");
    Ok(())
}
