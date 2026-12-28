use bytes::Bytes;
use tl_columns::{BlobHint, blob_descriptor, read_blob_hint};
use tl_graph::{Schema, TypeSpec};
use tl_storage::Storage;
use tl_tables::{BlobRefs, BlobValue, EditOp, TableStore, Tables, WriteContext};
use tl_types::{BlobKey, BlobLocation};

use crate::support::*;

fn blob_schema() -> Schema {
    schema(&[("id", TypeSpec::Int), ("file", TypeSpec::Blob)])
}

/// Descriptors and locations of values that are too large to be inline.
async fn store_blobs(store: &TableStore, values: &[Bytes]) -> (Vec<[u8; 52]>, BlobRefs) {
    let stored = store.write_blob_values("main", values.to_vec()).await.unwrap();
    let parts = stored.into_iter().map(|value| match value {
        BlobValue::Stored { descriptor, key, extent } => (descriptor, (key, extent)),
        BlobValue::Inline(_) => panic!("stored inline"),
    });
    parts.unzip()
}

fn context(column: usize, refs: BlobRefs) -> WriteContext {
    WriteContext { blobs: [(column, refs)].into(), ..WriteContext::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn blobs_are_stored_by_size() {
    let Fixture { objects, store, .. } = &fixture(0);
    let small = noise(1, 64 << 10);
    assert_eq!(store.write_blob_value("main", small.clone()).await.unwrap(), BlobValue::Inline(small));
    assert_eq!(objects.take().puts, 0);
    let (medium, large) = (noise(2, (64 << 10) + 1), noise(3, (4 << 20) + 1));
    let values = [medium.clone(), noise(4, 4 << 20), medium.clone(), large.clone(), large.clone()];
    let (descriptors, refs) = store_blobs(store, &values).await;
    assert_eq!((objects.take().puts, refs.len()), (2, 3), "one pack and one object");
    assert_eq!((descriptors[0], descriptors[3]), (descriptors[2], descriptors[4]));
    for ((key, blob), value) in refs
        .iter()
        .map(|entry| (entry, values.iter().find(|v| blake3::hash(v).as_bytes() == &entry.0.blake3).unwrap()))
    {
        let descriptor = descriptors[values.iter().position(|v| v == value).unwrap()];
        let hint = read_blob_hint(&descriptor).unwrap();
        match (&blob.location, hint) {
            (
                BlobLocation::Packed { pack_id, offset, .. },
                BlobHint::Packed { offset: hinted, pack_tag, .. },
            ) => {
                assert_eq!((key.gen_or_0, *offset, *pack_id as u16), (0, hinted.into(), pack_tag));
            }
            (BlobLocation::Standalone { key: object, .. }, BlobHint::Standalone { generation, .. }) => {
                assert!(generation == key.gen_or_0 && generation > 0 && generation < 1 << 48);
                assert!(object.ends_with(&format!("-{generation}.blob")));
            }
            other => panic!("{other:?}"),
        }
    }
    let again = store_blobs(store, &[large]).await.1;
    assert!(!refs.contains_key(again.keys().next().unwrap()), "every upload has a generation of its own");
}

#[tokio::test(flavor = "multi_thread")]
async fn descriptors_pass_through_without_reading_payload() {
    let Fixture { objects, store, .. } = &fixture(0);
    let values = [noise(1, 100_000), noise(2, 5 << 20), noise(3, 200_000)];
    let (cells, refs) = store_blobs(store, &values).await;
    let schema = blob_schema();
    let source = batch(&schema, vec![ints(0..3), descriptors(&cells)]);
    assert!(store.write_table(write(&schema, vec![source.clone()])).await.is_err(), "locations are required");
    let table =
        store.write_table_with(write(&schema, vec![source]), &context(1, refs.clone())).await.unwrap();

    // Forward two of the cells to another table, in another column.
    let forwarded = read(store, request(&table, &schema)).await.column(1).slice(1, 2);
    objects.take();
    let passed = store.pass_through_blobs(store, &table, 1, &forwarded).await.unwrap();
    assert_eq!((passed.len(), objects.take().gets), (2, 0));
    let only = crate::support::schema(&[("copy", TypeSpec::Blob)]);
    let rows = batch(&only, vec![forwarded.clone()]);
    let copy = store.write_table_with(write(&only, vec![rows]), &context(0, passed)).await.unwrap();
    assert_eq!(objects.take().puts, 1, "no blob is uploaded again");
    let cells_back = read(store, request(&copy, &only)).await;
    assert_eq!(cells_back.column(0).to_data(), forwarded.to_data(), "cells keep their bytes");
    for (cell, value) in cells[1..].iter().zip(&values[1..]) {
        let extent = store.resolve_blob(&copy, 0, cell).await.unwrap();
        assert_eq!(&store_read(store, extent).await, value);
    }
    assert!(store.resolve_blob(&copy, 0, &cells[0]).await.is_err());
    // A descriptor without a usable hint is found by its hash.
    let extent = store.resolve_blob(&copy, 0, &blob_descriptor(&values[1])).await.unwrap();
    assert_eq!(store_read(store, extent).await, values[1]);

    // An append needs locations for new blobs and finds those it already has.
    let more = |cell| EditOp::Append(batch(&schema, vec![ints([9]), descriptors(&[cell])]));
    let grown = store.edit_table(&table, &schema, &[more(cells[0])]).await.unwrap();
    assert_eq!(grown.rows, 4);
    let (new, new_refs) = store_blobs(store, &[noise(8, 70_000)]).await;
    assert!(store.edit_table(&table, &schema, &[more(new[0])]).await.is_err());
    let grown = store.edit_table_with(&table, &schema, &[more(new[0])], &context(1, new_refs)).await.unwrap();
    assert_eq!(
        store_read(store, store.resolve_blob(&grown, 1, &new[0]).await.unwrap()).await,
        noise(8, 70_000)
    );
    let known: Vec<BlobKey> = refs.into_keys().collect();
    assert_eq!(known.len(), 3);
}

async fn store_read(fixture_store: &TableStore, extent: tl_types::Extent) -> Bytes {
    fixture_store.storage().read(&[extent]).await.unwrap().pop().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blob_never_overwrites_another() {
    let Fixture { objects, store, .. } = &fixture(0);
    let value = noise(1, 5 << 20);
    objects.take_names(2);
    let (cells, refs) = store_blobs(store, std::slice::from_ref(&value)).await;
    assert_eq!((objects.take().puts, objects.keys("blobs/").await.len()), (3, 1), "a free name was found");
    let schema = crate::support::schema(&[("file", TypeSpec::Blob)]);
    let table = write(&schema, vec![batch(&schema, vec![descriptors(&cells)])]);
    let table = store.write_table_with(table, &context(0, refs)).await.unwrap();
    assert_eq!(store_read(store, store.resolve_blob(&table, 0, &cells[0]).await.unwrap()).await, value);
    objects.take_names(u64::MAX);
    assert!(store.write_blob_value("main", value).await.is_err());
}
