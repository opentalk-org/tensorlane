use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, FixedSizeBinaryBuilder, ListBuilder};
use arrow_array::{ArrayRef, BinaryArray, StructArray};
use arrow_schema::{DataType, Field as Column};
use bytes::Bytes;
use tl_columns::{BlobHint, blob_descriptor, read_blob_hint};
use tl_graph::{Field, Schema, TypeSpec};
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_storage::Storage;
use tl_tables::{BlobRefs, BlobValue, EditOp, TableStore, Tables, WriteContext};
use tl_types::{BlobKey, BlobLocation, TableRoot};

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

/// A table with the primary key `id` and a stored blob in every row.
async fn files(store: &TableStore, cells: &[[u8; 52]], refs: BlobRefs) -> (Schema, TableRoot) {
    let mut schema = blob_schema();
    schema[0].key = true;
    let rows = batch(&schema, vec![ints(0..cells.len() as i64), descriptors(cells)]);
    let table = store.write_table_with(write(&schema, vec![rows]), &context(1, refs)).await.unwrap();
    (schema, table)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blob_goes_with_the_last_row_that_shows_it() {
    let Fixture { store, .. } = &fixture(0);
    let (a, b, c) = (noise(1, 100_000), noise(2, 100_000), noise(3, 100_000));
    let (cells, refs) = store_blobs(store, &[a.clone(), b, a, c]).await;
    let (schema, table) = files(store, &cells, refs).await;
    let found = async |table: &TableRoot| {
        let mut found = Vec::new();
        for cell in [cells[0], cells[1], cells[3]] {
            let named = !store.find_blobs(table, 1, &descriptors(&[cell])).await.unwrap().is_empty();
            let shown = !store.shown_blobs(table, 1, &descriptors(&[cell])).await.unwrap().is_empty();
            assert_eq!((named, store.resolve_blob(table, 1, &cell).await.is_ok()), (shown, shown));
            found.push(shown);
        }
        found
    };
    let edit = async |table: &TableRoot, ops: &[EditOp]| store.edit_table(table, &schema, ops).await.unwrap();
    assert_eq!(found(&table).await, [true, true, true]);
    let by_key = EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["1".into()] };
    let table = edit(&table, &[by_key]).await;
    assert_eq!(found(&table).await, [true, false, true]);
    // Another row has the same file.
    let table = edit(&table, &[EditOp::DeleteId { rows: vec![0] }]).await;
    assert_eq!(found(&table).await, [true, false, true]);
    // The file of a deleted row is in a new one.
    let again = EditOp::Append(batch(&schema, vec![ints([9]), descriptors(&[cells[3]])]));
    let table = edit(&table, &[EditOp::DeleteId { rows: vec![3] }, again]).await;
    assert_eq!(found(&table).await, [true, false, true]);
    let table = edit(&table, &[EditOp::DeleteId { rows: vec![2, 4] }]).await;
    assert_eq!((table.rows, found(&table).await), (0, vec![false; 3]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upsert_can_repeat_stored_blobs_but_not_replace_them() {
    let Fixture { store, .. } = &fixture(0);
    let (cells, refs) = store_blobs(store, &[noise(1, 100_000), noise(2, 100_000)]).await;
    let mut schema =
        crate::support::schema(&[("id", TypeSpec::Int), ("file", TypeSpec::Blob), ("size", TypeSpec::Int)]);
    schema[0].key = true;
    let rows = |ids: [i64; 2], cells: [[u8; 52]; 2], sizes: [i64; 2]| {
        batch(&schema, vec![ints(ids), descriptors(&cells), ints(sizes)])
    };
    let first = write(&schema, vec![rows([0, 1], [cells[0], cells[1]], [0, 0])]);
    let table = store.write_table_with(first, &context(1, refs)).await.unwrap();
    let edit = async |op: EditOp| store.edit_table(&table, &schema, &[op]).await;
    // In another order than the table has.
    let (same, other) = ([cells[1], cells[0]], [cells[0], cells[1]]);
    let by_key = |cells| EditOp::Upsert { key_col: "id".into(), batch: rows([1, 0], cells, [20, 10]) };
    let by_id = |cells| EditOp::UpsertId { rows: vec![1, 0], batch: rows([1, 0], cells, [20, 10]) };
    for op in [by_key(same), by_id(same)] {
        let table = edit(op).await.unwrap();
        let found = read(store, request(&table, &schema)).await;
        assert_eq!(found.column(1).to_data(), descriptors(&cells).to_data());
        assert_eq!(found.column(2).to_data(), ints([10, 20]).to_data());
        assert!(store.resolve_blob(&table, 1, &cells[0]).await.is_ok());
    }
    for op in [by_key(other), by_id(other)] {
        let error = edit(op).await.unwrap_err();
        assert!(error.to_string().contains("cannot replace values of file"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_column_tells_how_many_rows_have_inline_blobs() {
    let Fixture { store, .. } = &fixture(0);
    let (cells, refs) = store_blobs(store, &[noise(1, 100_000)]).await;
    let (schema, stored) = files(store, &cells, refs).await;
    assert_eq!(store.inline_rows(&stored, 1).await.unwrap(), 0);
    let inline: ArrayRef = Arc::new(BinaryArray::from_iter_values([b"a", b"b"]));
    let more = batch(&schema, vec![ints([5, 6]), inline]);
    let both = store.edit_table(&stored, &schema, &[EditOp::Append(more.clone())]).await.unwrap();
    assert_eq!((both.rows, store.inline_rows(&both, 1).await.unwrap()), (3, 2));
    let plain = store.write_table(write(&schema, vec![more])).await.unwrap();
    assert_eq!(store.inline_rows(&plain, 1).await.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn blobs_inside_of_lists_and_records_count_by_their_layout() {
    let Fixture { store, .. } = &fixture(0);
    let (cells, refs) = store_blobs(store, &[noise(1, 100_000)]).await;
    let small: ArrayRef = Arc::new(BinaryArray::from_iter_values([b"a"]));
    let record = TypeSpec::Record("Entry".into(), vec![Field::new("file", TypeSpec::Blob)]);
    let item = |layout| Column::new("item", layout, false);
    let inline = |values: &[&[u8]]| -> ArrayRef {
        let mut list = ListBuilder::new(BinaryBuilder::new()).with_field(item(DataType::Binary));
        values.iter().for_each(|value| list.values().append_value(value));
        list.append(true);
        Arc::new(list.finish())
    };
    let layout = DataType::FixedSizeBinary(52);
    let mut list = ListBuilder::new(FixedSizeBinaryBuilder::new(52)).with_field(item(layout));
    list.values().append_value(cells[0]).unwrap();
    list.append(true);
    let entry = |values: ArrayRef| {
        let field = Arc::new(Column::new("file", values.data_type().clone(), false));
        Arc::new(StructArray::from(vec![(field, values)])) as ArrayRef
    };
    let lists = [Arc::new(list.finish()), inline(&[b"a"]), inline(&[])];
    let entries = [descriptors(&cells), small, descriptors(&cells)].map(entry);
    for (ty, [stored, inline, other]) in
        [(TypeSpec::List(Box::new(TypeSpec::Blob)), lists), (record, entries)]
    {
        let schema = crate::support::schema(&[("files", ty)]);
        let row = |values: &ArrayRef| batch(&schema, vec![values.clone()]);
        let context = context(0, refs.clone());
        let table = store.write_table_with(write(&schema, vec![row(&stored)]), &context).await.unwrap();
        assert_eq!(store.inline_rows(&table, 0).await.unwrap(), 0);
        let add = async |table: &TableRoot, values| {
            store.edit_table_with(table, &schema, &[EditOp::Append(row(values))], &context).await.unwrap()
        };
        // An empty list is in no layout, whatever its block has.
        let table = add(&table, &other).await;
        assert_eq!(store.inline_rows(&table, 0).await.unwrap(), 0);
        let table = add(&table, &inline).await;
        assert_eq!((table.rows, store.inline_rows(&table, 0).await.unwrap()), (3, 1));
        let plain = store.write_table(write(&schema, vec![row(&inline)])).await.unwrap();
        assert_eq!(store.inline_rows(&plain, 0).await.unwrap(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_is_never_taken_for_another_one() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (one, two) = (noise(1, 100_000), noise(2, 100_000));
    store.hold_blob("main", one.clone(), 60_000).await.unwrap();
    let name = |data: &Bytes| RefKeys::pending_blob(&blake3::hash(data).to_hex());
    // The record of one upload under the name of the other.
    let record = refs.get(&name(&one)).await.unwrap().body;
    assert!(refs.cas(&name(&two), None, record).await.unwrap());
    assert!(store.hold_blob("main", two.clone(), 60_000).await.is_err());
    assert!(store.held_blob(blake3::hash(&two).as_bytes()).await.is_err());
}
