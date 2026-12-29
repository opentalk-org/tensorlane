//! Tables over blocks that somebody else stored, and small tables that share a pack.
use tl_core::{Map, Result};
use tl_graph::TypeSpec;
use tl_storage::Storage;
use tl_tables::{
    AdoptRequest, BlobRefs, BlobValue, StoredBlocks, TableStore, Tables, encode_chunk, table_version,
};
use tl_types::{BlockMeta, CommitMeta, Extent, NodeResult, NodeState, TableRoot};

use crate::support::*;

fn plain() -> tl_graph::Schema {
    schema(&[("id", TypeSpec::Int), ("text", TypeSpec::Str)])
}

/// Store pages as a worker does, one block for each.
async fn stored(
    store: &TableStore,
    scope: &str,
    pages: &[arrow_array::RecordBatch],
) -> (Vec<Extent>, Vec<BlockMeta>) {
    let mut pack = store.storage().pack(scope);
    let (mut extents, mut blocks) = (Vec::new(), Vec::new());
    for page in pages {
        let mut columns = Vec::new();
        for column in page.columns() {
            let chunk = encode_chunk(column.clone()).await.unwrap();
            extents.push(pack.push(chunk.data, chunk.hash).unwrap());
            columns.push(chunk.meta);
        }
        blocks.push(BlockMeta { rows: page.num_rows() as u64, columns });
    }
    pack.finish().await.unwrap();
    (extents, blocks)
}

async fn adopt(
    store: &TableStore,
    schema: &tl_graph::Schema,
    parts: &[(Vec<Extent>, Vec<BlockMeta>)],
    blobs: &BlobRefs,
) -> Result<TableRoot> {
    let parts: Vec<_> =
        parts.iter().map(|(extents, blocks)| StoredBlocks { extents, blocks, lineage: "op" }).collect();
    let request = AdoptRequest { scope: "main", schema, parts: &parts, blobs };
    store.adopt_blocks(request).await
}

#[tokio::test(flavor = "multi_thread")]
async fn adopted_blocks_are_a_table_without_any_request() {
    let Fixture { objects, store, .. } = &fixture(0);
    let part = async |from: i64, version| {
        let page = |start: i64| batch(&plain(), rows(start..start + 10, version).columns().to_vec());
        stored(store, "main", &[page(from), page(from + 10)]).await
    };
    let parts = [part(0, "a").await, part(20, "b").await];
    objects.take();
    let table = adopt(store, &plain(), &parts, &BlobRefs::new()).await.unwrap();
    assert_eq!(objects.take(), Requests::default());
    assert_eq!(table.rows, 40);
    let read = pairs(store, &table).await;
    assert_eq!((read[0].clone(), read[39].clone()), ((0, "a0".into()), (39, "b39".into())));

    // The statistics are those of the writer, so a filter skips all other blocks.
    objects.take();
    let filtered =
        tl_tables::ScanRequest { filter_hint: Some("id = 35".into()), ..request(&table, &plain()) };
    assert_eq!(collect(store, filtered).await.iter().map(|page| page.num_rows()).sum::<usize>(), 10);
    assert!(objects.take().gets <= 2);
    // It can go on like any other table.
    let more = tl_tables::EditOp::Append(batch(&plain(), rows(40..41, "c").columns().to_vec()));
    let edited = store.edit_table(&table, &plain(), &[more]).await.unwrap();
    assert_eq!(pairs(store, &edited).await.len(), 41);
}

#[tokio::test(flavor = "multi_thread")]
async fn adoption_refuses_what_it_cannot_prove() {
    let Fixture { store, .. } = &fixture(0);
    let page = rows(0..3, "a");
    let (extents, blocks) = stored(store, "main", std::slice::from_ref(&page)).await;
    let refused = async |schema: tl_graph::Schema, extents, blocks| {
        adopt(store, &schema, &[(extents, blocks)], &BlobRefs::new()).await.is_err()
    };
    assert!(refused(keyed(), extents.clone(), blocks.clone()).await, "nothing indexes the keys");
    assert!(refused(plain(), extents[..1].to_vec(), blocks.clone()).await);
    assert!(refused(plain(), extents.clone(), Vec::new()).await);
    let empty = vec![BlockMeta { rows: 0, ..blocks[0].clone() }];
    assert!(refused(plain(), extents.clone(), empty).await);
    let far = extents.iter().map(|extent| Extent { origin: 7, ..extent.clone() }).collect();
    assert!(refused(plain(), far, blocks.clone()).await);
    let (foreign, _) = stored(store, "other", &[page]).await;
    assert!(refused(plain(), foreign, blocks.clone()).await, "another scope has other readers");
    assert!(adopt(store, &plain(), &[(extents, blocks)], &BlobRefs::new()).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_adopted_table_finds_its_blobs() {
    let Fixture { store, .. } = &fixture(0);
    let media = schema(&[("file", TypeSpec::Blob)]);
    let data = noise(4, 200_000);
    let BlobValue::Stored { descriptor, key, extent } =
        store.write_blob_value("main", data.clone()).await.unwrap()
    else {
        panic!("a blob of this size is not inline")
    };
    let part = stored(store, "main", &[batch(&media, vec![descriptors(&[descriptor])])]).await;
    let table = adopt(store, &media, &[part], &Map::from([(key, extent)])).await.unwrap();
    let place = store.resolve_blob(&table, 0, &descriptor).await.unwrap();
    assert_eq!(store.storage().read(&[place]).await.unwrap(), [data]);
}

#[tokio::test(flavor = "multi_thread")]
async fn small_tables_and_the_metadata_share_one_upload() {
    let Fixture { objects, store, .. } = &fixture(0);
    let page = |version| batch(&plain(), rows(0..5, version).columns().to_vec());
    let proven = TableRoot { rows: 3, ..TableRoot::default() };
    let result = NodeResult { tables: Map::from([(String::new(), proven)]), ..NodeResult::default() };
    let node = NodeState { result, ..NodeState::default() };
    let meta = CommitMeta { nodes: Map::from([(target("t").node, node)]), ..CommitMeta::default() };
    let tables =
        vec![write(&plain(), vec![page("a")]), write(&plain(), vec![]), write(&plain(), vec![page("b")])];
    objects.take();
    let (roots, extent) = store.write_meta("main", meta.clone(), tables).await.unwrap();
    assert_eq!(objects.take(), Requests { puts: 1, ..Requests::default() });
    assert_eq!(roots.iter().map(|root| root.rows).collect::<Vec<_>>(), [5, 0, 5]);
    assert_eq!(pairs(store, &roots[2]).await[0], (0, "b0".into()));

    let commit = tl_types::Commit { meta_extent: Some(extent), ..commit([], "run") };
    objects.take();
    assert_eq!(*store.commit_meta(&commit).await.unwrap().unwrap(), meta);
    assert_eq!(objects.take().gets, 0, "the writer remembers it");
    let fresh = TableStore::new(
        store.storage().clone(),
        tl_objects::ObjectRouter::new(objects.clone()),
        std::sync::Arc::new(tl_refs::ObjectRefs::new(objects.clone())),
    );
    assert_eq!(*fresh.commit_meta(&commit).await.unwrap().unwrap(), meta);
    assert_eq!(objects.take().gets, 1);
    assert!(table_version(&roots[0]).unwrap() != table_version(&roots[2]).unwrap());
}
