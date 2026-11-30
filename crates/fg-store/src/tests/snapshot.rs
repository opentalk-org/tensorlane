use super::*;
use futures::future::try_join_all;
use object_store::memory::InMemory;
use std::sync::Arc;

#[tokio::test]
async fn head_advances_by_conditional_write_only() -> Result<()> {
    let store = Store::new(Arc::new(InMemory::new()), "memory:///")?;
    let racers = try_join_all((1..=8).map(|seq| advance(&store, seq))).await?;
    assert_eq!(head(&store).await?.map(|h| h.0), Some(8), "the newest racer wins: {racers:?}");
    assert!(!advance(&store, 5).await?, "an older snapshot never moves the head back");
    let dir = tempfile::tempdir().unwrap();
    let cat = Catalog::open(dir.path().join("c").to_str().unwrap()).await?;
    cat.create_table("kept").await?;
    snapshot(&cat, &store, 9).await?;
    cat.create_table("after").await.and(snapshot(&cat, &store, 4).await)?; // an older snapshot, not the head
    let back = Catalog::open(restore(&store, dir.path()).await?.unwrap().to_str().unwrap()).await?;
    assert!(back.table_id("kept").await?.is_some() && back.table_id("after").await?.is_none(), "head 9 kept");
    assert_eq!(restore(&Store::new(Arc::new(InMemory::new()), "memory:///")?, dir.path()).await?, None);
    Ok(())
}

#[tokio::test]
async fn reconcile_overwrites_lance_past_the_head() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let at = |n| s.dir.path().join(n).to_str().unwrap().to_owned();
    let (store, cat) = (Store::new(Arc::new(s.faults.clone()), &s.url)?, Catalog::open(&at("c")).await?);
    let t = cat.create_table("t").await?;
    let ids: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["a"]));
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", ids)])?;
    let files = try_join_all((16..19).map(|i| tables::write_fragment(&store, t, FileId(i), &rows))).await?;
    for (file, round) in files.iter().cloned().zip(1..) {
        let change = crate::tables::Change { table: t, files: vec![file], deletes: vec![], job: None };
        crate::commit::commit(&store, &cat, &[change]).await?;
        let path = manifest_path(&store, t, round); // until S-data writes fg.round
        let mut m = read_manifest(store.lance(), &path, None).await.ctx("read")?;
        m.table_metadata.insert("fg.round".into(), round.to_string());
        write_manifest_file_to_path(store.lance(), &mut m, None, &path, None).await.ctx("tag")?;
        snapshot(&cat, &store, 4 - round).await?; // only round 1's snapshot becomes the head
    }
    store.delete(vec![files[2].path.clone()]).await?;
    let back = Catalog::open(restore(&store, s.dir.path()).await?.unwrap().to_str().unwrap()).await?;
    assert_eq!(reconcile(&store, &back).await?, 1, "round 2 adopted, round 3 lost a file");
    assert_eq!(back.head_row(t).await?.map(|h| (h.version, h.lance)), Some((2, 2)));
    assert_eq!(back.files(t, 2).await?.iter().map(|f| f.id.0).collect::<Vec<_>>(), [16, 17]);
    assert_eq!((back.reserve("files", 1).await?.start, back.reserve("rounds", 1).await?.start), (19, 4));
    let at = async |v| read_manifest(store.lance(), &manifest_path(&store, t, v), None).await.unwrap();
    assert_eq!(at(3).await.fragments, at(2).await.fragments, "version 3 rewritten with the head");
    Ok(())
}
