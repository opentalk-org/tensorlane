use crate::commit::StoreCatalog;
use crate::fleet::SNAPSHOT_PATH;
use crate::objstore::Store;
use fg_model::edge::{CommitOp, commit_path};
use fg_model::ids::{Domain, Key};
use object_store::path::Path as ObjPath;
use tempfile::tempdir;

#[tokio::test]
async fn tags_roundtrip() {
    let cat = StoreCatalog::open_memory().await.unwrap();
    cat.set_tag("prod", "job-1").await.unwrap();
    assert_eq!(cat.tag_job("prod").await.unwrap(), Some("job-1".into()));
    cat.set_tag("prod", "job-2").await.unwrap();
    assert_eq!(cat.tag_job("prod").await.unwrap(), Some("job-2".into()));
    assert_eq!(cat.tag_job("missing").await.unwrap(), None);
}

#[tokio::test]
async fn snapshot_sqlite_and_restore_round_trip_with_commit_replay() {
    let dir = tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let db_path = dir.path().join("live.sqlite");
    let restore_path = dir.path().join("restored/cat.sqlite");
    assert!(!StoreCatalog::restore_sqlite(&store, &restore_path).await.unwrap());

    let cat = StoreCatalog::open(&db_path.display().to_string()).await.unwrap();
    let g1 = Key::derive(Domain::Group, &[b"snap-g1"]);
    let g2 = Key::derive(Domain::Group, &[b"snap-g2"]);
    let g3 = Key::derive(Domain::Group, &[b"snap-g3"]);
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 1, group: g1 }], 10)
        .await
        .unwrap();
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 2, group: g2 }], 20)
        .await
        .unwrap();
    cat.set_tag("latest", "job-snap").await.unwrap();

    let snap_seq = cat.snapshot_sqlite(&store).await.unwrap();
    assert_eq!(snap_seq, 2);
    assert!(store.head(&ObjPath::from(SNAPSHOT_PATH)).await.unwrap().is_some());
    assert!(store.head(&ObjPath::from(commit_path(1))).await.unwrap().is_none());
    assert!(store.head(&ObjPath::from(commit_path(2))).await.unwrap().is_some());

    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "s".into(), seq: 3, group: g3 }], 30)
        .await
        .unwrap();

    assert!(StoreCatalog::restore_sqlite(&store, &restore_path).await.unwrap());
    let restored = StoreCatalog::open(&restore_path.display().to_string()).await.unwrap();
    assert_eq!(restored.last_commit_seq().await.unwrap(), 2);
    assert_eq!(restored.source_groups("s").await.unwrap().len(), 2);
    assert_eq!(restored.tag_job("latest").await.unwrap(), Some("job-snap".into()));

    let _ = restored.takeover_and_replay(&store, "restorer", 40).await.unwrap();
    assert_eq!(restored.last_commit_seq().await.unwrap(), 4);
    assert_eq!(restored.source_groups("s").await.unwrap().len(), 3);
}
