use crate::auth::mint;
use crate::commit::StoreCatalog;
use crate::fleet::{ChainRow, JobRow, LinkRow, SNAPSHOT_PATH, ValueRow, ViewRow};
use crate::objstore::Store;
use fg_model::edge::{CommitOp, commit_path};
use fg_model::ids::{Domain, Key};
use fg_model::record::Time;
use fg_model::rpc::TokenKind;
use object_store::path::Path as ObjPath;

fn sample_job(id: &str, state: &str, project: &str, started_us: i64) -> JobRow {
    JobRow {
        id: id.into(),
        state: state.into(),
        project: project.into(),
        meta_json: format!(r#"{{"target":"{id}"}}"#),
        started_us,
        finished_us: None,
        pinned: false,
    }
}

#[tokio::test]
async fn jobs_crud_pin_and_fail_unfinished() {
    let cat = StoreCatalog::open_memory().await.unwrap();
    assert_eq!(cat.get_job("missing").await.unwrap(), None);

    let j1 = sample_job("job-1", "succeeded", "proj-a", 100);
    let j2 = sample_job("job-2", "running", "proj-a", 200);
    let j3 = sample_job("job-3", "queued", "proj-b", 300);
    let j4 = sample_job("job-4", "cancelled", "proj-b", 400);
    for j in [&j1, &j2, &j3, &j4] {
        cat.save_job(j).await.unwrap();
    }

    assert_eq!(cat.get_job("job-1").await.unwrap(), Some(j1.clone()));
    assert_eq!(
        cat.list_jobs(None, 2).await.unwrap().iter().map(|j| j.id.as_str()).collect::<Vec<_>>(),
        vec!["job-4", "job-3"]
    );
    assert_eq!(
        cat.list_jobs(Some("proj-a"), 10).await.unwrap().iter().map(|j| j.id.as_str()).collect::<Vec<_>>(),
        vec!["job-2", "job-1"]
    );

    assert!(cat.pin_job("job-1", true).await.unwrap());
    assert!(!cat.pin_job("nope", true).await.unwrap());
    assert!(cat.get_job("job-1").await.unwrap().unwrap().pinned);

    let failed = cat.fail_unfinished_jobs(999).await.unwrap();
    assert_eq!(failed, 2);
    assert_eq!(cat.get_job("job-1").await.unwrap().unwrap().state, "succeeded");
    assert_eq!(cat.get_job("job-4").await.unwrap().unwrap().state, "cancelled");
    for id in ["job-2", "job-3"] {
        let j = cat.get_job(id).await.unwrap().unwrap();
        assert_eq!(j.state, "failed");
        assert_eq!(j.finished_us, Some(999));
    }
}

#[tokio::test]
async fn tokens_crud_and_revoke() {
    let cat = StoreCatalog::open_memory().await.unwrap();
    let (mut t1, _) = mint(TokenKind::Owner, None, &[], None);
    let (mut t2, _) = mint(TokenKind::Node, Some("acme"), &["gpu-*".into()], Some(r#"{"ops":["embed"]}"#));
    t1.created = Time(10);
    t2.created = Time(20);

    cat.save_token(&t1).await.unwrap();
    cat.save_token(&t2).await.unwrap();
    assert_eq!(cat.get_token(&t1.id).await.unwrap(), Some(t1.clone()));
    assert_eq!(cat.list_tokens().await.unwrap(), vec![t1.clone(), t2.clone()]);

    assert!(cat.revoke_token(&t2.id, 500).await.unwrap());
    assert!(!cat.revoke_token(&t2.id, 600).await.unwrap());
    assert!(!cat.revoke_token("tok-missing", 600).await.unwrap());
    assert_eq!(cat.get_token(&t2.id).await.unwrap().unwrap().revoked, Some(Time(500)));
}

#[tokio::test]
async fn secrets_and_stores_crud() {
    let cat = StoreCatalog::open_memory().await.unwrap();
    cat.set_secret("api_key", b"sealed-v1").await.unwrap();
    cat.set_secret("db_pass", b"sealed-db").await.unwrap();
    cat.set_secret("api_key", b"sealed-v2").await.unwrap();
    assert_eq!(
        cat.list_secrets().await.unwrap(),
        vec![("api_key".into(), b"sealed-v2".to_vec()), ("db_pass".into(), b"sealed-db".to_vec())]
    );
    assert!(cat.rm_secret("api_key").await.unwrap());
    assert!(!cat.rm_secret("api_key").await.unwrap());
    assert_eq!(cat.list_secrets().await.unwrap().len(), 1);

    cat.set_store("s3://bucket-b", r#"{"region":"us-east-1"}"#).await.unwrap();
    cat.set_store("s3://bucket-a", r#"{"region":"eu-west-1"}"#).await.unwrap();
    assert_eq!(
        cat.list_stores().await.unwrap(),
        vec![
            ("s3://bucket-a".into(), r#"{"region":"eu-west-1"}"#.into()),
            ("s3://bucket-b".into(), r#"{"region":"us-east-1"}"#.into()),
        ]
    );
    assert!(cat.rm_store("s3://bucket-a").await.unwrap());
    assert!(!cat.rm_store("s3://bucket-a").await.unwrap());
    assert_eq!(cat.list_stores().await.unwrap().len(), 1);
}

#[tokio::test]
async fn chains_links_views_tags_values_crud() {
    let cat = StoreCatalog::open_memory().await.unwrap();

    let chain = ChainRow {
        call_key: "ck-1".into(),
        op_key: "op-1".into(),
        kind: "stream".into(),
        status: "open".into(),
        links: 2,
        seed: 42,
    };
    cat.save_chain(&chain).await.unwrap();
    assert_eq!(cat.load_chain("ck-1").await.unwrap(), Some(chain));
    assert_eq!(cat.load_chain("ck-none").await.unwrap(), None);

    let l1 = LinkRow {
        call_key: "ck-1".into(),
        k: 1,
        link_key: "lk-1".into(),
        prev_state: "st-0".into(),
        state: Some("st-1".into()),
        input_digest: "dig-1".into(),
    };
    let l0 = LinkRow {
        call_key: "ck-1".into(),
        k: 0,
        link_key: "lk-0".into(),
        prev_state: "init".into(),
        state: None,
        input_digest: "dig-0".into(),
    };
    cat.save_link(&l1).await.unwrap();
    cat.save_link(&l0).await.unwrap();
    assert_eq!(cat.load_links("ck-1").await.unwrap(), vec![l0, l1]);

    let v1 = ViewRow { name: "top".into(), sql: "SELECT * FROM x".into(), params: "{}".into() };
    let v2 = ViewRow { name: "all".into(), sql: "SELECT 1".into(), params: r#"{"k":1}"#.into() };
    cat.save_view(&v1).await.unwrap();
    cat.save_view(&v2).await.unwrap();
    assert_eq!(cat.list_views().await.unwrap(), vec![v2, v1]);
    assert!(cat.drop_view("top").await.unwrap());
    assert!(!cat.drop_view("top").await.unwrap());
    assert_eq!(cat.list_views().await.unwrap().len(), 1);

    cat.set_tag("prod", "job-1").await.unwrap();
    cat.set_tag("prod", "job-2").await.unwrap();
    assert_eq!(cat.tag_job("prod").await.unwrap(), Some("job-2".into()));
    assert_eq!(cat.tag_job("missing").await.unwrap(), None);

    let val = ValueRow {
        name: "metric".into(),
        op_key: "op-m".into(),
        call_key: "ck-m".into(),
        payload: vec![1, 2, 3],
    };
    cat.set_value(&val).await.unwrap();
    assert_eq!(cat.get_value("metric").await.unwrap(), Some(val));
    assert_eq!(cat.get_value("missing").await.unwrap(), None);
}

#[tokio::test]
async fn snapshot_sqlite_and_restore_round_trip_with_commit_replay() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let restore_path = dir.path().join("restored/catalog.sqlite");

    // No snapshot yet -> restore returns Ok(false).
    assert!(!StoreCatalog::restore_sqlite(&store, &restore_path).await.unwrap());

    let db_path = dir.path().join("live/catalog.sqlite");
    tokio::fs::create_dir_all(db_path.parent().unwrap()).await.unwrap();
    let cat = StoreCatalog::open(&db_path.display().to_string()).await.unwrap();

    // Commit 3 CBOR records + populate control-plane state.
    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let g2 = Key::derive(Domain::Group, &[b"g2"]);
    let g3 = Key::derive(Domain::Group, &[b"g3"]);
    for (seq, g) in [(1, g1), (2, g2), (3, g3)] {
        cat.commit(
            &store,
            vec![CommitOp::AppendSource { source_id: "src".into(), seq, group: g }],
            seq as i64,
        )
        .await
        .unwrap();
    }
    let job = sample_job("job-snap", "succeeded", "proj", 777);
    cat.save_job(&job).await.unwrap();
    cat.set_secret("k", b"v").await.unwrap();
    cat.set_store("s3://b", "{}").await.unwrap();
    cat.set_tag("latest", "job-snap").await.unwrap();
    cat.save_view(&ViewRow { name: "v".into(), sql: "SELECT 1".into(), params: "{}".into() }).await.unwrap();
    cat.set_value(&ValueRow { name: "x".into(), op_key: "o".into(), call_key: "c".into(), payload: vec![9] })
        .await
        .unwrap();

    // Snapshot uploads _catalog/snapshot.sqlite.zst and truncates commits < 3.
    let snap_seq = cat.snapshot_sqlite(&store).await.unwrap();
    assert_eq!(snap_seq, 3);
    assert!(store.head(&ObjPath::from(SNAPSHOT_PATH)).await.unwrap().is_some());
    assert!(store.head(&ObjPath::from(commit_path(1))).await.unwrap().is_none());
    assert!(store.head(&ObjPath::from(commit_path(2))).await.unwrap().is_none());
    assert!(store.head(&ObjPath::from(commit_path(3))).await.unwrap().is_some());

    // Write a 4th commit after the snapshot.
    let g4 = Key::derive(Domain::Group, &[b"g4"]);
    cat.commit(&store, vec![CommitOp::AppendSource { source_id: "src".into(), seq: 4, group: g4 }], 4)
        .await
        .unwrap();

    // Restore snapshot to a fresh path, open, and replay post-snapshot commits.
    assert!(StoreCatalog::restore_sqlite(&store, &restore_path).await.unwrap());
    let restored = StoreCatalog::open(&restore_path.display().to_string()).await.unwrap();
    assert_eq!(restored.last_commit_seq().await.unwrap(), 3);
    assert_eq!(restored.get_job("job-snap").await.unwrap(), Some(job));
    assert_eq!(restored.list_secrets().await.unwrap(), vec![("k".into(), b"v".to_vec())]);
    assert_eq!(restored.list_stores().await.unwrap(), vec![("s3://b".into(), "{}".into())]);
    assert_eq!(restored.tag_job("latest").await.unwrap(), Some("job-snap".into()));
    assert_eq!(restored.list_views().await.unwrap().len(), 1);
    assert_eq!(restored.get_value("x").await.unwrap().unwrap().payload, vec![9]);

    // Takeover replays seq=4 and fences at seq=5.
    let epoch = restored.takeover_and_replay(&store, "host-new", 5).await.unwrap();
    assert_eq!(epoch, 1);
    assert_eq!(restored.last_commit_seq().await.unwrap(), 5);
    assert_eq!(restored.source_groups("src").await.unwrap().len(), 4);
}
