//! Integration test: Unpin, PinEdge/UnpinEdge, surgical CacheDrop (dry_run & execute),
//! and hard invariant that GC/drop preserves lightweight run history (`fg.jobs.{tlane,trun,tvar}`, `tags`).

use bytes::Bytes;
use fg_coordinator::{Config, Coordinator};
use fg_model::ids::JobId;
use fg_model::record::{Job, JobState, Time};
use fg_model::wire::{Reply, Rpc};
use fg_store::objstore::Store;
use object_store::path::Path as ObjPath;
use std::time::Duration;

fn test_cfg() -> Config {
    Config {
        commit_interval: Duration::from_millis(50),
        window: 4,
        beat: Duration::from_secs(1),
        lease_ttl: Duration::from_secs(5),
    }
}

#[tokio::test]
async fn unpin_edge_pin_and_surgical_drop_preserve_job_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let db = dir.path().join("catalog.sqlite");
    let cat = fg_coordinator::Catalog::open(&db.display().to_string()).await.unwrap();
    let coord = Coordinator::open(store.clone(), cat.clone(), test_cfg()).await.unwrap();

    // Record a job with pruned tlane/trun/tvar snapshot
    let job_id = JobId(42);
    let job = Job {
        id: job_id,
        name: Some("exp_1".into()),
        status: JobState::Succeeded,
        submitted: Time(1_000_000),
        started: Some(Time(1_000_100)),
        finished: Some(Time(1_000_900)),
        pinned: false,
        tlane: Some("let docs $= { y $= score(docs.x) }\n".into()),
        trun: Some("project(\"demo\")\nrun main(docs.y)\n".into()),
        tvar: Some("docs = []\n".into()),
        ..Job::default()
    };
    cat.put(&[job]).await.unwrap();

    // Seed an edge object + supergroup_done entry
    let edge_hex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let group_hex = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let edge_path = format!("edges/{edge_hex}/{group_hex}.lance");
    store.put(&ObjPath::from(edge_path.as_str()), Bytes::from(vec![7u8; 4096])).await.unwrap();
    sqlx::query(
        "INSERT INTO supergroup_done (supergroup, edge_hash, mask, del_seq, done_bits, canon_fn) \
         VALUES (?1, ?2, ?3, 0, ?4, ?5)",
    )
    .bind(group_hex)
    .bind(edge_hex)
    .bind("00000000000000000000000000000000")
    .bind(vec![1u8; 32])
    .bind("score")
    .execute(cat.ve().pool())
    .await
    .unwrap();

    // 1. Pin & Unpin job
    coord.control(Rpc::Pin { job: job_id }, vec![]).await.unwrap();
    assert!(cat.job(job_id).await.unwrap().unwrap().pinned);
    coord.control(Rpc::Unpin { job: job_id }, vec![]).await.unwrap();
    assert!(!cat.job(job_id).await.unwrap().unwrap().pinned);

    // 2. Pin edge -> surgical CacheDrop without force must skip it
    let pin_key = format!("edge:{edge_hex}");
    coord
        .control(
            Rpc::PinEdge { pin_key: pin_key.clone(), kind: "edge".into(), label: Some("docs.y".into()) },
            vec![],
        )
        .await
        .unwrap();
    let ans = coord
        .control(Rpc::CacheDrop { target: pin_key.clone(), dry_run: false, force: false }, vec![])
        .await
        .unwrap();
    let Reply::Json(raw) = ans.reply else { panic!("expected Reply::Json") };
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["edges_dropped"].as_array().unwrap().len(), 0);
    assert_eq!(v["protected_skipped"].as_array().unwrap().len(), 1);
    assert!(store.head(&ObjPath::from(edge_path.as_str())).await.unwrap().is_some());

    // 3. Unpin edge -> dry_run previews bytes without deleting
    coord.control(Rpc::UnpinEdge { pin_key: pin_key.clone() }, vec![]).await.unwrap();
    let ans = coord
        .control(Rpc::CacheDrop { target: pin_key.clone(), dry_run: true, force: false }, vec![])
        .await
        .unwrap();
    let Reply::Json(raw) = ans.reply else { panic!("expected Reply::Json") };
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["bytes_freed"].as_u64().unwrap(), 4096);
    assert!(store.head(&ObjPath::from(edge_path.as_str())).await.unwrap().is_some());

    // 4. Execute drop -> deletes edge file & clears supergroup_done, preserves fg.jobs snapshot!
    let ans = coord
        .control(Rpc::CacheDrop { target: pin_key, dry_run: false, force: false }, vec![])
        .await
        .unwrap();
    let Reply::Json(raw) = ans.reply else { panic!("expected Reply::Json") };
    let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(v["bytes_freed"].as_u64().unwrap(), 4096);
    assert!(store.head(&ObjPath::from(edge_path.as_str())).await.unwrap().is_none());

    let sg_left: i64 = sqlx::query_scalar("SELECT count(*) FROM supergroup_done WHERE edge_hash = ?1")
        .bind(edge_hex)
        .fetch_one(cat.ve().pool())
        .await
        .unwrap();
    assert_eq!(sg_left, 0, "supergroup_done must be cleared on drop");

    let saved_job = cat.job(job_id).await.unwrap().expect("job history must never be deleted");
    assert_eq!(saved_job.tlane.as_deref(), Some("let docs $= { y $= score(docs.x) }\n"));
    assert_eq!(saved_job.trun.as_deref(), Some("project(\"demo\")\nrun main(docs.y)\n"));
    assert_eq!(saved_job.tvar.as_deref(), Some("docs = []\n"));

    // 5. Coordinator::run_dollar_gc evicts unprotected edge while preserving tags & job history
    let edge2 = "dddddddddddddddddddddddddddddddd";
    let edge2_path = format!("edges/{edge2}/{group_hex}.lance");
    store.put(&ObjPath::from(edge2_path.as_str()), Bytes::from(vec![3u8; 8192])).await.unwrap();
    coord.control(Rpc::Tag { job: job_id, tag: "v1".into() }, vec![]).await.unwrap();
    let plan = coord
        .run_dollar_gc(
            &fg_store::cache_gc::CachePricing::default(),
            fg_store::cache_gc::CacheGcMode::Budget {
                max_bytes: Some(0),
                max_usd_mo: None,
                retention_ms: None,
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(plan.evict_refs, vec![edge2_path.clone()]);
    assert!(store.head(&ObjPath::from(edge2_path.as_str())).await.unwrap().is_none());
    assert_eq!(cat.ve().tag_job("v1").await.unwrap().as_deref(), Some("job-42"));
    assert!(cat.job(job_id).await.unwrap().is_some());

    // 6. Rpc::CacheSummary + Rpc::CacheSimulate + Rpc::CacheDollarGc (Items 2 & 5)
    let edge3 = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let edge3_path = format!("edges/{edge3}/{group_hex}.lance");
    store.put(&ObjPath::from(edge3_path.as_str()), Bytes::from(vec![9u8; 6144])).await.unwrap();
    let Reply::Json(sraw) =
        coord.control(Rpc::CacheSummary { pricing_json: None }, vec![]).await.unwrap().reply
    else {
        panic!("expected Reply::Json")
    };
    let sv: serde_json::Value = serde_json::from_str(&sraw).unwrap();
    assert!(sv["total_bytes"].as_u64().unwrap() >= 6144);
    let Reply::Json(sim_raw) = coord
        .control(
            Rpc::CacheSimulate {
                spec_json: r#"{"mode":"budget","max_gb":0.0,"pricing":{"storage_usd_per_gb_month":0.10}}"#
                    .into(),
            },
            vec![],
        )
        .await
        .unwrap()
        .reply
    else {
        panic!("expected Reply::Json")
    };
    let simv: serde_json::Value = serde_json::from_str(&sim_raw).unwrap();
    assert!(simv["freed_bytes"].as_u64().unwrap() >= 6144);
    let Reply::Json(gc_raw) = coord
        .control(Rpc::CacheDollarGc { spec_json: r#"{"mode":"budget","max_gb":0.0}"#.into() }, vec![])
        .await
        .unwrap()
        .reply
    else {
        panic!("expected Reply::Json")
    };
    let gcv: serde_json::Value = serde_json::from_str(&gc_raw).unwrap();
    assert!(gcv["ok"].as_bool().unwrap() && gcv["freed_bytes"].as_u64().unwrap() >= 6144);
    assert!(store.head(&ObjPath::from(edge3_path.as_str())).await.unwrap().is_none());
}
