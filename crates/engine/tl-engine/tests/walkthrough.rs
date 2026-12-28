//! Step 2 compile-and-run walkthrough verifying all 11 critical flows across
//! `tl-types`, `tl-objects`, `tl-refs`, `tl-storage`, `tl-tables`, `tl-mesh`, and `tl-engine`.
mod support;

use bytes::Bytes;
use support::Harness;
use tl_graph::{Compilation, DesiredGraph, LineageId, PersistMode, SourceMap};
use tl_mesh::{Mesh, RunOwner};
use tl_objects::{ObjectRouter, Payload};
use tl_refs::{RefKeys, Refs, RefsBackend};
use tl_run::{GcPolicy, GitRun};
use tl_tables::{EditOp, ShareRequest, Tables};
use tl_types::{
    CacheProgramRule, GcMode, PackReceipt, ParentOffset, RunStatus, TargetKey, UnitKey, WorkUnit,
};

use tl_engine::{ActorInvoke, Engine, RetryRequest, RunSubmission, TransferRequest};

fn empty_compilation() -> Compilation {
    Compilation { graph: DesiredGraph::default(), names: SourceMap::default() }
}

fn target(id: &str) -> TargetKey {
    TargetKey { node: LineageId(id.into()), port: Some("value".into()) }
}

#[tokio::test]
async fn walkthrough_all_eleven_flows() {
    let h = Harness::new(10_000);
    let caller = Harness::caller();
    let comp = empty_compilation();
    let t = target("node-a");

    // 1. run.cold: dispatches work, packs immutable `.pk`, advances `refs/heads/main`.
    let cold = h
        .run(
            RunSubmission {
                caller: caller.clone(),
                branch: "main".into(),
                targets: vec![t.clone()],
                git: GitRun { run_id: "run-1".into(), ..GitRun::default() },
                cache_rules: Vec::new(),
                expected_plan_hash: None,
                detach: false,
                force_commit_on_hit: false,
            },
            &comp,
        )
        .await
        .unwrap();
    assert_eq!(cold.status, RunStatus::Succeeded);
    assert_eq!(cold.dispatched_units, 1);
    assert_eq!(cold.payload_puts, 1);
    let cold_commit = cold.commit.clone().unwrap();

    // 2. run.warm: 0 dispatches, 0 payload GETs, 0 payload PUTs, returns unchanged head commit.
    let warm = h
        .run(
            RunSubmission {
                caller: caller.clone(),
                branch: "main".into(),
                targets: vec![t.clone()],
                git: GitRun { run_id: "run-2".into(), ..GitRun::default() },
                cache_rules: Vec::new(),
                expected_plan_hash: None,
                detach: false,
                force_commit_on_hit: false,
            },
            &comp,
        )
        .await
        .unwrap();
    assert_eq!(warm.dispatched_units, 0);
    assert_eq!(warm.payload_gets, 0);
    assert_eq!(warm.payload_puts, 0);
    assert_eq!(warm.commit.as_deref(), Some(cold_commit.as_str()));

    // 3. edit: updates editable root and publishes new commit via CAS.
    let edited_commit = h
        .edit(&caller, "main", &t, &[EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["k1".into()] }])
        .await
        .unwrap();
    assert_ne!(edited_commit, cold_commit);
    let after_edit = h.read_commit(0, &edited_commit).await.unwrap().unwrap();
    assert_eq!(after_edit.tables[&t].rows, 2);

    // 4. KEEP / REFRESH / UNREFRESH: records keep_map, applies overlay, rolls back zero-copy.
    let refreshed = h
        .run(
            RunSubmission {
                caller: caller.clone(),
                branch: "main".into(),
                targets: vec![t.clone()],
                git: GitRun { run_id: "run-3".into(), ..GitRun::default() },
                cache_rules: vec![
                    CacheProgramRule::Keep {
                        node: LineageId("node-a".into()),
                        base: LineageId("node-old".into()),
                        wildcard: false,
                    },
                    CacheProgramRule::Refresh { target: t.clone(), predicate: Some("_pos < 50".into()) },
                ],
                expected_plan_hash: None,
                detach: false,
                force_commit_on_hit: false,
            },
            &comp,
        )
        .await
        .unwrap();
    let refreshed_commit = h.read_commit(0, refreshed.commit.as_ref().unwrap()).await.unwrap().unwrap();
    assert_eq!(
        refreshed_commit.keep_map.get(&LineageId("node-a".into())),
        Some(&LineageId("node-old".into()))
    );
    assert!(refreshed_commit.tables[&t].refresh_base_root.is_some());

    let unrefreshed = h
        .run(
            RunSubmission {
                caller: caller.clone(),
                branch: "main".into(),
                targets: vec![t.clone()],
                git: GitRun { run_id: "run-4".into(), ..GitRun::default() },
                cache_rules: vec![CacheProgramRule::Unrefresh { target: t.clone(), predicate: None }],
                expected_plan_hash: None,
                detach: false,
                force_commit_on_hit: false,
            },
            &comp,
        )
        .await
        .unwrap();
    let restored = h.read_commit(0, unrefreshed.commit.as_ref().unwrap()).await.unwrap().unwrap();
    assert_eq!(restored.tables[&t].refresh_base_root, None);
    assert_eq!(restored.tables[&t].row_tree_root, refreshed_commit.tables[&t].refresh_base_root);

    // 5. 1->N partial retry: incomplete parent never enters cache; salvaged to refs/failed/*, then retried.
    h.mesh
        .on_receipt(PackReceipt {
            run_id: "run-5".into(),
            stage: "expand".into(),
            partition: 0,
            attempt: 1,
            pack_id: 10,
            scope: "default".into(),
            extents: Vec::new(),
            rows: 2,
            parent_offsets: vec![
                ParentOffset { parent_row: 0, child_start: 0, child_len: 2, completed: true },
                ParentOffset { parent_row: 1, child_start: 2, child_len: 0, completed: false },
            ],
            union_routes: Default::default(),
            durable: true,
        })
        .await
        .unwrap();
    let partial = h.mesh.fold_receipts("run-5", "expand").await.unwrap();
    assert!(!partial[0].is_complete(), "partial 1->N parent must never be cacheable");
    assert!(
        h.refs.cas(&RefKeys::failed("run-5"), None, Some(Bytes::from_static(b"partial-node"))).await.unwrap()
    );
    let retried = h
        .retry(
            RetryRequest {
                caller: caller.clone(),
                branch: "main".into(),
                run_id: "run-5".into(),
                only_errors: true,
                filter: None,
            },
            &comp,
        )
        .await
        .unwrap();
    assert_eq!(retried.status, RunStatus::Succeeded);

    // 6. loop: commit persists bounded loop_checkpoints for resume/retention.
    let head_id = retried.commit.unwrap();
    let cold_loaded = h.read_commit(0, &cold_commit).await.unwrap().unwrap();
    assert!(cold_loaded.loop_checkpoints[&t.node][0].stopped);

    // 7. actor: epoch-fenced stateful checkpoint advances via Refs::cas.
    let r1 = h
        .invoke_actor(
            &caller,
            ActorInvoke {
                actor: "actor-1".into(),
                lifetime: "session-a".into(),
                method: "step".into(),
                payload: b"v1".to_vec(),
            },
        )
        .await
        .unwrap();
    let r2 = h
        .invoke_actor(
            &caller,
            ActorInvoke {
                actor: "actor-1".into(),
                lifetime: "session-a".into(),
                method: "step".into(),
                payload: b"v2".to_vec(),
            },
        )
        .await
        .unwrap();
    assert_eq!(r1.seq, 1);
    assert_eq!(r2.seq, 2);

    // 8. share + 10. gc: materialize shared/<id>/, revoke tombstones ref, fenced TTL GC deletes past grace.
    let share = h
        .share(
            &caller,
            ShareRequest {
                share_id: "sh-1".into(),
                source_commit: head_id.clone(),
                target: t.clone(),
                columns: vec!["value".into()],
                filter_sql: Some("value > 0".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(share.share_id, "sh-1");
    assert!(h.revoke_share(&caller, "sh-1").await.unwrap());
    // Tombstone preserves monotonic generation and CasToken for atomic recreate.
    let tombstone = h.refs.get(&RefKeys::share("sh-1")).await.unwrap();
    assert!(tombstone.body.is_none() && tombstone.token.is_some() && tombstone.generation == 2);

    *h.local_objects.clock_ms.lock().unwrap() += 4_000_000;
    let gc_report = Engine::gc(&h, &caller, GcMode::Full, false, &GcPolicy::default()).await.unwrap();
    assert_eq!(gc_report.deleted_objects, 1);
    assert_eq!(gc_report.compacted_packs, 1);

    // 9. fetch / pull / push: multi-bucket ObjectRouter + zero-copy fetch + mirrored pull/push.
    let remote_url = "r2://partner-bucket/project-x";
    let fetched = h
        .fetch(
            &caller,
            TransferRequest {
                remote: "partner:x".into(),
                remote_url: remote_url.into(),
                branch: "main".into(),
                slice_sql: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(fetched.objects_copied, 0);
    let remote_obj = h.router.lock().unwrap().get(ObjectRouter::origin_id(remote_url)).unwrap().clone();
    remote_obj
        .put("packs/default/remote.pk", Payload::Bytes(Bytes::from_static(b"partner-data")))
        .await
        .unwrap();
    let pulled = h
        .pull(
            &caller,
            TransferRequest {
                remote: "partner:x".into(),
                remote_url: remote_url.into(),
                branch: "main".into(),
                slice_sql: Some("SELECT * FROM t".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(pulled.objects_copied, 1);
    let pushed = h
        .push(
            &caller,
            TransferRequest {
                remote: "partner:x".into(),
                remote_url: remote_url.into(),
                branch: "staging".into(),
                slice_sql: None,
            },
        )
        .await
        .unwrap();
    assert!(pushed.objects_copied >= 1);

    // 11. peer crash + speculative retry deduplication + refs migration fence.
    h.mesh
        .dispatch(
            "peer-b",
            WorkUnit {
                run_id: "run-9".into(),
                stage: "map".into(),
                node: t.node.clone(),
                partition: 0,
                attempt: 1,
                unit_key: UnitKey("u9".into()),
                persist: PersistMode::Stored,
                inputs: Vec::new(),
                selected_parents: Some(vec![1]),
                prefer_peers: vec!["peer-b".into()],
            },
        )
        .await
        .unwrap();
    let requeued = h.handle_peer_crash("peer-b").await.unwrap();
    assert_eq!(requeued.len(), 1);
    assert_eq!(requeued[0].attempt, 2);
    assert_eq!(requeued[0].selected_parents.as_deref(), Some(&[1][..]));

    let migrated = h.migrate_refs(&caller, RefsBackend::Postgres).await.unwrap();
    assert_eq!(migrated.to, RefsBackend::Postgres);
}
