use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use futures::{TryStreamExt, stream};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tl_api::{
    Change, ContinuousOptions, ContinuousRun, EditAction, EditRequest, EditorRequest, Maintenance, Plan,
    Revision, Run, Selection, SubscribeRequest, Target,
};
use tl_coord::Project;
use tl_core::{Error, Map, Result, Set};
use tl_pack::{ArtifactReader, Scoped};
use tl_repo::{GitRepository, Repository};
use tl_run::Caller;
use tl_storage::Local;
use tl_store::{Cleanup, MediaReader, Store};
use tl_work::Scan;

fn init_repo(path: &Path) -> Result<PathBuf> {
    assert!(
        std::process::Command::new("git").args(["init", "-q"]).current_dir(path).status().unwrap().success()
    );
    tl_repo::init(path)
}

fn write_source(dir: &Path, file: &str, text: &str) {
    std::fs::write(dir.join(file), text).unwrap();
    let mut vfs = tl_source::InMemoryVfs::default();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".tlane") {
            vfs.add(&name, std::fs::read(entry.path()).unwrap());
        }
    }
    let mut fresh = |name: &str| tl_core::digest("test-root", [dir.to_string_lossy().as_ref(), name]);
    let lock = tl_lang::allocate_roots(&vfs, &Map::new(), &mut fresh)
        .unwrap()
        .into_iter()
        .map(|(n, r)| format!("[roots.\"{n}\"]\nid = \"{}\"\nschema = \"{}\"\n\n", r.id, r.schema))
        .collect::<String>();
    std::fs::write(dir.join("tl.lock"), lock).unwrap();
}

fn new_store() -> (tempfile::TempDir, Store<Local>, Cleanup) {
    let root = tempfile::tempdir().unwrap();
    let (local, deleter) = Local::open(root.path().join("objects"), 4, 128 << 20).unwrap();
    let store = Store::create(root.path().join("catalog"), local).unwrap();
    (root, store, Cleanup::new(deleter))
}

fn row_batch(ids: Vec<i64>, labels: Vec<&str>) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
        ("label", Arc::new(StringArray::from(labels)) as ArrayRef),
    ])
    .unwrap()
}

fn edit_req(
    source: tl_run::Preview,
    name: &str,
    action: EditAction,
    data_only: bool,
    coalesce_ms: Option<u64>,
) -> EditRequest {
    EditRequest {
        source,
        path: "flow.tlane".into(),
        name: name.into(),
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
        action,
        data_only,
        coalesce_ms,
    }
}

fn count_git_objects(dir: &Path) -> usize {
    fn walk(p: &Path) -> usize {
        std::fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| if e.path().is_dir() { walk(&e.path()) } else { 1 })
            .sum()
    }
    walk(&dir.join(".git/objects"))
}

fn extract_id_label(batches: &[RecordBatch]) -> Vec<(i64, String)> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let labels = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for r in 0..b.num_rows() {
            out.push((ids.value(r), labels.value(r).to_owned()));
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn schema_discovery_commit_views_and_apps_pinning() -> Result<()> {
    let (storage, store, _) = new_store();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    std::fs::create_dir_all(dir.join("apps/mos_rater")).unwrap();
    std::fs::write(dir.join("apps/mos_rater/app.py"), "# mos rater app\n").unwrap();
    std::fs::create_dir_all(dir.join("views")).unwrap();
    std::fs::write(dir.join("views/report.html"), b"<h1>v1</h1>").unwrap();
    std::fs::write(
        dir.join("tl.toml"),
        "[project]\nbranch = \"main\"\n\n[app.mos_rater]\nentry = \"apps/mos_rater/app.py\"\n\
         read = [\"flow.tlane:alerts\"]\nwrite = [\"flow.tlane:events\"]\nactors = []\n\
         secrets = [\"OPENAI_API_KEY\"]\nallowed_origins = [\"https://rater.example.com\"]\n",
    )
    .unwrap();
    write_source(
        &dir,
        "flow.tlane",
        "external events: { key id:int, audio:blob?, raw:bytes, note:str }\nlet alerts = events pick { id, note }\n",
    );
    let project = Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let schema = project.schema(&caller, "main".into(), None).await?;
    assert_eq!(schema.branch, "main");
    let ext = schema.tables.iter().find(|t| t.target == "flow.tlane:events").unwrap();
    let col = |name: &str| ext.columns.iter().find(|c| c.name == name).unwrap();
    assert!(
        ext.external
            && col("id").is_key
            && col("audio").is_media
            && col("audio").nullable
            && col("raw").is_media
            && !col("note").is_media
    );
    assert!(!schema.tables.iter().find(|t| t.target == "flow.tlane:alerts").unwrap().external);
    assert_eq!((schema.apps.len(), schema.apps[0].name.as_str()), (1, "mos_rater"));

    // Commit v1 state, then mutate working tree to verify commit-pinned vs local views & apps.
    let preview = project.working_tree_preview()?;
    let b1 = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        (
            "audio",
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(std::iter::once(None::<&[u8]>), 52)
                    .unwrap(),
            ) as ArrayRef,
        ),
        ("raw", Arc::new(arrow_array::BinaryArray::from_vec(vec![b"x"])) as ArrayRef),
        ("note", Arc::new(StringArray::from(vec!["n"])) as ArrayRef),
    ])
    .unwrap();
    let c1 = project
        .edit(&caller, edit_req(preview, "events", EditAction::Append, false, None), |_| {
            stream::iter([Ok(b1)])
        })
        .await?;

    std::fs::write(dir.join("views/report.html"), b"<h1>v2</h1>").unwrap();
    std::fs::write(dir.join("views/draft.html"), b"<p>draft</p>").unwrap();
    std::fs::write(
        dir.join("tl.toml"),
        "[project]\nbranch = \"main\"\n\n[app.v2_app]\nentry = \"apps/mos_rater/app.py\"\n",
    )
    .unwrap();
    // A version's own pages, and the checkout's. The pipelines need not compile for them.
    std::fs::write(dir.join("flow.tlane"), "let broken = \n").unwrap();
    let saved = Revision::Commit(c1);
    // A link could lead out of the project, so no checkout with one is read.
    let link = dir.join("views/escape.html");
    std::os::unix::fs::symlink(dir.join("tl.toml"), &link).unwrap();
    let refused = project.revision(&caller, "main", Revision::Checkout).await.unwrap_err();
    assert!(refused.to_string().contains("views/escape.html"), "{refused}");
    std::fs::remove_file(link).unwrap();
    let local = project.revision(&caller, "main", Revision::Checkout).await?;
    for (at, apps, views, report) in [
        (saved, "mos_rater", json!(["views/report.html"]), "<h1>v1</h1>"),
        (local, "v2_app", json!(["views/draft.html", "views/report.html"]), "<h1>v2</h1>"),
    ] {
        let ask = |method: &str, path: &str| {
            serde_json::from_value::<EditorRequest>(json!({"path": path, "method": method, "params": {}}))
                .unwrap()
        };
        let source = |path| ask("tensorlane/source", path);
        let asked = vec![
            ask("tensorlane/apps", ""),
            ask("tensorlane/views", ""),
            source("views/report.html"),
            source("views/absent.html"),
        ];
        let answers = project.editor(&caller, "main".into(), at, asked).await?;
        assert_eq!(answers[0]["result"][0]["name"], apps);
        assert_eq!((&answers[1]["result"], &answers[2]["result"]), (&views, &json!(report)));
        assert!(answers[3]["error"].is_string(), "no such view");
    }
    Ok(())
}

#[tokio::test]
async fn direct_blob_put_sign_and_production_gc_sweeps_expired_orphans_only() -> Result<()> {
    let (storage, store, cleanup) = new_store();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    write_source(&dir, "flow.tlane", "external docs: { key id:int, media:blob }\n");
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?.with_cleanup(Some(cleanup));
    let caller = Caller::unlimited("owner", store.store().clone());
    let wrong = Caller::unlimited(String::new(), store.store().clone());

    let orphan_bytes = vec![0xA5u8; 65_536];
    let kept_bytes: Vec<u8> = (0..65_536).map(|i| (i % 251) as u8).collect();
    assert!(matches!(
        project.put_blob(&wrong, orphan_bytes.clone(), Some(60)).await,
        Err(Error::PermissionDenied(_))
    ));
    let orphan = project.put_blob(&caller, orphan_bytes.clone(), Some(1)).await?;
    let kept = project.put_blob(&caller, kept_bytes.clone(), Some(1)).await?;
    assert_eq!((orphan.descriptor.len(), kept.descriptor.len(), project.active_pending_blobs()), (52, 52, 2));

    let preview = project.working_tree_preview()?;
    let desc_arr = FixedSizeBinaryArray::try_from_iter([kept.descriptor.as_slice()].into_iter()).unwrap();
    let row = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("media", Arc::new(desc_arr) as ArrayRef),
    ])
    .unwrap();
    project
        .edit(&caller, edit_req(preview, "docs", EditAction::Append, false, None), |_| {
            stream::iter([Ok(row)])
        })
        .await?;

    tokio::time::sleep(Duration::from_millis(1200)).await;
    let mut dry_rx = project
        .maintenance(
            &caller,
            Maintenance::Gc(tl_api::Gc { branch: "main".into(), dry_run: true, ..Default::default() }),
        )
        .await?;
    while let Some(ev) = dry_rx.recv().await {
        ev?;
    }
    assert!(project.sign_blob_descriptor(&caller, &orphan.descriptor).is_ok());

    let mut gc_rx = project
        .maintenance(&caller, Maintenance::Gc(tl_api::Gc { branch: "main".into(), ..Default::default() }))
        .await?;
    let mut summary = None;
    while let Some(ev) = gc_rx.recv().await {
        if let Change::Collection { dry_run, reclaimable_bytes, deleted_bytes, .. } = ev? {
            summary = Some((dry_run, reclaimable_bytes, deleted_bytes));
        }
    }
    let (dry_run, reclaimable, deleted) = summary.expect("GC collection summary");
    assert!(!dry_run && reclaimable >= orphan_bytes.len() as u64 && deleted > 0);
    assert!(
        project.sign_blob_descriptor(&caller, &orphan.descriptor).is_err(),
        "expired orphan must be reclaimed"
    );
    let (len, reader) = project.sign_blob_descriptor(&caller, &kept.descriptor)?;
    assert_eq!(len, kept_bytes.len() as u64);
    let MediaReader::Local(read_fn) = reader else { panic!("expected local reader") };
    assert_eq!(read_fn(100..228).await?.as_ref(), &kept_bytes[100..228]);
    assert!(project.telemetry(&caller)?.gc_reclaimed_bytes > 0);
    Ok(())
}

#[tokio::test]
async fn fifty_concurrent_coalesced_writers_and_data_only_commits() -> Result<()> {
    let (storage, store, _) = new_store();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    write_source(&dir, "flow.tlane", "external events: { key id:int, label:str }\n");
    let preview = GitRepository::open(&dir)?.working_tree(&Map::new())?.preview();
    let project = Arc::new(Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?);
    let caller = Caller::unlimited("owner", store.store().clone());

    let c0 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, false, None), |_| {
            stream::iter([Ok(row_batch(vec![0], vec!["seed"]))])
        })
        .await?;
    let (initial_sha, git_objs_before) =
        (store.history().snapshot(&c0)?.git.git_sha, count_git_objects(&dir));
    assert_eq!(initial_sha.len(), 40);

    let mut handles = Vec::new();
    for i in 1..=50i64 {
        let (p, req) =
            (project.clone(), edit_req(preview.clone(), "events", EditAction::Append, true, Some(60)));
        let who = Caller::unlimited("owner", store.store().clone());
        handles.push(tokio::spawn(async move {
            let label = format!("w{i}");
            p.edit(&who, req, move |_| stream::iter([Ok(row_batch(vec![i], vec![label.as_str()]))])).await
        }));
    }
    let mut commits = Set::new();
    for h in handles {
        let cid = h.await.unwrap()?;
        assert_eq!(store.history().snapshot(&cid)?.git.git_sha, initial_sha);
        commits.insert(cid);
    }
    assert!(commits.len() < 50, "expected coalescing, got {} commits", commits.len());
    assert_eq!(count_git_objects(&dir), git_objs_before, "data-only commits must not create git objects");

    let scan_with_ids = |snap_commit: &str| {
        let store = store.clone();
        let snap = store.history().snapshot(snap_commit).unwrap();
        async move {
            let node = snap.nodes.values().next().unwrap();
            let tbl = &node.tables[""];
            let root_tbl = tbl.root.as_ref().unwrap();
            let mut schema = tbl.schema.clone();
            schema.extend(tl_graph::ROW_COLUMNS.map(|(n, t)| tl_graph::Field::new(n, t)));
            let batches: Vec<RecordBatch> = store
                .scan(Scan { root: &root_tbl.content, schema: &schema, projection: &[0, 1, 3] })
                .try_collect()
                .await?;
            let mut rows = Map::new();
            for b in batches {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let labels = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                let rids = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
                for r in 0..b.num_rows() {
                    rows.insert(ids.value(r), (labels.value(r).to_owned(), rids.value(r).to_owned()));
                }
            }
            Ok::<_, Error>((root_tbl.rows, root_tbl.blocks, rows))
        }
    };

    let tip1 = store.head("main")?.expected.unwrap();
    let (rows1, blocks1, map1) = scan_with_ids(&tip1).await?;
    assert_eq!((rows1, map1.len()), (51, 51));
    assert!(blocks1 < 50, "expected consolidated blocks, got {blocks1}");
    assert_eq!(map1.values().map(|(_, rid)| rid.as_str()).collect::<Set<_>>().len(), 51);
    let id1_perm = map1[&1].1.clone();
    assert!(!id1_perm.is_empty());

    let mut upsert_handles = Vec::new();
    for round in 0..10i64 {
        let (p, req) =
            (project.clone(), edit_req(preview.clone(), "events", EditAction::Upsert, true, Some(40)));
        let who = Caller::unlimited("owner", store.store().clone());
        upsert_handles.push(tokio::spawn(async move {
            let label = format!("u{round}");
            p.edit(&who, req, move |_| {
                stream::iter([Ok(row_batch(vec![1, 100 + round], vec![label.as_str(), "new"]))])
            })
            .await
        }));
    }
    for h in upsert_handles {
        assert_eq!(store.history().snapshot(&h.await.unwrap()?)?.git.git_sha, initial_sha);
    }
    assert_eq!(count_git_objects(&dir), git_objs_before, "data-only upserts must not create git objects");

    let tip2 = store.head("main")?.expected.unwrap();
    let (rows2, blocks2, map2) = scan_with_ids(&tip2).await?;
    assert_eq!((rows2, map2.len()), (61, 61));
    assert!(blocks2 < 50, "expected consolidated blocks after upserts, got {blocks2}");
    assert_eq!(map2[&0].0, "seed");
    assert!(map2[&1].0.starts_with('u') && map2[&1].1 == id1_perm, "upsert must preserve permanent row ID");
    for i in 2..=50i64 {
        assert_eq!(map2[&i].0, format!("w{i}"));
    }
    for r in 0..10i64 {
        assert_eq!(map2[&(100 + r)].0, "new");
    }
    assert_eq!(map2.values().map(|(_, rid)| rid.as_str()).collect::<Set<_>>().len(), 61);
    Ok(())
}

#[tokio::test]
async fn subscribe_changefeed_accuracy_recovery_and_slow_subscriber_lag() -> Result<()> {
    let (storage, store, _) = new_store();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    write_source(&dir, "flow.tlane", "external events: { key id:int, label:str }\n");
    let preview = GitRepository::open(&dir)?.working_tree(&Map::new())?.preview();
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());

    let c1 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, false, None), |_| {
            stream::iter([Ok(row_batch(vec![1, 2], vec!["a", "b"]))])
        })
        .await?;
    let sub = |since| SubscribeRequest { branch: "main".into(), table: "flow.tlane:events".into(), since };
    let mut live_rx = project.subscribe(&caller, sub(Some(c1))).await?;

    let c2 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, true, None), |_| {
            stream::iter([Ok(row_batch(vec![3], vec!["c"]))])
        })
        .await?;
    let (d2, b2) = tokio::time::timeout(Duration::from_secs(5), live_rx.recv()).await.unwrap().unwrap()?;
    assert_eq!(
        (d2.commit_id, d2.rows_added, d2.rows_updated, d2.rows_deleted, d2.lagged),
        (c2.clone(), 1, 0, 0, false)
    );
    assert_eq!(extract_id_label(&b2), vec![(3, "c".into())]);

    let c3 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Upsert, true, None), |_| {
            stream::iter([Ok(row_batch(vec![2, 4], vec!["b2", "d"]))])
        })
        .await?;
    let (d3, b3) = tokio::time::timeout(Duration::from_secs(5), live_rx.recv()).await.unwrap().unwrap()?;
    assert_eq!((d3.commit_id, d3.rows_added, d3.rows_updated, d3.rows_deleted), (c3.clone(), 1, 1, 0));
    assert_eq!(extract_id_label(&b3), vec![(2, "b2".into()), (4, "d".into())]);

    let del_keys =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)]).unwrap();
    let c4 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Delete, true, None), |_| {
            stream::iter([Ok(del_keys)])
        })
        .await?;
    let (d4, b4) = tokio::time::timeout(Duration::from_secs(5), live_rx.recv()).await.unwrap().unwrap()?;
    assert_eq!((d4.commit_id, d4.rows_added, d4.rows_updated, d4.rows_deleted), (c4.clone(), 0, 0, 1));
    assert!(b4.is_empty());

    let mut replay_rx = project.subscribe(&caller, sub(Some(c2))).await?;
    let (r1, rb1) = tokio::time::timeout(Duration::from_secs(5), replay_rx.recv()).await.unwrap().unwrap()?;
    let (r2, _) = tokio::time::timeout(Duration::from_secs(5), replay_rx.recv()).await.unwrap().unwrap()?;
    assert_eq!((r1.commit_id, r2.commit_id), (c3, c4.clone()));
    assert_eq!(extract_id_label(&rb1), vec![(2, "b2".into()), (4, "d".into())]);

    let mut slow_rx = project.subscribe_with_capacity(&caller, sub(Some(c4)), 1).await?;
    for k in 10..16i64 {
        project
            .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, true, None), move |_| {
                stream::iter([Ok(row_batch(vec![k], vec!["burst"]))])
            })
            .await?;
    }
    let mut saw_lagged = false;
    for _ in 0..8 {
        if let Ok(Some(Ok((delta, _)))) =
            tokio::time::timeout(Duration::from_millis(300), slow_rx.recv()).await
        {
            if delta.lagged {
                saw_lagged = true;
                break;
            }
        } else {
            break;
        }
    }
    assert!(saw_lagged, "expected stalled subscriber with capacity=1 to receive lagged=true reset");
    Ok(())
}

#[tokio::test]
async fn continuous_debounced_runner_triggers_on_upstream_edit_and_stops() -> Result<()> {
    let (storage, store, _) = new_store();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    write_source(&dir, "flow.tlane", "external events: { key id:int, label:str }\nlet copy = events\n");
    let preview = GitRepository::open(&dir)?.working_tree(&Map::new())?.preview();
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());

    let c0 = project
        .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, false, None), |_| {
            stream::iter([Ok(row_batch(vec![1], vec!["init"]))])
        })
        .await?;
    let _ = project.schema(&caller, "main".into(), None).await?;
    let mut copy_rx = project
        .subscribe(
            &caller,
            SubscribeRequest { branch: "main".into(), table: "flow.tlane:copy".into(), since: Some(c0) },
        )
        .await?;

    let plan = Plan {
        source: preview.clone(),
        overrides: Map::new(),
        selection: Selection {
            target: Target::File { path: "flow.tlane".into(), names: vec!["copy".into()] },
            from_ref: None,
            cache: None,
        },
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
    };
    let status = project
        .run_continuous(
            &caller,
            ContinuousRun {
                run: Run {
                    plan: plan.clone(),
                    message: "continuous".into(),
                    detach: false,
                    expected_plan_hash: None,
                    trial: None,
                },
                options: ContinuousOptions { debounce_ms: 30, idle_ttl_s: Some(60) },
            },
            std::future::pending(),
        )
        .await?;
    assert_eq!(
        (status.run_message.as_str(), &status.progress.state),
        ("continuous", &tl_api::RunState::Running)
    );
    let id = status.progress.run;
    let mut seen = project.observe(&caller, "main", Some(id.clone()))?;

    for (k, label) in [(2, "two"), (3, "three")] {
        project
            .edit(&caller, edit_req(preview.clone(), "events", EditAction::Append, true, None), move |_| {
                stream::iter([Ok(row_batch(vec![k], vec![label]))])
            })
            .await?;
    }
    let mut observed = None;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Some(s) = project.continuous_status(&caller, Some(&id))?.into_iter().next()
            && s.runs_completed >= 1
        {
            observed = Some(s);
            break;
        }
    }
    let done = observed.expect("continuous runner should complete an incremental run");
    assert_eq!(done.runs_failed, 0);
    assert!(done.compilations_reused >= 1);

    let mut sub_rows = Vec::new();
    while sub_rows.len() < 2 {
        let (_, batches) =
            tokio::time::timeout(Duration::from_secs(3), copy_rx.recv()).await.unwrap().unwrap()?;
        sub_rows.extend(extract_id_label(&batches));
    }
    sub_rows.sort();
    assert_eq!(sub_rows, vec![(2, "two".into()), (3, "three".into())]);

    // Scan downstream `copy` table directly from the published commit to verify rows [1, 2, 3].
    let published_id = done.last_commit.as_deref().expect("continuous run published commit");
    let snap = store.history().snapshot(published_id)?;
    let copy_target = snap.targets.first().expect("published copy target");
    let copy_tbl = &snap.nodes[&copy_target.node].tables[copy_target.port.as_deref().unwrap_or("")];
    let copy_root = copy_tbl.root.as_ref().expect("published copy table root");
    let copy_batches: Vec<RecordBatch> = store
        .scan(Scan { root: &copy_root.content, schema: &copy_tbl.schema, projection: &[0, 1] })
        .try_collect()
        .await?;
    assert_eq!(
        extract_id_label(&copy_batches),
        vec![(1, "init".into()), (2, "two".into()), (3, "three".into())]
    );
    let report = project.telemetry(&caller)?;
    assert!(report.total_commits >= 1 && report.cache_hits + report.cache_misses >= 1);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(project.continuous_status(&caller, Some(&id))?[0].runs_completed, done.runs_completed);
    let elsewhere = tl_run::Scope {
        branches: Some(Set::from(["exp/*".into()])),
        ..(*tl_run::Scope::everything()).clone()
    };
    let limited = Caller { scope: Arc::new(elsewhere), ..caller.clone() };
    assert!(project.cancel(&limited, &id).is_err(), "a token for other branches");
    assert_eq!(seen.borrow_and_update().progress.sequence, done.runs_completed);
    assert!(project.cancel(&caller, &id)?);
    assert_eq!(
        seen.wait_for(|run| run.progress.state.terminal()).await.unwrap().progress.state,
        tl_api::RunState::Cancelled
    );
    assert!(seen.changed().await.is_err(), "nothing follows the last state");
    tokio::task::yield_now().await;
    assert!(project.continuous_status(&caller, Some(&id))?.is_empty());
    assert!(project.cancel(&caller, &id).is_err());

    let idle = project
        .run_continuous(
            &caller,
            ContinuousRun {
                run: Run {
                    plan,
                    message: "idle".into(),
                    detach: false,
                    expected_plan_hash: None,
                    trial: None,
                },
                options: ContinuousOptions { debounce_ms: 20, idle_ttl_s: Some(1) },
            },
            std::future::pending(),
        )
        .await?;
    assert_eq!(project.continuous_status(&caller, Some(&idle.progress.run))?.len(), 1);
    tokio::time::sleep(Duration::from_millis(1250)).await;
    assert!(
        project.continuous_status(&caller, Some(&idle.progress.run))?.is_empty(),
        "idle_ttl_s must auto-stop and remove runner"
    );
    Ok(())
}
