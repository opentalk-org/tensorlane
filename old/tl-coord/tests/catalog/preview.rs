use super::*;
use std::fs;
use tl_api::{Plan, Selection, Target, Volume};
use tl_coord::Project;
use tl_core::Error;
use tl_repo::{Capture, GitRepository, Repository, RunHistory};

const FLOW: &str = r#"
from "ops.py" import identity
external rows: { value: str, label: str }
let result = identity(rows.value)
let previous = result@main
"#;

fn request(repo: &GitRepository, target: &str) -> Result<Plan> {
    Ok(Plan {
        source: repo.working_tree(&Map::new())?.preview(),
        overrides: Map::new(),
        selection: Selection {
            target: Target::File { path: "flow.tlane".into(), names: vec![target.into()] },
            from_ref: None,
            cache: None,
        },
        branch: None,
        local_branch: None,
        user_branch: None,
        locked: false,
    })
}

async fn publish_result(store: &Store<Local>, repo: &mut GitRepository) -> Result<NodeId> {
    let source = repo.working_tree(&Map::new())?;
    let git = repo.capture(
        &source,
        Capture { run: "initial".into(), message: "recorded outputs".into(), deps_overridden: false },
    )?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
    // The initial publication selects no historical inputs.
    let compiled = tl_plan::restore_versions(compiled, &Map::new())?;
    let rows = compiled.names.tables["flow.tlane:rows"].row.node.clone();
    let req = PlanRequest::bind(compiled, &["flow.tlane:result".into()], "main".into(), None, None)?;
    initialize(store, &req, &rows).await?;
    let mut plan = prepare(store, &req).await?;
    assert_eq!(plan.stages.len(), 1);
    finish(store, &mut plan, 0, &rows, "b").await?;
    let id = plan.stages[0].node_id.clone();
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        metrics: Map::from([(
            id.clone(),
            tl_work::TelemetrySnapshot {
                activity: None,
                call: None,
                placements: Default::default(),
                rows_cached: 0,
                logs: vec![],
                rows: 3,
                worker_s: 6.,
                usd: 3.,
                bytes: 24,
                ..Default::default()
            },
        )]),
        ops: Map::from([(id.clone(), plan.graph.nodes[&id].op_hash.clone())]),
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(rows)
}

#[tokio::test]
async fn project_pins_real_compute_history_without_artifact_reads() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", FLOW);
    let leaf = dir.join("ops.py");
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    let rows = publish_result(&store, &mut repo).await?;
    let seed = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
    let who = Caller::unlimited("owner", store.store().clone());
    let wrong = Caller::unlimited("owner", tl_run::StoreId("other".into()));
    let req = request(&repo, "result")?;
    let count = store.traffic().requests;
    let before = store.stats();
    assert!(matches!(project.plan(&wrong, req.clone()).await, Err(Error::PermissionDenied(_))));
    assert_eq!(before.transactions, store.stats().transactions);
    let warm = project.plan(&who, req.clone()).await?;
    let after = store.stats();
    assert_eq!(after.transactions - before.transactions, 2);
    assert_eq!(after.writes, before.writes);
    assert_eq!(warm.cached, 2);
    assert!(warm.stages.is_empty());
    assert_eq!(warm.seed.as_ref(), Some(&seed));
    assert_eq!(warm.destination, warm.seed);
    let mut fork = req.clone();
    fork.branch = Some("experiment".into());
    fork.selection.from_ref = Some(seed.clone());
    let frozen = project.plan(&who, fork.clone()).await?;
    assert_eq!(frozen.seed, warm.seed);
    assert_eq!(frozen.destination, None);
    assert!(frozen.stages.is_empty());
    assert_ne!(frozen.plan_hash, warm.plan_hash);
    assert!(project.plan(&who, request(&repo, "previous")?).await?.stages.is_empty());
    let mut slice = fork.clone();
    slice.selection.cache =
        Some(r#"REFRESH flow.tlane:result WHERE value IN (SELECT value FROM "flow.tlane:rows")"#.into());
    let filtered = project.plan(&who, slice.clone()).await?;
    assert_eq!(filtered.stages.len(), 1);
    assert_eq!(filtered.est_worker_s, Some(6.));
    assert_eq!(filtered.est_usd, Some(3.));
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x.upper()\n").unwrap();
    let historical = project.plan(&who, request(&repo, "previous")?).await?;
    assert!(historical.stages.is_empty());
    let mut changed = request(&repo, "result")?;
    assert_eq!(project.plan(&who, changed.clone()).await?.stages.len(), 1);
    changed.selection.cache = Some("KEEP flow.tlane:result".into());
    let kept = project.plan(&who, changed).await?;
    assert!(kept.stages.is_empty());
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, before.writes);
    assert_eq!(store.head("main")?.expected, Some(seed));
    replace(&store, &rows, 1, "other label").await?;
    assert!(project.plan(&who, req.clone()).await?.stages.is_empty());
    replace(&store, &rows, 0, "new value").await?;
    let start = store.traffic().requests;
    let sparse = project.plan(&who, req).await?;
    assert_eq!(sparse.stages.len(), 1);
    assert!(matches!(sparse.stages[0].volume, Volume::Exact { rows_upper_bound: 1, .. }));
    assert_eq!(project.plan(&who, fork).await?, frozen);
    assert_eq!(project.plan(&who, slice).await?, filtered);
    assert_eq!(store.traffic().requests, start);
    Ok(())
}

// RQ0133.2 and RT0020.7. Reuse this module's real Git, store and published result fixtures.
// Three rows cost $3 and took 6 worker seconds in the recorded successful run.
fn estimate_values(plan: &tl_api::PlanSummary, seconds: Option<f64>, usd: Option<f64>) {
    assert_eq!((plan.est_worker_s, plan.est_usd), (seconds, usd));
    let wire = serde_json::to_value(plan).unwrap();
    // Require explicit keys on the wire. Missing keys cannot pass as JSON null.
    assert_eq!(wire.get("est_worker_s"), Some(&serde_json::json!(seconds)));
    assert_eq!(wire.get("est_usd"), Some(&serde_json::json!(usd)));
}

#[tokio::test]
async fn explicit_zero_price_has_a_basis_but_no_timing_history() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    let base = FLOW.split("let previous").next().unwrap();
    crate::write_path(&path, base);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let repo = GitRepository::open(&dir)?;
    let source = repo.working_tree(&Map::new())?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
    let rows = compiled.names.tables["flow.tlane:rows"].row.node.clone();
    let req = PlanRequest::bind(compiled, &["flow.tlane:result".into()], "main".into(), None, None)?;
    initialize(&store, &req, &rows).await?;
    let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
    let who = Caller::unlimited("owner", store.store().clone());
    let count = store.traffic().requests;
    let writes = store.stats().writes;
    let mut keys = vec![];
    let cases = [
        ("", None),
        ("tune result { cost_per_1k_rows=0 }", Some(0.)),
        ("tune result { cost_per_1k_rows=125 }", Some(0.375)),
        ("", None),
    ];
    for (suffix, usd) in cases {
        crate::write_path(&path, format!("{base}{suffix}\n"));
        let report = project.plan(&who, request(&repo, "result")?).await?;
        assert_eq!(report.stages.len(), 1);
        assert!(matches!(report.stages[0].volume, Volume::Exact { rows_upper_bound: 3, .. }));
        estimate_values(&report, None, usd);
        keys.push(report.plan_hash);
    }
    assert_eq!(keys[0], keys[3]);
    assert_ne!(keys[1], keys[0]);
    assert_ne!(keys[2], keys[1]);
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    Ok(())
}

#[tokio::test]
async fn rendered_full_hits_have_no_estimate_and_refresh_reprices_history() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    crate::write_path(&path, FLOW);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    let rows = publish_result(&store, &mut repo).await?;
    let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
    let who = Caller::unlimited("owner", store.store().clone());
    let count = store.traffic().requests;
    let writes = store.stats().writes;
    for (suffix, usd) in [
        ("", 3.),
        ("tune result { cost_per_1k_rows=0 }", 0.),
        ("tune result { cost_per_1k_rows=125 }", 0.375),
    ] {
        crate::write_path(&path, format!("{FLOW}{suffix}\n"));
        let mut req = request(&repo, "result")?;
        let hit = project.plan(&who, req.clone()).await?;
        assert_eq!(hit.cached, 2);
        assert!(hit.stages.is_empty());
        estimate_values(&hit, None, None);
        req.selection.cache = Some("REFRESH flow.tlane:result".into());
        let refresh = project.plan(&who, req).await?;
        assert_eq!(refresh.stages.len(), 1);
        estimate_values(&refresh, Some(6.), Some(usd));
    }
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    crate::write_path(&path, FLOW);
    replace(&store, &rows, 0, "edit").await?;
    let count = store.traffic().requests;
    let writes = store.stats().writes;
    let sparse = project.plan(&who, request(&repo, "result")?).await?;
    assert_eq!(sparse.stages.len(), 1);
    assert!(matches!(sparse.stages[0].volume, Volume::Exact { rows_upper_bound: 1, .. }));
    estimate_values(&sparse, Some(2.), Some(1.));
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    Ok(())
}
// RQ0132.1, RT0010.5 and RT0012.5. Different historical names can share today's lineage.
// Only selected occurrences may participate in resolving yesterday's stored names.
#[tokio::test]
async fn unselected_historical_alias_cannot_hide_a_published_view() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    crate::write_path(&path, FLOW);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let seed = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
    let who = Caller::unlimited("owner", store.store().clone());
    let count = store.traffic().requests;
    let writes = store.stats().writes;
    let base = project.plan(&who, request(&repo, "previous")?).await?;
    assert!(base.stages.is_empty());
    assert_eq!(base.seed.as_ref(), Some(&seed));
    let decoy = "let decoy=result\nlet other=decoy@main\n";
    for program in [format!("{FLOW}{decoy}"), format!("{decoy}{FLOW}")] {
        crate::write_path(&path, &program);
        // Missing at this revision, even though its current hash matches the stored table.
        let missing = project.plan(&who, request(&repo, "other")?).await;
        assert!(matches!(missing, Err(Error::VersionGone(_))));
        let mut both = request(&repo, "previous")?;
        if let Target::File { names, .. } = &mut both.selection.target {
            names.push("other".into());
        }
        let multiple = project.plan(&who, both).await;
        assert!(matches!(multiple, Err(Error::VersionGone(_))));
        let present = project.plan(&who, request(&repo, "previous")?).await?;
        assert_eq!(present.plan_hash, base.plan_hash);
        assert!(present.stages.is_empty());
        assert_eq!(present.seed.as_ref(), Some(&seed));
        fs::write(
            &path,
            format!("{program}let selected=identity(previous.value)\nlet absent=identity(other.value)\n"),
        )
        .unwrap();
        let wanted = project.plan(&who, request(&repo, "selected")?).await?;
        assert_eq!(wanted.stages.len(), 1);
        assert_eq!(wanted.stages[0].name, "flow.tlane:selected");
        let denied = project.plan(&who, request(&repo, "absent")?).await;
        assert!(matches!(denied, Err(Error::VersionGone(_))));
    }
    for target in ["decoy", "result"] {
        let looped = format!("let looped=loop(max_iters=2) {{ let old={target}@main return old }}");
        crate::write_path(&path, format!("{FLOW}let decoy=result\n{looped}"));
        let nested = project.plan(&who, request(&repo, "looped")?).await;
        if target == "decoy" {
            assert!(
                matches!(nested, Err(Error::VersionGone(_))),
                "missing historical loop input: {nested:?}"
            );
        } else {
            let nested = nested?;
            assert_eq!(nested.stages.len(), 1);
            assert_eq!(nested.cached, 1, "the archived value is an immutable input to the loop");
        }
    }
    crate::write_path(&path, FLOW);
    assert_eq!(project.plan(&who, request(&repo, "previous")?).await?, base);
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    assert_eq!(store.head("main")?.expected, Some(seed));
    Ok(())
}
mod history;

#[path = "archive.rs"]
mod archive;

#[path = "bindings.rs"]
mod bindings;

#[path = "inline.rs"]
mod inline;

#[tokio::test]
async fn full_hit_registers_and_publishes_once_without_a_joined_node() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", FLOW);
    let leaf = dir.join("ops.py");
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let owner = Project::new(store.clone(), dir.clone(), storage.path().to_owned())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let submit = || -> Result<tl_api::Run> {
        Ok(tl_api::Run {
            plan: request(&repo, "result")?,
            expected_plan_hash: None,
            trial: None,
            message: "one write".into(),
            detach: false,
        })
    };
    let mut previous = store.history().snapshot("main")?;
    let objects = store.traffic().requests;
    for _ in 0..2 {
        let before = store.stats();
        let info = owner.run(&caller, submit()?).await?;
        let after = store.stats();
        assert_eq!(info.leases, 0);
        assert_eq!(info.cached, 2);
        let id = store.latest_run("main")?;
        assert_eq!(id, info.progress.run);
        let (publication, manifest) = store.run_outcome(&id)?;
        assert_eq!(info.progress.state, tl_api::RunState::Succeeded(manifest.id.clone()));
        assert_eq!(publication, Publication::Advanced(manifest.id.clone()));
        assert_ne!(manifest.git.git_sha, previous.git.git_sha);
        assert_eq!(manifest.parent.as_ref(), Some(&previous.id));
        assert_eq!(manifest.git.run_message, "one write");
        assert_eq!(store.traffic().requests, objects);
        assert_eq!(after.writes - before.writes, 1, "full hit paid for separate registration");
        assert_eq!(after.transactions - before.transactions, 3, "expected base, probe and publication");
        previous = manifest;
    }
    let captures = || fs::read_dir(dir.join(".git/refs/tl/runs")).unwrap().count();
    let count = captures();
    fs::write(leaf, "def identity(x: str) -> str:\n    return x.upper()\n").unwrap();
    let err = owner.run(&caller, submit()?).await.unwrap_err();
    assert!(err.to_string().contains("no execution node joined"), "{err}");
    assert_eq!(captures(), count);
    assert_eq!(store.head("main")?.expected, Some(previous.id));
    assert_eq!(store.traffic().requests, objects);
    Ok(())
}

#[path = "preview/closed.rs"]
mod closed;

#[path = "preview/workbench.rs"]
mod workbench;

#[path = "preview/expansion.rs"]
mod expansion;

#[path = "preview/system.rs"]
mod system;
