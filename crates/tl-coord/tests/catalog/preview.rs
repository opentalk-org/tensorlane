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
    let rows = compiled.names.tables["flow.tlane:rows"].row.node.clone();
    let req = PlanRequest::bind(compiled, &["flow.tlane:result".into()], "main".into(), None, None)?;
    initialize(store, &req, &rows).await?;
    let mut plan = prepare(store, &req).await?;
    assert_eq!(plan.stages.len(), 1);
    finish(store, &mut plan, 0, &rows, "b").await?;
    let id = plan.stages[0].node_id.clone();
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone())?;
    let manifest = CommitManifest {
        metrics: Map::from([(
            id.clone(),
            tl_work::TelemetrySnapshot { rows: 3, worker_s: 6., usd: 3., bytes: 24 },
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
    let dir = tl_repo::init(root.path())?;
    fs::write(dir.join("flow.tlane"), FLOW).unwrap();
    let leaf = dir.join("ops.py");
    fs::write(&leaf, "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    let rows = publish_result(&store, &mut repo).await?;
    let seed = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir.clone())?;
    let who = Caller { store: store.store().clone(), principal: "owner".into() };
    let wrong = Caller { store: tl_run::StoreId("other".into()), principal: "owner".into() };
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
