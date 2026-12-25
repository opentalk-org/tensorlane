#[path = "../../tl-plan/tests/support/audio.rs"]
pub mod audio;
#[path = "../../tl-plan/tests/support/edits.rs"]
pub mod edits;
#[path = "../../tl-plan/tests/support/mod.rs"]
pub mod support;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{NodeId, TargetPort};
use tl_pack::{ArtifactReader, Scoped};
use tl_plan::{ExecutionPlan, PlanRequest, StageCompletion, derive_keys, finalize_plan};
use tl_run::{Caller, GitRun};
use tl_storage::Local;
use tl_store::{Catalog, CommitManifest, Edit, Editable, Publication, PublicationStore, SignedReads, Store};

/// Write a pipeline file and give its `external` declarations `tl.lock` root
/// IDs through the same allocation as `tl check --update-lock`. Runs refuse
/// unlocked roots. IDs derive from the test directory and declaration, so a
/// rewrite keeps them, as an updated lock would.
fn write_source(dir: &std::path::Path, file: &str, text: impl AsRef<str>) {
    std::fs::write(dir.join(file), text.as_ref()).unwrap();
    let mut vfs = tl_source::InMemoryVfs::default();
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".tlane") {
            vfs.add(&name, std::fs::read(entry.path()).unwrap());
        }
    }
    let mut fresh = |name: &str| tl_core::digest("test-root", [dir.to_string_lossy().as_ref(), name]);
    let roots = tl_lang::allocate_roots(&vfs, &Map::new(), &mut fresh).unwrap();
    let prior = std::fs::read_to_string(dir.join("tl.lock")).unwrap_or_default();
    let mut lock: String = prior.split("\n[roots.").next().unwrap_or_default().to_owned();
    if lock.starts_with("[roots.") {
        lock.clear();
    }
    for (name, root) in roots {
        lock += &format!("\n[roots.\"{name}\"]\nid = \"{}\"\nschema = \"{}\"\n", root.id, root.schema);
    }
    std::fs::write(dir.join("tl.lock"), lock).unwrap();
}

/// `write_source` for a full path.
fn write_path(path: &std::path::Path, text: impl AsRef<str>) {
    write_source(path.parent().unwrap(), &path.file_name().unwrap().to_string_lossy(), text)
}

fn data(cols: &[(&str, Vec<&str>)]) -> RecordBatch {
    RecordBatch::try_from_iter(
        cols.iter().map(|(k, vals)| (*k, Arc::new(StringArray::from(vals.clone())) as ArrayRef)),
    )
    .unwrap()
}
fn catalog() -> (tempfile::TempDir, Store<Local>) {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 4, 128 << 20).unwrap();
    let store = Store::create(root.path().join("catalog"), local).unwrap();
    (root, store)
}
/// Test roots sit below a guard marker that forbids implicit nested
/// repositories, so create the Git checkout explicitly first.
fn init_repo(path: &std::path::Path) -> Result<std::path::PathBuf> {
    let git = std::process::Command::new("git").args(["init", "-q"]).current_dir(path).status();
    assert!(git.is_ok_and(|s| s.success()), "git init");
    tl_repo::init(path)
}
fn input(s: &Store<Local>, id: &NodeId) -> Result<tl_catalog::TableRoot> {
    Ok(s.history().snapshot("main")?.nodes[id].tables[""].root.clone().unwrap())
}
async fn prepare(s: &Store<Local>, req: &PlanRequest) -> Result<ExecutionPlan> {
    let who = Caller::unlimited("owner", s.store().clone());
    let reads = s.traffic().requests;
    let base = s.base(&who, "main", None, None, &req.base_nodes()?).await?;
    let (keys, spec) = derive_keys(req, &base.snapshot())?;
    let (facts, inputs) = s.probe(&base, &spec).await?;
    assert_eq!(s.traffic().requests, reads);
    finalize_plan(keys, &facts, &inputs, &base.pricing)
}
async fn initialize(s: &Store<Local>, req: &PlanRequest, id: &NodeId) -> Result<()> {
    let row = data(&[("value", vec!["a", "b", "c"]), ("label", vec!["x", "y", "x"])]);
    let root = s.tables().ingest(id, &req.graph.nodes[id].outputs[""], &row).await?;
    s.history().put_source(&s.head("main")?, id, &root)?;
    Ok(())
}
async fn replace(s: &Store<Local>, id: &NodeId, col: usize, value: &str) -> Result<()> {
    s.edit(
        s.head("main")?,
        TargetPort { node: id.clone(), port: None },
        Edit::Replace { block: 0, column: col, positions: vec![1], values: data(&[("one", vec![value])]) },
    )
    .await?;
    Ok(())
}
async fn finish(
    s: &Store<Local>,
    p: &mut ExecutionPlan,
    i: usize,
    parent: &NodeId,
    middle: &str,
) -> Result<Vec<usize>> {
    let id = &p.stages[i].node_id;
    let node = &p.graph.nodes[id];
    let parent = p.resolved.nodes[parent].tables[""].root.as_ref().unwrap();
    let batch = data(&[("value", vec!["a", middle, "c"])]);
    let root = s.tables().aligned(parent, &node.outputs[""], &batch).await?;
    let proof =
        s.seal(node, &p.resolved.nodes[id].snapshot_hash, Map::from([(String::new(), root)]), parent.rows)?;
    p.complete_stage(StageCompletion { stage: i, plan_hash: p.plan_hash.clone(), proof, changes: Map::new() })
}

#[tokio::test]
async fn cold_aligned_chain_rebinds_predicted_dependencies() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, ids) = edits::chain();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    assert_eq!(p.stages.len(), 3);
    assert_eq!(p.report.cached, 1);
    let predicted = p.resolved.nodes[&ids[1]].snapshot_hash.clone();
    finish(&s, &mut p, 0, &source, "map").await?;
    assert_ne!(p.resolved.nodes[&ids[1]].snapshot_hash, predicted);
    finish(&s, &mut p, 1, &ids[0], "embed").await?;
    finish(&s, &mut p, 2, &ids[1], "class").await?;
    let before = input(&s, &source)?;
    replace(&s, &source, 1, "other label").await?;
    assert_eq!(input(&s, &source)?.domain, before.domain);
    let next = prepare(&s, &req).await?;
    assert_eq!(next.resolved.nodes[&ids[0]].snapshot_hash, p.resolved.nodes[&ids[0]].snapshot_hash);
    Ok(())
}

async fn publish(s: &Store<Local>, p: ExecutionPlan, run: &str) -> Result<()> {
    let head = s.head("main")?;
    let git = GitRun {
        run_id: run.into(),
        git_sha: tl_core::digest("git-fixture", [run])[..40].into(),
        ..Default::default()
    };
    s.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: p.resolved.nodes,
        targets: p.targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    let result = s.publish(head.clone(), manifest.clone()).await?;
    assert!(matches!(result, Publication::Advanced(_)));
    assert_eq!(s.publish(head, manifest).await?, result);
    Ok(())
}
#[tokio::test]
async fn warm_and_incremental_plans_from_real_certificates() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, ids) = edits::chain();
    initialize(&s, &req, &source).await?;
    let mut cold = prepare(&s, &req).await?;
    finish(&s, &mut cold, 0, &source, "map").await?;
    finish(&s, &mut cold, 1, &ids[0], "embed").await?;
    finish(&s, &mut cold, 2, &ids[1], "class").await?;
    publish(&s, cold, "cold").await?;
    let start = s.traffic();
    let warm = prepare(&s, &req).await?;
    assert_eq!(warm.report.cached, 4);
    assert!(warm.stages.is_empty());
    publish(&s, warm, "warm").await?;
    assert_eq!(s.traffic().requests, start.requests);
    replace(&s, &source, 1, "other label").await?;
    assert!(prepare(&s, &req).await?.stages.is_empty());
    replace(&s, &source, 0, "edit").await?;
    let mut plan = prepare(&s, &req).await?;
    assert_eq!(plan.stages.len(), 3);
    for (i, parent) in [&source, &ids[0], &ids[1]].into_iter().enumerate() {
        let tl_work::MaskSpec::Pages(index) = &plan.stages[i].mask else { panic!("missing mask at {i}") };
        assert_eq!(index.rows, 1);
        assert_eq!(s.positions(index, 0, 0)?, [1]);
        finish(&s, &mut plan, i, parent, &format!("new-{i}")).await?;
    }
    publish(&s, plan, "incremental").await?;
    replace(&s, &source, 0, "other").await?;
    let mut plan = prepare(&s, &req).await?;
    assert!(finish(&s, &mut plan, 0, &source, "new-0").await?.is_empty());
    assert_eq!(plan.report.cached, 3);
    Ok(())
}

#[tokio::test]
async fn group_move_selects_two_buckets_even_with_one_changed_position() -> Result<()> {
    use tl_graph::{
        Arg, CallSpec, ComputeShape, Delivery, InputRef, InvocationScope, OpKind, Projection, Runtime,
    };
    let (_root, s) = catalog();
    let (mut req, id, _) = audio::clips();
    let mut call = CallSpec { scope: InvocationScope::Keyed { keys: 1 }, ..Default::default() };
    call.args.insert(
        "arg".into(),
        Arg::Input {
            domain: "group:0".into(),
            value: Projection::Slot("arg".into()),
            delivery: Delivery::List,
        },
    );
    let mut op = audio::op(
        "reduce",
        OpKind::Compute { call: Box::new(call), shape: ComputeShape::Reduce, runtime: Runtime::Python },
    );
    let input = InputRef { node: id.clone(), ..Default::default() };
    op.inputs.insert("arg".into(), input.at(0));
    op.inputs.insert(CallSpec::group_slot("group:0", 0), input.at(1));
    op.inputs.insert("group:0".into(), input);
    let target = req.graph.insert(op)?;
    req.targets = vec![TargetPort { node: target.clone(), port: None }];
    initialize(&s, &req, &id).await?;
    let mut plan = prepare(&s, &req).await?;
    let node = &plan.graph.nodes[&target];
    let result = s.tables().ingest(&target, &node.outputs[""], &data(&[("value", vec!["ac", "b"])])).await?;
    let proof =
        s.seal(node, &plan.resolved.nodes[&target].snapshot_hash, Map::from([(String::new(), result)]), 2)?;
    plan.complete_stage(StageCompletion {
        stage: 0,
        plan_hash: plan.plan_hash.clone(),
        proof,
        changes: Map::new(),
    })?;
    publish(&s, plan, "grouped").await?;
    replace(&s, &id, 1, "x").await?;
    let p = prepare(&s, &req).await?;
    let tl_work::MaskSpec::Pages(index) = &p.stages[0].mask else { panic!("missing group selection") };
    assert_eq!(index.units, 2);
    let changes = s.changes(index, 0, 2)?;
    assert_ne!(changes[0].unit, changes[1].unit);
    assert!(changes.iter().all(|c| matches!(c.unit, tl_work::UnitKey::Bucket(_))));
    Ok(())
}
#[tokio::test]
async fn evict_identity_map_does_not_evict_editable_source() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "b").await?;
    let key = p.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, p, "identity").await?;
    s.collector().evict(&key, "", s.head("main")?.eviction_epoch)?;
    let plan = prepare(&s, &req).await?;
    assert_eq!(plan.stages.len(), 1);
    assert_eq!(plan.stages[0].node_id, id);
    Ok(())
}
#[path = "catalog/branches.rs"]
mod branches;
#[path = "catalog/metrics.rs"]
mod metrics;
#[path = "catalog/tags.rs"]
mod tags;
#[path = "catalog/usage.rs"]
mod usage;

#[tokio::test]
async fn stale_seal_cannot_be_published_after_an_edit() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, output) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut cold = prepare(&s, &req).await?;
    finish(&s, &mut cold, 0, &source, "result").await?;
    publish(&s, cold, "original").await?;
    replace(&s, &source, 1, "unrelated").await?;
    publish(&s, prepare(&s, &req).await?, "same-projection").await?;
    replace(&s, &source, 0, "input changed").await?;
    let head = s.head("main")?;
    let git = GitRun { run_id: "stale".into(), git_sha: "1".repeat(40), ..Default::default() };
    s.begin_run(&head, &git, head.expected.clone(), None)?;
    let mut manifest = CommitManifest {
        nodes: s.history().snapshot("main")?.nodes,
        targets: vec![TargetPort { node: output, port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(s.publish(head.clone(), manifest.clone()).await.is_err());
    manifest.nodes.remove(&source);
    assert!(s.publish(head.clone(), manifest).await.is_err());
    assert_eq!(s.head("main")?, head);
    Ok(())
}

#[path = "catalog/declarations.rs"]
mod declarations;
#[path = "catalog/preview.rs"]
mod preview;

#[path = "catalog/coverage.rs"]
mod coverage;

#[path = "catalog/edits.rs"]
mod changed;

#[path = "catalog/ordinal.rs"]
mod ordinal;

#[path = "catalog/field_groups.rs"]
mod field_groups;
#[path = "catalog/pruning.rs"]
mod pruning;
#[path = "catalog/stream_edits.rs"]
mod stream_edits;

#[tokio::test]
async fn withdrawn_output_blocks_reset_without_poisoning_earlier_source() -> Result<()> {
    use tl_store::{RefEdit, References};
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let original = s.head("main")?.expected.unwrap();
    let mut p = prepare(&s, &req).await?;
    finish(&s, &mut p, 0, &source, "b").await?;
    let execution = p.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, p, "identity").await?;
    let produced = s.head("main")?.expected.unwrap();
    s.collector().evict(&execution, "", s.head("main")?.eviction_epoch)?;
    replace(&s, &source, 1, "label").await?;
    let partial = s.head("main")?.expected.unwrap();
    replace(&s, &source, 1, "next").await?;
    let reset = |to: String| RefEdit::Reset { head: s.head("main").unwrap(), to };
    let initial = s.head("main")?;
    let requests = s.traffic().requests;
    for target in [&produced, &partial] {
        assert!(matches!(s.edit_ref(reset(target.clone())).await, Err(tl_core::Error::VersionGone(_))));
        assert_eq!(initial, s.head("main")?);
    }
    assert_eq!(s.edit_ref(reset(original.clone())).await?, Some(original));
    assert_eq!(s.traffic().requests, requests);
    Ok(())
}

fn query_worker() -> Result<tl_coord::QueryNode<Local>> {
    Ok(Arc::new(tl_node::query_worker(256 << 20, 2)?))
}

#[tokio::test]
async fn sql_metadata_requires_a_grant_and_consistent_capture() -> Result<()> {
    use futures::TryStreamExt;
    use tl_core::Error;

    let (_root, store) = catalog();
    let snapshot = Arc::new(store.history().read_branch("main")?);
    let mut access = store.clone().query_access(snapshot, &Default::default())?;
    let (_, tables) = store.history().grant_system(&mut access, vec!["refs"], None)?;
    let (root, schema) = &tables["refs"];
    let request =
        |root: &str| access.scan(tl_work::Scan { root: &root.to_owned(), schema, projection: &[0] });
    assert!(matches!(request("catalog/jobs").try_next().await, Err(Error::PermissionDenied(_))));
    let mut rows = request(root);
    let (req, source, _) = edits::chain();
    initialize(&store, &req, &source).await?;
    assert!(matches!(rows.try_next().await, Err(Error::PlanStale)));
    let active = Arc::new(store.history().read_branch("main")?);
    let mut scoped = store.clone().query_access(active, &Default::default())?;
    assert!(matches!(
        store.history().grant_system(&mut scoped, vec!["errors", "logs"], Some("main")),
        Err(Error::PermissionDenied(_))
    ));
    let denied = |root: &str| scoped.scan(tl_work::Scan { root: &root.to_owned(), schema, projection: &[0] });
    assert!(matches!(denied("catalog/errors/main").try_next().await, Err(Error::PermissionDenied(_))));
    let (_, grants) = store.history().grant_system(&mut scoped, vec!["errors"], Some("main"))?;
    let (root, schema) = &grants["errors"];
    let request =
        |root: &str| scoped.scan(tl_work::Scan { root: &root.to_owned(), schema, projection: &[0] });
    assert!(request(root).try_collect::<Vec<_>>().await?.iter().all(|batch| batch.num_rows() == 0));
    let grants = scoped.signed()?;
    let joined = |root: &str| grants.scan(tl_work::Scan { root: &root.to_owned(), schema, projection: &[0] });
    assert!(joined(root).try_next().await?.is_none());
    for outside in ["catalog/errors", "catalog/errors/other", "catalog/logs"] {
        assert!(matches!(joined(outside).try_next().await, Err(Error::PermissionDenied(_))));
        assert!(matches!(request(outside).try_next().await, Err(Error::PermissionDenied(_))));
    }
    // An inspection may read its own commit's metadata pages, which describe
    // exactly the inspected snapshot, but still no project-wide table.
    let inspected = Arc::new(store.history().read_branch("main")?);
    let mut pages = store.clone().query_access(inspected.clone(), &Default::default())?;
    assert!(matches!(
        store.history().grant_system(&mut pages, vec!["tables", "logs"], Some("main")),
        Err(Error::PermissionDenied(_))
    ));
    let mut pages = store.clone().query_access(inspected, &Default::default())?;
    let (_, grants) = store.history().grant_system(&mut pages, vec!["tables", "nodes"], Some("main"))?;
    let (root, schema) = &grants["tables"];
    let scan = |root: &str| pages.scan(tl_work::Scan { root: &root.to_owned(), schema, projection: &[0] });
    let rows: usize = scan(root).try_collect::<Vec<_>>().await?.iter().map(|b| b.num_rows()).sum();
    assert!(rows > 0, "the inspected commit's tables are listed");
    assert!(matches!(scan("catalog/logs").try_next().await, Err(Error::PermissionDenied(_))));
    Ok(())
}
