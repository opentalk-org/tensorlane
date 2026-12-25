mod common;
use common::{batch, schema, store};
use futures::TryStreamExt;
use tl_catalog::{ProbeSpec, Recovery};
use tl_core::{Error, Result, Set};
use tl_graph::{LineageId, TargetPort};
use tl_pack::{ArtifactReader, Scoped};
use tl_run::{Caller, GitRun};
use tl_storage::{Local, ObjectDeleter, ObjectReader};
use tl_store::{Catalog, CommitManifest, Publication, PublicationStore, RefEdit, References, Store};
use tl_work::{Scan, UnitKey};
fn git(run: &str) -> GitRun {
    GitRun {
        run_id: run.into(),
        git_sha: tl_core::digest("git-fixture", [run])[..40].into(),
        ..Default::default()
    }
}
async fn source(s: &Store<Local>) -> Result<LineageId> {
    let id = LineageId("source".into());
    let r = s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await?;
    s.history().put_source(&s.head("main")?, &id, &r)?;
    Ok(id)
}
fn proposal(s: &Store<Local>, id: &LineageId, run: &str) -> Result<CommitManifest> {
    let head = s.head("main")?;
    let git = git(run);
    s.begin_run(&head, &git, head.expected.clone(), None)?;
    let base = s.history().snapshot("main")?;
    Ok(CommitManifest {
        nodes: base.nodes,
        targets: vec![TargetPort { node: id.clone(), port: None }],
        git,
        parent: head.expected,
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    })
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_publications_and_aba() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let a = proposal(&s, &id, "first")?;
    let b = proposal(&s, &id, "second")?;
    let publish = |p| {
        let h = head.clone();
        let db = s.clone();
        tokio::spawn(async move { db.publish(h, p).await })
    };
    let (left, right) = tokio::join!(publish(a), publish(b));
    let results = [left.unwrap()?, right.unwrap()?];
    assert_eq!(results.iter().filter(|r| matches!(r, Publication::Advanced(_))).count(), 1);
    assert_eq!(
        results.iter().filter(|r| matches!(r, Publication::FailedRef { head_changed: true, .. })).count(),
        1
    );
    let before = s.head("main")?;
    s.edit_ref(RefEdit::Delete { head: before.clone() }).await?;
    let absent = s.head("main")?;
    s.edit_ref(RefEdit::Branch { head: absent.clone(), from: before.expected.clone().unwrap() }).await?;
    assert_eq!(before.expected, s.head("main")?.expected);
    assert!(s.head("main")?.generation > absent.generation);
    let from = before.expected.clone().unwrap();
    assert_eq!(s.edit_ref(RefEdit::Delete { head: before }).await, Err(Error::PlanStale));
    s.edit_ref(RefEdit::Delete { head: s.head("main")? }).await?;
    assert_eq!(s.edit_ref(RefEdit::Branch { head: absent, from }).await, Err(Error::PlanStale));
    Ok(())
}
#[tokio::test]
async fn incomplete_or_wrong_git_cannot_replace_success() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let manifest = proposal(&s, &id, "run")?;
    let mut wrong = manifest.clone();
    wrong.git.git_sha = "b".repeat(40);
    assert_eq!(s.publish(head.clone(), wrong).await, Err(Error::PlanStale));
    let mut missing = manifest.clone();
    missing.nodes.clear();
    assert!(s.publish(head.clone(), missing).await.is_err());
    assert_eq!(s.head("main")?, head);
    let failed = CommitManifest { status: "partial".into(), ..manifest };
    assert!(matches!(
        s.publish(head.clone(), failed).await?,
        Publication::FailedRef { head_changed: false, .. }
    ));
    assert_eq!(s.head("main")?, head);
    assert_eq!(s.history().snapshot("failed/run")?.status, "partial");
    Ok(())
}
#[tokio::test]
async fn source_seal_cannot_supersede_a_computation() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let mut manifest = proposal(&s, &id, "partial")?;
    let node = &manifest.nodes[&id];
    // Both records can claim the same operation. The stored source proof
    // still carries no evidence of a computation by that executable.
    let progress = Recovery {
        lineage: id.clone(),
        execution: node.execution.clone().unwrap(),
        dependencies: node.snapshot_hash.clone(),
        executable: "arbitrary executable".into(),
        remaining: s.index_changes([(UnitKey::Chunk("batch".into()), vec![0])])?,
        checked_epoch: head.eviction_epoch,
    };
    s.checkpoint("partial", &progress)?;
    manifest.ops.insert(id, progress.executable);
    let requests = s.traffic().requests;
    let result = s.publish(head.clone(), manifest).await;
    assert_eq!(result, Err(Error::PlanStale), "source proof accepted as a computed seal");
    assert_eq!(head, s.head("main")?);
    assert_eq!(s.traffic().requests, requests);
    Ok(())
}
#[tokio::test]
async fn checkpoint_and_snapshot_survive_owner_loss() -> Result<()> {
    let (root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    let manifest = proposal(&s, &id, "interrupted")?;
    let remaining = s.index_changes([(UnitKey::Chunk("a".into()), vec![1])])?;
    let recovery = Recovery {
        lineage: id.clone(),
        execution: "staged".into(),
        dependencies: "old".into(),
        executable: "op".into(),
        remaining: remaining.clone(),
        checked_epoch: head.eviction_epoch,
    };
    s.checkpoint("interrupted", &recovery)?;
    let orphan = s.tables().ingest(&id, &schema(), &batch(vec![1], vec![99])).await?;
    drop(s);
    let (fs, _) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let s = Store::open(root.path().join("catalog"), fs)?;
    assert_eq!(s.head("main")?.expected, head.expected);
    assert_ne!(s.history().snapshot("main")?.nodes[&id].tables[""].root, Some(orphan));
    assert_eq!(s.publish(head, manifest).await, Err(Error::PlanStale));
    let who = Caller::unlimited("owner", s.store().clone());
    let selected = Set::from([id.clone()]);
    let retry = "interrupted".to_owned();
    let seed = s.base(&who, "main", None, Some(&retry), &selected).await?;
    let spec =
        ProbeSpec { nodes: selected, binding: "test".into(), retry: Some(retry), ..Default::default() };
    let (facts, _) = s.probe(&seed, &spec).await?;
    assert_eq!(facts.recovered[&id].remaining, remaining);
    assert_eq!(s.positions(&remaining, 0, 0)?, [1]);
    assert_eq!(s.traffic().requests, 0);
    Ok(())
}
#[tokio::test]
async fn retirement_waits_for_scan_and_loss_revokes_proofs() -> Result<()> {
    let (root, s) = store();
    let (fs, mut owner) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let id = source(&s).await?;
    let key = s.history().snapshot("main")?.nodes[&id].tables[""].root.clone().unwrap().content;
    let scan = || s.scan(Scan { root: &key, projection: &[0], schema: &schema() });
    let mut reader = scan();
    s.tables().compact(&key, 0).await?;
    assert!(s.collector().sweep(&mut owner).await.is_err());
    assert_eq!(reader.try_next().await?.unwrap().num_rows(), 2);
    drop(reader);
    assert!(s.collector().sweep(&mut owner).await? > 0);
    let items = fs.list("", None, 8).await?;
    assert_eq!(items.len(), 1);
    let before = s.head("main")?;
    owner.delete(&items).await?;
    assert!(scan().try_next().await.is_err());
    assert!(s.head("main")?.eviction_epoch > before.eviction_epoch);
    let who = Caller::unlimited("owner", s.store().clone());
    let nodes = Set::from([id.clone()]);
    let base = s.base(&who, "main", None, None, &nodes).await?;
    let spec = ProbeSpec { nodes, binding: "test".into(), ..Default::default() };
    let requests = s.traffic().requests;
    assert!(matches!(s.probe(&base, &spec).await, Err(Error::VersionGone(_))));
    assert_eq!(requests, s.traffic().requests);
    s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await?;
    assert!(s.probe(&base, &spec).await?.0.certificates[&id].available.contains(""));
    Ok(())
}

#[tokio::test]
async fn separate_seed_preserves_destination_siblings_and_parent() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let seed = s.head("main")?.expected.unwrap();
    let sibling = LineageId("unrelated".into());
    let r = s.tables().ingest(&sibling, &schema(), &batch(vec![3], vec![8])).await?;
    s.history().put_source(&s.head("main")?, &sibling, &r)?;
    let head = s.head("main")?;
    let git = git("seeded");
    s.begin_run(&head, &git, Some(seed.clone()), None)?;
    let manifest = CommitManifest {
        nodes: s.history().snapshot(&seed)?.nodes,
        targets: vec![TargetPort { node: id, port: None }],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    s.publish(head.clone(), manifest).await?;
    let latest = s.history().snapshot("main")?;
    assert_eq!(latest.parent, head.expected);
    assert!(latest.nodes.contains_key(&sibling));
    Ok(())
}
#[tokio::test]
async fn progress_cannot_move_to_unrelated_rows() -> Result<()> {
    let (_root, s) = store();
    let id = source(&s).await?;
    let head = s.head("main")?;
    proposal(&s, &id, "run")?;
    let progress = |rows| -> Result<_> {
        Ok(Recovery {
            lineage: id.clone(),
            execution: "staged".into(),
            dependencies: "old".into(),
            executable: "op".into(),
            remaining: s.index_changes([(UnitKey::Chunk("a".into()), rows)])?,
            checked_epoch: head.eviction_epoch,
        })
    };
    s.checkpoint("run", &progress(vec![1, 2])?)?;
    assert_eq!(s.checkpoint("run", &progress(vec![3])?), Err(Error::PlanStale));
    s.checkpoint("run", &progress(vec![1])?)?;
    Ok(())
}

#[tokio::test]
async fn stale_writer_and_incomplete_batches_fail_closed() -> Result<()> {
    use futures::stream;
    use tl_pack::ArtifactWriter;
    use tl_work::Destination;
    let (_root, s) = store();
    let id = source(&s).await?;
    let proposal = proposal(&s, &id, "writer")?;
    let dest = || Destination {
        output: TargetPort { node: LineageId("dense".into()), port: None },
        unit: UnitKey::Chunk("a".into()),
    };
    let old = s.tables().dense_writer("writer", &dest(), schema(), 2)?;
    assert!(s.publish(s.head("main")?, proposal).await.is_err());
    let new = s.tables().dense_writer("writer", &dest(), schema(), 2)?;
    let first = || Ok(batch(vec![1], vec![2]));
    assert!(old.persist(dest(), stream::iter([first()])).await.is_err());
    assert!(new.persist(dest(), stream::iter([first()])).await.is_err());
    let receipt = new.persist(dest(), stream::iter([first(), Ok(batch(vec![2], vec![4]))])).await?;
    assert_eq!(receipt.rows, 2);
    assert!(s.tables().dense_writer("writer", &dest(), schema(), 2).is_err());
    let scan = Scan { root: &receipt.artifact.0, projection: &[0, 1], schema: &schema() };
    assert_eq!(s.scan(scan).try_next().await?.unwrap().num_rows(), 2);
    Ok(())
}

#[tokio::test]
async fn blob_pack_loss_revokes_its_consumers_only() -> Result<()> {
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch};
    use bytes::Bytes;
    use std::sync::Arc;
    use tl_graph::{Field, TypeSpec};
    use tl_pack::Blob;
    let (root, s) = store();
    let (fs, mut owner) = Local::open(root.path().join("objects"), 4, 128 << 20)?;
    let unrelated = source(&s).await?;
    let blobs = s.blobs(&[Bytes::from(vec![9; 131072])]).await?;
    let Blob::Descriptor(descriptor) = &blobs[0] else { panic!() };
    let make = |bytes: &[u8]| {
        RecordBatch::try_from_iter([(
            "payload",
            Arc::new(FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap()) as ArrayRef,
        )])
        .unwrap()
    };
    let id = LineageId("video".into());
    let fields = vec![Field::new("payload", TypeSpec::Blob)];
    let result = s.tables().ingest(&id, &fields, &make(descriptor)).await?;
    let mut moved = *descriptor;
    moved[32..44].fill(0);
    assert_eq!(s.tables().ingest(&id, &fields, &make(&moved)).await?, result);
    s.history().put_source(&s.head("main")?, &id, &result)?;
    let all = fs.list("", None, 8).await?;
    let pack = all.into_iter().find(|m| m.key.contains("blobs/packs/")).unwrap();
    owner.delete(&[pack]).await?;
    assert!(s.read_blob(&blobs[0]).await.is_err());
    s.tables().compact(&result.content, 0).await?;
    let who = Caller::unlimited("owner", s.store().clone());
    for (node, live) in [(id, false), (unrelated, true)] {
        let nodes = Set::from([node]);
        let base = s.base(&who, "main", None, None, &nodes).await?;
        let spec = ProbeSpec { nodes, binding: "verified".into(), ..Default::default() };
        assert_eq!(s.probe(&base, &spec).await.is_ok(), live);
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_upload_is_reconciled_without_replacing_current_data() -> Result<()> {
    let path = tempfile::tempdir().unwrap();
    let dir = path.path().join("db");
    let (fs, _) = Local::open(path.path().join("objects"), 1, 1024).unwrap();
    let s = Store::create(&dir, fs.clone())?;
    let id = LineageId("source".into());
    let head = s.head("main")?;
    assert!(
        s.tables().ingest(&id, &schema(), &batch((0..1000).collect(), (0..1000).collect())).await.is_err()
    );
    assert_eq!(s.head("main")?, head);
    drop(s);
    let s = Store::open(&dir, fs)?;
    assert!(s.collector().recover_uploads("").await?.is_some());
    assert!(s.collector().recover_uploads("").await?.is_none());
    assert!(s.head("main")?.expected.is_none());
    Ok(())
}

#[test]
fn each_run_requires_its_own_revision() {
    let (_root, s) = store();
    let head = s.head("main").unwrap();
    let first = git("a");
    s.begin_run(&head, &first, None, None).unwrap();
    let other = GitRun { run_id: "b".into(), ..first };
    assert!(s.begin_run(&head, &other, None, None).is_err());
}

#[tokio::test]
async fn revocation_also_fences_a_snapshot_on_the_renewed_owner() -> Result<()> {
    let (_root, mut s) = store();
    let nodes = Set::from([source(&s).await?]);
    let snapshot = s.history().read_branch("main")?;
    assert_eq!(s.history().read_tables(&snapshot, &nodes)?.len(), 1);
    s.revoke()?;
    assert!(matches!(s.history().read_tables(&snapshot, &nodes), Err(Error::PlanStale)));
    assert_eq!(s.history().read_tables(&s.history().read_branch("main")?, &nodes)?.len(), 1);
    Ok(())
}

#[path = "publication/assigned.rs"]
mod assigned;
#[path = "publication/cached.rs"]
mod cached;
#[path = "publication/receipts.rs"]
mod receipts;

#[path = "publication/literal.rs"]
mod literal;

#[path = "publication/forward.rs"]
mod forward;
#[path = "publication/peek.rs"]
mod peek;
#[path = "publication/refs.rs"]
mod refs;

#[path = "publication/growth.rs"]
mod growth;

#[path = "publication/outputs.rs"]
mod outputs;

#[path = "publication/loss.rs"]
mod loss;

#[path = "publication/initial.rs"]
mod initial;

#[path = "publication/pages.rs"]
mod pages;
#[path = "publication/shared.rs"]
mod shared;
