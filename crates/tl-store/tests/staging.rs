mod common;
use common::{batch, schema, store};
use futures::stream;
use tl_core::{Error, Result, invalid};
use tl_graph::{LineageId, TargetPort};
use tl_run::GitRun;
use tl_store::{Edit, Editable};

fn source() -> GitRun {
    GitRun { git_sha: "1".repeat(40), ..Default::default() }
}

#[tokio::test]
async fn first_edit_has_one_protected_publication_and_no_run() -> Result<()> {
    let (_dir, store) = store();
    let target = TargetPort { node: LineageId("root".into()), port: None };
    let head = store.head("main")?;
    let rows = || stream::iter([Ok(batch(vec![2], vec![3])), Ok(batch(vec![4], vec![8]))]);
    let first = store.stage_edit(head.clone(), target.clone(), schema(), Edit::Append(rows())).await?;
    let second = store.stage_edit(head.clone(), target.clone(), schema(), Edit::Upsert(rows())).await?;
    assert_eq!(store.head("main")?, head);
    let id = store.publish_edit(first, source())?;
    assert!(matches!(store.publish_edit(second, source()), Err(Error::PlanStale)));
    let after = store.head("main")?;
    assert_eq!(after.generation, head.generation + 1);
    let manifest = store.history().snapshot("main")?;
    assert_eq!(after.expected, Some(id.clone()));
    assert_eq!(manifest.id, id);
    assert_eq!(manifest.parent, None);
    assert_eq!(manifest.git.git_sha, source().git_sha);
    assert!(manifest.git.run_id.is_empty());
    assert_eq!(manifest.nodes[&target.node].tables[""].root.as_ref().unwrap().rows, 2);
    Ok(())
}

#[tokio::test]
async fn interrupted_prefix_duplicate_key_and_false_source_cannot_advance() -> Result<()> {
    let (_dir, store) = store();
    let target = TargetPort { node: LineageId("root".into()), port: None };
    let head = store.head("main")?;
    let row = || Ok(batch(vec![5], vec![10]));
    let changes = |edit| store.stage_edit(head.clone(), target.clone(), schema(), edit);
    let result = changes(Edit::Append(stream::iter([row(), Err(invalid("cut"))]))).await;
    assert!(matches!(result, Err(e) if e.to_string().contains("cut")));
    let result = changes(Edit::Upsert(stream::iter([row(), row()]))).await;
    assert!(matches!(result, Err(e) if e.to_string().contains("duplicate")));
    let staged = changes(Edit::Append(stream::iter([row(), Ok(batch(vec![7], vec![8]))]))).await?;
    assert!(store.publish_edit(staged, GitRun::default()).is_err());
    assert_eq!(store.head("main")?, head);
    Ok(())
}

#[tokio::test]
async fn empty_frame_cannot_disguise_a_schema_change() -> Result<()> {
    let (_dir, store) = store();
    let target = TargetPort { node: LineageId("root".into()), port: None };
    let head = store.head("main")?;
    let invalid = batch(vec![], vec![]).project(&[1, 0]).unwrap();
    let rows = stream::iter([Ok(batch(vec![7], vec![8])), Ok(invalid)]);
    let result = store.stage_edit(head.clone(), target, schema(), Edit::Append(rows)).await;
    assert!(result.is_err(), "ignored wrong zero-row schema");
    assert_eq!(store.head("main")?, head);
    Ok(())
}
