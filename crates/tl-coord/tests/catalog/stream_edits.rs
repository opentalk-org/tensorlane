use super::*;
use futures::stream;
use std::fs;
use tl_api::{EditAction, EditRequest};
use tl_coord::Project;
use tl_core::{Error, invalid};
use tl_repo::{GitRepository, Repository};

const FLOW: &str = "external rows: { key id:str, value:str }\nlet alias=rows\nlet result=[1,2]\n";

fn request(repo: &GitRepository) -> Result<EditRequest> {
    Ok(EditRequest {
        source: repo.working_tree(&Map::new())?.preview(),
        path: "flow.tlane".into(),
        name: "rows".into(),
        action: EditAction::Append,
        branch: None,
        local_branch: None,
        user_branch: None,
        locked: false,
    })
}

fn one(key: &str) -> RecordBatch {
    data(&[("id", vec![key]), ("value", vec!["ok"])])
}

#[tokio::test]
async fn only_current_editable_declarations_can_consume_a_body() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    let declarations = format!("{FLOW}let view=rows pick {{value}}\nlet narrow=rows omit {{id}}\n");
    fs::write(dir.join("flow.tlane"), &declarations).unwrap();
    let repo = GitRepository::open(&dir)?;
    let owner = Project::new(store.clone(), dir.clone(), storage.path().to_owned())?;
    let who = Caller { principal: "owner".into(), store: store.store().clone() };
    let no_rows = |_| -> stream::Empty<Result<RecordBatch>> { panic!("edit body polled before binding") };
    let request = request(&repo)?;
    let denied = Caller { principal: String::new(), store: who.store.clone() };
    assert!(matches!(owner.edit(&denied, request.clone(), no_rows).await, Err(Error::PermissionDenied(_))));
    for wrong in ["alias", "view", "narrow", "result", "rows.id", "rows@main", "missing"] {
        let target = EditRequest { name: wrong.into(), ..request.clone() };
        let err = owner.edit(&who, target, no_rows).await.unwrap_err();
        assert!(err.to_string().contains("editable"), "{wrong}: {err}");
    }
    fs::write(dir.join("flow.tlane"), format!("{declarations}let extra=[3]\n")).unwrap();
    assert!(matches!(owner.edit(&who, request, no_rows).await, Err(Error::PlanStale)));
    assert_eq!(store.head("main")?.generation, 0);
    assert_eq!(store.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn partial_stream_does_not_publish_and_racing_edit_cannot_rebase() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    let file = dir.join("flow.tlane");
    fs::write(&file, FLOW).unwrap();
    let repo = GitRepository::open(&dir)?;
    let owner = Project::new(store.clone(), dir, storage.path().to_owned())?;
    let who = Caller { principal: "owner".into(), store: store.store().clone() };
    let request = request(&repo)?;
    let result = owner
        .edit(&who, request.clone(), |fields| {
            assert_eq!(fields.field(0).name(), "id");
            assert_eq!(fields.field(1).name(), "value");
            stream::iter([Ok(one("partial")), Err(invalid("upload interrupted"))])
        })
        .await;
    assert!(result.unwrap_err().to_string().contains("upload interrupted"));
    assert_eq!(store.head("main")?.generation, 0);
    assert!(!repo.root().join(".git/refs/tl/sources").exists());

    // Advance the same branch between the first owner's bind and its last
    // body row. The winner must retain its originally compiled checkout.
    let result = owner
        .edit(&who, request.clone(), |_| {
            stream::once(async {
                let id = owner
                    .edit(&who, request, |_| {
                        fs::write(&file, "malformed checkout").unwrap();
                        stream::iter([Ok(one("winner"))])
                    })
                    .await?;
                assert_eq!(store.head("main")?.expected, Some(id));
                Ok(one("stale"))
            })
        })
        .await;
    assert!(matches!(result, Err(Error::PlanStale)), "{result:?}");
    assert_eq!(store.head("main")?.generation, 1);
    let source = store.snapshot("main")?.git;
    assert!(source.run_id.is_empty() && source.dirty_worktree && source.base_git_sha.is_none());
    let history = repo.at_commit(&tl_run::GitRevision::parse(&source.git_sha)?, &Map::new())?;
    assert_eq!(tl_source::Vfs::text(&history, "flow.tlane")?, FLOW);
    Ok(())
}

#[tokio::test]
async fn sql_system_fields_follow_the_source_through_aliases_joins_filters_and_stars() -> Result<()> {
    use arrow_array::{cast::AsArray, types::Int64Type};
    use futures::TryStreamExt;
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    fs::write(dir.join("flow.tlane"), FLOW).unwrap();
    let repo = GitRepository::open(&dir)?;
    let owner = Project::new(store.clone(), dir.clone(), storage.path().to_owned())?
        .with_query_node(crate::query_worker()?);
    let who = Caller { principal: "owner".into(), store: store.store().clone() };
    let mut edit = request(&repo)?;
    let entries = data(&[("id", vec!["a", "b", "c"]), ("value", vec!["foo", "bar", "baz"])]);
    owner.edit(&who, edit.clone(), |_| stream::iter([Ok(entries)])).await?;
    let sql = |statement: &str| {
        owner.sql(
            &who,
            "main".into(),
            tl_api::Query { statement: statement.into(), parameters: Default::default() },
        )
    };
    let before = store.traffic();
    let mut ids = sql(r#"SELECT _pos,_id FROM "flow.tlane:rows" ORDER BY _pos"#).await?;
    let initial = ids.batches().try_next().await?.unwrap();
    assert_eq!(initial.column(0).as_primitive::<Int64Type>().values(), &[0, 1, 2]);
    assert_eq!(store.traffic().requests, before.requests);
    edit.action = EditAction::Delete;
    owner.edit(&who, edit, |_| stream::iter([Ok(data(&[("id", vec!["b"])]))])).await?;
    let mut join = sql(r#"SELECT a._id, b._pos, a.id FROM "flow.tlane:rows" a JOIN "flow.tlane:alias" b ON b._id = a._id WHERE a._pos > 0"#).await?;
    let batch = join.batches().try_next().await?.unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), initial.column(1).as_string::<i32>().value(2));
    assert_eq!(batch.column(1).as_primitive::<Int64Type>().value(0), 2);
    assert_eq!(batch.column(2).as_string::<i32>().value(0), "c");
    assert!(join.batches().try_next().await?.is_none());
    for star in ["*", "a.*"] {
        let mut query = sql(&format!(r#"SELECT {star} FROM "flow.tlane:rows" a"#)).await?;
        let batch = query.batches().try_next().await?.unwrap();
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "value");
    }
    Ok(())
}
