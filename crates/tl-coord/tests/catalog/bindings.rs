use super::*;
use arrow_array::StringArray;
use futures::TryStreamExt;
use tl_api::Query;

fn statement(text: &str) -> Query {
    Query { statement: text.into(), parameters: Default::default() }
}

async fn publish_sources(store: &Store<Local>, dir: &std::path::Path, count: usize) -> Result<NodeId> {
    publish_views(store, dir, count, "", ["value", "label"]).await
}

async fn publish_views(
    store: &Store<Local>,
    dir: &std::path::Path,
    count: usize,
    views: &str,
    physical: [&str; 2],
) -> Result<NodeId> {
    let source =
        (0..count).map(|i| format!("external r{i}: {{ value: str, label: str }}\n")).collect::<String>();
    crate::write_source(dir, "flow.tlane", source + views);
    let mut repo = GitRepository::open(dir)?;
    let tree = repo.working_tree(&Map::new())?;
    let git = repo.capture(
        &tree,
        Capture { run: "initial".into(), message: "editable roots".into(), deps_overridden: false },
    )?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let mut targets = Vec::new();
    for i in 0..count {
        let table = &compiled.names.tables[&format!("flow.tlane:r{i}")];
        let text = format!("row-{i}");
        let mut schema = table.schema.clone();
        for (f, name) in schema.iter_mut().zip(physical) {
            f.name = name.into();
        }
        let batch = data(&[(physical[0], vec![&text]), (physical[1], vec!["before"])]);
        let root = store.tables().ingest(&table.row.node, &schema, &batch).await?;
        store.history().put_source(&store.head("main")?, &table.row.node, &root)?;
        targets.push(table.row.target());
    }
    let id = targets[0].node.clone();
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: store.history().snapshot("main")?.nodes,
        targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(id)
}

#[tokio::test]
async fn sql_binds_only_selected_published_roots() -> Result<()> {
    for count in [1, 100] {
        let (_storage, store) = catalog();
        let root = tempfile::tempdir().unwrap();
        let dir = init_repo(root.path())?;
        publish_sources(&store, &dir, count).await?;
        let project = Project::new(store.clone(), dir, _storage.path().to_path_buf())?
            .with_query_node(crate::query_worker()?);
        let caller = Caller::unlimited("owner", store.store().clone());
        for (sql, expected, reads_table) in [
            (r#"SELECT value FROM "flow.tlane:r0""#, "row-0", true),
            (r#"SELECT 'flow.tlane:r0' AS value"#, "flow.tlane:r0", false),
            (
                r#"WITH "flow.tlane:r0" AS (SELECT 'cte' AS value) SELECT * FROM "flow.tlane:r0""#,
                "cte",
                false,
            ),
            (
                r#"SELECT * FROM (SELECT value FROM "flow.tlane:r0") t WHERE value LIKE 'row-%'"#,
                "row-0",
                true,
            ),
        ] {
            let before = store.stats();
            let requests = store.traffic().requests;
            let mut rows = project.sql(&caller, "main".into(), statement(sql)).await?;
            let pages = store.stats().pages_read - before.pages_read;
            assert_eq!(store.traffic().requests, requests);
            assert_eq!(store.stats().writes, before.writes);
            // Up to 100 entries fit in one radix leaf. Only that page and
            // the selected entry are needed. A CTE shadows the catalog name.
            assert_eq!(
                pages,
                if reads_table { 2 } else { 0 },
                "unexpected table metadata access with {count} names for {sql}"
            );
            let batch = rows.batches().try_next().await?.unwrap();
            assert_eq!(batch.num_rows(), 1);
            let col = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(col.value(0), expected);
            assert!(rows.batches().try_next().await?.is_none());
            assert_eq!(store.traffic().requests - requests, u64::from(reads_table));
        }
    }
    Ok(())
}

#[tokio::test]
async fn projected_views_bind_physical_ordinals_and_keep_identity() -> Result<()> {
    let source = r#"
let reversed = r0 pick {label, value}
let narrow = r0 pick {label}
let omitted = r0 omit {value}
let nested = reversed omit {value}
"#;
    // The logical binding may have changed both labels since the immutable
    // table was written. It still points at those exact producer columns.
    for physical in [["value", "label"], ["old_first", "old_second"]] {
        let (storage, store) = catalog();
        let root = tempfile::tempdir().unwrap();
        let dir = init_repo(root.path())?;
        let id = publish_views(&store, &dir, 1, source, physical).await?;
        let table = input(&store, &id)?;
        let commit = store.head("main")?.expected.unwrap();
        let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?
            .with_query_node(crate::query_worker()?);
        let caller = Caller::unlimited("owner", store.store().clone());
        let mut identity = None;
        for (name, expected) in [
            ("r0", vec![("value", "row-0", 0), ("label", "before", 1)]),
            ("reversed", vec![("label", "before", 1), ("value", "row-0", 0)]),
            ("narrow", vec![("label", "before", 1)]),
            ("omitted", vec![("label", "before", 1)]),
            ("nested", vec![("label", "before", 1)]),
        ] {
            let path = format!("flow.tlane:{name}");
            let query = statement(&format!(r#"SELECT *, _id, _pos FROM "{path}""#));
            let read = tl_api::Inspection {
                commit: commit.clone(),
                live: false,
                block: Some(0),
                position: None,
                trace: false,
                trace_column: None,
            };
            let requests = store.traffic().requests;
            let (snapshot, mut rows) = project.inspect(&caller, "main".into(), query, Some(read)).await?;
            let info = &snapshot.tables[&path];
            assert_eq!(info.columns.len(), expected.len());
            assert_eq!(info.domain, table.domain);
            assert_eq!(store.traffic().requests, requests);
            let batch = rows.batches().try_next().await?.unwrap();
            assert!(rows.batches().try_next().await?.is_none());
            assert_eq!(batch.num_columns(), expected.len() + 2);
            assert_eq!(batch.num_rows(), 1);
            let text = |j| batch.column(j).as_any().downcast_ref::<StringArray>().unwrap().value(0);
            for (j, &(label, value, ordinal)) in expected.iter().enumerate() {
                assert_eq!(batch.schema_ref().field(j).name(), label);
                assert_eq!(text(j), value);
                assert_eq!(info.columns[label].version.as_ref(), Some(&table.columns[ordinal]));
            }
            let key = text(expected.len());
            assert!(!key.is_empty());
            assert_eq!(identity.get_or_insert_with(|| key.to_owned()).as_str(), key);
            let pos =
                batch.column(expected.len() + 1).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            assert_eq!(pos.value(0), 0);
            assert_eq!(store.traffic().requests - requests, 1);
        }
        let before = store.traffic().requests;
        let denied = statement(r#"SELECT value FROM "flow.tlane:omitted""#);
        assert!(project.sql(&caller, "main".into(), denied).await.is_err());
        let count = statement(r#"SELECT count(*) FROM "flow.tlane:narrow""#);
        let mut rows = project.sql(&caller, "main".into(), count).await?;
        let batch = rows.batches().try_next().await?.unwrap();
        assert_eq!(batch.column(0).as_ref(), &arrow_array::Int64Array::from(vec![1]));
        assert!(rows.batches().try_next().await?.is_none());
        assert_eq!(store.traffic().requests, before);
    }
    Ok(())
}

#[tokio::test]
async fn lazy_query_keeps_its_original_head_across_a_concurrent_edit() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let id = publish_sources(&store, &dir, 2).await?;
    let project = Project::new(store.clone(), dir, _storage.path().to_path_buf())?
        .with_query_node(crate::query_worker()?);
    let caller = Caller::unlimited("owner", store.store().clone());
    let health = project.health(&caller)?;
    let query = || project.sql(&caller, "main".into(), statement(r#"SELECT label FROM "flow.tlane:r0""#));
    let before = store.head("main")?;
    let mut held = query().await?;
    assert_eq!(health.borrow().active_queries, 1);
    let next = store
        .edit(
            before.clone(),
            TargetPort { node: id, port: None },
            Edit::Replace {
                block: 0,
                column: 1,
                positions: vec![0],
                values: data(&[("label", vec!["after"])]),
            },
        )
        .await?;
    assert_ne!(before.expected, Some(next));
    let mut fresh = query().await?;
    assert_eq!(health.borrow().active_queries, 2);
    for (response, expected) in [(&mut fresh, "after"), (&mut held, "before")] {
        let batch = response.batches().try_next().await?.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), expected);
        assert!(response.batches().try_next().await?.is_none());
    }
    drop((fresh, held));
    assert_eq!(health.borrow().active_queries, 0);
    Ok(())
}

async fn stale_after_edit(historical: bool) -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    crate::write_source(&dir, "flow.tlane", FLOW);
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    let source = publish_result(&store, &mut repo).await?;
    let project = Project::new(store.clone(), dir, _storage.path().to_path_buf())?
        .with_query_node(crate::query_worker()?);
    let caller = Caller::unlimited("owner", store.store().clone());
    let sql = || project.sql(&caller, "main".into(), statement(r#"SELECT value FROM "flow.tlane:result""#));
    let before = store.head("main")?.expected.unwrap();
    replace(&store, &source, 1, "other label").await?;
    let mut held = sql().await?;
    assert!(project.plan(&caller, request(&repo, "previous")?).await?.stages.is_empty());
    replace(&store, &source, 0, "new value").await?;
    let traffic = store.traffic().requests;
    let stats = store.stats();
    let stale = if historical {
        project.plan(&caller, request(&repo, "previous")?).await.err()
    } else {
        sql().await.err()
    };
    assert_eq!(stale, Some(Error::PlanStale), "read a stale derived result after an input edit");
    assert_eq!(store.traffic().requests, traffic);
    assert_eq!(store.stats().writes, stats.writes);
    let batch = held.batches().try_next().await?.unwrap();
    let old = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(old.iter().collect::<Vec<_>>(), [Some("a"), Some("b"), Some("c")]);
    let pinned = FLOW.replace("@main", &format!("@\"{before}\""));
    crate::write_source(root.path(), "flow.tlane", pinned);
    assert!(project.plan(&caller, request(&repo, "previous")?).await?.stages.is_empty());
    Ok(())
}

#[tokio::test]
async fn stale_computed_table_is_not_a_published_sql_result() -> Result<()> {
    stale_after_edit(false).await
}

#[tokio::test]
async fn stale_computed_table_is_not_a_historical_input() -> Result<()> {
    stale_after_edit(true).await
}

#[tokio::test]
async fn interactive_sql_requires_an_assigned_node() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    publish_sources(&store, &dir, 1).await?;
    let owner = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let traffic = store.traffic().requests;
    for sql in ["SELECT 42", r#"SELECT value FROM "flow.tlane:r0""#] {
        let reply = owner.sql(&caller, "main".into(), statement(sql)).await;
        assert!(reply.err().is_some_and(|e| e.to_string().contains("no query node")));
    }
    assert_eq!(traffic, store.traffic().requests);
    assert_eq!(owner.health(&caller)?.borrow().active_queries, 0);
    Ok(())
}

#[tokio::test]
async fn sql_assignment_denies_unrequested_published_root() -> Result<()> {
    use tl_pack::ArtifactReader;
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let selected = publish_sources(&store, &dir, 2).await?;
    let snapshot = store.history().snapshot("main")?;
    let other = snapshot.nodes.iter().find(|(id, _)| **id != selected).unwrap().1;
    let table = &other.tables[""];
    let sibling = table.root.as_ref().unwrap().content.clone();
    let schema = table.schema.clone();
    let caller = Caller::unlimited("owner", store.store().clone());
    let (tx, rx) = std::sync::mpsc::channel();
    let node = crate::query_worker()?;
    let owner = Project::new(store.clone(), dir, storage.path().to_path_buf())?.with_query_node(Arc::new(
        move |request, views, access| {
            assert_eq!(access.tables().len(), 1);
            let denied = access.scan(tl_work::Scan { root: &sibling, schema: &schema, projection: &[0] });
            tx.send(denied).unwrap();
            node(request, views, access)
        },
    ));
    let traffic = store.traffic().requests;
    let sql = statement(r#"SELECT value FROM "flow.tlane:r0""#);
    let invalid = Caller::unlimited(String::new(), caller.store.clone());
    assert!(matches!(owner.sql(&invalid, "main".into(), sql.clone()).await, Err(Error::PermissionDenied(_))));
    assert!(rx.try_recv().is_err());
    let mut result = owner.sql(&caller, "main".into(), sql).await?;
    let mut denied = rx.try_recv().expect("query bypassed node");
    assert!(matches!(denied.try_next().await, Err(Error::PermissionDenied(_))));
    assert!(denied.try_next().await?.is_none());
    assert_eq!(traffic, store.traffic().requests);
    let batch = result.batches().try_next().await?.unwrap();
    let value = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(value.iter().collect::<Vec<_>>(), [Some("row-0")]);
    Ok(())
}

#[test]
fn literal_sql_rejects_a_foreign_snapshot() -> Result<()> {
    let (_left, left) = catalog();
    let (_right, right) = catalog();
    let snapshot = Arc::new(left.history().read_branch("main")?);
    let mut access = left.clone().query_access(snapshot.clone(), &Default::default())?;
    let foreign = Arc::new(right.history().read_branch("main")?);
    let other = right.clone().query_access(foreign, &Default::default())?;
    assert!(matches!(access.include(other), Err(Error::PermissionDenied(_))));
    assert!(matches!(right.query_access(snapshot.clone(), &Default::default()), Err(Error::PlanStale)));
    access.bound_reads(None);
    let extra = left.query_access(snapshot, &Default::default())?;
    assert!(matches!(access.include(extra), Err(Error::PermissionDenied(_))));
    Ok(())
}

#[tokio::test]
async fn compiler_preserves_both_archived_ports_when_names_now_alias() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    publish_views(&store, &dir, 2, "let a=r0 let b=r1", ["value", "label"]).await?;
    let saved = store.history().snapshot("main")?;
    let repo = GitRepository::open(&dir)?;
    let revision = tl_run::GitRevision::parse(&saved.git.git_sha)?;
    let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
    let old = frontend.compile(&repo.at_commit(&revision, &Map::new())?)?;
    let old_port = |name: &str| old.names.tables[name].row.target();
    assert_ne!(old_port("flow.tlane:a"), old_port("flow.tlane:b"));

    let source = "external r0:{value:str label:str} let a=r0 let b=a let first=a@main let second=b@main";
    crate::write_source(&dir, "flow.tlane", source);
    let current = frontend.compile(&repo.working_tree(&Map::new())?)?;
    let names = current.names.clone();
    let today = names.tables["flow.tlane:a"].row.target();
    assert_eq!(names.tables["flow.tlane:b"].row.target(), today);
    let paths = ["flow.tlane:first".into(), "flow.tlane:second".into()];
    let bind = |graph| PlanRequest::bind(graph, &paths, "main".into(), None, None);
    let proposal = bind(current)?;
    let versions = proposal.selected_versions()?;
    let selected = &versions.references["main"];
    assert_eq!(selected.len(), 2, "both archived names must reach resolution");
    let mut pins = Map::new();
    for (id, port) in selected {
        assert_eq!(port, &today);
        let paths = &names.historical[id];
        assert_eq!(paths.len(), 1);
        pins.insert(id.clone(), (old_port(paths.first().unwrap()), saved.id.clone()));
    }
    let bound = proposal.bind_versions(names, pins)?;
    let targets = paths.each_ref().map(|path| bound.names.tables[path].row.target());
    let reads = store.traffic().requests;
    let writes = store.stats().writes;
    let plan = prepare(&store, &bind(bound)?).await?;
    assert_eq!(plan.report.cached, 2);
    assert!(plan.stages.is_empty());
    for (target, original) in targets.iter().zip(["flow.tlane:r0", "flow.tlane:r1"]) {
        let expected = old_port(original);
        let actual = &plan.resolved.nodes[&target.node];
        let pin = actual.version.as_ref().unwrap();
        assert_eq!(pin.source, expected);
        assert_eq!(pin.commit, saved.id);
        assert_eq!(actual.tables[""].root, saved.nodes[&expected.node].tables[""].root);
    }
    let owner = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let mut query = request(&repo, "first")?;
    query.selection.target =
        Target::File { path: "flow.tlane".into(), names: vec!["first".into(), "second".into()] };
    assert_eq!(owner.plan(&caller, query).await?.plan_hash, plan.plan_hash);
    assert_eq!(store.traffic().requests, reads);
    assert_eq!(store.stats().writes, writes);
    Ok(())
}
