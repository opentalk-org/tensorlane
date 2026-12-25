use super::*;
// RQ0132.1, LA0350.1, RT0012.5. Immutable results in nested scopes require one pin per revision.
#[tokio::test]
async fn historical_arguments_of_macros_and_loops_use_the_callers_archived_names() -> Result<()> {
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
    let macros = r#"
let decoy=result
fn old(x){return x@main}
fn nested(x){return old(x)}
fn left(x,y){return x}
fn runLoop(x){let inside=loop(max_iters=2){let t=old(x) return t} return inside}
"#;
    let expressions = [
        ("old(TABLE)", false),
        ("nested(TABLE)", false),
        ("left(old(TABLE),old(decoy))", false),
        ("left(TABLE@main,decoy@main)", false),
        ("runLoop(TABLE)", true),
        ("loop(max_iters=3){let saved=nested(TABLE) return saved}", true),
        ("loop(max_iters=3){let saved=runLoop(TABLE) return saved}", true),
        ("loop(max_iters=3){let first=old(TABLE) let second=nested(TABLE) return (first,second)}", true),
        (
            "loop(max_iters=3){let saved=loop(max_iters=2){let inner=TABLE@main return inner} return saved}",
            true,
        ),
    ];
    for (form, is_loop) in expressions {
        for name in ["result", "decoy", "result"] {
            let expression = form.replace("TABLE", name);
            crate::write_path(&path, format!("{FLOW}{macros}let selected={expression}\n"));
            let response = project.plan(&who, request(&repo, "selected")?).await;
            if name == "decoy" {
                assert!(
                    matches!(&response, Err(Error::VersionGone(message)) if message.contains("decoy") && !message.contains('\0')),
                    "{expression}: {response:?}"
                );
            } else {
                let plan = response.unwrap_or_else(|e| panic!("{expression}: {e}"));
                assert_eq!(plan.seed.as_ref(), Some(&seed));
                assert_eq!(plan.cached, 1, "{expression}");
                assert_eq!(plan.stages.len(), usize::from(is_loop), "{expression}");
                if is_loop {
                    assert_eq!(plan.stages[0].work, "Loop", "{expression}");
                } else {
                    assert_eq!(plan.plan_hash, base.plan_hash, "{expression}");
                }
            }
        }
    }
    crate::write_path(&path, FLOW);
    assert_eq!(project.plan(&who, request(&repo, "previous")?).await?, base);
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    assert_eq!(store.head("main")?.expected, Some(seed));
    Ok(())
}
// RQ0132.1, RT0012.5. Publish both identity operations against actual, distinct columns.
// Today both source names mean the same thing. Their archived values may still differ.
async fn publish_pair(store: &Store<Local>, repo: &mut GitRepository) -> Result<()> {
    let source = repo.working_tree(&Map::new())?;
    let git = repo.capture(
        &source,
        Capture { run: "initial".into(), message: "stored selections".into(), deps_overridden: false },
    )?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
    // The initial publication selects no historical inputs.
    let compiled = tl_plan::restore_versions(compiled, &Map::new())?;
    let site = |name| compiled.names.tables[&format!("flow.tlane:{name}")].row.node.clone();
    let (rows, first, second) = (site("rows"), site("result"), site("alternative"));
    let targets = ["flow.tlane:result".into(), "flow.tlane:alternative".into()];
    let req = PlanRequest::bind(compiled, &targets, "main".into(), None, None)?;
    initialize(store, &req, &rows).await?;
    let mut plan = prepare(store, &req).await?;
    assert_eq!(plan.stages.len(), if first == second { 1 } else { 2 });
    let mut ops = Map::new();
    for i in 0..plan.stages.len() {
        let id = plan.stages[i].node_id.clone();
        let node = &plan.graph.nodes[&id];
        ops.insert(id.clone(), node.op_hash.clone());
        let values = if id == first {
            vec!["a", "b", "c"]
        } else {
            assert_eq!(id, second);
            vec!["x", "y", "x"]
        };
        let parent = plan.resolved.nodes[&rows].tables[""].root.as_ref().unwrap();
        let table = store.tables().aligned(parent, &node.outputs[""], &data(&[("value", values)])).await?;
        let proof = store.seal(
            node,
            &plan.resolved.nodes[&id].snapshot_hash,
            Map::from([(String::new(), table)]),
            parent.rows,
        )?;
        plan.complete_stage(StageCompletion {
            stage: i,
            plan_hash: plan.plan_hash.clone(),
            proof,
            changes: Map::new(),
        })?;
    }
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        ops,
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
    Ok(())
}

#[tokio::test]
async fn historical_names_that_now_alias_can_still_select_two_archived_values() -> Result<()> {
    for column in ["value", "label"] {
        let (_storage, store) = catalog();
        let root = tempfile::tempdir().unwrap();
        let dir = init_repo(root.path())?;
        let path = dir.join("flow.tlane");
        crate::write_path(&path, format!("{FLOW}let alternative=identity(rows.{column})\n"));
        fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
        let mut repo = GitRepository::open(&dir)?;
        publish_pair(&store, &mut repo).await?;
        let seed = store.head("main")?.expected.unwrap();
        let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
        let who = Caller::unlimited("owner", store.store().clone());
        let count = store.traffic().requests;
        let writes = store.stats().writes;
        let same = column == "value";
        let current = format!("{FLOW}let alternative=result\nlet other=alternative@main\n");
        crate::write_path(&path, &current);
        let a = project.plan(&who, request(&repo, "previous")?).await?;
        let b = project.plan(&who, request(&repo, "other")?).await?;
        assert!(a.stages.is_empty() && b.stages.is_empty());
        assert_eq!((a.cached, b.cached), (1, 1));
        assert_eq!(a.plan_hash == b.plan_hash, same, "historical target identity");
        for (one, two) in [("previous", "other"), ("other", "previous")] {
            let mut query = request(&repo, one)?;
            if let Target::File { names, .. } = &mut query.selection.target {
                names.push(two.into());
            }
            let pair = project
                .plan(&who, query)
                .await
                .unwrap_or_else(|e| panic!("{column} {one} {two} cannot share today's aliases: {e}"));
            assert_eq!(pair.targets, [format!("flow.tlane:{one}"), format!("flow.tlane:{two}")]);
            assert_eq!(pair.seed.as_ref(), Some(&seed));
            assert!(pair.stages.is_empty());
            assert_eq!(pair.cached, if same { 1 } else { 2 }, "archived results");
        }
        crate::write_path(&path, format!("{current}let joined=[...previous,...other,...previous]\n"));
        let joined = project.plan(&who, request(&repo, "joined")?).await?;
        assert_eq!(joined.cached, if same { 1 } else { 2 });
        assert_eq!(joined.stages.len(), 1);
        assert!(matches!(joined.stages[0].volume, Volume::Exact { rows_upper_bound: 9, .. }));
        assert_eq!(store.traffic().requests, count);
        assert_eq!(store.stats().writes, writes);
        assert_eq!(store.head("main")?.expected, Some(seed));
    }
    Ok(())
}
// RQ0132.1, RQ0127.1. KEEP requested now can affect the new executable's identity,
// never the meaning of @main. The two archived producers had distinct values.
#[tokio::test]
async fn todays_keep_cannot_merge_distinct_archived_values() -> Result<()> {
    let (_storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    crate::write_path(
        &path,
        format!("{FLOW}from \"ops.py\" import category\nlet alternative=category(rows.value)\n"),
    );
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n\ndef category(x: str) -> str:\n    return 'y' if x == 'b' else 'x'\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_pair(&store, &mut repo).await?;
    let seed = store.head("main")?.expected.unwrap();
    let project = Project::new(store.clone(), dir.clone(), _storage.path().to_path_buf())?;
    let who = Caller::unlimited("owner", store.store().clone());
    let count = store.traffic().requests;
    let writes = store.stats().writes;
    crate::write_path(
        &path,
        format!("{FLOW}let alternative=identity(rows.value)\nlet other=alternative@main\n"),
    );
    let mut command = request(&repo, "alternative")?;
    command.selection.cache = Some("KEEP flow.tlane:alternative".into());
    let changed = project.plan(&who, command.clone()).await?;
    assert_eq!(changed.cached, 2);
    assert!(changed.stages.is_empty());
    let mut hashes = Vec::new();
    for names in [["previous"].as_slice(), &["other"], &["previous", "other"], &["other", "previous"]] {
        let mut query = command.clone();
        if let Target::File { names: targets, .. } = &mut query.selection.target {
            targets.extend(names.iter().map(|name| name.to_string()));
        }
        let mut plain = query.clone();
        plain.selection.cache = None;
        let old = project.plan(&who, plain).await?;
        assert_eq!(old.cached, 2 + names.len(), "control {names:?}");
        let kept = project
            .plan(&who, query)
            .await
            .unwrap_or_else(|e| panic!("KEEP changed archived {names:?}: {e}"));
        assert_eq!(kept.seed.as_ref(), Some(&seed));
        assert!(kept.stages.is_empty());
        assert_eq!(kept.cached, old.cached, "distinct archived {names:?}");
        hashes.push(kept.plan_hash);
    }
    assert_ne!(hashes[0], hashes[1], "KEEP cannot equate two archived target identities");
    assert_eq!(store.traffic().requests, count);
    assert_eq!(store.stats().writes, writes);
    assert_eq!(store.head("main")?.expected, Some(seed));
    Ok(())
}

#[tokio::test]
async fn historical_alias_must_have_exposed_the_requested_ordinal() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    crate::write_path(&path, format!("{FLOW}let limited = rows pick {{value}}\n"));
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let before = store.head("main")?;
    let requests = store.traffic().requests;
    let writes = store.stats().writes;
    for (fields, expr, visible) in [
        ("label", "limited@main", false),
        ("value,label", "limited@main pick {label}", false),
        ("label,value", "limited@main omit {label}", true),
        ("value,label", "limited@main pick {value}", true),
        ("value", "limited@main", true),
        ("value,label", "limited@main extend { y=identity(out.label) } pick {y}", false),
        ("value,label", "limited@main extend { y=identity(out.value) } pick {y}", true),
    ] {
        let code =
            format!("{FLOW}let limited=rows pick {{{fields}}}\nlet out={expr}\nlet other=limited@main\n");
        crate::write_path(&path, code);
        let reply = project.plan(&caller, request(&repo, "out")?).await;
        if visible {
            reply.unwrap_or_else(|e| panic!("{fields} {expr}: {e}"));
        } else {
            assert!(
                matches!(reply, Err(Error::VersionGone(ref text)) if text.contains("limited")),
                "{fields} {expr}: {reply:?}"
            );
        }
    }
    assert_eq!(store.head("main")?, before);
    assert_eq!(store.traffic().requests, requests);
    assert_eq!(store.stats().writes, writes);
    Ok(())
}

#[tokio::test]
async fn historical_projection_demand_follows_selected_edges_before_alias_merging() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let path = dir.join("flow.tlane");
    crate::write_path(&path, format!("{FLOW}let limited=rows pick {{label}}\n"));
    fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
    let mut repo = GitRepository::open(&dir)?;
    publish_result(&store, &mut repo).await?;
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let before = store.head("main")?;
    let requests = store.traffic().requests;
    let writes = store.stats().writes;
    let program = r#"
let limited = rows pick {value, label}
let bound = limited@PIN
let sibling = rows@PIN pick {value}
let retained = bound pick {label}
let hidden = bound omit {label}
let erased = limited@PIN extend { ignored = identity(erased.value) } pick {label}
let good_call = identity(bound.label)
let bad_call = identity(bound.value)
let empty_use = sql`SELECT count(*) AS total FROM ${bound}`
let good_sql = sql`SELECT label FROM ${bound}`
let bad_sql = sql`SELECT label FROM ${bound} WHERE value='a'`
let spread = [...hidden, ...sibling]
"#;
    let commit = before.expected.as_ref().unwrap();
    for pin in ["main".to_owned(), format!(r#""{commit}""#)] {
        crate::write_path(&path, format!("{FLOW}{}", program.replace("PIN", &pin)));
        for (targets, visible) in [
            ("bound.label", true),
            ("bound.value", false),
            ("bound", false),
            ("retained", true),
            ("hidden", false),
            ("erased", true),
            ("good_call", true),
            ("bad_call", false),
            ("empty_use", true),
            ("good_sql", true),
            ("bad_sql", false),
            ("spread", false),
            ("sibling retained", true),
            ("retained sibling", true),
            ("sibling bound.label", true),
            ("sibling bound.value", false),
            ("bound.value sibling", false),
            ("retained hidden", false),
            ("", false),
        ] {
            let mut query = request(&repo, "retained")?;
            query.selection.target = Target::File {
                path: "flow.tlane".into(),
                names: targets.split_whitespace().map(str::to_owned).collect(),
            };
            let result = project.plan(&caller, query).await;
            if visible {
                result.unwrap_or_else(|e| panic!("{pin} {targets}: {e}"));
            } else {
                assert!(
                    matches!(result, Err(Error::VersionGone(ref text)) if text.contains("limited")),
                    "{pin} {targets}: {result:?}"
                );
            }
        }
    }
    assert_eq!(store.head("main")?, before);
    assert_eq!(store.traffic().requests, requests);
    assert_eq!(store.stats().writes, writes);
    Ok(())
}
