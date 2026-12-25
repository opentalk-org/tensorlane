// RQ0132, RT0012, LA0350. The archive is a real Git revision of a real published snapshot.
use super::*;

struct Archive {
    _storage: tempfile::TempDir,
    _root: tempfile::TempDir,
    path: std::path::PathBuf,
    store: Store<Local>,
    repo: GitRepository,
    caller: Caller,
    project: Project<Local>,
}

impl Archive {
    async fn publish(flow: &str) -> Result<Self> {
        let (storage, store) = catalog();
        let root = tempfile::tempdir().unwrap();
        let dir = init_repo(root.path())?;
        let path = dir.join("flow.tlane");
        crate::write_path(&path, flow);
        fs::write(dir.join("ops.py"), "def identity(x: str) -> str:\n    return x\n").unwrap();
        let mut repo = GitRepository::open(&dir)?;
        publish_result(&store, &mut repo).await?;
        let caller = Caller::unlimited("owner", store.store().clone());
        let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?
            .with_query_node(crate::query_worker()?);
        Ok(Self { _storage: storage, _root: root, path, store, repo, caller, project })
    }

    async fn preview(&self, name: &str) -> Result<tl_api::PlanSummary> {
        let before = self.store.stats().writes;
        let requests = self.store.traffic().requests;
        let head = self.store.head("main")?;
        let result = self.project.plan(&self.caller, request(&self.repo, name)?).await;
        assert_eq!(self.store.stats().writes, before);
        assert_eq!(self.store.traffic().requests, requests);
        assert_eq!(self.store.head("main")?, head);
        result
    }

    fn compile(&self, git: &GitRun) -> Result<tl_graph::Compilation> {
        let source = self.repo.at_commit(&tl_run::GitRevision::parse(&git.git_sha)?, &Map::new())?;
        tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)
    }

    async fn header(&self) -> Result<tl_store::PlanningBase> {
        self.store.base(&self.caller, "main", None, None, &Default::default()).await
    }

    fn proposal(&self, path: &str) -> Result<(PlanRequest, tl_graph::SourceMap)> {
        let tree = self.repo.working_tree(&Map::new())?;
        let compilation = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
        let names = compilation.names.clone();
        let request = PlanRequest::bind(compilation, &[path.into()], "main".into(), None, None)?;
        Ok((request, names))
    }
}

#[tokio::test]
async fn an_extended_historical_table_keeps_its_published_projection() -> Result<()> {
    let source = FLOW.replace("identity(rows.value)", "rows extend { extra=identity(result.value) }");
    let archive = Archive::publish(&source).await?;
    let current = archive.preview("result.extra").await?;
    assert!(current.stages.is_empty(), "the extra column was actually published");
    let previous = archive.preview("previous.extra").await;
    assert!(previous.is_ok(), "lost the separately stored historical column: {previous:?}");
    assert!(previous?.stages.is_empty());
    assert!(archive.preview("previous.value").await?.stages.is_empty());
    assert!(archive.preview("previous").await?.stages.is_empty());
    Ok(())
}

#[tokio::test]
async fn unselected_missing_history_cannot_be_an_output_of_a_real_value() -> Result<()> {
    let archive = Archive::publish(FLOW).await?;
    let initial = archive.preview("previous").await?;
    let decoy = "let decoy=result\nlet other=decoy@main\n";
    for code in [format!("{decoy}{FLOW}"), format!("{FLOW}{decoy}")] {
        crate::write_path(&archive.path, &code);
        assert!(matches!(archive.preview("other").await, Err(Error::VersionGone(_))));
        let selected = archive.preview("previous").await?;
        assert_eq!(selected.plan_hash, initial.plan_hash);
        assert_eq!(selected.nodes, initial.nodes, "unresolvable alias advertised as a stored output");
        crate::write_path(
            &archive.path,
            format!("{code}let good=identity(previous.value)\nlet bad=identity(other.value)\n"),
        );
        let selected = archive.preview("good").await?;
        assert!(matches!(archive.preview("bad").await, Err(Error::VersionGone(_))));
        for node in selected.nodes {
            assert!(!node.outputs.iter().any(|o| o == "flow.tlane:bad" || o == "flow.tlane:other"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn repeated_version_suffix_never_submits_a_proposal_slot_to_the_catalog() -> Result<()> {
    let archive = Archive::publish(FLOW).await?;
    let base = archive.header().await?;
    let old = archive.compile(&base.manifest.git)?;
    let source = old.names.tables["flow.tlane:result"].row.target();
    let prior = tl_graph::TargetPort {
        node: tl_graph::lineage(&source.version_hash("main"), &Map::new()),
        port: None,
    };
    assert_ne!(old.names.tables["flow.tlane:previous"].row.target(), prior);
    // The target may be unavailable, but the catalog must see its stable identity.
    // An unrelated declaration cannot change the producer looked up for the same suffix.
    for prefix in ["", "let unused=rows@missing\n"] {
        crate::write_path(&archive.path, format!("{prefix}{FLOW}let nested=result@main@main\n"));
        let path = "flow.tlane:nested";
        let (request, names) = archive.proposal(path)?;
        let mut pins = Map::new();
        for (id, source) in &request.selected_versions()?.references["main"] {
            // The outer suffix has no table name. The owner pins the exact port.
            assert!(names.historical.get(id).is_none_or(|paths| paths.is_empty()));
            pins.insert(id.clone(), (source.clone(), base.manifest.id.clone()));
        }
        let bound = request.bind_versions(names, pins)?;
        let request = PlanRequest::bind(bound, &[path.into()], "main".into(), None, None)?;
        let (_, probe) = derive_keys(&request, &base.snapshot())?;
        assert_eq!(probe.versions.len(), 1);
        let (target, commit) = probe.versions.values().next().unwrap();
        assert_eq!(commit, &base.manifest.id);
        assert_eq!(target, &prior, "proposal-local inner identity sent to the catalog");
    }
    Ok(())
}

impl Archive {
    // Change today's result to read labels. Copy yesterday's original value column.
    async fn copy_previous(&mut self) -> Result<(GitRun, ExecutionPlan)> {
        let base = self.header().await?;
        let old = self.compile(&base.manifest.git)?;
        let value = old.names.tables["flow.tlane:result"].row.target();
        let code = FLOW.replace("identity(rows.value)", "identity(rows.label)");
        crate::write_path(&self.path, format!("{code}let copy=identity(previous.value)\n"));
        let path = "flow.tlane:copy";
        let (request, names) = self.proposal(path)?;
        let slots = request.selected_versions()?.references;
        let [(id, today)] = slots["main"].as_slice() else { panic!("expected exactly one reference") };
        assert_ne!(today, &value);
        let pins = Map::from([(id.clone(), (value, base.manifest.id.clone()))]);
        let bound = request.bind_versions(names, pins)?;
        let previous = bound.names.tables["flow.tlane:previous"].row.node.clone();
        let request = PlanRequest::bind(bound, &[path.into()], "main".into(), None, None)?;
        let mut plan = prepare(&self.store, &request).await?;
        assert_eq!(plan.plan_hash, self.preview("copy").await?.plan_hash, "owner chose another producer");
        assert_eq!(plan.stages.len(), 1);
        assert_eq!(plan.report.cached, 1);
        finish(&self.store, &mut plan, 0, &previous, "b").await?;
        let tree = self.repo.working_tree(&Map::new())?;
        let git = self.repo.capture(
            &tree,
            Capture { run: "copy".into(), message: "copy result at main".into(), deps_overridden: false },
        )?;
        Ok((git, plan))
    }
}

#[tokio::test]
async fn archived_source_reconstructs_the_admitted_consumer_of_a_changed_producer() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let (git, plan) = archive.copy_previous().await?;
    let targets = plan.targets.clone();
    // The captured program alone has today's producer. Only the bindings
    // persisted by this run can identify the admitted consumer.
    let unbound = archive.compile(&git)?;
    assert_ne!(unbound.names.tables["flow.tlane:copy"].row.target(), targets[0]);
    publish_copy(&archive, git, plan).await?;
    let base = archive.header().await?;
    assert!(base.manifest.keep_map.is_empty());
    assert_eq!(base.manifest.versions.len(), 1);
    let revision = tl_run::GitRevision::parse(&base.manifest.git.git_sha)?;
    let source = archive.repo.at_commit(&revision, &Map::new())?;
    let proposal = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
    let mut saved = tl_plan::restore_versions(proposal, &base.manifest.versions)?;
    tl_plan::resolve_historical(&base.snapshot(), &saved.graph, &mut saved.names)?;
    let read = saved.names.tables["flow.tlane:copy"].row.target();
    assert_eq!(targets, [read], "archive rebound @main against the wrong producer");
    Ok(())
}

#[tokio::test]
async fn immutable_historical_proofs_survive_publication_and_reopen() -> Result<()> {
    let mut archive = Archive::publish(FLOW).await?;
    let (git, plan) = archive.copy_previous().await?;
    publish_copy(&archive, git, plan).await?;
    let Archive { _storage, _root, path, store, repo, caller, project } = archive;
    drop(project);
    drop(store);
    let (objects, _) = Local::open(_storage.path().join("objects"), 4, 128 << 20)?;
    let store = Store::open(_storage.path().join("catalog"), objects)?;
    let project = Project::new(store.clone(), repo.root().to_path_buf(), _storage.path().to_path_buf())?
        .with_query_node(crate::query_worker()?);
    let archive = Archive { _storage, _root, path, store, repo, caller, project };
    let code = fs::read_to_string(&archive.path).unwrap();
    crate::write_path(&archive.path, format!("{code}let read=copy@main\n"));
    let report = archive.preview("read").await?;
    assert!(report.stages.is_empty());
    assert_eq!(report.cached, 1);
    Ok(())
}

async fn publish_copy(archive: &Archive, git: GitRun, plan: ExecutionPlan) -> Result<()> {
    let head = archive.store.head("main")?;
    archive.store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        ops: plan.graph.nodes.iter().map(|(id, node)| (id.clone(), node.op_hash.clone())).collect(),
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    let outcome = archive.store.publish(head, manifest).await;
    assert!(matches!(outcome, Ok(Publication::Advanced(_))), "stored historical proof lost: {outcome:?}");
    Ok(())
}

#[path = "publication.rs"]
mod publication;

async fn publish_with_unselected_alias() -> Result<Archive> {
    let mut archive = Archive::publish(FLOW).await?;
    let code = format!("{FLOW}let decoy=result\nlet other=decoy@main\n");
    crate::write_path(&archive.path, code);
    let path = "flow.tlane:previous";
    let (request, names) = archive.proposal(path)?;
    let base = archive.header().await?;
    let slots = request.selected_versions()?.references;
    let [(id, source)] = slots["main"].as_slice() else { panic!("expected exactly one selection") };
    let pins = Map::from([(id.clone(), (source.clone(), base.manifest.id.clone()))]);
    let bound = request.bind_versions(names, pins)?;
    let request = PlanRequest::bind(bound, &[path.into()], "main".into(), None, None)?;
    let plan = prepare(&archive.store, &request).await?;
    assert_eq!(plan.report.cached, 1);
    let tree = archive.repo.working_tree(&Map::new())?;
    let git = archive.repo.capture(
        &tree,
        Capture { run: "prior".into(), message: "one archived input".into(), deps_overridden: false },
    )?;
    publish_copy(&archive, git, plan).await?;
    Ok(archive)
}

#[tokio::test]
async fn cache_subqueries_cannot_read_an_unpublished_historical_alias() -> Result<()> {
    let archive = publish_with_unselected_alias().await?;
    let requests = archive.store.traffic().requests;
    for name in ["previous", "other"] {
        let mut query = request(&archive.repo, "result")?;
        query.selection.cache = Some(format!(
            r#"REFRESH flow.tlane:result WHERE value IN (SELECT value FROM "flow.tlane:{name}")"#
        ));
        let preview = archive.project.plan(&archive.caller, query).await;
        if name == "previous" {
            assert_eq!(preview?.stages.len(), 1);
        } else {
            assert!(matches!(preview, Err(Error::VersionGone(_))), "cache selector reached a missing alias");
        }
    }
    assert_eq!(archive.store.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn sql_cannot_read_an_unpublished_historical_alias() -> Result<()> {
    use futures::TryStreamExt;
    let archive = publish_with_unselected_alias().await?;
    let sql = |name| tl_api::Query {
        statement: format!(r#"SELECT value FROM "flow.tlane:{name}" ORDER BY value"#),
        parameters: Default::default(),
    };
    let mut actual = archive.project.sql(&archive.caller, "main".into(), sql("previous")).await?;
    let mut values = Vec::new();
    while let Some(batch) = actual.batches().try_next().await? {
        let column = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        values.extend(column.iter().map(|s| s.unwrap().to_owned()));
    }
    assert_eq!(values, ["a", "b", "c"]);
    drop(actual);
    let requests = archive.store.traffic().requests;
    let missing = archive.project.sql(&archive.caller, "main".into(), sql("other")).await;
    assert!(missing.is_err(), "SQL exposed an unselected archived value");
    assert_eq!(archive.store.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn dormant_history_cannot_promote_a_temporary_input_to_durable() -> Result<()> {
    let archive = Archive::publish(FLOW).await?;
    let code = format!("{FLOW}temp let good=identity(previous.value)\nlet final=identity(good.value)\n");
    crate::write_path(&archive.path, &code);
    let before = archive.preview("final").await?;
    assert!(before.nodes.iter().any(|n| n.name == "flow.tlane:good" && n.persistence == "temporary"));
    let decoy = "let decoy=result\nlet other=decoy@main\nlet bad=identity(other.value)\n";
    crate::write_path(&archive.path, format!("{code}{decoy}"));
    let after = archive.preview("final").await?;
    assert_eq!(before.nodes, after.nodes, "a missing historical input changed selected retention");
    assert_eq!(before, after);
    Ok(())
}

#[tokio::test]
async fn sql_projects_only_the_requested_extension_producers() -> Result<()> {
    use arrow_array::{cast::AsArray, types::Int64Type};
    use futures::TryStreamExt;
    let flow = FLOW.replace("identity(rows.value)", "rows extend { extra=identity(result.value) }");
    let flow = flow + "let paired = result pick {label, extra}\nlet alone = paired omit {label}\n";
    let archive = Archive::publish(&flow).await?;
    let select = async |table: &str, fields: &str, suffix: &str, gets| {
        let q = tl_api::Query {
            statement: format!(r#"SELECT {fields} FROM "flow.tlane:{table}" {suffix}"#),
            parameters: Default::default(),
        };
        let before = archive.store.traffic();
        let mut output = archive.project.sql(&archive.caller, "main".into(), q).await?;
        assert_eq!(before.requests, archive.store.traffic().requests);
        let batch = output.batches().try_next().await?.unwrap();
        assert!(output.batches().try_next().await?.is_none());
        let after = archive.store.traffic();
        assert_eq!(after.requests - before.requests, gets, "{table}: {fields} {suffix}");
        assert_eq!(after.gets - before.gets, gets, "{table}: {fields} {suffix}");
        assert_eq!(after.bytes_written, before.bytes_written);
        Ok::<_, Error>((batch, after.bytes_read - before.bytes_read))
    };
    let rows = archive.proposal("flow.tlane:rows")?.1.tables["flow.tlane:rows"].row.node.clone();
    let mut previous = None;
    // The edit places label in a second pack. An extension-only projection
    // must read the same single column before and after the edit.
    for (label, packs) in [("y", 1), ("changed", 2)] {
        if label == "changed" {
            replace(&archive.store, &rows, 1, label).await?;
        }
        let (extra, bytes) = select("result", "extra", "ORDER BY extra", 1).await?;
        assert!(bytes > 0);
        if let Some(first) = previous.replace(bytes) {
            assert_eq!(bytes, first);
        }
        let values = |xs| Arc::new(StringArray::from(xs)) as ArrayRef;
        assert_eq!(extra.schema().field(0).name(), "extra");
        assert_eq!(extra.column(0), &values(vec!["a", "b", "c"]));
        let (inherited, inherited_bytes) = select("result", "label", "ORDER BY _pos", 1).await?;
        assert_eq!(inherited.column(0), &values(vec!["x", label, "x"]));
        let (mixed, mixed_bytes) = select("result", "extra, label", "WHERE extra='b'", 2).await?;
        assert_eq!(mixed_bytes, bytes + inherited_bytes);
        assert_eq!(mixed.column(0), &values(vec!["b"]));
        assert_eq!(mixed.column(1), &values(vec![label]));
        // The view has the same width as the source but combines a
        // nonzero physical ordinal and the scalar output of another port.
        let (paired, paired_bytes) = select("paired", "*", "ORDER BY _pos", 2).await?;
        assert_eq!(paired_bytes, bytes + inherited_bytes);
        assert_eq!(paired.num_columns(), 2);
        assert_eq!(paired.column(0), inherited.column(0));
        assert_eq!(paired.column(1), extra.column(0));
        let (alone, alone_bytes) = select("alone", "*", "ORDER BY _pos", 1).await?;
        assert_eq!(alone_bytes, bytes);
        assert_eq!(alone.columns(), extra.columns());
        let (base, base_bytes) = select("rows", "*", "ORDER BY _pos", packs).await?;
        // extra = identity(value) is stored as value's own extent. Before the
        // edit, rows reads value and label as one range, so extra is a second
        // GET. After it, value's extent stands alone, and the query reads it
        // once for both columns.
        let separate = if packs == 1 { bytes } else { 0 };
        let (whole, whole_bytes) = select("result", "*", "ORDER BY _pos", 2).await?;
        assert_eq!(whole_bytes, base_bytes + separate);
        assert_eq!(whole.num_columns(), 3);
        assert_eq!(&whole.columns()[..2], base.columns());
        assert_eq!(whole.column(2), extra.column(0));
        assert_eq!(select("result", "_id, _pos", "", 0).await?.0.num_rows(), 3);
        let (count, _) = select("result", "count(*)", "", 0).await?;
        assert_eq!(count.column(0).as_primitive::<Int64Type>().values(), &[3]);
    }
    Ok(())
}
