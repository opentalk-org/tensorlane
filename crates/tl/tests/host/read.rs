//! Real detached owners with matching source names in separate repositories.
use super::*;

const FLOW: &str = "external rows: { n: int, value: int? }\nexternal other: { n: int, value: int? }\n";
const N: i64 = 16_385;

async fn published(host: &Host, sign: i64) -> Result<String> {
    let status = Command::new("git").current_dir(host.project.path()).args(["init", "-q"]).status().unwrap();
    assert!(status.success(), "git init");
    let dir = tl_repo::init(host.project.path())?;
    fs::write(dir.join("pipeline.tlane"), FLOW).unwrap();
    host.update_lock();
    let mut repo = GitRepository::open(&dir)?;
    let tree = repo.working_tree(&Default::default())?;
    let git = repo.capture(
        &tree,
        Capture { run: "initial".into(), message: "stored rows".into(), deps_overridden: false },
    )?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let (storage, _) = Local::open(host.root.join("objects"), 2, 32 << 20)?;
    let db = Store::create(host.root.join("catalog"), storage)?;
    let mut targets = Vec::new();
    for (name, factor) in [("rows", sign), ("other", sign * 5)] {
        let table = &compiled.names.tables[&format!("pipeline.tlane:{name}")];
        let number = Int64Array::from_iter_values(0..N);
        let value: Int64Array = (0..N).map(|i| (i % 13 != 0).then_some(factor * (3 * i - 11))).collect();
        let data = RecordBatch::try_from_iter([
            ("n", Arc::new(number) as ArrayRef),
            ("value", Arc::new(value) as ArrayRef),
        ])
        .unwrap();
        let root = db.tables().ingest(&table.row.node, &table.schema, &data).await?;
        db.history().put_source(&db.head("main")?, &table.row.node, &root)?;
        targets.push(table.row.target());
    }
    let other = targets[1].node.0.clone();
    let head = db.head("main")?;
    db.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: db.history().snapshot("main")?.nodes,
        targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(db.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(other)
}

fn check(host: &Host, action: &str, value: &str) {
    // All clients inherit the temporary project's home. The Python process
    // also checks the streamed JSON and CSV against its own row generator.
    let result = Command::new("python3")
        .current_dir(host.project.path())
        .env("HOME", host.project.path())
        .env_remove("TL_STORE")
        .env_remove("TL_BRANCH")
        .args(["-I", "-B", "-c", include_str!("read.py"), TL, action, value])
        .output()
        .unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
}

#[tokio::test]
async fn separate_local_projects_keep_exact_nulls_order_and_archived_schema() -> Result<()> {
    let mut first = Host::new();
    let mut second = Host::new();
    published(&first, 1).await?;
    published(&second, -1).await?;
    let left = first.connect().await?;
    let right = second.connect().await?;
    assert_ne!(left.health().await?.store, right.health().await?.store);
    for (host, sign) in [(&mut first, "1"), (&mut second, "-1")] {
        check(host, "compare", sign);
        host.terminate().await;
        fs::write(host.project.path().join("pipeline.tlane"), "invalid checkout").unwrap();
        let session = host.connect().await?;
        check(host, "compare", sign);
        assert_eq!(session.health().await?.active_queries, 0);
    }
    first.terminate().await;
    second.terminate().await;
    Ok(())
}

#[tokio::test]
async fn unrelated_corruption_is_isolated_across_a_cold_start() -> Result<()> {
    let mut host = Host::new();
    let other = published(&host, 1).await?;
    let session = host.connect().await?;
    check(&host, "intact", &other);
    host.terminate().await;
    check(&host, "damage", &other);
    let next = host.connect().await?;
    check(&host, "damaged", &other);
    assert_eq!(next.health().await?.active_queries, 0);
    drop(session);
    host.terminate().await;
    check(&host, "restore", &other);
    let _session = host.connect().await?;
    check(&host, "intact", &other);
    host.terminate().await;
    Ok(())
}
