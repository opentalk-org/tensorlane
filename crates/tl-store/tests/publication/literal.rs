use super::*;
use arrow_array::{Int64Array, RecordBatch};
use futures::stream;
use tl_catalog::TableRoot;
use tl_core::{Map, digest};
use tl_graph::{InputSpec, OpKind, OpNode, PersistMode};
use tl_pack::{ArtifactWriter, AssignedStreams};
use tl_work::Destination;

fn source_rows(n: usize) -> OpNode {
    let rows = (0..n).map(|i| vec![(i + 1).to_string(), (i * 5 + 7).to_string()]).collect::<Vec<_>>();
    let op_hash = format!("source-{n}");
    OpNode {
        id: tl_graph::lineage(&op_hash, &Map::new()),
        kind: OpKind::Input(InputSpec::Inline(rows.into())),
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), schema())]),
        op_hash,
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}

fn dest(op: &OpNode) -> Destination {
    Destination {
        output: TargetPort { node: op.id.clone(), port: None },
        unit: UnitKey::Chunk(op.id.0.clone()),
    }
}

// Independent reproduction of the existing single-chunk snapshot identity.
fn expected(op: &OpNode, rows: u64) -> TableRoot {
    let id = op.id.0.as_bytes();
    let selection = digest("selection", [b""]);
    let hash = digest("snapshot", [id, id, &rows.to_le_bytes(), b"", selection.as_bytes(), b"", b"", b""]);
    // Each column digest covers only its own type, key flag, row count and
    // cells, so an edit to one literal column leaves the others' digests equal.
    let OpKind::Input(InputSpec::Inline(cells)) = &op.kind else { panic!("expected a literal") };
    let columns = op.outputs[""]
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let head = [format!("{:?}", f.ty), f.key.to_string(), cells.len().to_string()];
            digest("literal-column-v1", head.into_iter().chain(cells.iter().map(|row| row[i].clone())))
        })
        .collect();
    // Literal membership is dense, so its shape depends only on the row count.
    let shape = digest("literal-shape-v1", [rows.to_string()]);
    TableRoot {
        shape,
        row_ids: None,
        domain: hash.clone(),
        content: hash,
        columns,
        rows,
        blocks: rows.div_ceil(2048),
    }
}

fn finish(
    store: &Store<Local>,
    op: &OpNode,
    grant: tl_assign::JobGrant,
    port: &tl_work::PortReceipt,
    coverage: tl_work::Coverage,
) -> Result<TableRoot> {
    let receipt = tl_work::UnitReceipt {
        node: op.id.clone(),
        unit: dest(op).unit,
        execution: "literal".into(),
        attempt: 1,
        dependencies: expected(op, port.rows).content,
        ports: Map::from([("".into(), port.clone())]),
        coverage,
    };
    assigned::finish(store, op, grant, receipt)
}

async fn reopen(path: &std::path::Path, root: &TableRoot) -> Result<Vec<i64>> {
    let (local, _) = Local::open(path.join("objects"), 4, 128 << 20).unwrap();
    let db = Store::open(path.join("catalog"), local)?;
    let scan = Scan { root: &root.content, schema: &schema(), projection: &[0, 1] };
    let pages: Vec<RecordBatch> = db.scan(scan).try_collect().await?;
    let mut result = Vec::new();
    for page in pages {
        let col = |i: usize| page.column(i).as_any().downcast_ref::<Int64Array>().unwrap().values();
        let offset = result.len();
        for (i, key) in col(0).iter().enumerate() {
            assert_eq!(*key, (offset + i + 1) as i64);
        }
        result.extend_from_slice(col(1));
    }
    Ok(result)
}

#[tokio::test]
async fn raw_replacement_cannot_claim_literal_identity() -> Result<()> {
    let (dir, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("literal"), None, Some(("plan", 0)))?;
    let op = source_rows(1);
    let root = expected(&op, 1);
    let (grant, access) = s.grant_job(
        &head,
        "literal",
        &op,
        &dest(&op).unit,
        |_| None,
        Some(tl_assign::JobBase::Literal(root.clone())),
    )?;
    let result = access.persist(dest(&op), stream::iter([Ok(batch(vec![1], vec![90]))])).await;
    if let Ok(receipt) = &result {
        assert_eq!(finish(&s, &op, grant, receipt, access.coverage(receipt.rows)?)?, root);
        drop(access);
        drop(s);
        assert_eq!(reopen(dir.path(), &root).await?, [7]);
    }
    assert!(result.is_err(), "arbitrary rows accepted on a literal grant");
    Ok(())
}

#[tokio::test]
async fn foreign_literal_identity_denied_before_lease() -> Result<()> {
    let (_dir, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("literal"), None, Some(("plan", 0)))?;
    let op = source_rows(1);
    let mut root = expected(&op, 1);
    root.content = "foreign".into();
    assert!(
        s.grant_job(
            &head,
            "literal",
            &op,
            &dest(&op).unit,
            |_| None,
            Some(tl_assign::JobBase::Literal(root))
        )
        .is_err(),
        "foreign root"
    );
    Ok(())
}

async fn write(n: usize) -> Result<()> {
    let (dir, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("literal"), None, Some(("plan", 0)))?;
    let op = source_rows(n);
    let root = TableRoot::literal(&op)?;
    assert_eq!(root, expected(&op, n as u64));
    let (grant, access) = s.grant_job(
        &head,
        "literal",
        &op,
        &dest(&op).unit,
        |_| None,
        Some(tl_assign::JobBase::Literal(root.clone())),
    )?;
    let values = (0..n).map(|i| (5 * i + 7) as i64).collect::<Vec<_>>();
    let receipt = access.literal(dest(&op)).await?;
    assert_eq!(receipt.rows, n as u64);
    let ports = Map::from([(String::new(), root.clone())]);
    assert!(s.seal(&op, &root.content, ports.clone(), receipt.rows + 1).is_err(), "wrong scopes");
    s.seal(&op, &root.content, ports, receipt.rows)?;
    assert_eq!(finish(&s, &op, grant, &receipt, access.coverage(receipt.rows)?)?, root);
    drop(access);
    drop(s);
    assert_eq!(reopen(dir.path(), &root).await?, values);
    Ok(())
}
#[tokio::test]
async fn empty_literal() -> Result<()> {
    write(0).await
}
#[tokio::test]
async fn multi_block_literal() -> Result<()> {
    write(2049).await
}

#[tokio::test]
async fn literal_page_boundaries() -> Result<()> {
    for n in [1, 1024, 1025, 2048, 4097] {
        write(n).await?;
    }
    Ok(())
}

#[tokio::test]
async fn frozen_literal_rejects_replacement_before_polling_the_stream() -> Result<()> {
    let (dir, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("literal"), None, Some(("plan", 0)))?;
    let mut op = source_rows(1);
    let initial = op.clone();
    let root = expected(&op, 1);
    let (grant, access) = s.grant_job(
        &head,
        "literal",
        &op,
        &dest(&op).unit,
        |_| None,
        Some(tl_assign::JobBase::Literal(root.clone())),
    )?;
    let OpKind::Input(InputSpec::Inline(rows)) = &mut op.kind else { panic!() };
    assert!(std::sync::Arc::strong_count(rows) > 1);
    std::sync::Arc::make_mut(rows)[0][1] = "90".to_owned();
    op.outputs.get_mut("").unwrap()[1].ty = tl_graph::TypeSpec::Bool;
    let frames = stream::poll_fn(|_| panic!("polled an unauthorized substitute"));
    assert!(access.persist(dest(&op), frames).await.is_err());
    let receipt = access.literal(dest(&op)).await?;
    assert_eq!(finish(&s, &initial, grant, &receipt, access.coverage(receipt.rows)?)?, root);
    drop(access);
    drop(s);
    assert_eq!(reopen(dir.path(), &root).await?, [7]);
    Ok(())
}

#[tokio::test]
async fn superseded_literals_are_rejected_before_decode() -> Result<()> {
    let (_dir, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("literal"), None, Some(("plan", 0)))?;
    let mut op = source_rows(1);
    let OpKind::Input(InputSpec::Inline(rows)) = &mut op.kind else { panic!() };
    std::sync::Arc::make_mut(rows)[0][1] = "bad".into();
    let issue = || {
        s.grant_job(
            &head,
            "literal",
            &op,
            &dest(&op).unit,
            |_| None,
            Some(tl_assign::JobBase::Literal(expected(&op, 1))),
        )
    };
    let (_grant, access) = issue()?;
    let (_current, live) = issue()?;
    assert!(
        matches!(access.literal(dest(&op)).await, Err(Error::PlanStale)),
        "stale literal reached decoder"
    );
    let error = live.literal(dest(&op)).await.unwrap_err();
    assert!(!matches!(error, Error::PlanStale));
    Ok(())
}
