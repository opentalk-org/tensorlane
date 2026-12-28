use super::*;
use tl_graph::{OpKind, OpNode, PersistMode};

#[tokio::test]
async fn paged_inputs_can_be_scanned_again_but_never_ahead() -> Result<()> {
    // Regression: hosted B3, B6-B9 failed with "input page out of order"
    // when a second scan of the same paged root asked for a page again.
    let (_root, s) = store();
    let head = s.head("main")?;
    let node = LineageId("parent".into());
    let rows = 300 * 2048 + 7;
    let root = s.tables().ingest(&node, &schema(), &batch((0..rows).collect(), (0..rows).collect())).await?;
    let table = tl_catalog::ResolvedTable { ready: None, root: Some(root.clone()), schema: schema() };
    s.begin_run(&head, &git("pages"), None, None)?;
    let mut op = OpNode {
        id: LineageId("result".into()),
        kind: OpKind::Union,
        inputs: tl_core::Map::new(),
        actors: vec![],
        outputs: tl_core::Map::from([("".into(), schema())]),
        op_hash: "union".into(),
        persist: PersistMode::Stored,
        hints: tl_core::Map::new(),
    };
    op.inputs.insert("0.0".into(), tl_graph::InputRef { node, port: None, column: Some(1) });
    let unit = UnitKey::Chunk("a".into());
    let (_grant, access) = s.grant_job(&head, "pages", &op, &unit, |_| Some(&table), None)?;
    let inputs = access.remote_inputs()?;
    assert!(inputs.inputs.paged(), "300 blocks exceed one grant message");
    let mut scope = access.blob_scope(&inputs);
    let content = &root.content;
    let ahead = scope.input_page(content, 512);
    assert!(matches!(ahead, Err(Error::Definition(m)) if m.contains("out of order")));
    // One column: 256 blocks per page, so the second page is the last.
    assert!(scope.input_page(content, 256)?.contains(content));
    assert!(scope.input_page(content, 256)?.contains(content), "a second scan rereads the page");
    assert!(scope.input_page(content, 0)?.contains(content));
    assert!(scope.input_page(&"unrelated".into(), 0).is_err());
    Ok(())
}
