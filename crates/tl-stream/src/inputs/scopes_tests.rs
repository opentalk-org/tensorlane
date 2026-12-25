use super::*;
use arrow_array::Int64Array;
use futures::{StreamExt, stream};
use std::sync::Arc;

fn page(rows: i64) -> RecordBatch {
    let values: arrow_array::ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
    RecordBatch::try_from_iter([("value", values)]).unwrap()
}

fn root(content: &str, rows: u64) -> TableRoot {
    TableRoot {
        content: content.into(),
        domain: "domain".into(),
        row_ids: None,
        columns: vec![],
        rows,
        blocks: 1,
        shape: Default::default(),
    }
}

fn read(pages: impl Fn(&str) -> Vec<Result<RecordBatch>> + Send + Sync) -> Result<Option<EarlierScopes>> {
    let result = EarlierOutput { root: root("result", 2), schema: vec![], ends: Some(vec![1, 2]) };
    let input = EarlierColumn { root: root("input", 3), schema: vec![], column: 0 };
    let plan = ScopePlan {
        ports: Map::from([(PortId::new(), result)]),
        changed: ChangedScopes::Compare(Map::from([("group:0.x".into(), input)])),
    };
    assert_eq!(plan.roots(), Set::from(["result".into(), "input".into()]));
    futures::executor::block_on(plan.read(|scan| stream::iter(pages(scan.root)).boxed()))
}

#[test]
fn a_collected_input_calls_every_scope_and_a_lost_result_is_an_error() {
    let rows = |root: &str| vec![Ok(page(if root == "result" { 2 } else { 3 }))];
    let found = read(rows).unwrap().unwrap();
    assert_eq!(found.inputs.unwrap()["group:0.x"][0].num_rows(), 3);
    assert_eq!(found.ports[""].ends, Some(vec![1, 2]));

    let gone = || vec![Err(Error::VersionGone("input".into()))];
    assert!(read(|root| if root == "input" { gone() } else { rows(root) }).unwrap().is_none());
    assert!(read(|root| if root == "result" { gone() } else { rows(root) }).is_err());
}

#[test]
fn a_result_of_too_many_pages_is_not_kept() {
    let pages = |root: &str| match root {
        "result" => (0..=ScopePlan::RESULT_PAGES).map(|i| Ok(page(i64::from(i < 2)))).collect(),
        _ => vec![Ok(page(3))],
    };
    assert!(read(pages).unwrap().is_none());
}
