//! The value key covers consumed values and membership, never lineage.
#[path = "../../../../base/tl-graph/tests/support/numbers.rs"]
mod numbers;
use crate::value::scope_key;
use tl_graph::{Arg, ComputeShape, NodeId, OpKind};
use tl_types::TableHandle;

fn root(namespace: &str, columns: &[&str], shape: &str) -> TableHandle {
    TableHandle {
        content: format!("content-{namespace}"),
        domain: format!("domain-{namespace}"),
        row_ids: None,
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows: 2,
        blocks: 1,
        shape: shape.into(),
    }
}

fn key(table: &TableHandle) -> Option<String> {
    let node = numbers::compute(ComputeShape::Map1To1);
    scope_key(&node, |_: &NodeId, _: &str| Some(table)).unwrap()
}

#[test]
fn equal_consumed_values_under_another_lineage_give_one_key() {
    let first = key(&root("old", &["v", "unused"], "s")).unwrap();
    assert_eq!(key(&root("new", &["v", "unused"], "s")).unwrap(), first);
    // The map consumes column 0 only; the driving slot consumes membership.
    assert_eq!(key(&root("new", &["v", "edited"], "s")).unwrap(), first);
}

#[test]
fn consumed_column_or_membership_changes_the_key() {
    let first = key(&root("old", &["v"], "s")).unwrap();
    assert_ne!(key(&root("old", &["w"], "s")).unwrap(), first);
    // Equal columns with different membership must miss.
    assert_ne!(key(&root("old", &["v"], "t")).unwrap(), first);
}

#[test]
fn unknown_values_disable_the_value_path() {
    assert_eq!(key(&root("old", &["v"], "")), None);
    assert_eq!(key(&root("old", &[], "s")), None);
    let mut node = numbers::compute(ComputeShape::Map1To1);
    node.actors.push("counter".into());
    let table = root("old", &["v"], "s");
    assert_eq!(scope_key(&node, |_: &NodeId, _: &str| Some(&table)).unwrap(), None);
}

#[test]
fn a_secret_reader_has_no_value_key() {
    let table = root("old", &["v"], "s");
    let mut node = numbers::compute(ComputeShape::Map1To1);
    let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
    call.args.insert("token".into(), Arg::List(vec![Arg::Secret("API_TOKEN".into())]));
    assert_eq!(scope_key(&node, |_: &NodeId, _: &str| Some(&table)).unwrap(), None);
}
