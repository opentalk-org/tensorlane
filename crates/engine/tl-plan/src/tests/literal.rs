//! An edited literal is a new node, but its untouched columns keep their values.
use tl_core::digest;
use tl_graph::{
    Field, InputSpec, OpKind, OpNode, PersistMode,
    TypeSpec::{self, Float, Int},
};
use tl_types::TableHandle;

fn literal(cells: &[[&str; 2]], ty: TypeSpec) -> TableHandle {
    let rows: Vec<Vec<String>> = cells.iter().map(|r| r.iter().map(|c| c.to_string()).collect()).collect();
    let op_hash = digest("rows", [serde_json::to_string(&rows).unwrap()]);
    let field = |name: &str, ty| Field { name: name.into(), ty, key: false };
    let node = OpNode {
        id: tl_graph::lineage(&op_hash, &Default::default()),
        kind: OpKind::Input(InputSpec::Inline(rows.into())),
        inputs: Default::default(),
        actors: vec![],
        outputs: [(String::new(), vec![field("a", Int), field("b", ty)])].into(),
        op_hash,
        persist: PersistMode::Stored,
        hints: Default::default(),
    };
    crate::facts::literal(&node).unwrap()
}

#[test]
fn literal_columns_change_only_with_their_own_cells_and_type() {
    let base = literal(&[["1", "10"], ["2", "20"]], Int);
    let edited = literal(&[["1", "10"], ["2", "21"]], Int);
    assert_ne!(base.domain, edited.domain);
    assert_eq!(base.columns[0], edited.columns[0]);
    assert_ne!(base.columns[1], edited.columns[1]);
    // The type, the row count and the order of cells are part of a column's value.
    assert_ne!(base.columns[1], literal(&[["1", "10"], ["2", "20"]], Float).columns[1]);
    assert_ne!(base.columns[0], literal(&[["2", "10"], ["1", "20"]], Int).columns[0]);
    assert_ne!(base.columns[0], literal(&[["1", "10"]], Int).columns[0]);
}
