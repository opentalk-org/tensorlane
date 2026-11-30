use super::*;
use crate::ir::{OpSpec, Param, Target};
use fg_model::ids::Key;

/// `t.d` (input `t`), value `v` over `t`, writer `m<t`, view `s` over a CTE, `m` and input `u`,
/// and rows `e` expanding `t` by `d`; `t.d` and `e` form group `prep`.
#[test]
fn diagram_boxes_edges_and_groups() {
    let (mut g, op) = (GraphSpec::default(), |n: &str| OpSpec::new(n, Key([1; 16]), "py", n));
    g.column("t", "d", &op("double"), &["x"]);
    g.value("v", &op("total"), &["t"]);
    g.write("m", "t");
    g.view("s", "WITH c AS (SELECT * FROM m) SELECT * FROM c JOIN u USING (id)");
    let params = [("x".into(), Param::Column { column: "d".into(), fields: vec![] })].into();
    let (op, constants, over, id_field, by) =
        (op("split"), Key::default(), Some("t".into()), "id".into(), None);
    g.nodes.insert(Name::Rows("e".into()), Node::Rows { op, params, constants, over, id_field, by });
    g.targets.insert(Target::Table("e".into()));
    let views = [("s".into(), ["c", "m", "u"].map(String::from).into())].into();
    let (e, d) = (Name::Rows("e".into()), Name::Column { table: "t".into(), column: "d".into() });
    let (tables, groups) =
        (["m", "t", "u"].map(String::from).into(), [("prep".into(), [e, d].into())].into());
    let diagram = diagram(&g, &g.select(), &views, &tables, &groups);
    let boxes: Vec<String> = diagram.boxes.iter().map(|b| format!("{} {}", b.kind, b.id)).collect();
    assert_eq!(boxes, ["column t.d", "writer m<t", "view s", "value v", "rows e", "table t", "table u"]);
    let edges = diagram.edges.iter().map(|e| format!("{} {} {}", e.from, e.label, e.to));
    let want =
        "t 1→1 t.d,t copy m<t,t.d copy m<t,m<t sql s,u sql s,t.d stream v,t stream v,t.d 1→N e,t 1→N e";
    assert_eq!(edges.collect::<BTreeSet<_>>(), want.split(',').map(String::from).collect());
    assert_eq!(diagram.groups, [Group { name: "prep".into(), members: vec!["t.d".into(), "e".into()] }]);
    assert!(diagram.to_json().starts_with(r#"{"boxes":[{"id":"t.d","kind":"column","label":"double"}"#));
}
