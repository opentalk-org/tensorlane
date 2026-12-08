use super::*;
use crate::parser::parse;
use crate::resolve::resolve_file;

#[test]
fn builds_typed_nodes_ops_and_edges_from_resolved_ast() {
    let src = r#"
from python("ops.py") import Scorer, score_fn
op scorer = Scorer()

let raw $= {
    _id: str
    text: str
}

let filtered = sql`
    SELECT _id, text FROM ${raw} WHERE text <> ''
`

let scored $= {
    from filtered
    s1 $= scorer(scored.text)
    s2 $= score_fn(scored.s1)
}
"#;
    let resolved = resolve_file(parse(src).unwrap()).unwrap();
    let (report, _) = check_partial(&resolved, false);
    let g = from_resolved(&resolved, &report);
    assert!(g.nodes.iter().all(|n| n.kind != "op"), "computed columns stay inside their tables");
    let scored = g.nodes.iter().find(|n| n.id == "scored").expect("scored table");
    assert!(
        scored
            .columns
            .iter()
            .any(|c| c.name == "s1" && c.is_computed && c.op_name.as_deref() == Some("scorer"))
    );
    assert!(
        scored
            .columns
            .iter()
            .any(|c| c.name == "s2" && c.is_computed && c.op_name.as_deref() == Some("score_fn"))
    );
    assert!(g.edges.iter().any(|e| e.from == "raw"
        && e.from_port.as_deref() == Some("outCol:text")
        && e.to == "filtered"
        && e.to_port.as_deref() == Some("inCol:text")));
    assert!(g.edges.iter().any(|e| e.from == "filtered" && e.to == "scored"));
}
