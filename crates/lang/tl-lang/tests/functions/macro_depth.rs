//! Finite macro nesting must be separate from a recursive call graph.
use crate::fixtures;

use tl_graph::{InputSpec, OpKind};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn chain(local: bool, terminal: &str) -> InMemoryVfs {
    // All uses are forward references. Each function gets its own parameter,
    // but no body creates a new logical value.
    let mut source = String::from("let out=f0(rows) let rows=[3,1,3]\n");
    for i in 0..160 {
        let next = format!("f{}(arg)", i + 1);
        let body = if local { format!("let saved={next} return saved") } else { format!("return {next}") };
        source.push_str(&format!("fn f{i}(arg) {{ {body} }}\n"));
    }
    source.push_str(&format!("fn f160(arg) {{ return {terminal} }}"));
    let mut repo = InMemoryVfs::default();
    repo.add("entry.tlane", source);
    repo
}

fn assert_alias(local: bool) {
    let c = Frontend::new(fixtures::no_sql)
        .compile(&chain(local, "arg"))
        .expect("finite macro expansion reported a cycle");
    assert_eq!(c.graph.nodes.len(), 1);
    assert_eq!(c.names.tables.len(), 2);
    let output = &c.names.tables["entry.tlane:out"];
    assert_eq!(output.row, c.names.tables["entry.tlane:rows"].row);
    let OpKind::Input(InputSpec::Inline(rows)) = &c.graph.nodes[&output.row.node].kind else {
        panic!("renaming an input changed its kind")
    };
    assert_eq!(rows.as_slice(), [["3"], ["1"], ["3"]].as_slice());
}

#[test]
fn acyclic_tail_macro_calls_preserve_one_input() {
    assert_alias(false);
}

#[test]
fn acyclic_macro_body_calls_preserve_one_input() {
    assert_alias(true);
}

#[test]
fn long_recursive_macro_reports_the_call_cycle() {
    // A genuine cycle back to the middle of the chain stays invalid.
    for local in [false, true] {
        let error = Frontend::new(fixtures::no_sql).compile(&chain(local, "f80(arg)")).unwrap_err();
        assert!(error.to_string().contains("recursive fn"), "{error}");
    }
}
#[test]
fn nested_expression_arguments_preserve_every_unary_value_edge() {
    let mut repo = InMemoryVfs::default();
    let mut source = String::from("from \"ops.py\" import plus_one\nlet out=f0(rows) let rows=[3,1,3]\n");
    for i in 0..160 {
        source.push_str(&format!("fn f{i}(arg) {{ return f{}(plus_one(arg)) }}\n", i + 1));
    }
    source.push_str("fn f160(arg) { return arg }");
    repo.add("entry.tlane", source);
    repo.add("ops.py", "def plus_one(x:int)->int: return x+1");
    let c = Frontend::new(fixtures::no_sql)
        .compile(&repo)
        .expect("expression arguments in an acyclic macro graph must not form a cycle");
    assert_eq!(c.names.tables.len(), 2);
    assert_eq!(c.graph.nodes.len(), 161);
    let mut current = &c.names.tables["entry.tlane:out"].row.node;
    for _ in 0..160 {
        let node = &c.graph.nodes[current];
        let OpKind::Compute { call, .. } = &node.kind else { panic!("missing unary value edge") };
        assert_eq!(call.symbol, "plus_one");
        current = &node.inputs["pos:0"].node;
    }
    assert_eq!(current, &c.names.tables["entry.tlane:rows"].row.node);
}

#[test]
fn unused_macro_arguments_do_not_emit_computation() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "entry.tlane",
        r#"
        from "ops.py" import plus_one
        let rows=[1,2]
        let out=outer(plus_one(rows))
        fn outer(input) { return keep_rows(plus_one(input)) }
        fn keep_rows(unused) { return rows }
    "#,
    );
    repo.add("ops.py", "def plus_one(x:int)->int: return x+1");
    let c = Frontend::new(fixtures::no_sql).compile(&repo).unwrap();
    assert_eq!(c.graph.nodes.len(), 1);
    assert_eq!(c.names.tables["entry.tlane:out"].row, c.names.tables["entry.tlane:rows"].row);
}

fn deferred(expression: &str) -> tl_core::Result<tl_graph::Compilation> {
    let mut repo = InMemoryVfs::default();
    let mut source = String::from(
        r#"from "ops.py" import next_value, combine
           fn id(x) { return x }
           let out=f0(rows)
           let rows=[3,1,3]
        "#,
    );
    for i in 0..160 {
        source.push_str(&format!("fn f{i}(arg) {{ return f{}({expression}) }}\n", i + 1));
    }
    source.push_str("fn f160(arg) { return arg }");
    repo.add("entry.tlane", source);
    repo.add(
        "ops.py",
        "def next_value(x:int)->int: return x+1\ndef combine(pair:tuple[int,int])->int: return sum(pair)",
    );
    Frontend::new(fixtures::no_sql).compile(&repo)
}

#[test]
fn deferred_macro_argument_keeps_the_original_table() {
    let c = deferred("id(arg)").expect("finite alias expressions must not form a dependency cycle");
    assert_eq!(c.names.tables.len(), 2);
    assert_eq!(c.graph.nodes.len(), 1);
    assert_eq!(c.names.tables["entry.tlane:out"].row, c.names.tables["entry.tlane:rows"].row);
}

fn assert_deferred_call(expression: &str, symbol: &str, slots: &[&str]) {
    let c = deferred(expression).expect("finite data dependencies must not form a cycle");
    assert_eq!(c.names.tables.len(), 2);
    assert_eq!(c.graph.nodes.len(), 161);
    let mut id = &c.names.tables["entry.tlane:out"].row.node;
    for _ in 0..160 {
        let n = &c.graph.nodes[id];
        let OpKind::Compute { call, .. } = &n.kind else { panic!("missing step in {expression}") };
        assert_eq!(call.symbol, symbol);
        let parent = &n.inputs["row"].node;
        for slot in slots {
            let input = &n.inputs[*slot];
            assert_eq!(&input.node, parent);
            assert_eq!(input.column, Some(0));
        }
        id = parent;
    }
    assert_eq!(id, &c.names.tables["entry.tlane:rows"].row.node);
}

#[test]
fn deferred_projected_argument_keeps_the_input_column() {
    assert_deferred_call("next_value(arg.value)", "next_value", &["pos:0"]);
}

#[test]
fn deferred_tuple_argument_keeps_both_references_to_the_same_parent() {
    assert_deferred_call("combine((arg,arg))", "combine", &["pos:0.0", "pos:0.1"]);
}

#[test]
fn discarded_arguments_still_require_declared_symbols() {
    // A discarded graph expression needs no execution. All its symbols must still resolve.
    for expr in ["missing", "unknown(rows)"] {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "entry.tlane",
            format!("let rows=[3,1,3] fn keep_rows(unused) {{ return rows }} let out=keep_rows({expr})"),
        );
        let err = Frontend::new(fixtures::no_sql).compile(&repo).unwrap_err();
        let symbol = expr.split('(').next().unwrap();
        assert!(err.to_string().contains(symbol), "{err}");
    }
}

#[test]
fn nested_return_mismatch_points_to_the_public_annotation() {
    let mut repo = InMemoryVfs::default();
    repo.add("entry.tlane", "import \"shared.tlane\" let answer:str=outer([1,2])");
    repo.add("shared.tlane", "fn inner(t){return t} fn outer(t){return inner(t)}");
    let err = Frontend::new(fixtures::no_sql).compile(&repo).unwrap_err();
    assert_eq!(err.to_string(), "entry.tlane:answer: type mismatch at answer");
}
