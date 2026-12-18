mod fixtures;

use fixtures::no_sql;
use tl_core::Result;
use tl_graph::{InputSpec, OpKind};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn graph(source: &str) -> Result<tl_graph::Compilation> {
    let mut repo = InMemoryVfs::default();
    repo.add("entry.tlane", source);
    Frontend::new(no_sql).compile(&repo)
}

#[test]
fn unused_macro_resolves_dependencies() {
    graph("fn identity(x){return x} fn f(a){ let items = a let b=identity(items) return b }").unwrap();
    for body in [
        "return missing",
        "let rows = missing return input",
        "let a = input extend { extra = missing(a.v) } return a",
        "let text = sql`SELECT * FROM ${missing}` return text",
        "let x = loop until unknown.count>1 { let stats = input } return x",
    ] {
        let err = graph(&format!("fn f(input){{{body}}}")).unwrap_err();
        assert!(err.to_string().contains("undefined"), "{body}: {err}");
    }
}

#[test]
fn recursive_macros_fail_before_expansion() {
    for source in [
        "fn a(x) { return a(x) }",
        "fn a(x) { let r=b(x) return r } fn b(y) { return a(y) }",
        "fn a(x) { return loop(max_iters=1) { let r=a(x) } }",
    ] {
        let err = graph(source).unwrap_err();
        assert!(err.to_string().contains("recursive fn"), "{source}: {err}");
    }
    let mut files = InMemoryVfs::default();
    files.add("one.tlane", "import \"two.tlane\" as t fn a(x){return t.b(x)}");
    files.add("two.tlane", "import \"one.tlane\" as t fn b(x){return t.a(x)}");
    assert!(Frontend::new(no_sql).compile(&files).unwrap_err().to_string().contains("recursive fn"));
}

#[test]
fn integers_preserve_precision_and_reject_overflow() {
    let tl_graph::Compilation { graph: graph_data, names: source } = graph(
        r#"
        let a = 9_007_199_254_740_993
        let integer = [a + 0, a - 1, a * 2]
        let truth = [a > 9007199254740992, a <= 9007199254740992]
    "#,
    )
    .unwrap();
    let column = |name: &str| {
        let id = &source.tables[&format!("entry.tlane:{name}")].row.node;
        let OpKind::Input(InputSpec::Inline(rows)) = &graph_data.nodes[id].kind else { panic!() };
        rows.iter().map(|r| r[0].as_str()).collect::<Vec<_>>()
    };
    assert_eq!(column("integer"), ["9007199254740993", "9007199254740992", "18014398509481986"]);
    assert_eq!(column("truth"), ["true", "false"]);
    for expression in ["9223372036854775807 + 1", "-9223372036854775808 - 1", "9223372036854775807 * 2"] {
        assert!(graph(&format!("let bad=[{expression}]")).is_err());
    }
}
