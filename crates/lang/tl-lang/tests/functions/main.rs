#[path = "../fixtures/mod.rs"]
mod fixtures;
mod macro_depth;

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

#[test]
fn forward_values_may_use_the_same_macro() {
    let c =
        graph("fn identity(t) { return t } let y=identity(x) let x=identity(rows) let rows=[1,2]").unwrap();
    assert_eq!(c.names.tables["entry.tlane:y"].row, c.names.tables["entry.tlane:rows"].row);
    let err = graph("fn f(op_arg) { return op_arg(op_arg) } let y=f(f)").unwrap_err();
    assert!(err.to_string().contains("recursive"), "{err}");
}

#[test]
fn expression_arguments_belong_to_the_calling_module() {
    let mut repo = InMemoryVfs::default();
    repo.add(
        "entry.tlane",
        r#"
        import "shared.tlane" as m
        from "ops.py" import double
        let rows=[1,2]
        let y=m.alias(double(rows))
        let direct=double(rows)
    "#,
    );
    repo.add("shared.tlane", "let rows=[10] fn alias(t) {return t}");
    repo.add("ops.py", "def double(x:int)->int: return 2*x");
    let c = Frontend::new(no_sql).compile(&repo).unwrap();
    assert_eq!(c.names.tables["entry.tlane:y"].row, c.names.tables["entry.tlane:direct"].row);
    assert!(c.names.tables.keys().all(|n| !n.contains('$')));
}

#[test]
fn annotated_macro_returns_resolve_in_the_callers_scope() {
    let mut repo = InMemoryVfs::default();
    repo.add("shared.tlane", "fn alias(t) {return t} fn build() {return []}");
    let mut compiler = Frontend::new(no_sql);
    for ty in ["int", "str"] {
        repo.add(
            "entry.tlane",
            format!(
                r#"
            import "shared.tlane" as m
            type Row {{value:{ty}}}
            let rows=[1]
            let empty:Row=m.build()
            let y:Row=m.alias(rows)
        "#
            ),
        );
        for (name, body) in tl_lang::generate(&repo).unwrap() {
            repo.add(&name, body);
        }
        let result = compiler.compile(&repo);
        if ty == "int" {
            let tables = result.unwrap().names.tables;
            assert_eq!(tables["entry.tlane:empty"].schema, tables["entry.tlane:y"].schema);
        } else {
            assert!(result.unwrap_err().to_string().contains("type mismatch"));
        }
    }
}

#[test]
fn deep_forward_chain_preserves_the_single_source() {
    let mut src = String::new();
    for i in 0..500 {
        src.push_str(&format!("let step{i}=step{}\n", i + 1));
    }
    src.push_str("let step500=[1,2]");
    let c = graph(&src).unwrap();
    assert_eq!(c.names.tables.len(), 501);
    assert_eq!(c.graph.nodes.len(), 1);
    assert_eq!(c.names.tables["entry.tlane:step0"].row, c.names.tables["entry.tlane:step500"].row);
}

#[test]
fn nested_arguments_are_finite_macro_expansions() {
    let c = graph("fn id(x){ return x } let rows=[1] let result=id(id(rows))").unwrap();
    assert_eq!(c.names.tables["entry.tlane:result"].row, c.names.tables["entry.tlane:rows"].row);
}

#[test]
fn unused_loop_operators_still_require_valid_constructors() {
    for decl in ["actor local=Missing()", "op local=Missing()"] {
        let source = format!("let x=loop(max_iters=1) {{ {decl} let rows=[1] return rows }}");
        let err = graph(&source).unwrap_err();
        assert!(err.to_string().contains("undefined operation"), "{err}");
    }
}

#[test]
fn mixed_numeric_comparisons_preserve_integer_precision() {
    // All inequalities are exact in Python, including comparisons across 2^53.
    let c = graph(
        r#"
        let checks = [
          1 == 1.0, 1.0 != 1, -0.0 == 0,
          9007199254740993 > 9007199254740992.0,
          -9007199254740992.0 > -9007199254740993,
          9223372036854775807 < 9223372036854775808.0,
          -9223372036854775808 == -9223372036854775808.0,
          0 > -0.5, 0.5 > 0, 0.25 == 0
        ]
    "#,
    )
    .unwrap();
    let id = &c.names.tables["entry.tlane:checks"].row.node;
    let OpKind::Input(InputSpec::Inline(rows)) = &c.graph.nodes[id].kind else { panic!() };
    let values = rows.iter().map(|r| r[0].as_str()).collect::<Vec<_>>();
    assert_eq!(values, ["true", "false", "true", "true", "true", "true", "true", "true", "true", "false"]);
}

#[test]
fn deep_scalar_dependencies_are_distinct_from_cycles() {
    let mut src = String::from("let n0=1\n");
    for i in 1..=500 {
        src.push_str(&format!("let n{i}=n{}+1\n", i - 1));
    }
    src.push_str("let totals=[n500,n250+n250]");
    let c = graph(&src).unwrap();
    let id = &c.names.tables["entry.tlane:totals"].row.node;
    let OpKind::Input(InputSpec::Inline(rows)) = &c.graph.nodes[id].kind else { panic!() };
    assert_eq!(rows.as_slice(), [["501"], ["502"]].as_slice());
    let err = graph("let x=y+1 let y=x+1").unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err}");
}

#[test]
fn long_cycle_is_a_diagnostic() {
    let mut src = String::new();
    for i in 0..500 {
        src.push_str(&format!("let step{i}=step{}\n", (i + 1) % 500));
    }
    let err = graph(&src).unwrap_err();
    assert!(err.to_string().contains("cycle"), "{err}");
}

#[test]
fn nested_bindings_validate_without_exporting_secrets() {
    let source = r#"let iteration=loop(max_iters=1) {
                         let local=secret("ACCESS")
                         let result=[1] return result
                     }"#;
    let c = graph(source).unwrap();
    assert!(!c.names.tables.keys().any(|name| name.contains("local")));
    assert!(!serde_json::to_string(&c.graph).unwrap().contains("ACCESS"));
    for body in ["let wrong:str=1", "let wrong:int=secret(\"ACCESS\")"] {
        let macro_call = format!("fn f(t) {{ {body} return t }} let x=f([1])");
        let err = graph(&macro_call).unwrap_err();
        assert!(err.to_string().contains("wrong"), "{err}");
    }
}
