//! The view compiler classifies functions by name. Compare it with the engine.
use datafusion::logical_expr::Volatility;
use tl_graph::{OpKind, SqlSpec};
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

/// Compile a call with the first arguments this function accepts.
fn view(name: &str) -> Option<SqlSpec> {
    let column = ["a", "a, a", "a, 0.5", "a, 0.5, 100", "a, a, 0.5", "b", "b, ','", "c", ""];
    column.iter().find_map(|args| {
        let mut repo = InMemoryVfs::default();
        repo.add(
            "main.tlane",
            format!(
                "external t: {{ a: int, b: str, c: bool }}\nlet out = sql`SELECT {name}({args}) AS x FROM ${{t}}`\n"
            ),
        );
        let compiled = Frontend::new(super::validate_view).compile(&repo).ok()?;
        compiled.graph.nodes.into_values().find_map(|node| match node.kind {
            OpKind::Sql(spec) => Some(spec),
            _ => None,
        })
    })
}

#[test]
fn every_aggregate_and_volatile_function_is_known() {
    // Regression: `var_population` was not listed, so it ran once per row and
    // an append added a row instead of changing the result.
    let state = super::schema::session(Default::default(), 1).unwrap();
    let (mut aligned, mut unread) = (Vec::new(), Vec::new());
    for name in state.aggregate_functions().keys() {
        match view(name) {
            Some(spec) if spec.aligned => aligned.push(name),
            Some(_) => {}
            None => unread.push(name),
        }
    }
    assert!(aligned.is_empty(), "run row by row: {aligned:?}");
    // It needs GROUP BY, which no row-aligned view has.
    assert_eq!(unread, ["grouping"], "no arguments fit");
    let unknown = state
        .scalar_functions()
        .iter()
        .filter(|(_, function)| function.signature().volatility != Volatility::Immutable)
        .filter(|(name, _)| !SqlSpec::observes_runtime(name))
        .map(|(name, _)| name)
        .collect::<Vec<_>>();
    assert!(unknown.is_empty(), "cached although their results change: {unknown:?}");
    assert!(view("abs").unwrap().aligned);
}
