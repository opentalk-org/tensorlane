use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, TypeSpec};
use tl_lang::{Frontend, SqlLogicalValidator, analyze, compile};
use tl_source::InMemoryVfs;

fn repo(src: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("sets#a.tlane", src);
    repo
}

#[test]
fn repository_paths_are_distinct_from_generated_scopes() {
    let (_, map) = compile(&repo("let t=loop(max_iters=2){let inner=[1]}")).unwrap();
    assert!(map.tables.contains_key("sets#a.tlane:t"));
    assert!(map.tables.contains_key("sets#a.tlane:t.inner"));
    assert_eq!(map.tables.len(), 2);
}

#[test]
fn conflicting_declarations_never_pick_the_first_type() {
    for (a, b) in [("int", "str"), ("str", "int")] {
        let v = repo(&format!(r#"let a:{a}=jsonl("x.jsonl") let b:{b}=jsonl("x.jsonl")"#));
        assert!(matches!(compile(&v), Err(Error::Schema(_))));
    }
    let (graph, map) = compile(&repo(r#"let a:int=jsonl("x.jsonl") let b:int=jsonl("x.jsonl")"#)).unwrap();
    assert_eq!((graph.nodes.len(), map.tables.len()), (1, 2));
}

#[test]
fn loop_identity_includes_row_sources_even_without_columns() {
    let mut v = InMemoryVfs::default();
    v.add(
        "a.tlane",
        r#"let first=loop(max_iters=2){let a=jsonl("a.jsonl")}
    let second=loop(max_iters=2){let b=jsonl("b.jsonl")}"#,
    );
    let (graph, map) = compile(&v).unwrap();
    assert_ne!(map.tables["a.tlane:first"].row.node, map.tables["a.tlane:second"].row.node);
    assert_eq!(graph.nodes.len(), 2);
}

#[test]
fn stop_dependency_changes_identity_but_names_do_not() {
    let id = |name: &str, delta: i32| {
        let mut v = InMemoryVfs::default();
        v.add("f.py", format!("def f(x:int)->int:\n    return x - {delta}\n"));
        v.add(
            "a.tlane",
            format!(
                r#"from "f.py" import f
            let seed=[1] let series=loop(max_iters=10) until {name}.y > 0 {{
                let {name}={{ from seed temp y=f(seed.value) }}
            }}"#
            ),
        );
        let (_, map) = compile(&v).unwrap();
        map.tables["a.tlane:series"].row.node.clone()
    };
    assert_eq!(id("stats", 0), id("renamed", 0));
    assert_ne!(id("stats", 0), id("stats", 2));
}

#[test]
fn time_travel_distinguishes_outputs_of_one_loop() {
    let mut v = InMemoryVfs::default();
    v.add(
        "a.tlane",
        "let series=loop(max_iters=2){let left=[1] let right=[2]} let a=series.left@v1 let b=series.right@v1",
    );
    let (_, m) = compile(&v).unwrap();
    assert_ne!(m.tables["a.tlane:a"].row.node, m.tables["a.tlane:b"].row.node);
}

#[test]
fn checked_sql_requires_validation_for_expressions() {
    let v = repo("let a=[1] let b=sql`SELECT not_a_real_function(value) AS x FROM ${a}`");
    assert!(matches!(compile(&v), Err(Error::Schema(_))));
}

#[test]
fn validation_retains_the_original_error_category_and_context() {
    struct Reject;
    impl SqlLogicalValidator for Reject {
        fn validate(&self, _: &str, _: &Map<String, Schema>) -> Result<Schema> {
            Err(Error::Schema("incompatible arguments".into()))
        }
    }
    let v = repo("let a=[1] let b=sql`SELECT value FROM ${a}`");
    let error = Frontend::new(Reject).compile(&v).unwrap_err();
    assert!(matches!(error, Error::Schema(_)));
    assert!(error.to_string().contains("sets#a.tlane:b"));
}

#[test]
fn malformed_manifests_do_not_echo_source_values() {
    for path in ["pyproject.toml", "Cargo.toml", "tl.toml"] {
        let mut v = InMemoryVfs::default();
        v.add(path, "bad = '/home/ali/private' ???");
        let err = compile(&v).unwrap_err();
        assert!(err.to_string().contains(path));
        assert!(!err.to_string().contains("private"));
        assert!(!serde_json::to_string(&err).unwrap().contains("private"));
    }
}

#[test]
fn checked_sql_uses_the_logical_schema_and_preview_is_explicit() -> Result<()> {
    struct Logical;
    impl SqlLogicalValidator for Logical {
        fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
            assert!(query.contains("value + 1.5"));
            assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
            Ok(vec![Field::new("x", TypeSpec::Float)])
        }
    }
    let v = repo("let a=[1] let b=sql`SELECT value + 1.5 AS x FROM ${a}`");
    assert!(matches!(compile(&v), Err(Error::Schema(_))));
    assert!(analyze(&v)?.map.tables.contains_key("sets#a.tlane:b"));
    let (_, map) = Frontend::new(Logical).compile(&v)?;
    assert_eq!(map.tables["sets#a.tlane:b"].schema[0].ty, TypeSpec::Float);
    Ok(())
}
