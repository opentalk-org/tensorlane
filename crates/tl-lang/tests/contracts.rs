mod fixtures;

use fixtures::no_sql;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, TypeSpec};
use tl_lang::{Frontend, SqlLogicalValidator, editor_request};
use tl_source::InMemoryVfs;

fn repo(src: &str) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("sets#a.tlane", src);
    repo
}

#[test]
fn repository_paths_are_distinct_from_generated_scopes() {
    let map = Frontend::new(no_sql).compile(&repo("let t=loop(max_iters=2){let inner=[1]}")).unwrap().names;
    assert!(map.tables.contains_key("sets#a.tlane:t"));
    assert!(map.tables.contains_key("sets#a.tlane:t.inner"));
    assert_eq!(map.tables.len(), 2);
}

#[test]
fn conflicting_declarations_never_pick_the_first_type() {
    let mut frontend = Frontend::new(no_sql);
    for (a, b) in [("int", "str"), ("str", "int")] {
        let v = repo(&format!(r#"let a:{a}=jsonl("x.jsonl") let b:{b}=jsonl("x.jsonl")"#));
        assert!(matches!(frontend.compile(&v), Err(Error::Schema(_))));
    }
    let tl_graph::Compilation { graph, names: map } =
        frontend.compile(&repo(r#"let a:int=jsonl("x.jsonl") let b:int=jsonl("x.jsonl")"#)).unwrap();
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
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&v).unwrap();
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
                let {name}=seed extend {{ temp y=f(seed.value) }}
            }}"#
            ),
        );
        let map = Frontend::new(no_sql).compile(&v).unwrap().names;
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
    let m = Frontend::new(no_sql).compile(&v).unwrap().names;
    assert_ne!(m.tables["a.tlane:a"].row.node, m.tables["a.tlane:b"].row.node);
}

#[test]
fn checked_sql_requires_validation_for_expressions() {
    let v = repo("let a=[1] let b=sql`SELECT not_a_real_function(value) AS x FROM ${a}`");
    let mut frontend = Frontend::new(|query: &str, inputs: &Map<String, Schema>| {
        assert!(query.contains("not_a_real_function"));
        assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
        Err(Error::Schema("unknown SQL function".into()))
    });
    let err = frontend.compile(&v).unwrap_err();
    assert!(matches!(err, Error::Schema(s) if s.contains("unknown SQL function")));
}

#[test]
fn validation_retains_the_original_error_category_and_context() {
    struct Reject;
    impl SqlLogicalValidator for Reject {
        fn validate(&self, _: &str, _: &Map<String, Schema>) -> Result<Schema> {
            Err(Error::Schema("incompatible arguments".into()))
        }
    }
    let mut frontend = Frontend::new(Reject);
    for query in ["SELECT value FROM ${a}", "SELECT 1 AS value"] {
        let v = repo(&format!("let a=[1] let b=sql`{query}`"));
        let error = frontend.compile(&v).unwrap_err();
        assert!(matches!(error, Error::Schema(_)));
        assert!(error.to_string().contains("incompatible arguments"));
        assert!(error.to_string().contains("sets#a.tlane:b"));
    }
}

#[test]
fn malformed_manifests_do_not_echo_source_values() {
    for path in ["pyproject.toml", "Cargo.toml", "tl.toml"] {
        let mut v = InMemoryVfs::default();
        v.add(path, "bad = '/home/ali/private' ???");
        let err = Frontend::new(no_sql).compile(&v).unwrap_err();
        assert!(err.to_string().contains(path));
        assert!(!err.to_string().contains("private"));
        assert!(!serde_json::to_string(&err).unwrap().contains("private"));
    }
}

#[test]
fn graph_and_editor_use_the_same_checked_sql_schema() -> Result<()> {
    struct Logical;
    impl SqlLogicalValidator for Logical {
        fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
            assert!(query.contains("value + 1.5"));
            assert_eq!(inputs["$in0"][0].ty, TypeSpec::Int);
            Ok(vec![Field::new("x", TypeSpec::Float)])
        }
    }
    let v = repo("let a=[1] let b=sql`SELECT value + 1.5 AS x FROM ${a}`");
    let compiled = Frontend::new(Logical).compile(&v)?;
    let table = &compiled.names.tables["sets#a.tlane:b"];
    assert_eq!(table.schema, [Field::new("x", TypeSpec::Float)]);
    assert_eq!(compiled.graph.nodes[&table.row.node].outputs[""], table.schema);

    let hints =
        |names| editor_request(&v, "sets#a.tlane", "textDocument/inlayHint", &serde_json::json!({}), names);
    assert_eq!(hints(None)?, serde_json::json!([]));
    let checked = hints(Some(&compiled.names))?;
    assert!(checked.as_array().unwrap().iter().any(|hint| hint["label"] == ": { x: float }"));
    Ok(())
}

#[test]
fn column_slots_require_an_input_domain_and_delivery_mode() {
    use tl_graph::{Arg, Delivery};

    let slot = r#"{"Slot":"pos:0"}"#;
    assert!(serde_json::from_str::<Arg>(slot).is_err());
    let record = r#"{"Record":["Row",{"id":"pos:0.id"}]}"#;
    for projection in [slot, record] {
        let wire = format!(r#"{{"Input":{{"value":{projection},"domain":"row","delivery":"Row"}}}}"#);
        let arg = serde_json::from_str::<Arg>(&wire).unwrap();
        let Arg::Input { value, domain, delivery: Delivery::Row } = arg else { panic!() };
        assert_eq!(domain, "row");
        assert_eq!(serde_json::to_string(&value).unwrap(), projection);
    }
}
