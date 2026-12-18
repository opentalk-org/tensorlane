use super::{Field, Map, Schema, TypeSpec, bind, lower, port, spec};
use std::cell::Cell;

#[test]
fn values_aliases_are_local_and_do_not_change_identity() {
    let query = "WITH t(x) AS (VALUES (7), (3), (7)) SELECT x AS y FROM t";
    let view = bind(query).unwrap();
    let renamed = bind("WITH u(key) AS (VALUES (7),(3),(7)) SELECT key AS n FROM u").unwrap();
    assert_eq!(view.id, renamed.id);
    assert!(view.inputs.is_empty());
    for rows in ["(7), (3)", "(7), (7), (3)", "(7), (4), (7)"] {
        assert_ne!(view.id, bind(&query.replace("(7), (3), (7)", rows)).unwrap().id);
    }
}

#[test]
fn values_use_numbered_fields_and_rewrite_their_expressions() {
    let q = "SELECT t.column2 FROM (VALUES (1,ABS(3)), (2,4) ORDER BY column1 LIMIT 1) t";
    let node = bind(q).unwrap();
    assert_eq!(node.id, bind(&q.replace("ABS", "abs")).unwrap().id);
    assert_ne!(node.id, bind(&q.replace("column2", "column1")).unwrap().id);
    assert!(!spec(&node).incremental);
    assert!(!spec(&node).mask);
}

#[test]
fn values_preserve_bound_inputs_and_validate_the_whole_view_once() {
    let calls = Cell::new(0);
    let validator = |sql: &str, inputs: &Map<String, Schema>| {
        calls.set(calls.get() + 1);
        assert!(sql.contains("VALUES (3), (7)"), "{sql}");
        assert!(sql.contains(r#"FROM "$in0" AS t"#), "{sql}");
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs["$in0"][0], Field::new("a", TypeSpec::Int));
        Ok(vec![Field::new("value", TypeSpec::Int)])
    };
    let query = "SELECT t.a + d.n AS value FROM ${tab} AS t CROSS JOIN (VALUES (${x}), (7)) AS d(n)";
    let tables = Map::from([("tab".into(), port("t", "a b"))]);
    let node = lower(query, &tables, &Map::from([(1, "3".into())]), &validator).unwrap();
    assert_eq!(calls.get(), 1);
    assert_eq!(node.inputs.len(), 2);
    assert_eq!(node.inputs["$in0.0"], tables["tab"].columns["a"]);
    assert_eq!(spec(&node).columns[0], ["a"]);
    assert_eq!(node.outputs[""][0], Field::new("value", TypeSpec::Int));
    assert!(!spec(&node).incremental);
}

#[test]
fn values_do_not_open_a_pipeline_command_or_escape_nested_checks() {
    for sql in [
        "VALUES (1)",
        "WITH c AS (SELECT 1) VALUES (1)",
        "WITH RECURSIVE c AS (VALUES (1)) SELECT * FROM c",
        "WITH c AS (VALUES (1) UNION ALL SELECT 2) SELECT * FROM c",
        "SELECT * FROM (VALUES (1) UNION VALUES (2)) d",
        "SELECT * FROM (VALUES (UNNEST([1, 2]))) d",
        "SELECT * FROM (VALUES ((SELECT a FROM secret))) d",
        "SELECT * FROM (VALUES ((SELECT 1 INTO secret))) d",
        "SELECT * FROM LATERAL (VALUES (1)) d",
        "SELECT * FROM (VALUES (1) FOR UPDATE) d",
        "SELECT * FROM (VALUES (1)) d(a, b)",
        "SELECT column1 FROM (VALUES (1)) d(a)",
        "SELECT column3 FROM (VALUES (1, 2)) d",
        "SELECT * FROM (VALUES (missing)) d",
    ] {
        assert!(bind(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn nested_values_cannot_hide_a_quoted_or_outer_unnest() {
    for name in ["unnest_outer", r#""unnest""#] {
        let query = format!("WITH d(a) AS (VALUES (1)) SELECT {name}([a, a]) AS n FROM d");
        let err = bind(&query).expect_err(&query);
        assert!(err.to_string().contains("UNNEST"), "{err}");
    }
}

#[test]
fn quoted_median_still_requires_global_evaluation() {
    let node = bind(r#"SELECT "median"(k) AS mid FROM (VALUES (7),(-3),(3)) t(k)"#).unwrap();
    assert!(!spec(&node).incremental);
}
