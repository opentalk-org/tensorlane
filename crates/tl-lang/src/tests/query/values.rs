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

#[test]
fn swapped_columns_never_share_the_identity_of_a_sorted_predicate() {
    // Regression: over two picks of one table with `a` and `b` in either
    // order, both filters hashed as `c1 < 5 AND c2 < 3` over the same inputs,
    // so one returned the rows of the other.
    let source = port("t", "id a b");
    let mut swapped = port("t", "id b a");
    for name in ["a", "b"] {
        swapped.columns.insert(name.into(), source.columns[name].clone());
    }
    let view = |table: &crate::PortRef, predicate: &str| {
        let query = format!("SELECT id FROM ${{tab}} WHERE {predicate}");
        lower(
            &query,
            &Map::from([("tab".into(), table.clone())]),
            &Map::new(),
            &|_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("id", TypeSpec::Int)]),
        )
        .unwrap()
    };
    let first = view(&source, "a < 5 AND b < 3");
    for other in [view(&swapped, "a < 3 AND b < 5"), view(&source, "a < 3 AND b < 5")] {
        assert_ne!(first.id, other.id);
        assert_ne!(first.op_hash, other.op_hash);
    }
    assert_eq!(first.id, view(&source, "(a < 5) AND (b < 3)").id);
}

#[test]
fn quotes_inside_strings_reach_the_query_and_its_identity_unchanged() {
    // Regression: `a''b` was printed as the SQL string 'a''b', which is `a'b`,
    // and `\' OR 1=1 --` closed its own string.
    use sqlparser::{
        dialect::GenericDialect,
        tokenizer::{Token, Tokenizer},
    };
    let texts = ["a'b", "a''b", "a'''b", "'", "''", r"a\'b", r"\' OR 1=1 --", r"a\''b", r"a\\'b"];
    let mut hashes = std::collections::BTreeSet::new();
    for text in texts {
        let bound = Map::from([(0, serde_json::to_string(text).unwrap())]);
        let literal = format!("'{}'", text.replace('\'', "''"));
        for (sql, constants) in [("${x}", bound), (literal.as_str(), Map::new())] {
            // A column alias list is parsed and printed once more.
            for alias in ["t", "t(n, m)"] {
                let node = lower(
                    &format!("SELECT {sql} AS y FROM ${{tab}} AS {alias}"),
                    &Map::from([("tab".into(), port("t", "a b"))]),
                    &constants,
                    &|_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("y", TypeSpec::Str)]),
                )
                .unwrap();
                let query = &spec(&node).query;
                let tokens = Tokenizer::new(&GenericDialect, query).tokenize().unwrap();
                assert!(tokens.contains(&Token::SingleQuotedString(text.into())), "{text}: {query}");
                hashes.insert(node.op_hash);
            }
        }
    }
    // Both spellings and both aliases are one operation, each string another.
    assert_eq!(hashes.len(), texts.len());
}

#[test]
fn wildcard_options_follow_the_column_they_name() {
    // Regression: `x` stayed text in the canonical query, so views over
    // swapped column names shared an identity and one result.
    let validator = |_: &str, _: &Map<String, Schema>| Ok(vec![Field::new("v", TypeSpec::Int)]);
    let view = |query: &str, columns: &str| {
        let tables = Map::from([("tab".into(), port("t", columns))]);
        lower(query, &tables, &Map::new(), &validator).unwrap().id
    };
    for query in [
        "SELECT * EXCLUDE (a) FROM ${tab}",
        "SELECT * EXCEPT (a) FROM ${tab}",
        "SELECT t.* EXCLUDE a FROM ${tab} t",
        "SELECT * REPLACE (a + 100 AS a) FROM ${tab}",
    ] {
        assert_ne!(view(query, "a b"), view(query, "b a"), "{query}");
        assert_eq!(
            view(query, "a b"),
            view(&query.replace(" a", " c").replace("(a", "(c"), "c b"),
            "{query}"
        );
    }
}

#[test]
fn a_negated_negative_value_is_not_a_comment() {
    // Regression: the printer joined both signs to `--`.
    let tables = Map::from([("tab".to_owned(), port("t", "a"))]);
    let any = |_: &str, inputs: &Map<String, Schema>| Ok(inputs["$in0"].clone());
    for source in ["SELECT a FROM ${tab} WHERE a > - -a", "SELECT a FROM ${tab} WHERE a > -(- -a)"] {
        let node = lower(source, &tables, &Map::new(), &any).unwrap();
        assert!(!spec(&node).query.contains("--"), "{}", spec(&node).query);
    }
}
