use tl_api::{Query, Scalar};
use tl_core::Result;
use tl_sql::PreparedQuery;

fn request(statement: &str) -> Query {
    Query { statement: statement.into(), parameters: Default::default() }
}

#[test]
fn only_external_inputs_cross_a_query_scope() -> Result<()> {
    for (sql, expected) in [
        ("WITH t AS (SELECT 1) SELECT * FROM t", vec![]),
        ("WITH t AS (SELECT * FROM t) SELECT * FROM t", vec!["t"]),
        ("WITH t AS (SELECT * FROM x), u AS (SELECT * FROM t) SELECT * FROM u", vec!["x"]),
        ("WITH t AS (SELECT * FROM u), u AS (SELECT * FROM t) SELECT * FROM u", vec!["u"]),
        ("WITH t AS (SELECT * FROM (WITH x AS (SELECT 1) SELECT * FROM x)) SELECT * FROM t, x", vec!["x"]),
        (
            "WITH t AS (SELECT * FROM x) SELECT * FROM (WITH x AS (SELECT * FROM t) SELECT * FROM x)",
            vec!["x"],
        ),
        ("SELECT * FROM (WITH t AS (SELECT * FROM a) SELECT * FROM t), t", vec!["a", "t"]),
        ("SELECT * FROM X WHERE k IN (SELECT k FROM y WHERE y.k = X.k)", vec!["X", "y"]),
        ("EXPLAIN SELECT * FROM x a JOIN x b ON a.id=b.id", vec!["x"]),
        (
            r#"SELECT * FROM "Data.tlane:Products" UNION ALL SELECT * FROM "data.tlane:products""#,
            vec!["Data.tlane:Products", "data.tlane:products"],
        ),
        ("SELECT 'from t' AS x /* FROM t */", vec![]),
    ] {
        let parsed = PreparedQuery::parse(&request(sql))?;
        let actual: Vec<_> = parsed.tables().collect();
        let wanted: Vec<_> = expected.into_iter().map(|name| (None, name)).collect();
        assert_eq!(actual, wanted, "{sql}");
    }
    Ok(())
}

#[test]
fn exact_qualified_names_survive_shadowing_and_values_stay_literals() -> Result<()> {
    let mut query = request(
        r#"WITH t AS (SELECT ? AS v)
        SELECT * FROM t, "archive"."t", "other" FOR VERSION AS OF 'branch/old'"#,
    );
    query.parameters.positional.push(Scalar::Text("FROM irrelevant".into()));
    let parsed = PreparedQuery::parse(&query)?;
    assert_eq!(parsed.tables().collect::<Vec<_>>(), [(Some("archive"), "t"), (Some("branch/old"), "other")]);
    Ok(())
}

#[test]
fn invalid_requests_are_rejected_before_selecting_inputs() {
    for sql in [
        "EXPLAIN ANALYZE SELECT * FROM x",
        "SELECT * FROM x INTO y",
        "SELECT * INTO y FROM x",
        "WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x",
        "DELETE FROM x",
        "SELECT ? FROM x",
        "SELECT * FROM read_parquet('other')",
        "SELECT 1; SELECT 2 FROM y",
        "SELECT * FROM a.b.c",
    ] {
        assert!(PreparedQuery::parse(&request(sql)).is_err(), "{sql}");
    }
}
