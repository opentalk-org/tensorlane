//! Only a column reference requests writer labels. Owners bind aligned writer
//! layouts when `needs_writers` holds, which disables partitioned and pruned
//! reads (tl-coord), so these tests assert that flag and the statement shape.
use tl_api::Query;
use tl_core::Result;
use tl_sql::PreparedQuery;

fn parse(statement: &str) -> Result<PreparedQuery> {
    PreparedQuery::parse(&Query { statement: statement.into(), parameters: Default::default() })
}

#[test]
fn names_that_are_not_column_references_request_no_writers() -> Result<()> {
    use tl_graph::{Field, TypeSpec};
    let table = |name: &str| (name.into(), (name.into(), vec![Field::new("x", TypeSpec::Int)].into()));
    let views = [tl_sql::CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: [table("a"), table("b")].into(),
    }];
    for sql in [
        "SELECT x AS _source FROM a",
        "SELECT x AS _job, x AS _call, x AS _parent, x AS _cursor FROM a WHERE x < 3",
        "SELECT x, '_source' AS s FROM a WHERE x <> length('_job')",
        "SELECT x /* _source */ FROM a -- _call",
        "SELECT _source.x FROM a AS _source",
        "SELECT a.x FROM a JOIN b AS _job USING (x)",
    ] {
        let parsed = parse(sql)?;
        assert!(!parsed.needs_writers() && !parsed.needs_parents(), "{sql}");
        assert_eq!(parsed.partition_root(&views).map(|p| p.0).as_deref(), Some("a"), "{sql}");
    }
    Ok(())
}

#[test]
fn every_real_system_column_reference_is_detected() -> Result<()> {
    for (sql, parents) in [
        ("SELECT _source FROM a", false),
        ("SELECT a._job FROM a", false),
        (r#"SELECT "_call" FROM a"#, false),
        (r#"SELECT s."a"."_source" FROM s.a"#, false),
        ("SELECT x FROM a WHERE _source = 'f.tlane:t'", false),
        ("SELECT x FROM a GROUP BY x, _job", false),
        ("SELECT x FROM a ORDER BY _call", false),
        ("WITH t AS (SELECT _source AS s FROM a) SELECT s FROM t", false),
        ("SELECT s FROM (SELECT a._job AS s FROM a) AS d", false),
        ("SELECT x FROM a WHERE x IN (SELECT x FROM b WHERE b._call IS NULL)", false),
        ("SELECT x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE _source = 'f')", false),
        ("SELECT count(*) FROM a JOIN b USING (x, _source)", false),
        ("SELECT * FROM (a JOIN b USING (_job))", false),
        ("EXPLAIN SELECT _source FROM a", false),
        ("SELECT * EXCLUDE (_source) FROM a", false),
        ("SELECT a.* RENAME (_job AS j) FROM a", false),
        ("SELECT _parent FROM a", true),
        ("WITH t AS (SELECT a._cursor AS c FROM a) SELECT c FROM t", true),
    ] {
        let parsed = parse(sql)?;
        assert!(parsed.needs_writers(), "{sql}");
        assert_eq!(parsed.needs_parents(), parents, "{sql}");
    }
    // Normalization is disabled: a differently cased name is another column.
    assert!(!parse("SELECT \"_SOURCE\" FROM a")?.needs_writers());
    Ok(())
}

#[test]
fn only_explicit_identity_references_need_row_identities() -> Result<()> {
    // Regression: hosted aggregates over a 100k-row sparse table failed with
    // "too many non-dense identities" though no query read `_id`.
    for sql in [
        "SELECT COUNT(*) AS n, SUM(v) AS s FROM a",
        "SELECT * FROM a",
        "SELECT a.* FROM a WHERE _pos > 3",
        "SELECT v AS _id FROM a",
        "SELECT x FROM a ORDER BY 1",
    ] {
        assert!(!parse(sql)?.needs_identities(), "{sql}");
    }
    for sql in [
        "SELECT _id FROM a",
        "SELECT a._id FROM a",
        "SELECT v FROM a WHERE _id = 'x'",
        "SELECT COUNT(DISTINCT _id) AS n FROM a",
        "SELECT _parent FROM a",
        "SELECT x FROM a JOIN b USING (_id)",
        "SELECT * EXCLUDE (_id) FROM a",
    ] {
        assert!(parse(sql)?.needs_identities(), "{sql}");
    }
    Ok(())
}
