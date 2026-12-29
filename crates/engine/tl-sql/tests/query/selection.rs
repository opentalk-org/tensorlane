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
        ("SELECT t.* FROM generate_series(1, 150000) AS t(n)", vec![]),
        ("SELECT * FROM range(0, 3) t JOIN x ON t.value = x.value", vec!["x"]),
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
        "SELECT * FROM outside.generate_series(1, 3)",
        "SELECT 1; SELECT 2 FROM y",
        "SELECT * FROM a.b.c",
    ] {
        assert!(PreparedQuery::parse(&request(sql)).is_err(), "{sql}");
    }
}

#[test]
fn retry_conditions_bind_only_archived_metadata() -> Result<()> {
    let check = |sql| {
        tl_sql::check_retry_filter(
            sql,
            "run-2",
            [("node", "can't run", None), ("other", "blocked", None)].into_iter(),
        )
    };
    assert!(check("2 + 3 = 5")?.is_none());
    assert!(check("job = 'run-2'")?.is_none());
    assert_eq!(
        check("message = 'can''t run' AND op IS NOT NULL")?,
        Some(tl_core::Map::from([("node".to_string(), tl_core::Set::new())]))
    );
    for rejected in [
        "FALSE",
        "NULL",
        "job = 'run-1'",
        "op",
        "_id IS NULL",
        "op IS NULL",
        "TRUE) LIMIT 1 --",
        "TRUE AS other",
        "random() < 2",
        "now() IS NOT NULL",
        "op = 'node' AND current_timestamp > TIMESTAMP '2024-01-01 00:00:00'",
        "EXISTS (SELECT * FROM secret)",
    ] {
        assert!(check(rejected).is_err(), "{rejected}");
    }
    assert!(tl_sql::check_retry_filter("op = 'a'", "job", std::iter::empty()).is_err());
    Ok(())
}

#[test]
fn split_only_when_shard_concatenation_preserves_the_result() -> Result<()> {
    use tl_graph::{Field, TypeSpec};
    let table = |name: &str, ty| (name.into(), (name.into(), vec![Field::new("x", ty)].into()));
    let views = [tl_sql::CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: [
            table("a", TypeSpec::Int),
            table("b", TypeSpec::Int),
            table("z", TypeSpec::Str),
            table("o", TypeSpec::Blob),
        ]
        .into(),
    }];
    for (sql, expected) in [
        ("SELECT a.* FROM a WHERE a.x < 10", true),
        ("SELECT a.x + b.x FROM a LEFT JOIN b ON a.x=b.x", true),
        ("SELECT * FROM a JOIN b USING (x)", true),
        ("SELECT * FROM a RIGHT JOIN b USING (x)", false),
        // Variable widths may cross a shuffle. The caller never
        // broadcasts them, and blob descriptors never leave their reader.
        ("SELECT * FROM a JOIN z USING (x)", true),
        ("SELECT * FROM a JOIN o USING (x)", false),
        ("SELECT * FROM a JOIN a aa USING (x)", false),
        ("SELECT a.x FROM a WHERE a.x IN (SELECT x FROM b)", false),
        ("SELECT DISTINCT x FROM a", false),
        ("SELECT x FROM a ORDER BY x", false),
        ("SELECT x FROM a LIMIT 10", false),
        ("SELECT random() FROM a", false),
        ("SELECT count(*) FROM a", false),
        ("SELECT row_number() OVER () FROM a", false),
        ("SELECT x, count(*) AS n FROM a GROUP BY x HAVING count(*) > 1", true),
        ("SELECT x, count(*) AS n FROM a GROUP BY x ORDER BY x", false),
        ("SELECT count(*) AS n FROM a GROUP BY x + 1", false),
        ("SELECT x, row_number() OVER () AS n FROM a GROUP BY x", false),
        ("SELECT a.x, count(*) AS n FROM a JOIN b USING (x) GROUP BY a.x", false),
        ("SELECT z.x, count(*) AS n FROM z GROUP BY z.x", false),
    ] {
        let parsed = PreparedQuery::parse(&request(sql))?;
        assert_eq!(
            parsed.partition_root(&views).map(|p| p.root).as_deref(),
            expected.then_some("a"),
            "{sql}"
        );
    }
    for sql in [
        "SELECT * FROM a JOIN b USING (x)",
        "SELECT * FROM a JOIN b ON b.x = a.x AND a.x > 0",
        "SELECT * FROM a AS l(k) LEFT JOIN b AS r(v) ON l.k = r.v",
    ] {
        let keys = PreparedQuery::parse(&request(sql))?.partition_root(&views).unwrap().keys;
        assert_eq!(keys.get("a"), Some(&0));
        assert_eq!(keys.get("b"), Some(&0));
    }
    // A grouped key alone forbids row splits: only key intervals may divide it.
    let grouped = PreparedQuery::parse(&request("SELECT max(x) AS m FROM a GROUP BY a.x"))?;
    let keys = grouped.partition_root(&views).unwrap().keys;
    assert_eq!(keys, tl_core::Map::from([("a".into(), 0)]));
    let unsafe_join = "SELECT * FROM a JOIN b ON a.x=b.x OR a.x=1";
    assert!(PreparedQuery::parse(&request(unsafe_join))?.partition_root(&views).is_none());
    Ok(())
}

fn named(name: &str) -> tl_sql::ScanTable {
    tl_sql::ScanTable { alias: None, name: name.into() }
}

fn scan_views() -> Result<[tl_sql::CatalogView; 1]> {
    use tl_graph::{Field, TypeSpec as Ty};
    let fields = vec![
        Field::new("id", Ty::Int),
        Field::new("ts", Ty::Timestamp),
        Field::new("n", Ty::Nullable(Box::new(Ty::Int))),
        Field::new("status", Ty::Str),
        Field::new("f", Ty::Float),
        Field::new(
            "rec",
            Ty::Record("Rec".into(), vec![Field::new("id", Ty::Int), Field::new("n", Ty::Int)]),
        ),
    ];
    let int = |name: &str| Field::new(name, Ty::Int);
    let sources = vec![("base".into(), vec![int("id"), int("label")]), ("ext".into(), vec![int("extra")])];
    let extended = tl_sql::InputSchema::from(vec![int("id"), int("label"), int("extra")]).with_extensions(
        3,
        sources,
        vec![Some((0, 0)), Some((0, 1)), Some((1, 0))],
    )?;
    // A projected view reorders one producer's columns.
    let picked = tl_sql::InputSchema::from(vec![int("label"), int("id")]).with_extensions(
        3,
        vec![("base".into(), vec![int("id"), int("label")])],
        vec![Some((0, 1)), Some((0, 0))],
    )?;
    Ok([tl_sql::CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: [
            ("t".into(), ("t".into(), fields.into())),
            ("x".into(), ("base".into(), extended)),
            ("p".into(), ("base".into(), picked)),
        ]
        .into(),
    }])
}

#[test]
fn where_conjuncts_bound_the_single_scan() -> Result<()> {
    use tl_sql::ScanRange;
    let views = scan_views()?;
    let (min, max) = (i64::MIN, i64::MAX);
    let new_year = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z in microseconds
    let at = |root: &str, column: Option<usize>, lo: i64, hi: i64| {
        let table = named(if root == "t" { "t" } else { "x" });
        Some(ScanRange { table, root: root.into(), column, values: lo..=hi })
    };
    for (clause, expected) in [
        ("WHERE id = 5 AND status = 'ok'", at("t", Some(0), 5, 5)),
        ("WHERE status = 'ok' AND (5 = id)", at("t", Some(0), 5, 5)),
        ("WHERE 10 > id", at("t", Some(0), min, 9)),
        ("WHERE -2 <= t.id AND id < 7 AND f > 1.5", at("t", Some(0), -2, 6)),
        ("WHERE n > 1 AND id BETWEEN 2 AND 4", at("t", Some(0), 2, 4)),
        ("WHERE n >= -3 AND status <> 'x'", at("t", Some(2), -3, max)),
        ("WHERE ts >= TIMESTAMP '2024-01-01 00:00:00'", at("t", Some(1), new_year - 1, max)),
        ("WHERE '2024-01-01T00:00:00Z' > ts", at("t", Some(1), min, new_year)),
        ("WHERE _pos < 10 AND id > 3", at("t", None, min, 9)),
        ("WHERE id > 3 AND id < 2", at("t", Some(0), 4, 1)),
        // `t` qualifies its own columns. Any other name is a record field.
        ("WHERE t.id = 5 AND rec.id = 6", at("t", Some(0), 5, 5)),
        ("WHERE rec.id = 5", None),
        ("WHERE rec.n BETWEEN 1 AND 2", None),
    ] {
        let sql = format!("SELECT * FROM t {clause}");
        assert_eq!(PreparedQuery::parse(&request(&sql))?.predicate_range(&views), expected, "{sql}");
    }
    // WHERE runs before every later clause, so none of them disables pruning.
    for sql in [
        "SELECT DISTINCT status FROM t WHERE id = 1 ORDER BY status LIMIT 3",
        "SELECT upper(status), row_number() OVER (ORDER BY ts) FROM t WHERE id = 1",
        "SELECT status, count(*) FROM t WHERE id = 1 GROUP BY status HAVING count(*) > 1",
        "SELECT random() AS r FROM t WHERE id = 1 LIMIT 1",
    ] {
        let range = PreparedQuery::parse(&request(sql))?.predicate_range(&views);
        assert_eq!(range, at("t", Some(0), 1, 1), "{sql}");
    }
    for sql in [
        "SELECT * FROM t WHERE id = 1 OR id = 2",
        "SELECT * FROM t WHERE NOT id = 1",
        "SELECT * FROM t WHERE id IS NULL",
        "SELECT * FROM t WHERE id = NULL",
        "SELECT * FROM t WHERE f > 1",
        "SELECT * FROM t WHERE ts > 5",
        "SELECT * FROM t WHERE ts > TIMESTAMP WITH TIME ZONE '2024-01-01 00:00:00+02'",
        "SELECT * FROM t WHERE status = 'ok'",
        "SELECT * FROM t WHERE id + 1 = 5",
        // A second scan of the same root must never see the narrowed window.
        "SELECT * FROM t a JOIN t b ON a.id = b.id WHERE a.id = 1",
        "SELECT * FROM t WHERE id = 1 AND status IN (SELECT status FROM t)",
        "SELECT (SELECT max(id) FROM t) AS m FROM t WHERE id = 1",
        "WITH c AS (SELECT * FROM t) SELECT * FROM c WHERE id = 1",
        "SELECT * FROM (SELECT * FROM t) s WHERE id = 1",
        "SELECT * FROM t WHERE id = 1 UNION ALL SELECT * FROM t",
        "SELECT * FROM t AS y(a, b, c, d, e) WHERE a = 1",
        "SELECT * FROM t AS u WHERE t.id = 1",
        "EXPLAIN SELECT * FROM t WHERE id = 1",
    ] {
        assert_eq!(PreparedQuery::parse(&request(sql))?.predicate_range(&views), None, "{sql}");
    }
    // Extended columns resolve to their producer and its physical column.
    let range = |sql: &str| PreparedQuery::parse(&request(sql)).map(|q| q.predicate_range(&views));
    assert_eq!(range("SELECT label FROM x WHERE extra = 4")?, at("ext", Some(0), 4, 4));
    assert_eq!(range("SELECT extra FROM x WHERE id > 1 LIMIT 2")?, at("base", Some(0), 2, max));
    assert_eq!(range("SELECT extra FROM x WHERE _pos >= 2")?, at("base", None, 2, max));
    assert_eq!(tl_sql::scan_sources(&views, &named("x")), Some((vec!["base".into(), "ext".into()], true)));
    assert_eq!(tl_sql::scan_sources(&views, &named("t")), Some((vec!["t".into()], false)));
    Ok(())
}

#[test]
fn extended_tables_partition_their_sources_together() -> Result<()> {
    let views = scan_views()?;
    let split = |sql: &str| {
        PreparedQuery::parse(&request(sql))
            .map(|q| q.partition_root(&views).map(|p| (p.table.name, p.root, p.keys)))
    };
    assert_eq!(
        split("SELECT extra + 1 AS y FROM x WHERE id > 1")?,
        Some(("x".into(), "base".into(), Default::default()))
    );
    let grouped = split("SELECT extra, count(*) AS n FROM x GROUP BY extra")?;
    assert_eq!(grouped, Some(("x".into(), "base".into(), tl_core::Map::from([("ext".into(), 0)]))));
    // A one-source projected view is aligned too and splits the same way.
    assert_eq!(
        split("SELECT label FROM p WHERE id > 1")?,
        Some(("p".into(), "base".into(), Default::default()))
    );
    assert_eq!(tl_sql::scan_sources(&views, &named("p")).map(|s| s.1), Some(true));
    let picked = PreparedQuery::parse(&request("SELECT label FROM p WHERE id = 3"))?.predicate_range(&views);
    let (root, column) = ("base".into(), Some(0));
    assert_eq!(picked, Some(tl_sql::ScanRange { table: named("p"), root, column, values: 3..=3 }));
    assert_eq!(split("SELECT * FROM x JOIN t ON x.id = t.id")?, None);
    assert_eq!(split("SELECT * FROM t JOIN x ON x.id = t.id")?, None);
    Ok(())
}

#[tokio::test]
async fn only_a_narrowed_extension_may_read_fewer_rows() -> Result<()> {
    use futures::{TryStreamExt, stream};
    use tl_sql::Engine;
    let db = tl_sql::DataFusion::new(1 << 20, 1)?;
    let mut views = scan_views()?;
    // The store returned only the first of two lockstep blocks.
    let read = |scan: tl_sql::Scan<'_>| {
        let column = if scan.root == "ext" { [7i64, 8] } else { [1i64, 2] };
        let name = scan.schema[scan.projection[0]].name.clone();
        let values = std::sync::Arc::new(arrow_array::Int64Array::from(column.to_vec()));
        let batch =
            arrow_array::RecordBatch::try_from_iter([(name, values as arrow_array::ArrayRef)]).unwrap();
        stream::iter([Ok(batch)])
    };
    let sql = request("SELECT id, extra FROM x WHERE extra > 7");
    let rows = db.query(sql.clone(), &views, read).await?.try_collect::<Vec<_>>().await;
    assert!(rows.is_err(), "a full binding must still reject a short scan");
    tl_sql::allow_block_subset(&mut views, &named("x"))?;
    let rows = db.query(sql, &views, read).await?.try_collect::<Vec<_>>().await?;
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    Ok(())
}

/// `x` extends the rows of `base`, and `a` is that root as a table of its own.
/// `a` sorts first, so a search by root finds the wrong binding.
#[tokio::test]
async fn a_shared_root_resolves_to_the_queried_table() -> Result<()> {
    use futures::{TryStreamExt, stream};
    use tl_graph::{Field, TypeSpec};
    use tl_sql::Engine;
    let mut views = scan_views()?;
    let base = vec![Field::new("id", TypeSpec::Int), Field::new("label", TypeSpec::Int)];
    views[0].tables.insert("a".into(), ("base".into(), base.into()));
    let sql = request("SELECT id, extra FROM x WHERE id > 1");
    let parsed = PreparedQuery::parse(&sql)?;
    let range = parsed.predicate_range(&views).unwrap();
    assert_eq!((&range.table, range.root.as_str()), (&named("x"), "base"));
    assert_eq!(parsed.partition_root(&views).unwrap().table, named("x"));
    let sources = tl_sql::scan_sources(&views, &range.table);
    assert_eq!(sources, Some((vec!["base".into(), "ext".into()], true)));
    assert_eq!(tl_sql::scan_sources(&views, &named("a")), Some((vec!["base".into()], false)));
    let other = tl_sql::ScanTable { alias: Some("old".into()), name: "x".into() };
    assert_eq!(tl_sql::scan_sources(&views, &other), None);
    assert!(tl_sql::allow_block_subset(&mut views, &other).is_err());

    // Each source returns the one block that the range selects.
    tl_sql::allow_block_subset(&mut views, &range.table)?;
    let read = |scan: tl_sql::Scan<'_>| {
        let values = if scan.root == "ext" { [7, 8] } else { [1, 2] };
        let name = scan.schema[scan.projection[0]].name.clone();
        let column = std::sync::Arc::new(arrow_array::Int64Array::from(values.to_vec()));
        let page = arrow_array::RecordBatch::try_from_iter([(name, column as arrow_array::ArrayRef)]);
        stream::iter([Ok(page.unwrap())])
    };
    let db = tl_sql::DataFusion::new(1 << 20, 1)?;
    let rows = db.query(sql, &views, read).await?.try_collect::<Vec<_>>().await?;
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    Ok(())
}
