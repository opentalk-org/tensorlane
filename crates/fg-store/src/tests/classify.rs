use super::*;
use arrow_schema::{DataType, Field, Schema};
use lance::deps::datafusion::datasource::MemTable;
use std::sync::Arc;

fn context() -> SessionContext {
    let ctx = SessionContext::new();
    let fields = ["_id", "_parent", "x", "g"].map(|n| Field::new(n, DataType::Utf8, true));
    let schema = Arc::new(Schema::new(fields.to_vec()));
    for name in ["t", "u", "fixed"] {
        let table = MemTable::try_new(schema.clone(), vec![vec![]]).unwrap();
        ctx.register_table(name, Arc::new(table)).unwrap();
    }
    ctx
}

#[tokio::test]
async fn classifier_table() {
    let ctx = context();
    let row = |d: &[&str], l: &[&str]| ViewClass::RowLocal {
        driving: d.iter().map(|s| s.to_string()).collect(),
        lookups: l.iter().map(|s| s.to_string()).collect(),
    };
    let set = |g: &[&str]| ViewClass::SetBased { groups: g.iter().map(|s| s.to_string()).collect() };
    let cases = [
        ("SELECT _id, upper(x) AS y FROM t WHERE x <> 'a'", row(&["t"], &[])),
        ("SELECT * FROM (SELECT _id, x FROM t) s WHERE s.x IS NOT NULL", row(&["t"], &[])),
        ("SELECT _id, x FROM t UNION ALL SELECT _id, x FROM u", row(&["t", "u"], &[])),
        ("SELECT c._id, p.x FROM u c JOIN t p ON c._parent = p._id", row(&["u"], &["t"])),
        ("SELECT t._id, f.g FROM t LEFT JOIN fixed f ON t.x = f.x", row(&["t"], &["fixed"])),
        ("SELECT _id, x FROM t ORDER BY x", row(&["t"], &[])),
        ("SELECT g, count(*) AS n FROM t GROUP BY g", set(&["g"])),
        ("SELECT DISTINCT g FROM t", set(&["g"])),
        ("SELECT _id, row_number() OVER (PARTITION BY g ORDER BY x) FROM t", set(&["g"])),
        ("SELECT _id FROM t ORDER BY x LIMIT 3", set(&[])),
        ("SELECT _id, x FROM t UNION SELECT _id, x FROM u", set(&["_id", "x"])),
        ("SELECT t._id FROM t FULL JOIN u ON t.x = u.x", set(&[])),
        ("SELECT _id FROM t WHERE x IN (SELECT x FROM u)", set(&[])),
        ("SELECT 1 AS one", ViewClass::Refused("a view reads no table".into())),
    ];
    for (sql, want) in cases {
        let plan = ctx.state().create_logical_plan(sql).await.unwrap();
        assert_eq!(classify(&plan), want, "{sql}");
    }
    let none = crate::sqltext::Params::None;
    let reads =
        view_reads("SELECT * FROM t JOIN fg.jobs j ON true UNION ALL SELECT * FROM fg.errors", &none, &ctx);
    assert_eq!(
        reads.unwrap(),
        ["fg.errors".to_owned(), "t".to_owned()].into(),
        "catalog tables are not inputs"
    );
    assert!(view_reads("SELEC nope", &none, &ctx).is_err());
    // A pinned read is its own input, `t@v`, with the version bound from the view's parameters.
    let at = crate::sqltext::Params::from_json("[3]").unwrap();
    let reads = view_reads("SELECT x FROM t FOR VERSION AS OF $1 JOIN u ON true", &at, &ctx).unwrap();
    assert_eq!(reads, ["t@3".to_owned(), "u".to_owned()].into());
    assert!(reads_itself("Sv", r#"SELECT _id FROM "Sv" FOR VERSION AS OF 2"#, "").unwrap());
    assert!(!reads_itself("Sv", "SELECT _id FROM sv", "").unwrap(), "names match as written");
}

#[tokio::test]
async fn a_view_over_one_not_yet_stored_plans_after_it() {
    let ctx = context();
    let over = ("v1", "SELECT g AS _id, count(*) AS n FROM v0 GROUP BY g", "null", false);
    let views = vec![
        over,
        ("v0", "SELECT _id, g FROM t", "null", false),
        ("bad", "SELECT nope FROM t", "null", false),
    ];
    let failed = stand_in(&ctx, None, views, None).await.unwrap();
    assert_eq!(failed.iter().map(|f| f.0).collect::<Vec<_>>(), ["bad"], "only the view with a missing field");
    let v1 = ctx.table_provider("v1").await.unwrap().schema();
    let names: Vec<&str> = v1.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["_id", "n", "_pos"]);
}
