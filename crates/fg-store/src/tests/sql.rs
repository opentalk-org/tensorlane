use super::*;
use serde_json::json;

#[tokio::test]
async fn rewrite_versions_and_params() {
    let named = json!({"n": 3, "who": "o'k", "on": true});
    let named = Params::Named(named.as_object().unwrap().clone());
    let positional = Params::Positional(vec![json!(1.5), json!(null)]);
    let none = &Params::None;
    let cases = [
        ("SELECT * FROM t FOR VERSION AS OF 3", none, r#"SELECT * FROM "t@3""#),
        ("select x from t for version as of 'job-7'", none, r#"select x from "t@job-7""#),
        ("SELECT * FROM t FOR VERSION AS OF 'call-9' , u", none, r#"SELECT * FROM "t@call-9" , u"#),
        ("SELECT * FROM t FOR VERSION AS OF 'best'", none, r#"SELECT * FROM "t@best""#),
        ("SELECT n = :n AND who = :who AND :on", &named, "SELECT n = 3 AND who = 'o''k' AND TRUE"),
        ("SELECT $1, $2", &positional, "SELECT 1.5, NULL"),
        ("SELECT ?, ?", &positional, "SELECT 1.5, NULL"),
        ("SELECT x::int, 'a''b'", none, "SELECT x::int, 'a''b'"),
    ];
    for (sql, params, want) in cases {
        assert_eq!(rewrite(sql, params).unwrap(), want, "{sql}");
    }
    assert!(rewrite("SELECT :missing", &named).is_err());
    assert!(rewrite("SELECT * FROM t FOR VERSION AS OF x", none).is_err());
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    catalog.create_table("t").await.unwrap();
    let writes = ["CREATE TABLE z AS SELECT 1", "INSERT INTO t VALUES (1, 2)", "DELETE FROM t", "SET x = 1"];
    for q in writes.into_iter().chain(["EXPLAIN DELETE FROM t"]) {
        let err = query(&store, &catalog, q).await.unwrap_err().to_string();
        assert!(err.contains("SQL is read-only"), "non-queries are rejected: {q}: {err}");
    }
    assert!(!query(&store, &catalog, "EXPLAIN ANALYZE SELECT * FROM t").await.unwrap().is_empty());
    let cases = [
        ("SELECT * FROM t", "_id"),
        ("SELECT _job, * FROM t", "_job,_id"),
        ("EXPLAIN SELECT * FROM t", "plan_type,plan"),
        ("SHOW TABLES", "table_catalog,table_schema,table_name,table_type"),
        ("DESCRIBE t", "column_name,data_type,is_nullable"),
        ("SELECT * FROM information_schema.tables", "table_catalog,table_schema,table_name,table_type"),
        ("SELECT *, _pos FROM t AS a ORDER BY _pos", "_id,_pos"),
        ("SELECT a.* FROM t a JOIN fg.tables USING (_id)", "_id"),
        ("WITH t AS (SELECT _pos FROM t) SELECT * FROM t", "_pos"),
        (
            "SELECT * FROM (SELECT * FROM fg.versions) EXCEPT SELECT * FROM fg.versions",
            "table_name,version,job,committed,rows,_id",
        ),
    ];
    for (q, want) in cases {
        let df = plan(&store, &catalog, &Default::default(), q, none).await.unwrap();
        let fields: Vec<&str> = df.schema().fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields.join(","), want, "{q}");
    }
}
