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
async fn view_reads_and_self_check() {
    let ctx = context();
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
