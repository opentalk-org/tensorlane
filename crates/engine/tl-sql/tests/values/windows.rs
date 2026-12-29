//! Windows that build on a named one.
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, InputSchema, View, validate_view};

fn fields() -> Schema {
    ["id", "shop", "x"].map(|name| Field::new(name, TypeSpec::Int)).to_vec()
}

async fn totals(query: &str) -> Result<Vec<i64>> {
    validate_view(query, &Map::from([("$in0".into(), fields())]))?;
    let spec = SqlSpec {
        query: query.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["id".into(), "shop".into(), "x".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let column = |values: [i64; 4]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let input = RecordBatch::try_from_iter([
        ("id", column([1, 2, 3, 4])),
        ("shop", column([1, 1, 2, 2])),
        ("x", column([5, 1, 4, 2])),
    ])
    .unwrap();
    let schema = InputSchema::stored(fields(), 1, &Map::new())?;
    let sql = DataFusion::new(32 << 20, 1)?;
    let batches: Vec<RecordBatch> =
        sql.view(&spec, vec![(schema, stream::iter([Ok(input)]))])?.try_collect().await?;
    let total =
        |b: &RecordBatch| b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
    Ok(batches.iter().flat_map(total).collect())
}

#[tokio::test]
async fn a_window_keeps_the_clauses_of_the_one_it_builds_on() -> Result<()> {
    // Regression: `OVER (shops ORDER BY id)` added up all shops.
    let shops = "shops AS (PARTITION BY shop)";
    for (over, windows, expected) in [
        ("(shops ORDER BY id)", shops.to_owned(), [5, 6, 4, 6]),
        ("(shops)", shops.to_owned(), [6, 6, 6, 6]),
        ("shops", shops.to_owned(), [6, 6, 6, 6]),
        ("Rows", format!("{shops}, rows AS (shops ORDER BY id)"), [5, 6, 4, 6]),
        ("(ordered)", "ordered AS (PARTITION BY shop ORDER BY id DESC)".into(), [6, 1, 6, 2]),
        ("(ordered ROWS UNBOUNDED PRECEDING)", "ordered AS (ORDER BY id)".into(), [5, 6, 10, 12]),
    ] {
        let query = format!(r#"SELECT sum(x) OVER {over} AS total FROM "$in0" WINDOW {windows} ORDER BY id"#);
        assert_eq!(totals(&query).await?, expected, "{query}");
    }
    // Every query has names of its own, and an ORDER BY can use them.
    let nested = r#"SELECT total FROM (SELECT id, sum(x) OVER (w ORDER BY id) AS total FROM "$in0" WINDOW w AS (PARTITION BY shop))
        WINDOW w AS (ORDER BY id) ORDER BY row_number() OVER (w) DESC"#;
    assert_eq!(totals(nested).await?, [6, 4, 6, 5]);
    Ok(())
}

#[test]
fn a_window_cannot_change_the_one_it_builds_on() {
    let error = |over: &str| {
        let query = format!(
            r#"SELECT sum(x) OVER {over} AS total FROM "$in0" WINDOW w AS (PARTITION BY shop ORDER BY id ROWS 1 PRECEDING), v AS (ORDER BY id)"#
        );
        validate_view(&query, &Map::from([("$in0".into(), fields())])).unwrap_err().to_string()
    };
    assert!(error("(w)").contains("has a frame"));
    assert!(error("(v ORDER BY x)").contains("already has an ORDER BY"));
    assert!(error("(v PARTITION BY x)").contains("PARTITION BY belongs"));
    assert!(error("(missing)").contains("not defined"));
}
