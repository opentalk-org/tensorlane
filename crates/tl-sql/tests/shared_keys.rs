//! `JOIN … USING` has one key column: that of the side which kept the row.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::util::display::array_value_to_string;
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, TypeSpec as Ty};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine};

/// Tables `people`, `orders` and `marks` with row metadata as in a store.
async fn run(statement: &str) -> Result<(Vec<String>, Vec<String>)> {
    let table = |value: &str| {
        let fields = vec![Field::new("_id", Ty::Str), Field::new("id", Ty::Int), Field::new(value, Ty::Int)];
        (value.to_owned() + "s", fields.into())
    };
    let view = CatalogView {
        store: StoreId("s".into()),
        commit: "commit".into(),
        alias: None,
        tables: Map::from([
            ("people".into(), table("age")),
            ("orders".into(), table("amount")),
            ("marks".into(), table("mark")),
        ]),
    };
    let engine = DataFusion::new(64 << 20, 2)?;
    let query = Query { statement: statement.into(), parameters: Default::default() };
    let result = engine
        .query(query, &[view], |scan| {
            let (name, ids, values) = match scan.root.as_str() {
                "ages" => ("age", [1, 2], [10, 20]),
                "amounts" => ("amount", [2, 3], [5, 7]),
                _ => ("mark", [3, 4], [8, 9]),
            };
            let rows = RecordBatch::try_from_iter([
                ("_id", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
                ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
                (name, Arc::new(Int64Array::from(values.to_vec())) as ArrayRef),
            ]);
            stream::iter([Ok(rows.unwrap().project(scan.projection).unwrap())])
        })
        .await?;
    let names = result.schema().fields().iter().map(|f| f.name().clone()).collect();
    let mut rows = Vec::new();
    for batch in result.try_collect::<Vec<_>>().await? {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|c| array_value_to_string(c, row).unwrap());
            rows.push(cells.collect::<Vec<_>>().join(" "));
        }
    }
    rows.sort();
    Ok((names, rows))
}

async fn check(statement: &str, names: &str, rows: &[&str]) {
    let (columns, actual) = run(statement).await.unwrap_or_else(|e| panic!("{statement}: {e}"));
    assert_eq!(columns.join(" "), names, "{statement}");
    assert_eq!(actual, rows, "{statement}");
}

#[tokio::test]
async fn the_key_comes_from_the_side_that_kept_the_row() {
    // Regression: `*` took the alias that sorts first, a name the left side.
    let (left, right) = (["1 10 ", "2 20 5"], ["2 20 5", "3  7"]);
    let full = ["1 10 ", "2 20 5", "3  7"];
    for (kind, rows) in
        [("LEFT", &left[..]), ("RIGHT", &right[..]), ("FULL", &full[..]), ("INNER", &["2 20 5"])]
    {
        for (p, o) in [("people", "orders"), ("a", "b"), ("z", "b")] {
            let from = format!("FROM people {p} {kind} JOIN orders {o} USING (id)");
            for select in ["*", "id, age, amount"] {
                check(&format!("SELECT {select} {from}"), "id age amount", rows).await;
            }
            check(&format!("SELECT * {from} WHERE id = 2"), "id age amount", &["2 20 5"]).await;
        }
        check(&format!("SELECT * FROM people {kind} JOIN orders USING (id)"), "id age amount", rows).await;
        check(&format!("SELECT * FROM people NATURAL {kind} JOIN orders"), "id age amount", rows).await;
    }
    let from = "FROM people p FULL JOIN orders o USING (id)";
    check(&format!("SELECT id, count(*) AS n {from} GROUP BY id HAVING id > 1"), "id n", &["2 1", "3 1"])
        .await;
    check(&format!("SELECT age {from} ORDER BY id DESC LIMIT 1"), "age", &[""]).await;
    check(&format!("SELECT -id AS id {from} ORDER BY id LIMIT 1"), "id", &["-3"]).await;
    check(&format!("SELECT * EXCLUDE (id, age) {from}"), "amount", &["", "5", "7"]).await;
    check(&format!("SELECT * REPLACE (id + 1 AS id) {from}"), "id age amount", &["2 10 ", "3 20 5", "4  7"])
        .await;
    check(&format!("SELECT p.id, o.id AS other {from}"), "id other", &[" 3", "1 ", "2 2"]).await;
}

#[tokio::test]
async fn a_shared_key_joins_and_nests() {
    let all = ["1 10  ", "2 20 5 ", "3  7 8", "4   9"];
    for from in [
        "people p FULL JOIN orders o USING (id) FULL JOIN marks m USING (id)",
        "people p FULL JOIN (orders o FULL JOIN marks m USING (id)) USING (id)",
        "(SELECT * FROM people) FULL JOIN (SELECT * FROM orders o FULL JOIN marks m USING (id)) x USING (id)",
    ] {
        check(&format!("SELECT * FROM {from}"), "id age amount mark", &all).await;
        check(
            &format!("WITH people AS (SELECT * FROM people) SELECT id FROM {from}"),
            "id",
            &["1", "2", "3", "4"],
        )
        .await;
    }
    // The right key joins on, although the first table has none.
    let right = "people p RIGHT JOIN orders o USING (id) JOIN marks m USING (id)";
    check(&format!("SELECT * FROM {right}"), "id age amount mark", &["3  7 8"]).await;
    // A condition sees the key of its own join, not of a later one.
    let on = "people p JOIN (SELECT id + 1 AS next, amount FROM orders) o ON id + 1 = next FULL JOIN marks m USING (id)";
    check(&format!("SELECT * FROM {on}"), "id age next amount mark", &["2 20 3 5 ", "3    8", "4    9"])
        .await;
    // An inner query reads the key of the outer one, unless it has its own.
    let from = "FROM people p FULL JOIN orders o USING (id)";
    check(
        &format!("SELECT id {from} WHERE EXISTS (SELECT 1 FROM marks m WHERE m.id = p.id + 1)"),
        "id",
        &["2"],
    )
    .await;
    check(&format!("SELECT id {from} WHERE id IN (SELECT id FROM marks)"), "id", &["3"]).await;
    check(
        &format!("SELECT * FROM (SELECT id, count(*) {from} GROUP BY id) c JOIN marks USING (id)"),
        "id count(*) mark",
        &["3 1 8"],
    )
    .await;
}
