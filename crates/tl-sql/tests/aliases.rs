//! Regression: positional table aliases and stars once bound row metadata
//! ahead of user fields and returned IDs 10, 11, 12 instead of payload values.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, TypeSpec as Ty};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine};

// Row metadata precedes the user fields, as in a stored table binding.
fn fields() -> Vec<Field> {
    vec![
        Field::new("_pos", Ty::Int),
        Field::new("_id", Ty::Str),
        Field::new("id", Ty::Int),
        Field::new("k", Ty::Int),
        Field::new("x", Ty::Int),
    ]
}

fn rows() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("_pos", Arc::new(Int64Array::from(vec![0, 1, 2])) as ArrayRef),
        ("_id", Arc::new(StringArray::from(vec!["r0", "r1", "r2"])) as ArrayRef),
        ("id", Arc::new(Int64Array::from(vec![10, 11, 12])) as ArrayRef),
        ("k", Arc::new(Int64Array::from(vec![2, 2, 8])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![111, 222, 333])) as ArrayRef),
    ])
    .unwrap()
}

async fn run(statement: &str) -> Result<RecordBatch> {
    let view = CatalogView {
        store: StoreId("s".into()),
        commit: "commit".into(),
        alias: None,
        tables: Map::from([("items".into(), ("root".into(), fields().into()))]),
    };
    let engine = DataFusion::new(64 << 20, 2)?;
    let query = Query { statement: statement.into(), parameters: Default::default() };
    let result = engine
        .query(query, &[view], |scan| stream::iter([Ok(rows().project(scan.projection).unwrap())]))
        .await?;
    let schema = result.schema().clone();
    Ok(concat_batches(&schema, &result.try_collect::<Vec<_>>().await?).unwrap())
}

fn column(batch: &RecordBatch, name: &str) -> Vec<i64> {
    let array = batch.column_by_name(name).unwrap();
    array.as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
}

#[tokio::test]
async fn positional_aliases_name_user_fields_not_row_metadata() -> Result<()> {
    let copied = run("SELECT d.x AS copied FROM items AS d(rid, grp, amount) ORDER BY d._pos").await;
    assert!(copied.is_err(), "the original name must not survive a positional rename");
    let copied =
        run("SELECT d.amount AS copied, d.rid FROM items AS d(rid, grp, amount) ORDER BY d._pos").await?;
    assert_eq!(column(&copied, "copied"), [111, 222, 333]);
    assert_eq!(column(&copied, "rid"), [10, 11, 12]);
    for star in ["*", "d.*"] {
        let all = run(&format!("SELECT {star} FROM items AS d(rid, grp, amount) ORDER BY rid")).await?;
        let names: Vec<_> = all.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["rid", "grp", "amount"], "{star} exposed metadata or lost the alias");
        assert_eq!(column(&all, "amount"), [111, 222, 333]);
    }
    // A wildcard after an explicit reference keeps schema order.
    let mixed = run("SELECT d.x AS first_value, d.* FROM items d ORDER BY d.id").await?;
    let names: Vec<_> = mixed.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["first_value", "id", "k", "x"]);
    assert_eq!(column(&mixed, "first_value"), column(&mixed, "x"));
    assert!(run("SELECT * FROM items AS d(a, b)").await.is_err(), "wrong visible alias width");
    Ok(())
}
