//! A star never shows row metadata, whatever stands between it and the table.
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, TypeSpec as Ty};
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema};

const TABLE: &str = "a.tlane:t";

/// Branch `main` holds `k, v` and branch `exp` the same table with `w` too.
/// Only `exp` has writer labels.
fn fields(branch: &str) -> InputSchema {
    let mut fields = vec![Field::new("_id", Ty::Str), Field::new("k", Ty::Int), Field::new("v", Ty::Int)];
    if branch == "exp" {
        fields.push(Field::new("w", Ty::Int));
        fields.push(Field::new("_source", Ty::Str));
    }
    fields.into()
}

/// The column names and the first row, whose metadata reads as -1.
async fn run(statement: &str) -> Result<(String, Vec<i64>)> {
    let views = ["main", "exp"].map(|branch| CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: branch.into(),
        alias: Some(branch.into()),
        tables: Map::from([(TABLE.into(), (branch.into(), fields(branch)))]),
    });
    let read = |scan: tl_sql::Scan<'_>| {
        let base = if scan.root == "main" { 10 } else { 20 };
        let columns = scan.projection.iter().map(|&i| {
            let name = scan.schema[i].name.as_str();
            let column: ArrayRef = match name {
                "k" => Arc::new(Int64Array::from(vec![1])),
                "v" => Arc::new(Int64Array::from(vec![base + 2])),
                "w" => Arc::new(Int64Array::from(vec![base + 3])),
                _ => Arc::new(StringArray::from(vec![scan.root.as_str()])),
            };
            (name.to_owned(), column)
        });
        stream::iter([Ok(RecordBatch::try_from_iter(columns).unwrap())])
    };
    let statement = statement.replace("main.t", r#""main"."a.tlane:t""#);
    let statement = statement.replace("exp.t", r#""exp"."a.tlane:t""#);
    let request = Query { statement, parameters: Default::default() };
    let rows = DataFusion::new(64 << 20, 1)?.query(request, &views, read).await?;
    let names: Vec<_> = rows.schema().fields().iter().map(|f| f.name().clone()).collect();
    let pages: Vec<RecordBatch> = rows.try_collect().await?;
    let row = pages[0]
        .columns()
        .iter()
        .map(|column| column.as_primitive_opt::<Int64Type>().map_or(-1, |column| column.value(0)));
    Ok((names.join(" "), row.collect()))
}

async fn check(statement: &str, names: &str, row: &[i64]) {
    let (columns, values) = run(statement).await.unwrap_or_else(|e| panic!("{statement}: {e}"));
    assert_eq!((columns.as_str(), values.as_slice()), (names, row), "{statement}");
}

#[tokio::test]
async fn an_aliased_join_hides_its_metadata() {
    let join = "(main.t AS a JOIN exp.t AS b ON a.k = b.k)";
    for star in ["*", "j.*"] {
        check(&format!("SELECT {star} FROM {join} AS j"), "k v k:1 v:1 w", &[1, 12, 1, 22, 23]).await;
        let renamed = format!("SELECT {star} FROM {join} AS j(ak, av, bk, bv, bw)");
        check(&renamed, "ak av bk bv bw", &[1, 12, 1, 22, 23]).await;
        let nested = format!("SELECT {star} FROM ({join} AS i JOIN main.t AS c ON i.k = c.k) AS j");
        check(&nested, "k v k:1 v:1 w k:2 v:2", &[1, 12, 1, 22, 23, 1, 12]).await;
    }
    check(&format!("SELECT j._id FROM {join} AS j"), "_id", &[-1]).await;
    // The labels of a side that a semi join drops are not there to exclude.
    for (kind, names, row) in [("LEFT SEMI", "k v", &[1, 12][..]), ("RIGHT SEMI", "k v w", &[1, 22, 23])] {
        let from = format!("main.t AS a {kind} JOIN exp.t AS b ON a.k = b.k");
        check(&format!("SELECT * FROM {from}"), names, row).await;
        check(&format!("SELECT j.* FROM ({from}) AS j"), names, row).await;
    }
}

#[tokio::test]
async fn a_qualified_star_belongs_to_its_own_branch() {
    let from = "FROM main.t JOIN exp.t ON main.t.k = exp.t.k";
    check(&format!("SELECT main.t.* {from}"), "k v", &[1, 12]).await;
    check(&format!("SELECT exp.t.* {from}"), "k v w", &[1, 22, 23]).await;
}

#[tokio::test]
async fn an_excluded_name_counts_once_however_it_is_quoted() {
    for names in ["_id", r#""_id""#, r#"_id, "v""#] {
        let (rest, row) = if names.contains('v') { ("k", &[1][..]) } else { ("k v", &[1, 12][..]) };
        for word in ["EXCLUDE", "EXCEPT"] {
            check(&format!("SELECT * {word} ({names}) FROM main.t"), rest, row).await;
            check(&format!("SELECT m.* {word} ({names}) FROM main.t AS m"), rest, row).await;
        }
    }
}
