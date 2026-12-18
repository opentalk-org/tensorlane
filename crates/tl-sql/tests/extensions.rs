//! Exercise the real optimized DataFusion projection over aligned Arrow inputs.
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use futures::{TryStreamExt, stream};
use std::sync::{Arc, Mutex};
use tl_api::Query;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, TypeSpec};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema};

fn fields(names: &[&str]) -> Schema {
    names.iter().map(|name| Field::new(*name, TypeSpec::Int)).collect()
}

fn extension() -> Result<CatalogView> {
    let source = vec![("base".into(), fields(&["value", "label"])), ("child".into(), fields(&["value"]))];
    let columns = vec![Some((0, 0)), Some((0, 1)), Some((1, 0)), Some((1, 0)), None];
    let input = InputSchema::from(fields(&["value", "label", "score", "copy", "gone"]))
        .with_extensions(3, source, columns)?;
    Ok(CatalogView {
        store: StoreId("local".into()),
        alias: None,
        commit: "current".into(),
        tables: Map::from([("items".into(), ("base".into(), input))]),
    })
}

fn select(expression: &str) -> Query {
    Query { statement: format!("SELECT {expression} FROM items"), parameters: Default::default() }
}

fn batch(values: &[i64]) -> RecordBatch {
    RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(values.to_vec())) as ArrayRef)]).unwrap()
}

#[tokio::test]
async fn physical_projections_are_lazy_and_coalesced_by_producer() -> Result<()> {
    let db = DataFusion::new(1 << 20, 1)?;
    for (expression, roots) in [
        ("score, copy", vec!["child"]),
        ("value", vec!["base"]),
        ("score, value", vec!["base", "child"]),
        ("value, gone", vec![]),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let observed = calls.clone();
        let mut output = db
            .query(select(expression), &[extension()?], move |scan| {
                assert_eq!(scan.projection, [0]);
                observed.lock().unwrap().push(scan.root.to_owned());
                let data = match scan.root.as_str() {
                    "child" => [batch(&[6, 9]), batch(&[40])],
                    "base" => [batch(&[1, 2]), batch(&[3])],
                    _ => panic!("unexpected physical source"),
                };
                stream::iter(data.into_iter().map(Ok))
            })
            .await?;
        assert!(calls.lock().unwrap().is_empty());
        if roots.is_empty() {
            assert!(matches!(output.try_next().await, Err(Error::VersionGone(_))));
        } else {
            let batches = output.try_collect::<Vec<_>>().await?;
            let actual = datafusion::arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            for (i, column) in expression.split(", ").enumerate() {
                let values = if column == "value" { [1, 2, 3] } else { [6, 9, 40] };
                assert_eq!(actual.column(i), batch(&values).column(0));
            }
        }
        let mut got = calls.lock().unwrap();
        got.sort();
        assert_eq!(*got, roots);
    }
    Ok(())
}

#[tokio::test]
async fn mixed_scans_reject_divergent_boundaries_and_incomplete_coverage() -> Result<()> {
    let db = DataFusion::new(1 << 20, 1)?;
    for case in ["short", "boundary", "both-short", "extra", "name", "width"] {
        let output = db
            .query(select("value, score"), &[extension()?], move |scan| {
                let mut rows = vec![batch(&[1, 2]), batch(&[3])];
                if scan.root == "child" || case == "both-short" {
                    match case {
                        "short" | "both-short" => {
                            rows.pop();
                        }
                        "boundary" => rows = vec![batch(&[1]), batch(&[2, 3])],
                        "extra" => rows.push(batch(&[4])),
                        "name" => {
                            rows[0] =
                                RecordBatch::try_from_iter([("wrong", rows[0].column(0).clone())]).unwrap()
                        }
                        "width" => rows[0] = rows[0].project(&[0, 0]).unwrap(),
                        _ => unreachable!(),
                    }
                }
                stream::iter(rows.into_iter().map(Ok))
            })
            .await?;
        let result = output.try_collect::<Vec<_>>().await;
        assert!(matches!(result, Err(Error::PlanStale)), "{case}: {result:?}");
    }
    Ok(())
}
