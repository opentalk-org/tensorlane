use arrow_array::{Int64Array, RecordBatch, cast::AsArray};
use datafusion::arrow::{compute::concat_batches, datatypes::DataType};
use futures::{TryStreamExt, stream};
use tl_api::{Query, Scalar};
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, Engine, Logical, View, validate_view};

fn request(sql: &str) -> Query {
    Query { statement: sql.into(), parameters: Default::default() }
}

fn no_scan(_: tl_work::Scan<'_>) -> stream::Empty<Result<RecordBatch>> {
    panic!("constant row constructors should never request a scan")
}

#[tokio::test]
async fn values_in_a_cte_preserve_nulls_order_and_multiplicity() -> Result<()> {
    let sql = "WITH t(k) AS (VALUES (7),(-3),(NULL),(7)) SELECT k FROM t ORDER BY k NULLS LAST";
    let fields = vec![Field::new("k", TypeSpec::Nullable(Box::new(TypeSpec::Int)))];
    assert_eq!(validate_view(sql, &Map::new())?, fields);
    let engine = DataFusion::new(1 << 20, 1)?;
    assert_eq!(engine.describe(&request(sql), &Map::new())?, fields);
    let spec = SqlSpec {
        query: sql.to_owned(),
        columns: vec![],
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let inputs = Vec::<(Schema, stream::Empty<Result<RecordBatch>>)>::new();
    let pipeline = engine.view(&spec, inputs)?;
    let interactive = engine.query(request(sql), &[], no_scan).await?;
    for rows in [pipeline, interactive] {
        let schema = rows.schema().clone();
        let output = concat_batches(&schema, &rows.try_collect::<Vec<_>>().await?).unwrap();
        let expected = Int64Array::from(vec![Some(-3), Some(7), Some(7), None]);
        assert_eq!(output.column(0).as_ref(), &expected);
    }
    Ok(())
}

#[tokio::test]
async fn nested_row_expressions_use_bound_literals_and_default_field_names() -> Result<()> {
    let sql = "SELECT column2 FROM (VALUES (1, $2 + 1), (2, $1)) t ORDER BY column1";
    let engine = DataFusion::new(1 << 20, 1)?;
    assert!(engine.describe(&request(sql), &Map::new()).is_err());
    let mut bound = request(sql);
    bound.parameters.positional = vec![Scalar::Int(14), Scalar::Int(-4)];
    let rows = engine.query(bound, &[], no_scan).await?;
    let schema = rows.schema().clone();
    let output = concat_batches(&schema, &rows.try_collect::<Vec<_>>().await?).unwrap();
    assert_eq!(output.column(0).as_ref(), &Int64Array::from(vec![-3, 14]));
    let explain = request("EXPLAIN SELECT column1 FROM (VALUES (7)) t");
    let mut rows = engine.query(explain, &[], no_scan).await?;
    assert!(rows.try_next().await?.is_some());
    Ok(())
}

#[test]
fn top_level_values_are_not_selects() -> Result<()> {
    let engine = DataFusion::new(1 << 20, 1)?;
    for sql in [
        "VALUES (7)",
        "(VALUES (7))",
        "EXPLAIN VALUES (7)",
        "WITH t AS (SELECT 1) VALUES (7)",
        "VALUES (7) UNION ALL SELECT 1",
    ] {
        assert!(engine.describe(&request(sql), &Map::new()).is_err(), "{sql}");
        assert!(validate_view(sql, &Map::new()).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn inner_values_keep_select_and_pipeline_restrictions() -> Result<()> {
    let engine = DataFusion::new(1 << 20, 1)?;
    for sql in [
        "SELECT * FROM (VALUES (7), (1, 2)) t",
        "SELECT * FROM (VALUES (unknown_fn(7))) t",
        "SELECT * FROM (VALUES ((SELECT secret FROM hidden))) t",
        "SELECT * FROM (VALUES ((SELECT 1 INTO hidden))) t",
        "SELECT * FROM (VALUES (7)) t; DROP TABLE hidden",
        "WITH RECURSIVE t AS (VALUES (7)) SELECT * FROM t",
        "SELECT * FROM LATERAL (VALUES (7)) t",
    ] {
        assert!(engine.describe(&request(sql), &Map::new()).is_err(), "{sql}");
        assert!(validate_view(sql, &Map::new()).is_err(), "{sql}");
    }
    for sql in [
        "SELECT * FROM (VALUES (UNNEST([7]))) t",
        "SELECT * FROM (VALUES (7) UNION ALL SELECT 1) t",
        "WITH t AS (SELECT 1 UNION VALUES (7)) SELECT * FROM t",
    ] {
        assert!(validate_view(sql, &Map::new()).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn nested_values_cannot_hide_a_quoted_or_outer_unnest() -> Result<()> {
    let engine = DataFusion::new(1 << 20, 1)?;
    for name in ["unnest_outer", r#""unnest""#] {
        let query = format!("WITH d(a) AS (VALUES (1)) SELECT {name}([a, a]) AS n FROM d");
        engine.describe(&request(&query), &Map::new())?;
        let err = validate_view(&query, &Map::new()).expect_err(&query);
        assert!(err.to_string().contains("UNNEST"), "{err}");
    }
    Ok(())
}

#[tokio::test]
async fn groups_keep_infinities_and_find_nan_in_any_row() -> Result<()> {
    // Regression: a group of infinities got the largest finite number, and a
    // NaN made it forget the rows before.
    let rows = "(1, '-inf'), (2, 'inf'), (3, 'nan'), (3, '1.5'), (4, '1.5'), (4, 'nan'), (5, '2'), (5, '-3'), (6, NULL)";
    let floats = format!("(SELECT column1 AS k, CAST(column2 AS TYPE) AS x FROM (VALUES {rows}))");
    let shown = "CAST(min(x) AS TEXT) || ' ' || CAST(max(x) AS TEXT)";
    let engine = DataFusion::new(1 << 20, 1)?;
    for kind in ["DOUBLE", "REAL"] {
        let from = floats.replace("TYPE", kind);
        let sql = format!("SELECT coalesce({shown}, 'none') AS s FROM {from} GROUP BY k ORDER BY k");
        let output: Vec<_> = engine.query(request(&sql), &[], no_scan).await?.try_collect().await?;
        let output: Vec<String> = output
            .iter()
            .flat_map(|batch| {
                let texts = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
                texts.as_string::<i32>().iter().map(|text| text.unwrap().to_owned()).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(output, ["-inf -inf", "inf inf", "1.5 NaN", "1.5 NaN", "-3.0 2.0", "none"], "{kind}");
    }
    Ok(())
}
