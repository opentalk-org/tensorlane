// RQ0095.1. Literal expected rows and schemas, independent of the SQL evaluator.
// Use Arrow maps on the interactive surface and project logical values in pipeline views.
use datafusion::arrow::{
    array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, ListArray, MapArray, RecordBatch},
    compute::concat_batches,
    util::display::array_value_to_string,
};
use futures::{TryStreamExt, stream};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tl_api::Query;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec as Ty};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine, Logical, View, validate_view};

fn request(text: &str) -> Query {
    Query { statement: text.into(), parameters: Default::default() }
}

fn fields() -> Schema {
    vec![Field::new("x", Ty::Int), Field::new("spare", Ty::Int)]
}

fn source() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(vec![7, -3, 0, 7])) as ArrayRef),
        ("spare", Arc::new(Int64Array::from(vec![21, 22, 23, 24])) as ArrayRef),
    ])
    .unwrap()
}

fn catalog() -> CatalogView {
    CatalogView {
        store: StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([("feed".into(), ("r".into(), fields().into()))]),
    }
}

fn view(statement: &str) -> SqlSpec {
    SqlSpec {
        query: statement.replace("feed", r#""$in0""#),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["x".into(), "spare".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

const PICKS: &str = "SELECT
    map_concat(map(['a'], [x]), map(['a'], [x + 1]))['a'] AS hit,
    map_concat(map(['a'], [x]), map(['b'], [9]))['c'] AS missing,
    map_concat(map([2], [true]), map([2], [x > 0]))[2] AS flag,
    map_concat(map(['é'], [CAST(4 AS DOUBLE)]), map(['é'], [x * 0.5E0]))['é'] AS half,
    map_concat(map(['win'], ['first']), map(['win'], ['last']))['win'] AS word
    FROM feed";

fn projected() -> Schema {
    [("hit", Ty::Int), ("missing", Ty::Int), ("flag", Ty::Bool), ("half", Ty::Float), ("word", Ty::Str)]
        .into_iter()
        .map(|(name, ty)| Field::new(name, Ty::Nullable(Box::new(ty))))
        .collect()
}

fn values(batch: &RecordBatch) {
    assert_eq!((batch.num_columns(), batch.num_rows()), (5, 4));
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![8, -2, 1, 8]));
    assert_eq!(batch.column(1).null_count(), 4);
    assert_eq!(batch.column(2).as_ref(), &BooleanArray::from(vec![true, false, false, true]));
    assert_eq!(batch.column(3).as_ref(), &Float64Array::from(vec![3.5, -1.5, 0.0, 3.5]));
    for i in 0..4 {
        assert_eq!(array_value_to_string(batch.column(4), i).unwrap(), "last");
    }
}

#[test]
fn map_lookup_schema_is_known_without_input_data() -> Result<()> {
    let pipeline = view(PICKS);
    let inputs = Map::from([("$in0".into(), fields())]);
    assert_eq!(validate_view(&pipeline.query, &inputs)?, projected());
    let engine = DataFusion::new(1 << 20, 1)?;
    let names = Map::from([("feed".into(), fields())]);
    assert_eq!(engine.describe(&request(PICKS), &names)?, projected());
    let map = "SELECT map_concat(map([1], [x]), map([2], [x])) AS m FROM feed";
    let err = validate_view(&view(map).query, &inputs).unwrap_err();
    assert!(err.to_string().contains("unsupported SQL result type Map"), "{err}");
    Ok(())
}

#[tokio::test]
async fn maps_project_exact_values_across_empty_batches_and_slices() -> Result<()> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let plan = view(PICKS);
    let mut empty = engine.view(&plan, vec![(fields(), stream::empty())])?;
    assert_eq!(empty.schema().fields().len(), projected().len());
    assert!(empty.try_next().await?.is_none());
    let input = source();
    let parts = [(0, 1), (1, 0), (1, 2), (3, 1)].map(|(i, n)| Ok(input.slice(i, n)));
    let out = engine.view(&plan, vec![(fields(), stream::iter(parts))])?;
    let schema = out.schema().clone();
    assert_eq!(schema, *empty.schema());
    let batches = out.try_collect::<Vec<_>>().await?;
    values(&concat_batches(&schema, &batches).unwrap());
    let interactive = engine
        .query(request(PICKS), &[catalog()], |scan| {
            assert_eq!(scan.root, "r");
            assert_eq!(scan.projection, [0]);
            stream::iter([Ok(source().project(scan.projection).unwrap())])
        })
        .await?;
    let schema = interactive.schema().clone();
    values(&concat_batches(&schema, &interactive.try_collect::<Vec<_>>().await?).unwrap());
    Ok(())
}

#[tokio::test]
async fn first_key_order_and_last_value_include_null_winners() -> Result<()> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let stmt = "SELECT map_concat(
        map(['z','a','Z'], [x, 11, 12]),
        map(['b','z'], [21, 22]),
        map(['a','z','é'], [CAST(NULL AS BIGINT), 33, 34]),
        map(['b',''], [41, 42])
    ) AS merged FROM feed";
    let out = engine
        .query(request(stmt), &[catalog()], |scan| {
            assert_eq!(scan.projection, [0]);
            stream::iter([Ok(source().project(scan.projection).unwrap())])
        })
        .await?;
    let batches = out.try_collect::<Vec<_>>().await?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    for batch in batches {
        let map = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(map.null_count(), 0);
        for i in 0..map.len() {
            let entries = map.value(i);
            let keys = entries.column(0);
            let actual: Vec<_> = (0..keys.len()).map(|j| array_value_to_string(keys, j).unwrap()).collect();
            assert_eq!(actual, ["z", "a", "Z", "b", "é", ""]);
            let expected = Int64Array::from(vec![Some(33), None, Some(12), Some(41), Some(34), Some(42)]);
            assert_eq!(entries.column(1).as_ref(), &expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn null_map_is_distinct_from_a_map_with_a_null_value() -> Result<()> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let stmt = "SELECT map_concat(m, map(['b'], [8])) AS first_null,
        map_concat(map(['b'], [8]), m) AS last_null,
        map_concat(map(['b'], [8]), m, map(['a'], [7])) AS middle_null,
        map_concat(m) AS unchanged
        FROM (SELECT CASE WHEN x = 0 THEN NULL ELSE map(['a'], [x]) END AS m FROM feed) f";
    let out = engine
        .query(request(stmt), &[catalog()], |scan| {
            assert_eq!(scan.projection, [0]);
            stream::iter([Ok(source().project(scan.projection).unwrap())])
        })
        .await?;
    let schema = out.schema().clone();
    let rows = concat_batches(&schema, &out.try_collect::<Vec<_>>().await?).unwrap();
    assert_eq!((rows.num_rows(), rows.num_columns()), (4, 4));
    for (column, field) in rows.columns().iter().enumerate() {
        let maps = field.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(maps.null_count(), 1);
        assert!(maps.is_null(2));
        for (i, x) in [(0, 7), (1, -3), (3, 7)] {
            let expected = match column {
                0 => vec![x, 8],
                1 => vec![8, x],
                2 => vec![8, 7],
                _ => vec![x],
            };
            assert_eq!(maps.value(i).column(1).as_ref(), &Int64Array::from(expected));
        }
    }
    Ok(())
}

#[tokio::test]
async fn malformed_maps_fail_before_a_scan() -> Result<()> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let inputs = Map::from([("$in0".into(), fields())]);
    let names = Map::from([("feed".into(), fields())]);
    for args in [
        "",
        "NULL, NULL",
        "x",
        "map(['a'], [x]), 2",
        "1, map(['a'], [x])",
        "map(['a'], [x]), map([1], [x])",
        "map([x], [1]), map([CAST(x AS DOUBLE)], [2])",
        "map(['a'], [x]), map(['b'], [true])",
    ] {
        let bad = format!("SELECT map_concat({args})['a'] AS wrong FROM feed");
        let failure = validate_view(&view(&bad).query, &inputs).unwrap_err();
        let msg = failure.to_string().to_lowercase();
        assert!(msg.contains("map_concat") && !msg.contains("invalid function"), "{bad}: {msg}");
        assert!(engine.describe(&request(&bad), &names).is_err(), "{bad}");
        fn no_scan(_: tl_work::Scan<'_>) -> stream::Empty<Result<RecordBatch>> {
            panic!("invalid map signature reached storage")
        }
        assert!(engine.query(request(&bad), &[catalog()], no_scan).await.is_err(), "{bad}");
    }
    Ok(())
}

#[tokio::test]
async fn map_projection_stays_lazy_and_forwards_terminal_errors() -> Result<()> {
    let engine = DataFusion::new(64 << 20, 1)?;
    let seen = Arc::new(AtomicUsize::new(0));
    let polls = seen.clone();
    let mut out = engine
        .query(request(PICKS), &[catalog()], move |scan| {
            assert_eq!(scan.projection, [0]);
            let polls = polls.clone();
            stream::repeat_with(move || match polls.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(source().project(&[0]).unwrap()),
                1 => Err(Error::VersionGone("map input gone".into())),
                _ => panic!("read after terminal error"),
            })
        })
        .await?;
    assert_eq!(seen.load(Ordering::SeqCst), 0);
    values(&out.try_next().await?.unwrap());
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert!(matches!(out.try_next().await, Err(Error::VersionGone(text)) if text == "map input gone"));
    assert!(out.try_next().await?.is_none());
    assert_eq!(seen.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn map_lookup_and_cardinality_match_the_reference_example() -> Result<()> {
    // a4964b94, crates/fg-store/src/tests/functions.rs. Keys a, b and c remain.
    // The later b wins, so its score is 3 x 10 + 3.
    let engine = DataFusion::new(1 << 20, 1)?;
    let expr = "map_concat(map(['a','b'], [1,2]), map(['b','c'], [3,4]))";
    let sql = format!("SELECT {expr}['b'] * 10 + cardinality({expr}) AS score");
    let mut output = engine.query(request(&sql), &[], |_| stream::empty()).await?;
    let row = output.try_next().await?.unwrap();
    assert_eq!((row.num_rows(), row.num_columns()), (1, 1));
    assert_eq!(array_value_to_string(row.column(0), 0).unwrap(), "33");
    assert!(output.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn map_literal_argument_broadcasts_across_a_partial_consumption() -> Result<()> {
    let engine = DataFusion::new(1 << 20, 1)?;
    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    let sql = "SELECT map_concat(map([9,2], [x, 7]), map([2], [88])) AS m FROM feed";
    let mut output = engine
        .query(request(sql), &[catalog()], move |scan| {
            assert_eq!(scan.projection, [0]);
            let observed = observed.clone();
            stream::repeat_with(move || {
                assert_eq!(observed.fetch_add(1, Ordering::SeqCst), 0);
                Ok(source().project(&[0]).unwrap().slice(1, 3))
            })
        })
        .await?;
    let batch = output.try_next().await?.unwrap();
    assert_eq!(batch.num_rows(), 3);
    let col = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();
    for (i, x) in [-3, 0, 7].into_iter().enumerate() {
        let map = col.value(i);
        assert_eq!(map.column(0).as_ref(), &Int64Array::from(vec![9, 2]));
        assert_eq!(map.column(1).as_ref(), &Int64Array::from(vec![x, 88]));
    }
    drop(output);
    tokio::task::yield_now().await;
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn nested_values_keep_their_validity_and_whole_nulls_propagate() -> Result<()> {
    let engine = DataFusion::new(1 << 20, 1)?;
    let statement = "SELECT
        map_concat(map(['a'], [[1,2]]), map(['b','a'], [[4,5],[6,CAST(NULL AS BIGINT)]])) AS nested,
        map_concat(NULL, map(['b'], [7])) AS missing,
        map_concat(map([1], [CAST(4 AS INT)]), map([2], [9]))[1] AS widened";
    let mut output = engine.query(request(statement), &[], |_| stream::empty()).await?;
    let row = output.try_next().await?.unwrap();
    let nested = row.column(0).as_any().downcast_ref::<MapArray>().unwrap();
    let lists = nested.values().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(lists.len(), 2);
    assert_eq!(lists.value(0).as_ref(), &Int64Array::from(vec![Some(6), None]));
    assert_eq!(lists.value(1).as_ref(), &Int64Array::from(vec![4, 5]));
    let missing = row.column(1).as_any().downcast_ref::<MapArray>().unwrap();
    assert!(missing.is_null(0));
    assert_eq!(row.column(2).as_ref(), &Int64Array::from(vec![4]));
    assert!(output.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn map_workspace_obeys_the_operator_pool_and_releases_it_on_error() -> Result<()> {
    let engine = DataFusion::new(1024, 1)?;
    let plan = view("SELECT map_concat(map([1],[x]), map([2],[x]))[2] AS v FROM feed");
    let large = concat_batches(&source().schema(), &vec![source(); 8]).unwrap();
    let mut rows = engine.view(&plan, vec![(fields(), stream::iter([Ok(large)]))])?;
    let error = rows.try_next().await.unwrap_err();
    assert!(error.to_string().to_lowercase().contains("memory"), "{error}");
    assert!(rows.try_next().await?.is_none());
    let small = source().slice(1, 1);
    let mut rows = engine.view(&plan, vec![(fields(), stream::iter([Ok(small)]))])?;
    assert_eq!(rows.try_next().await?.unwrap().column(0).as_ref(), &Int64Array::from(vec![-3]));
    Ok(())
}
