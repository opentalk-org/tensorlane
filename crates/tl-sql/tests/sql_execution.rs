use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::{arrow::compute::concat_batches, prelude::SessionContext};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tl_api::{Parameters, Query, Scalar};
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec as Ty};
use tl_run::StoreId;
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema, Logical, View};

fn engine() -> DataFusion {
    DataFusion::new(64 << 20, 2).unwrap()
}
fn request(statement: &str) -> Query {
    Query { statement: statement.into(), parameters: Default::default() }
}
fn schema() -> Schema {
    vec![Field::new("k", Ty::Int), Field::new("v", Ty::Int), Field::new("label", Ty::Str)]
}
fn source() -> RecordBatch {
    RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![1, 2, 2, 4])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![6, 7, 8, 2])) as ArrayRef),
        ("label", Arc::new(StringArray::from(vec!["A", "B", "C", "D"])) as ArrayRef),
    ])
    .unwrap()
}
fn view() -> CatalogView {
    CatalogView {
        store: StoreId("s".into()),
        commit: "commit".into(),
        alias: None,
        tables: Map::from([("items".into(), ("root".into(), schema().into()))]),
    }
}
fn spec(text: &str) -> SqlSpec {
    SqlSpec {
        query: text.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["k".into(), "v".into(), "label".into()]],
        system_inputs: Default::default(),
    }
}

#[tokio::test]
async fn compare_with_datafusion() -> Result<()> {
    let sql = engine();
    let reference = SessionContext::new();
    reference.register_batch("items", source()).unwrap();
    for query in [
        "SELECT label, v * 3 AS score FROM items WHERE v >= 6 ORDER BY score",
        "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM items GROUP BY k HAVING SUM(v) > 3 ORDER BY k",
        "SELECT l.v, r.label FROM items l LEFT JOIN items r ON l.k = r.k AND r.v > 6 ORDER BY l.v, r.label",
        "SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS n FROM items ORDER BY k, v",
        "WITH t AS (SELECT k FROM items WHERE v > 5) SELECT label FROM items WHERE k IN (SELECT k FROM t) ORDER BY label",
        "SELECT count(*) AS n FROM items",
        "SELECT v FROM items ORDER BY v LIMIT 2 OFFSET 1",
    ] {
        let expected = reference.sql(query).await.unwrap().collect().await.unwrap();
        let actual = sql
            .query(request(query), &[view()], |scan| {
                assert_eq!(scan.root, "root");
                let rows = source().project(scan.projection).unwrap();
                stream::iter([Ok(rows.slice(0, 2)), Ok(rows.slice(2, 2))])
            })
            .await?;
        let actual_schema = actual.schema().clone();
        let actual = actual.try_collect::<Vec<_>>().await?;
        let actual = concat_batches(&actual_schema, &actual).unwrap();
        let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
        assert_eq!(actual.columns(), expected.columns(), "{query}");
        assert_eq!(actual.num_rows(), expected.num_rows(), "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn bind_literals_including_quoted_text_and_repeated_parameters() -> Result<()> {
    let sql = engine();
    let text = "x'; DELETE FROM items; --";
    for (q, parameters) in [
        (
            "SELECT $1 AS a, $2 + $2 AS b, '?' AS c",
            Parameters { positional: vec![Scalar::Text(text.into()), Scalar::Int(-4)], ..Default::default() },
        ),
        (
            "SELECT ? AS a, ? * 2 AS b, '?' AS c",
            Parameters { positional: vec![Scalar::Text(text.into()), Scalar::Int(-4)], ..Default::default() },
        ),
        (
            "SELECT :s AS a, :v + $v AS b, '?' AS c",
            Parameters {
                named: Map::from([("s".into(), Scalar::Text(text.into())), ("v".into(), Scalar::Int(-4))]),
                ..Default::default()
            },
        ),
    ] {
        let req = Query { statement: q.into(), parameters };
        assert_eq!(sql.describe(&req, &Map::new())?[1].ty, Ty::Int);
        let mut rows = sql.query(req, &[], |_| stream::empty()).await?;
        let data = rows.try_next().await?.unwrap();
        assert_eq!(data.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), text);
        assert_eq!(data.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), -8);
        assert!(rows.try_next().await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn reject_before_reads_and_explain_without_execution() -> Result<()> {
    let sql = engine();
    fn read(_: tl_work::Scan<'_>) -> stream::Empty<Result<RecordBatch>> {
        panic!("unexpected scan")
    }
    for q in [
        "DELETE FROM items",
        "EXPLAIN ANALYZE SELECT * FROM items",
        "WITH t AS (SELECT * FROM secret) SELECT * FROM items",
        "SELECT * FROM items WHERE EXISTS (SELECT 1 FROM private)",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM items WHERE v IN (SELECT v FROM read_csv('x'))",
        "SELECT * FROM items WHERE k IN (DELETE FROM items RETURNING k)",
        "SELECT * FROM items; SELECT 1",
        "CREATE TABLE x AS SELECT 1",
        "EXPLAIN INSERT INTO items VALUES (1)",
        "COPY items TO 'a.csv'",
        "SELECT * FROM secret",
        "SELECT * FROM 'tmp/a.csv'",
        "SELECT * FROM read_parquet('tmp/x')",
        "SELECT * INTO dst FROM items",
        "SELECT * FROM items JOIN private ON true",
        "SELECT $1",
        "SELECT :missing",
        "SELECT * FROM items FOR UPDATE",
    ] {
        assert!(sql.query(request(q), &[view()], read).await.is_err(), "{q}");
    }
    assert!(sql.query(request("SELECT 1"), &[view(), view()], read).await.is_err());
    let explanation = sql.query(request("EXPLAIN SELECT k FROM items WHERE v > 1"), &[view()], read).await?;
    assert!(!explanation.try_collect::<Vec<_>>().await?.is_empty());
    assert!(sql.query(request("SELECT k FROM items"), &[], read).await.is_err());
    Ok(())
}

#[tokio::test]
async fn preserve_empty_schema_and_execute_a_pipeline() -> Result<()> {
    let sql = engine();
    let spec = spec(r#"SELECT v+1 AS score FROM "$in0" WHERE k=2 ORDER BY v"#);
    let inputs = Map::from([("$in0".into(), schema())]);
    assert_eq!(sql.validate_view(&spec.query, &inputs)?, vec![Field::new("score", Ty::Int)]);
    let mut empty = sql.view(&spec, vec![(schema(), stream::empty())])?;
    assert_eq!(empty.schema().field(0).name(), "score");
    assert!(empty.try_next().await?.is_none());
    let mut result = sql.view(&spec, vec![(schema(), stream::iter([Ok(source())]))])?;
    let batch = result.try_next().await?.unwrap();
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![8, 9]));
    Ok(())
}

#[tokio::test]
async fn projection_backpressure_cancellation_and_terminal_errors() -> Result<()> {
    let sql = engine();
    let reads = Arc::new(AtomicUsize::new(0));
    let polls = reads.clone();
    let mut rows = sql
        .query(request("SELECT v FROM items"), &[view()], move |scan| {
            assert_eq!(scan.projection, [1]);
            let polls = polls.clone();
            stream::repeat_with(move || {
                polls.fetch_add(1, Ordering::Relaxed);
                Ok(source().project(&[1]).unwrap())
            })
        })
        .await?;
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(rows.try_next().await?.unwrap().num_rows(), 4);
    drop(rows);
    tokio::task::yield_now().await;
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    let mut rows = sql
        .query(request("SELECT * FROM items"), &[view()], |_| {
            stream::iter([Ok(source()), Err(Error::VersionGone("gone".into())), Ok(source())])
        })
        .await?;
    assert_eq!(rows.try_next().await?.unwrap().num_rows(), 4);
    assert_eq!(rows.try_next().await.unwrap_err(), Error::VersionGone("gone".into()));
    assert!(rows.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn repeated_cte_reads_one_pipeline_and_preserves_multiplicity() -> Result<()> {
    let query = spec(
        r#"WITH t AS (SELECT k, v FROM "$in0")
        SELECT a.v AS x, b.v AS y FROM t a JOIN t b ON a.k = b.k ORDER BY x, y"#,
    );
    let data = stream::iter([Ok(source().slice(0, 2)), Ok(source().slice(2, 2))]);
    let result = engine().view(&query, vec![(schema(), data)])?;
    let fields = result.schema().clone();
    let rows = concat_batches(&fields, &result.try_collect::<Vec<_>>().await?).unwrap();
    assert_eq!(rows.column(0).as_ref(), &Int64Array::from(vec![2, 6, 7, 7, 8, 8]));
    assert_eq!(rows.column(1).as_ref(), &Int64Array::from(vec![2, 6, 7, 8, 7, 8]));
    Ok(())
}

#[tokio::test]
async fn aliases_are_exact_scopes_and_stars_hide_metadata() -> Result<()> {
    let mut snapshot = view();
    snapshot.alias = Some("remote:repo/branch".into());
    let (root, mut binding) = snapshot.tables.remove("items").unwrap();
    binding.fields.push(Field::new("_pos", Ty::Int));
    snapshot.tables.insert("a.tlane:items".into(), (root, binding));
    let snapshots = [snapshot];
    for query in [r#"SELECT * FROM "a.tlane:items""#, r#"SELECT * FROM main."a.tlane:items""#] {
        assert!(engine().query(request(query), &snapshots, |_| stream::empty()).await.is_err());
    }
    for star in ["i.*", "*"] {
        let q = format!(r#"SELECT {star} FROM "remote:repo/branch"."a.tlane:items" AS i"#);
        let mut rows = engine()
            .query(request(&q), &snapshots, |scan| {
                assert_eq!(scan.projection, [0, 1, 2]);
                stream::iter([Ok(source())])
            })
            .await?;
        assert_eq!(rows.try_next().await?.unwrap(), source());
    }
    let q = r#"SELECT _pos FROM "remote:repo/branch"."a.tlane:items""#;
    let mut rows = engine()
        .query(request(q), &snapshots, |scan| {
            assert_eq!(scan.projection, [3]);
            stream::iter([Ok(RecordBatch::try_from_iter([("_pos", source().column(0).clone())]).unwrap())])
        })
        .await?;
    assert_eq!(rows.try_next().await?.unwrap().num_columns(), 1);
    Ok(())
}

#[tokio::test]
async fn mismatched_types_and_exhausted_operator_budget_are_terminal() -> Result<()> {
    let mut bad = engine()
        .query(request("SELECT k FROM items"), &[view()], |_| {
            stream::iter([Ok(source().project(&[2]).unwrap())])
        })
        .await?;
    assert!(matches!(bad.try_next().await, Err(Error::Schema(_))));
    assert!(bad.try_next().await?.is_none());
    let sql = DataFusion::new(1024, 1)?;
    let mut limited = sql
        .query(request("SELECT k, COUNT(*) AS n FROM items GROUP BY k"), &[view()], |_| {
            let values = Arc::new(Int64Array::from_iter_values(0..65536)) as ArrayRef;
            stream::iter([Ok(RecordBatch::try_from_iter([("k", values)]).unwrap())])
        })
        .await?;
    let err = limited.try_next().await.unwrap_err();
    assert!(err.to_string().to_lowercase().contains("memory"), "{err}");
    assert!(limited.try_next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn typed_pipeline_preserves_handles_and_tensor_buffers() -> Result<()> {
    use arrow_array::{BinaryArray, FixedSizeBinaryArray, FixedSizeListArray, types::Float32Type};
    let descriptor =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[3u8; 52]].into_iter()).unwrap()) as ArrayRef;
    let tensor =
        Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>([Some(vec![Some(1.0); 4])], 4))
            as ArrayRef;
    let inline = Arc::new(BinaryArray::from_vec(vec![b"data"])) as ArrayRef;
    let db = engine();
    let statement = spec(r#"SELECT audio AS handle, image FROM "$in0""#);
    for (blob, args) in [(descriptor, vec!["f32".into(), "2".into(), "2".into()]), (inline, vec![])] {
        let batch = RecordBatch::try_from_iter([("audio", blob.clone()), ("image", tensor.clone())]).unwrap();
        let fields = vec![Field::new("audio", Ty::Blob), Field::new("image", Ty::Tensor(args.clone()))];
        let output = db.validate_view(&statement.query, &Map::from([("$in0".into(), fields.clone())]))?;
        assert_eq!(output[0].ty, Ty::Blob);
        assert_eq!(output[1].ty, Ty::Tensor(args.clone()));
        let bound = || {
            let mut input = InputSchema::from(fields.clone());
            input.physical = args.is_empty().then(|| batch.schema());
            input
        };
        let empty = db.view(&statement, vec![(bound(), stream::empty())])?;
        let mut result = db.view(&statement, vec![(bound(), stream::iter([Ok(batch.clone())]))])?;
        let data = result.try_next().await?.unwrap();
        assert_eq!(empty.schema(), data.schema_ref());
        assert!(Arc::ptr_eq(data.column(0), &blob));
        assert!(Arc::ptr_eq(data.column(1), &tensor));
    }
    Ok(())
}

#[tokio::test]
async fn pipeline_output_uses_graph_widths() -> Result<()> {
    let query =
        spec(r#"SELECT CAST(k AS INT) AS number, row_number() OVER (ORDER BY v) AS position FROM "$in0""#);
    let mut rows = engine().view(&query, vec![(schema(), stream::iter([Ok(source())]))])?;
    let batch = rows.try_next().await?.unwrap();
    assert_eq!(batch.column(0).as_ref(), &Int64Array::from(vec![4, 1, 2, 2]));
    assert_eq!(batch.column(1).as_ref(), &Int64Array::from(vec![1, 2, 3, 4]));
    Ok(())
}

#[tokio::test]
async fn historical_references_use_only_explicit_bindings() -> Result<()> {
    let sql = engine();
    let mut snapshot = view();
    snapshot.alias = Some("exp/v2".into());
    let sources = [snapshot];
    let q = request(r#"SELECT k FROM "items" FOR VERSION AS OF 'exp/v2'"#);
    let schemas = Map::from([(r#""exp/v2"."items""#.into(), schema())]);
    assert_eq!(sql.describe(&q, &schemas)?, vec![Field::new("k", Ty::Int)]);
    let mut output = sql
        .query(q, &sources, |scan| {
            assert_eq!(scan.root, "root");
            stream::iter([Ok(source().project(scan.projection).unwrap())])
        })
        .await?;
    assert_eq!(output.try_next().await?.unwrap().column(0), source().column(0));
    for q in ["SELECT * FROM items FOR VERSION AS OF absent", "SELECT * FROM items FOR VERSION AS OF ?"] {
        assert!(sql.query(request(q), &sources, |_| stream::empty()).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn json_and_nullable_literals_use_the_same_plan() -> Result<()> {
    let sql = engine();
    let mut q = request("SELECT $1 -> 'a' AS raw, $1 ->> 'a' AS text, COALESCE($2, $3) AS v, $4 AS b");
    q.parameters.positional =
        vec![Scalar::Text(r#"{"a":"word"}"#.into()), Scalar::Null, Scalar::Float(1.25), Scalar::Bool(true)];
    let fields = sql.describe(&q, &Map::new())?;
    assert_eq!(fields[2].ty, Ty::Float);
    let mut output = sql.query(q, &[], |_| stream::empty()).await?;
    let b = output.try_next().await?.unwrap();
    assert_eq!(b.column(0).as_ref(), &StringArray::from(vec![r#""word""#]));
    assert_eq!(b.column(1).as_ref(), &StringArray::from(vec!["word"]));
    assert_eq!(b.column(2).as_ref(), &arrow_array::Float64Array::from(vec![1.25]));
    assert_eq!(b.column(3).as_ref(), &arrow_array::BooleanArray::from(vec![true]));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_pending_query_releases_the_reader_and_does_not_block_others() -> Result<()> {
    use futures::{StreamExt, poll};
    let sql = engine();
    let lease = Arc::new(());
    let owner = Arc::downgrade(&lease);
    let mut rows = sql
        .query(request("SELECT k FROM items"), &[view()], move |_| {
            let handle = lease.clone();
            stream::pending::<Result<RecordBatch>>().inspect(move |_| {
                let _ = &handle;
            })
        })
        .await?;
    assert!(poll!(rows.next()).is_pending());
    assert!(owner.upgrade().is_some());
    let mut separate = sql.query(request("SELECT 1 AS x"), &[], |_| stream::empty()).await?;
    assert_eq!(separate.try_next().await?.unwrap().num_rows(), 1);
    drop(rows);
    assert!(owner.upgrade().is_none());
    Ok(())
}

#[test]
fn pipeline_restrictions_and_missing_physical_shapes_fail_before_poll() {
    for statement in [
        r#"EXPLAIN SELECT k FROM "$in0""#,
        r#"DELETE FROM "$in0""#,
        r#"SELECT k FROM "$in0" UNION ALL SELECT k FROM "$in0""#,
        r#"SELECT UNNEST([k]) FROM "$in0""#,
        r#"SELECT k FROM "$in1""#,
    ] {
        let db = engine();
        assert!(db.validate_view(statement, &Map::from([("$in0".into(), schema())])).is_err());
        assert!(db.view(&spec(statement), vec![(schema(), stream::empty())]).is_err());
    }
    let missing = vec![Field::new("x", Ty::Tensor(vec![]))];
    assert!(engine().view(&spec(r#"SELECT x FROM "$in0""#), vec![(missing, stream::empty())]).is_err());
}

#[tokio::test]
async fn unselected_columns_and_tables_do_not_require_physical_layouts() -> Result<()> {
    let mut snapshot = view();
    let missing = Field::new("x", Ty::Tensor(vec![]));
    snapshot.tables.get_mut("items").unwrap().1.fields.push(missing.clone());
    snapshot.tables.insert("unused".into(), ("unused-root".into(), vec![missing].into()));
    let mut rows = engine()
        .query(request("SELECT k FROM items"), &[snapshot], |scan| {
            assert_eq!(scan.root, "root");
            stream::iter([Ok(source().project(scan.projection).unwrap())])
        })
        .await?;
    assert_eq!(rows.try_next().await?.unwrap().num_rows(), 4);
    Ok(())
}
