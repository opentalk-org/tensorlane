//! A stored descriptor never meets raw bytes in its narrow layout: SQL would
//! compare the 52 descriptor bytes with payload bytes. Each query must equal
//! its all-widened evaluation, forced here by an untraceable correlated filter,
//! and SQL has no operation on the widened layout, so both state that error.
use arrow_array::{ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, TypeSpec};
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema};

// Row 0 of `y` and `s` hold exactly the descriptor bytes of row 0 of `b`.
// With `inline`, `a` is stored inline, so the table mixes layouts.
fn batch(inline: bool) -> RecordBatch {
    let files = |byte: u8| -> ArrayRef {
        let values = (0..3).map(|i| Some(vec![byte + i; 52]));
        Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 52).unwrap())
    };
    let a: ArrayRef = match inline {
        true => Arc::new(BinaryArray::from_iter([Some(b"in".to_vec()), None, Some(vec![1])])),
        false => files(40),
    };
    let y = BinaryArray::from_iter([Some(vec![10u8; 52]), None, Some(b"payload".to_vec())]);
    let text = String::from_utf8(vec![10u8; 52]).unwrap();
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![0, 1, 2])) as ArrayRef),
        ("a", a),
        ("b", files(10)),
        ("y", Arc::new(y) as ArrayRef),
        ("s", Arc::new(StringArray::from(vec![Some(text), None, Some("x".into())])) as ArrayRef),
    ])
    .unwrap()
}

async fn run(sql: &DataFusion, statement: String, inline: bool) -> Result<Vec<RecordBatch>> {
    let blob = || TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let fields = vec![
        Field::new("id", TypeSpec::Int),
        Field::new("a", blob()),
        Field::new("b", blob()),
        Field::new("y", TypeSpec::Nullable(Box::new(TypeSpec::Bytes))),
        Field::new("s", TypeSpec::Nullable(Box::new(TypeSpec::Str))),
    ];
    let counts = if inline { Map::from([(1, 3)]) } else { Map::new() };
    let schema = InputSchema::stored(fields, 3, &counts)?;
    let view = CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([("t".into(), ("root".into(), schema))]),
    };
    let request = Query { statement, parameters: Default::default() };
    let read =
        move |scan: tl_sql::Scan<'_>| stream::iter([Ok(batch(inline).project(scan.projection).unwrap())]);
    sql.query(request, &[view], read).await?.try_collect().await
}

/// Both evaluations must fail while planning, for the one expected reason.
fn rejects(result: Result<Vec<RecordBatch>>, reason: &str, query: &str) {
    match result {
        Err(Error::Schema(message)) => assert!(message.contains(reason), "{query}: {message}"),
        other => panic!("{query} read descriptor bytes: {other:?}"),
    }
}

async fn compare(inline: bool) -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let literal = format!("X'{}'", "0a".repeat(52));
    let compared = "Cannot infer common argument type for comparison operation Struct";
    for (inner, order, reason) in [
        (format!("SELECT id FROM t WHERE b = {literal}"), "id", compared),
        (
            "SELECT id, 0 AS k, b AS v FROM t UNION ALL SELECT id, 1 AS k, y FROM t".into(),
            "id, k",
            "Incompatible inputs for Union",
        ),
        ("SELECT id, COALESCE(b, y) AS m FROM t".into(), "id", "Fail to find the coerced type"),
        ("SELECT id FROM t WHERE b = y".into(), "id", compared),
        ("SELECT id FROM t WHERE b = s".into(), "id", compared),
        ("SELECT id FROM t WHERE b = CAST(s AS BYTEA)".into(), "id", compared),
        ("SELECT id FROM t WHERE b = decode('0a', 'hex')".into(), "id", compared),
    ] {
        let traced = format!("SELECT q.* FROM ({inner}) AS q ORDER BY {order}");
        let forced = format!(
            "SELECT q.* FROM ({inner}) AS q WHERE EXISTS (SELECT 1 FROM t AS z WHERE z.id = q.id) ORDER BY {order}"
        );
        rejects(run(&sql, traced, inline).await, reason, &inner);
        rejects(run(&sql, forced, inline).await, reason, &inner);
    }
    Ok(())
}

// Only `id` and the descriptor-only `b` are bound, so nothing but the
// operation itself can trigger the trace.
#[tokio::test]
async fn operations_on_descriptors_equal_the_widened_result() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    for (inner, reason) in [
        ("SELECT id, length(b) AS n FROM t", "from physical type Struct"),
        ("SELECT id, substr(b, 1, 2) AS p FROM t", "requires String, but received Struct"),
    ] {
        let traced = format!("SELECT q.* FROM ({inner}) AS q ORDER BY id");
        let forced = format!(
            "SELECT q.* FROM ({inner}) AS q WHERE EXISTS (SELECT 1 FROM t AS z WHERE z.id = q.id) ORDER BY id"
        );
        rejects(only_b(&sql, traced).await, reason, inner);
        rejects(only_b(&sql, forced).await, reason, inner);
    }
    Ok(())
}

async fn only_b(sql: &DataFusion, statement: String) -> Result<Vec<RecordBatch>> {
    let fields =
        vec![Field::new("id", TypeSpec::Int), Field::new("b", TypeSpec::Nullable(Box::new(TypeSpec::Blob)))];
    let view = CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([("t".into(), ("root".into(), InputSchema::stored(fields, 3, &Map::new())?))]),
    };
    let request = Query { statement, parameters: Default::default() };
    let read = |scan: tl_sql::Scan<'_>| {
        let batch = batch(false).project(&[0, 2]).unwrap();
        stream::iter([Ok(batch.project(scan.projection).unwrap())])
    };
    sql.query(request, &[view], read).await?.try_collect().await
}

#[tokio::test]
async fn mixed_tables_meeting_bytes_equal_the_widened_result() -> Result<()> {
    compare(true).await
}

#[tokio::test]
async fn descriptor_only_tables_meeting_bytes_equal_the_widened_result() -> Result<()> {
    compare(false).await
}
