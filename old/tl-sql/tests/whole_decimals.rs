//! Integer arithmetic that DataFusion widens to a scale-0 decimal stays int.
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, InputSchema, View, validate_view};

const SELECT: &str = r#"SELECT ROW_NUMBER() OVER (ORDER BY id) - 1 AS seq, id / 2.0 AS half FROM "$in0""#;

#[tokio::test]
async fn unsigned_results_calculate_like_other_integers() -> Result<()> {
    // Regression: `n - (n + n)` wrapped around to 18446744073709551615.
    let query = r#"SELECT n - (n + n) AS less, n / 2 AS half, n % 2 - n AS rest
        FROM (SELECT ROW_NUMBER() OVER (ORDER BY id) AS n FROM "$in0") ORDER BY n"#;
    let types = validate_view(query, &Map::from([("$in0".into(), fields())]))?;
    assert!(types.iter().all(|f| f.ty == TypeSpec::Int), "{types:?}");
    assert_eq!(rows(query).await?, [[-1, 0, 0], [-2, 1, -2], [-3, 1, -2]]);
    Ok(())
}

#[tokio::test]
async fn short_results_calculate_in_64_bits() -> Result<()> {
    // Regression: `length(..) * length(..)` wrapped around at 32 bits, also in
    // a filter, which then lost the row.
    let query = r#"SELECT length(s) * length(s) AS square, -length(s) * length(s) AS less,
            extract(year FROM TIMESTAMP '2026-01-01') * extract(year FROM TIMESTAMP '2026-01-01') * length(s) AS years
        FROM (SELECT repeat('a', 60000) AS s FROM "$in0") WHERE length(s) * length(s) > 1000000000"#;
    // The length of any text can be null, so the products can be as well.
    let types = validate_view(query, &Map::from([("$in0".into(), fields())]))?;
    let int = TypeSpec::Nullable(Box::new(TypeSpec::Int));
    assert!(types.iter().all(|f| f.ty == int), "{types:?}");
    assert_eq!(rows(query).await?, [[3_600_000_000, -3_600_000_000, 2026 * 2026 * 60_000]; 3]);
    Ok(())
}

#[tokio::test]
async fn an_unsigned_result_can_be_negated() -> Result<()> {
    let query = r#"SELECT 0 - n AS less, n * -1 AS also, abs(1 - n) AS far
        FROM (SELECT ROW_NUMBER() OVER (ORDER BY id) AS n FROM "$in0") ORDER BY n"#;
    assert_eq!(rows(query).await?, [[-1, -1, 0], [-2, -2, 1], [-3, -3, 2]]);
    Ok(())
}

/// The three integer columns of `query` over three rows.
async fn rows(query: &str) -> Result<Vec<[i64; 3]>> {
    let spec = SqlSpec {
        query: query.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["id".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let ids = Arc::new(Int64Array::from(vec![30, 10, 20])) as ArrayRef;
    let input = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let schema = InputSchema::stored(fields(), 1, &Map::new())?;
    let sql = DataFusion::new(32 << 20, 1)?;
    let batches: Vec<RecordBatch> =
        sql.view(&spec, vec![(schema, stream::iter([Ok(input)]))])?.try_collect().await?;
    let value = |batch: &RecordBatch, row: usize, column: usize| {
        batch.column(column).as_any().downcast_ref::<Int64Array>().expect("an int column").value(row)
    };
    Ok(batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows()).map(move |row| [0, 1, 2].map(|c| value(batch, row, c))))
        .collect())
}

fn fields() -> Schema {
    vec![Field::new("id", TypeSpec::Int)]
}

#[tokio::test]
async fn row_number_arithmetic_is_an_int_column() -> Result<()> {
    let output = validate_view(SELECT, &Map::from([("$in0".into(), fields())]))?;
    assert_eq!(output, vec![Field::new("seq", TypeSpec::Int), Field::new("half", TypeSpec::Float)]);
    let spec = SqlSpec {
        query: SELECT.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["id".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let ids = Arc::new(Int64Array::from(vec![30, 10, 20])) as ArrayRef;
    let input = RecordBatch::try_from_iter([("id", ids)]).unwrap();
    let schema = InputSchema::stored(fields(), 1, &Map::new())?;
    let sql = DataFusion::new(32 << 20, 1)?;
    let rows = sql.view(&spec, vec![(schema, stream::iter([Ok(input)]))])?;
    let batches: Vec<RecordBatch> = rows.try_collect().await?;
    let mut seq = Vec::new();
    for batch in &batches {
        let column = batch.column(0).as_any().downcast_ref::<Int64Array>().expect("seq is stored as int64");
        seq.extend(column.values().iter().copied());
        assert_eq!(column.null_count(), 0);
    }
    seq.sort_unstable();
    assert_eq!(seq, [0, 1, 2]);
    Ok(())
}
