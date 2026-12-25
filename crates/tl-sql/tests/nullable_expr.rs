//! Additional aliases with explicit or implicit SQL nulls.
use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{DataFusion, InputSchema, View, validate_view};

const SELECT: &str = r#"
WITH aliases AS (SELECT id, payload AS input_value FROM "$in0")
SELECT CASE WHEN id=0 THEN input_value ELSE NULL END AS explicit_null,
       CASE WHEN id=0 THEN input_value END AS implicit_null,
       COALESCE(NULL, input_value) AS initial_null,
       COALESCE(input_value, NULL) AS final_null
FROM aliases ORDER BY id"#;

fn fields() -> Schema {
    vec![Field::new("id", TypeSpec::Int), Field::new("payload", TypeSpec::Blob)]
}

#[test]
fn nullable_logical_blob() -> Result<()> {
    let output = validate_view(SELECT, &Map::from([("$in0".into(), fields())]))?;
    let nullable = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let expected = vec![
        Field::new("explicit_null", nullable.clone()),
        Field::new("implicit_null", nullable),
        Field::new("initial_null", TypeSpec::Blob),
        Field::new("final_null", TypeSpec::Blob),
    ];
    assert_eq!(output, expected);
    Ok(())
}

async fn inspect(inline: bool) -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let spec = SqlSpec {
        query: SELECT.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["id".into(), "payload".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let (a, b): (&[u8], &[u8]) = if inline { (b"abc", &[9; 52]) } else { (&[8; 52], &[9; 52]) };
    let (payload, counts, ty): (ArrayRef, _, _) = if inline {
        (Arc::new(BinaryArray::from_vec(vec![a, b])), Map::from([(1, 2)]), DataType::Binary)
    } else {
        let data = FixedSizeBinaryArray::try_from_iter([a, b].into_iter()).unwrap();
        (Arc::new(data), Map::new(), DataType::FixedSizeBinary(52))
    };
    let ids = Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef;
    let input = RecordBatch::try_from_iter([("id", ids), ("payload", payload)]).unwrap();
    let schema = InputSchema::stored(fields(), 2, &counts)?;
    let mut rows = sql.view(&spec, vec![(schema, stream::iter([Ok(input)]))])?;
    let announced = rows.schema().clone();
    assert_eq!(announced.fields().len(), 4);
    for (i, field) in announced.fields().iter().enumerate() {
        assert_eq!(field.metadata()["tensorlane.type"], r#""Blob""#);
        assert_eq!(field.data_type(), &ty);
        assert_eq!(field.is_nullable(), i < 2);
    }
    let mut seen = 0;
    while let Some(batch) = rows.try_next().await? {
        assert_eq!(batch.schema(), announced);
        for i in 0..batch.num_rows() {
            for (j, column) in batch.columns().iter().enumerate() {
                let null = j < 2 && seen == 1;
                assert_eq!(column.is_null(i), null);
                if !null {
                    let actual = if inline {
                        column.as_any().downcast_ref::<BinaryArray>().unwrap().value(i)
                    } else {
                        column.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(i)
                    };
                    assert_eq!(actual, if seen == 0 { a } else { b });
                }
            }
            seen += 1;
        }
    }
    assert_eq!(seen, 2);
    Ok(())
}

#[tokio::test]
async fn nullable_inline_blob() -> Result<()> {
    inspect(true).await
}

#[tokio::test]
async fn nullable_descriptor() -> Result<()> {
    inspect(false).await
}

#[test]
fn null_literals_do_not_define_or_erase_types() -> Result<()> {
    let source = Map::from([("$in0".into(), fields())]);
    let ty = validate_view(
        r#"SELECT CASE WHEN id=0 THEN CAST(NULL AS BYTEA) ELSE CAST(NULL AS BYTEA) END AS bytes,
                  COALESCE(NULL, CAST(NULL AS DOUBLE), 4, NULL, 5) AS numeric_result
             FROM "$in0""#,
        &source,
    )?;
    assert_eq!(ty[0], Field::new("bytes", TypeSpec::Nullable(Box::new(TypeSpec::Bytes))));
    assert_eq!(ty[1], Field::new("numeric_result", TypeSpec::Float));
    let untyped = validate_view("SELECT COALESCE(NULL, NULL) AS unknown_value", &Map::new());
    assert!(untyped.is_err());
    Ok(())
}

#[test]
fn repeated_choice_aliases_retain_the_original_tag() -> Result<()> {
    let mut clauses = vec![r#"t0 AS (SELECT payload AS item FROM "$in0")"#.to_owned()];
    for i in 1..=16 {
        clauses.push(format!("t{i} AS (SELECT COALESCE(item,item) AS item FROM t{})", i - 1));
    }
    let text = format!("WITH {} SELECT item FROM t16", clauses.join(", "));
    let result = validate_view(&text, &Map::from([("$in0".into(), fields())]))?;
    assert_eq!(result, [Field::new("item", TypeSpec::Blob)]);
    Ok(())
}
