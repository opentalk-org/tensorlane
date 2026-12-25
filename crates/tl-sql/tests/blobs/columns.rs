use arrow_array::{ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Int64Array, RecordBatch};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result};
use tl_graph::{Field, SqlSpec, TypeSpec};
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema, View};

fn query(body: &str) -> SqlSpec {
    SqlSpec {
        query: body.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["blob".into()]; 2],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

fn batch(inline: bool) -> (InputSchema, RecordBatch) {
    // All payload bytes coincide. Only the logical interpretation differs.
    let bytes = [7u8; 52];
    let array: ArrayRef = if inline {
        Arc::new(BinaryArray::from_vec(vec![&bytes]))
    } else {
        Arc::new(FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap())
    };
    let schema = vec![Field::new("blob", TypeSpec::Blob)];
    let layout = if inline { Map::from([(0, 1)]) } else { Map::new() };
    let input = InputSchema::stored(schema, 1, &layout).unwrap();
    (input, RecordBatch::try_from_iter([("blob", array)]).unwrap())
}

#[tokio::test]
async fn ordered_inputs_keep_inline_values_distinct_from_file_handles() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    for (first, second) in [(true, false), (false, true), (true, true), (false, false)] {
        let inputs = || {
            [first, second]
                .map(|inline| {
                    let (schema, input) = batch(inline);
                    (schema, stream::iter([Ok(input)]))
                })
                .into_iter()
                .collect::<Vec<_>>()
        };
        let source = r#"FROM "$in0" a CROSS JOIN "$in1" b"#;
        let compare = query(&format!("SELECT a.blob = b.blob AS same {source}"));
        let mut rows = sql.view(&compare, inputs())?;
        let data = rows.try_next().await?.unwrap();
        assert_eq!(data.column(0).as_ref(), &BooleanArray::from(vec![first == second]));
        assert!(rows.try_next().await?.is_none());
        let statement = r#"SELECT COUNT(*) AS n FROM (
            SELECT blob FROM "$in0" UNION SELECT blob FROM "$in1"
        ) AS combined"#;
        assert!(sql.view(&query(statement), inputs()).is_err());
        let (left, a) = batch(first);
        let (right, b) = batch(second);
        let view = CatalogView {
            store: tl_run::StoreId("blobs".into()),
            commit: "current".into(),
            alias: None,
            tables: Map::from([
                ("$in0".into(), ("left".into(), left)),
                ("$in1".into(), ("right".into(), right)),
            ]),
        };
        let request = tl_api::Query { statement: statement.into(), parameters: Default::default() };
        let mut rows = sql
            .query(request, &[view], move |scan| {
                let input = match scan.root.as_str() {
                    "left" => &a,
                    "right" => &b,
                    _ => panic!(),
                };
                stream::iter([Ok(input.project(scan.projection).unwrap())])
            })
            .await?;
        let data = rows.try_next().await?.unwrap();
        assert_eq!(data.column(0).as_ref(), &Int64Array::from(vec![if first == second { 1 } else { 2 }]));
        assert!(rows.try_next().await?.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn ordered_lists_keep_inline_items_and_nulls() -> Result<()> {
    use arrow_array::{
        Array, ListArray,
        builder::{BinaryBuilder, ListBuilder},
    };
    use datafusion::arrow::datatypes::DataType;

    let sql = DataFusion::new(32 << 20, 1)?;
    let mut list = ListBuilder::new(BinaryBuilder::new());
    list.values().append_value(b"abc");
    list.values().append_null();
    list.values().append_value([7; 52]);
    list.append(true);
    list.append(false);
    list.append(true);
    let list = list.finish();
    let input = RecordBatch::try_from_iter([("blob", Arc::new(list.clone()) as ArrayRef)]).unwrap();
    let item = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let ty = TypeSpec::Nullable(Box::new(TypeSpec::List(Box::new(item))));
    let binding = InputSchema::stored(vec![Field::new("blob", ty)], 3, &Map::from([(0, 3)]))?;
    let mut spec = query(r#"SELECT blob AS copies FROM "$in0""#);
    spec.columns.truncate(1);
    let mut rows = sql.view(&spec, vec![(binding, stream::iter([Ok(input)]))])?;
    let schema = rows.schema().clone();
    assert_eq!(schema.field(0).name(), "copies");
    assert!(schema.field(0).is_nullable());
    let DataType::List(child) = schema.field(0).data_type() else { panic!("missing list") };
    assert_eq!(child.data_type(), &DataType::Binary, "inline list items became handles");
    assert_eq!(child.metadata()["tensorlane.type"], r#""Blob""#);
    assert!(child.is_nullable());
    let data = rows.try_next().await?.unwrap();
    assert_eq!(data.schema(), schema);
    let actual = data.column(0).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(actual.value_offsets(), list.value_offsets());
    assert_eq!(actual.nulls(), list.nulls());
    assert_eq!(actual.values().as_ref(), list.values().as_ref());
    assert!(rows.try_next().await?.is_none());
    Ok(())
}
