//! Schema round trips must not depend on seeing a particular list element.
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, ListArray, RecordBatch, StructArray,
};
use datafusion::arrow::{
    buffer::{NullBuffer, OffsetBuffer},
    compute::concat_batches,
    datatypes::{DataType, Field as Column},
};
use futures::{TryStreamExt, stream};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec as Ty};
use tl_sql::{DataFusion, InputSchema, Logical, View};

fn schema(blobs: bool) -> Schema {
    let mut fields = vec![Field { name: "id".into(), ty: Ty::Int, key: true }];
    if blobs {
        fields.push(Field::new("bytes", Ty::Bytes));
        fields.push(Field::new("audio", Ty::Blob));
        fields.push(Field::new("other", Ty::Blob));
    }
    let item = Ty::Record("Unit".into(), fields);
    vec![Field::new("units", Ty::Nullable(Box::new(Ty::List(Box::new(Ty::Nullable(Box::new(item)))))))]
}

fn source(blobs: bool) -> Result<(InputSchema, RecordBatch)> {
    let mut values: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![7, 99, 3]))];
    let mut fields = vec![Column::new("id", DataType::Int64, false)];
    if blobs {
        let bytes = [23; 52];
        for name in ["bytes", "audio"] {
            fields.push(Column::new(name, DataType::Binary, false));
            values.push(Arc::new(BinaryArray::from_vec(vec![&bytes; 3])));
        }
        fields.push(Column::new("other", DataType::FixedSizeBinary(52), false));
        values.push(Arc::new(FixedSizeBinaryArray::try_from_iter([bytes; 3].into_iter()).unwrap()));
    }
    let children = StructArray::new(fields.into(), values, Some(NullBuffer::from(vec![true, false, true])));
    let array = ListArray::new(
        Arc::new(Column::new("item", children.data_type().clone(), true)),
        OffsetBuffer::from_lengths([3, 0, 0]),
        Arc::new(children),
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let inline = if blobs { Map::from([(0, 3)]) } else { Map::new() };
    Ok((
        InputSchema::stored(schema(blobs), 3, &inline)?,
        RecordBatch::try_from_iter([("units", Arc::new(array) as ArrayRef)]).unwrap(),
    ))
}

fn spec(sql: &str, columns: &[&str]) -> SqlSpec {
    SqlSpec {
        query: sql.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![columns.iter().map(|c| (*c).into()).collect()],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    }
}

#[tokio::test]
async fn concrete_fields_and_null_masks_survive_projected_scans() -> Result<()> {
    let engine = DataFusion::new(32 << 20, 1)?;
    for blobs in [false, true] {
        let sql = r#"SELECT units FROM "$in0""#;
        assert_eq!(engine.validate_view(sql, &Map::from([("$in0".into(), schema(blobs))]))?, schema(blobs));
        let query = spec(sql, &["units"]);
        let (binding, batch) = source(blobs)?;
        let mut rows = engine.view(&query, vec![(binding, stream::iter([Ok(batch)]))])?;
        let data = rows.try_next().await?.unwrap();
        let list = data.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_offsets(), [0, 3, 3, 3]);
        assert!(list.is_null(1) && list.is_valid(2));
        let r = list.values().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(r.null_count(), 1);
        assert!(r.is_null(1));
        let ids = r.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids.value(0), ids.value(2)), (7, 3));
        if blobs {
            assert_eq!(r.column(1).data_type(), &DataType::Binary);
            for (i, present) in [(2, 0), (3, 1)] {
                let b = r.column(i).as_any().downcast_ref::<StructArray>().unwrap();
                assert!(b.column(present).is_valid(0));
                assert!(b.column(1 - present).is_null(0));
            }
        }
        assert!(rows.try_next().await?.is_none());
    }
    Ok(())
}

/// The list of an output row, or NULL.
type Expected = fn(i64) -> Option<i64>;

/// Row `i` has key `i / 2` and the list `[i]`. Workers send no nested metadata.
fn keyed(rows: i64) -> (Schema, Vec<Result<RecordBatch>>) {
    let item = Ty::Record("Unit".into(), vec![Field::new("id", Ty::Int)]);
    let fields = vec![
        Field::new("k", Ty::Int),
        Field::new("id", Ty::Int),
        Field::new("units", Ty::List(Box::new(item))),
    ];
    let pages = (0..rows).step_by(4096).map(|start| {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(start..rows.min(start + 4096)));
        let keys = Int64Array::from_iter_values((start..rows.min(start + 4096)).map(|i| i / 2));
        let column = Column::new("id", DataType::Int64, false);
        let units = StructArray::new(vec![column].into(), vec![ids.clone()], None);
        let units = ListArray::new(
            Arc::new(Column::new("item", units.data_type().clone(), false)),
            OffsetBuffer::from_lengths(vec![1; ids.len()]),
            Arc::new(units),
            None,
        );
        let columns = [("k", Arc::new(keys) as ArrayRef), ("id", ids), ("units", Arc::new(units))];
        Ok(RecordBatch::try_from_iter(columns).unwrap())
    });
    (fields, pages.collect())
}

fn present(ty: &Ty) -> &Ty {
    if let Ty::Nullable(ty) = ty { ty } else { ty }
}

/// These operators copy list cells one by one, which dropped the metadata of
/// their items: "column types must match schema types".
#[tokio::test]
async fn operators_that_copy_cells_keep_lists_of_records() -> Result<()> {
    // The larger input takes the sorted path of incremental groups.
    for rows in [6, 160_000] {
        let queries: [(&str, Expected, i64); 4] = [
            (
                r#"SELECT id, lag(units) OVER (ORDER BY id) AS units FROM "$in0" ORDER BY id"#,
                |i| i.checked_sub(1).filter(|i| *i >= 0),
                rows,
            ),
            (
                r#"SELECT DISTINCT ON (k) k, units FROM "$in0" ORDER BY k, id DESC"#,
                |i| Some(2 * i + 1),
                rows / 2,
            ),
            (
                r#"SELECT k, first_value(units ORDER BY id) AS units FROM "$in0" GROUP BY k ORDER BY k"#,
                |i| Some(2 * i),
                rows / 2,
            ),
            (
                r#"SELECT k, units FROM "$in0" WHERE id % 2 = 0 GROUP BY k, units ORDER BY k"#,
                |i| Some(2 * i),
                rows / 2,
            ),
        ];
        for (sql, expected, count) in queries {
            if rows > 6 && !sql.contains("GROUP BY") {
                continue;
            }
            for partitioned in [false, true] {
                let mut engine = DataFusion::new(256 << 20, 2)?;
                if partitioned {
                    engine = engine.with_key_partitions("record-lists".into(), Default::default(), None);
                }
                let (fields, pages) = keyed(rows);
                let output = engine.validate_view(sql, &Map::from([("$in0".into(), fields.clone())]))?;
                let query = SqlSpec { incremental: partitioned, ..spec(sql, &["k", "id", "units"]) };
                let result = engine.view(&query, vec![(fields, stream::iter(pages))])?;
                let types =
                    |fields: &Schema| fields.iter().map(|f| present(&f.ty).clone()).collect::<Vec<_>>();
                assert_eq!(types(&tl_sql::logical_schema(result.schema())?), types(&output), "{sql}");
                let mut row = 0;
                for page in result.try_collect::<Vec<_>>().await? {
                    let lists = page.column(1).as_any().downcast_ref::<ListArray>().unwrap();
                    let units = lists.values().as_any().downcast_ref::<StructArray>().unwrap();
                    let ids = units.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    for i in 0..lists.len() {
                        assert_eq!(lists.value_length(i), i32::from(lists.is_valid(i)), "{sql}");
                        let found = lists.is_valid(i).then(|| ids.value(lists.value_offsets()[i] as usize));
                        assert_eq!(found, expected(row), "{sql}, row {row}");
                        row += 1;
                    }
                }
                assert_eq!(row, count, "{sql}");
            }
        }
    }
    Ok(())
}

/// Reused groups and new ones have the same type.
#[tokio::test]
async fn an_edit_replays_only_its_groups_of_record_lists() -> Result<()> {
    let sql = r#"SELECT k, units FROM "$in0" GROUP BY k, units ORDER BY k"#;
    let query = SqlSpec { incremental: true, ..spec(sql, &["k", "id", "units"]) };
    let reused = Arc::new(AtomicU64::new(0));
    let engine = DataFusion::new(64 << 20, 1)?;
    let partitioned = engine.clone().with_key_partitions("record-list-edit".into(), reused.clone(), None);
    let run = async |engine: &DataFusion, rows| {
        let (fields, pages) = keyed(rows);
        engine.view(&query, vec![(fields, stream::iter(pages))])?.try_collect::<Vec<_>>().await
    };
    let rows = |pages: Vec<RecordBatch>| concat_batches(&pages[0].schema(), &pages).unwrap();
    run(&partitioned, 1000).await?;
    assert_eq!(reused.load(Ordering::Relaxed), 0);
    // One more group. Pages of reused and of new groups must join.
    assert_eq!(rows(run(&partitioned, 1001).await?), rows(run(&engine, 1001).await?));
    assert!((900..1001).contains(&reused.load(Ordering::Relaxed)), "{reused:?}");
    Ok(())
}
