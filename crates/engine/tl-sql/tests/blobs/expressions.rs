//! Blob-valued expressions must preserve logical type and row-level representation.
//! The first input pair deliberately contains identical bytes in unrelated layouts.
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StructArray,
    builder::FixedSizeBinaryBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field as Column};
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, Schema, SqlSpec, TypeSpec};
use tl_sql::{Batches, CatalogView, DataFusion, Engine, InputSchema, Logical, View};

const SELECT: &str = r#"
WITH aliases AS (SELECT id, raw AS a, other AS b FROM "$in0")
SELECT id,
       CASE WHEN id=0 THEN a ELSE b END AS chosen,
       COALESCE(b,a) AS prefer_b,
       COALESCE(a,b) AS prefer_a,
       CASE WHEN id=2 THEN COALESCE(a,b) ELSE COALESCE(b,a) END AS nested
  FROM aliases ORDER BY id"#;
const NAMES: [&str; 4] = ["chosen", "prefer_b", "prefer_a", "nested"];

fn fields(output: bool, bytes: bool) -> Schema {
    let names = if output { NAMES.as_slice() } else { &["raw", "other"] };
    let ty = TypeSpec::Nullable(Box::new(if bytes { TypeSpec::Bytes } else { TypeSpec::Blob }));
    let mut fields = vec![Field::new("id", TypeSpec::Int)];
    fields.extend(names.iter().map(|name| Field::new(*name, ty.clone())));
    fields
}

#[test]
fn logical_expressions_preserve_blob_and_bytes() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    for bytes in [true, false] {
        let inputs = Map::from([("$in0".into(), fields(false, bytes))]);
        let request = Query { statement: SELECT.into(), parameters: Default::default() };
        assert_eq!(tl_sql::validate_view(SELECT, &inputs)?, fields(true, bytes));
        assert_eq!(sql.describe(&request, &inputs)?, fields(true, bytes));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Bytes,
    Inline,
    Files,
    InlineFirst,
    FilesFirst,
    SplitBlocks,
}

impl Layout {
    fn stored(self) -> Result<InputSchema> {
        let counts = match self {
            Self::Bytes | Self::Files => Map::new(),
            Self::Inline => Map::from([(1, 4), (2, 4)]),
            Self::InlineFirst => Map::from([(1, 4)]),
            Self::FilesFirst => Map::from([(2, 4)]),
            Self::SplitBlocks => Map::from([(1, 2), (2, 2)]),
        };
        InputSchema::stored(fields(false, self == Self::Bytes), 4, &counts)
    }

    fn check_field(self, column: &Column) {
        assert!(column.is_nullable());
        let tag = column.metadata().get("tensorlane.type");
        if self == Self::Bytes {
            assert!(tag.is_none());
        } else {
            assert_eq!(
                serde_json::from_str::<TypeSpec>(tag.expect("lost Blob tag")).unwrap(),
                TypeSpec::Blob
            );
        }
        let ty = column.data_type();
        match self {
            Self::Bytes | Self::Inline => assert_eq!(ty, &DataType::Binary),
            Self::Files => assert_eq!(ty, &DataType::FixedSizeBinary(52)),
            Self::InlineFirst | Self::FilesFirst | Self::SplitBlocks => {
                let DataType::Struct(branches) = ty else { panic!("missing branches for {ty}") };
                assert_eq!(branches.len(), 2);
                assert_eq!(branches[0].as_ref(), &Column::new("__tl_inline", DataType::Binary, true));
                assert_eq!(
                    branches[1].as_ref(),
                    &Column::new("__tl_descriptor", DataType::FixedSizeBinary(52), true)
                );
            }
        }
    }

    // True selects the inline child, false a file descriptor.
    fn formats(self) -> [(bool, bool); 4] {
        match self {
            Self::Bytes | Self::Inline => [(true, true); 4],
            Self::Files => [(false, false); 4],
            Self::InlineFirst => [(true, false); 4],
            Self::FilesFirst => [(false, true); 4],
            Self::SplitBlocks => [(true, true), (true, true), (false, false), (false, false)],
        }
    }
}

type Cell = Option<(bool, &'static [u8])>;

fn inputs(layout: Layout) -> ([Cell; 4], [Cell; 4]) {
    let [(a, b), _, (c, d), (e, _)] = layout.formats();
    let raw: [Cell; 4] = [
        Some((a, &[7; 52])),
        None,
        Some((c, if c { &[] } else { &[8; 52] })),
        Some((e, if e { b"other" } else { &[9; 52] })),
    ];
    let other: [Cell; 4] = [Some((b, &[7; 52])), None, Some((d, &[7; 52])), None];
    (raw, other)
}

fn column(input: &[Cell]) -> ArrayRef {
    let inline = input[0].unwrap().0;
    assert!(input.iter().flatten().all(|(flag, _)| *flag == inline));
    if inline {
        return Arc::new(BinaryArray::from_iter(input.iter().map(|v| v.map(|(_, bytes)| bytes))));
    }
    let mut file = FixedSizeBinaryBuilder::new(52);
    for value in input {
        if let Some((_, bytes)) = value {
            file.append_value(bytes).unwrap();
        } else {
            file.append_null();
        }
    }
    Arc::new(file.finish())
}

fn batches(layout: Layout) -> Vec<RecordBatch> {
    let (a, b) = inputs(layout);
    let count = if layout == Layout::SplitBlocks { 2 } else { 4 };
    (0..4)
        .step_by(count)
        .map(|start| {
            let slice = start..start + count;
            let ids = Int64Array::from_iter_values(slice.clone().map(|i| i as i64));
            RecordBatch::try_from_iter([
                ("id", Arc::new(ids) as ArrayRef),
                ("raw", column(&a[slice.clone()])),
                ("other", column(&b[slice])),
            ])
            .unwrap()
        })
        .collect()
}

fn inspect(array: &ArrayRef, index: usize, expected: Cell) {
    assert_eq!(array.is_null(index), expected.is_none());
    if let Some(pair) = array.as_any().downcast_ref::<StructArray>() {
        for (slot, child) in pair.columns().iter().enumerate() {
            inspect(child, index, expected.filter(|(inline, _)| *inline == (slot == 0)));
        }
    } else if let Some((inline, data)) = expected {
        let actual = if inline {
            array.as_any().downcast_ref::<BinaryArray>().unwrap().value(index)
        } else {
            array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(index)
        };
        assert_eq!(actual, data);
    }
}

async fn check(mut rows: Batches, layout: Layout, reads: &AtomicUsize) -> Result<()> {
    let schema = rows.schema().clone();
    assert_eq!(schema.fields().len(), 5);
    assert_eq!(schema.field(0).name(), "id");
    for (field, name) in schema.fields()[1..].iter().zip(NAMES) {
        assert_eq!(field.name(), name);
        layout.check_field(field);
    }
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    let (a, b) = inputs(layout);
    let expected = [
        [a[0], None, b[2], None],
        [b[0], None, b[2], a[3]],
        [a[0], None, a[2], a[3]],
        [b[0], None, a[2], a[3]],
    ];
    let mut row = 0;
    while let Some(batch) = rows.try_next().await? {
        assert_eq!(batch.schema_ref(), &schema);
        let id = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        for index in 0..batch.num_rows() {
            assert!(id.is_valid(index));
            assert_eq!(id.value(index), row as i64);
            for (column, values) in expected.iter().enumerate() {
                inspect(batch.column(column + 1), index, values[row]);
            }
            row += 1;
        }
    }
    assert_eq!(row, 4);
    assert!(reads.load(Ordering::SeqCst) > 0);
    Ok(())
}

async fn ordered(layout: Layout) -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let spec = SqlSpec {
        query: SELECT.into(),
        incremental: false,
        computed_filter: false,
        mask: false,
        aligned: false,
        columns: vec![vec!["id".into(), "raw".into(), "other".into()]],
        volatile: false,
        provenance: Default::default(),
        system_inputs: Default::default(),
    };
    let reads = Arc::new(AtomicUsize::new(0));
    let polls = reads.clone();
    let input = stream::iter(batches(layout).into_iter().map(Ok)).inspect(move |_| {
        polls.fetch_add(1, Ordering::SeqCst);
    });
    let rows = sql.view(&spec, vec![(layout.stored()?, input)])?;
    check(rows, layout, &reads).await
}

async fn interactive(layout: Layout) -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let view = CatalogView {
        store: tl_run::StoreId("project".into()),
        commit: "current".into(),
        alias: None,
        tables: Map::from([("$in0".into(), ("root".into(), layout.stored()?))]),
    };
    let reads = Arc::new(AtomicUsize::new(0));
    let opened = reads.clone();
    let request = Query { statement: SELECT.into(), parameters: Default::default() };
    let rows = sql
        .query(request, &[view], move |scan| {
            assert_eq!(scan.root, "root");
            opened.fetch_add(1, Ordering::SeqCst);
            let projected: Vec<Result<_>> = batches(layout)
                .into_iter()
                .map(|batch| Ok(batch.project(scan.projection).unwrap()))
                .collect();
            stream::iter(projected)
        })
        .await?;
    check(rows, layout, &reads).await
}

macro_rules! layout {
    ($name:ident, $layout:ident) => {
        mod $name {
            use super::*;

            #[tokio::test]
            async fn pipeline_expressions() -> Result<()> {
                ordered(Layout::$layout).await
            }

            #[tokio::test]
            async fn interactive_expressions() -> Result<()> {
                interactive(Layout::$layout).await
            }
        }
    };
}

layout!(ordinary_bytes, Bytes);
layout!(inline_only, Inline);
layout!(files_only, Files);
layout!(inline_left, InlineFirst);
layout!(files_left, FilesFirst);
layout!(mixed_blocks, SplitBlocks);

#[test]
fn explicit_and_implicit_null_branches_preserve_blob_identity() -> Result<()> {
    for bytes in [false, true] {
        let inputs = Map::from([("$in0".into(), fields(false, bytes))]);
        let expected = fields(true, bytes)[1].clone();
        for expression in [
            "CASE WHEN id = 0 THEN raw ELSE NULL END",
            "CASE WHEN id = 0 THEN NULL ELSE raw END",
            "CASE WHEN id = 0 THEN raw END",
            "COALESCE(NULL, raw)",
            "COALESCE(((NULL)), raw, (NULL))",
        ] {
            let text = format!(r#"SELECT {expression} AS chosen FROM "$in0""#);
            let actual = tl_sql::validate_view(&text, &inputs)?;
            assert_eq!(actual, std::slice::from_ref(&expected), "{expression}");
        }
    }
    Ok(())
}
