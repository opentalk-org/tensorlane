//! Blobs inside records and lists follow the same rules as a blob column.
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, ListArray, RecordBatch, StructArray,
    cast::AsArray,
};
use datafusion::arrow::{
    buffer::OffsetBuffer,
    datatypes::{DataType, Field as Column},
    util::pretty::pretty_format_batches,
};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Error, Map, Result};
use tl_graph::{Field, Schema, TypeSpec};
use tl_sql::{CatalogView, DataFusion, Engine};

const TAG: &str = r#""Blob""#;

/// The content at places which differ in every row.
fn files(values: [&[u8]; 3]) -> ArrayRef {
    let ids = values.into_iter().zip(1u8..).map(|(value, place)| {
        let mut id = [place; 52];
        id[..32].copy_from_slice(blake3::hash(value).as_bytes());
        id[44..].copy_from_slice(&(value.len() as u64).to_le_bytes());
        id
    });
    Arc::new(FixedSizeBinaryArray::try_from_iter(ids).unwrap())
}

fn numbers(values: [i64; 3]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

async fn run(sql: &DataFusion, statement: &str, table: &(Schema, RecordBatch)) -> Result<Vec<RecordBatch>> {
    let view = CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([("t".into(), ("root".into(), table.0.clone().into()))]),
    };
    let request = Query { statement: statement.into(), parameters: Default::default() };
    let batch = table.1.clone();
    let read = move |scan: tl_sql::Scan<'_>| stream::iter([Ok(batch.project(scan.projection).unwrap())]);
    sql.query(request, &[view], read).await?.try_collect().await
}

/// `b` names an integer at the top and a blob in the record.
fn records() -> (Schema, RecordBatch) {
    let members = vec![Field::new("b", TypeSpec::Blob), Field::new("raw", TypeSpec::Int)];
    let fields = vec![
        Field::new("id", TypeSpec::Int),
        Field::new("b", TypeSpec::Int),
        Field::new("r", TypeSpec::Record("Entry".into(), members)),
    ];
    let record = StructArray::from(vec![
        (Arc::new(Column::new("b", DataType::FixedSizeBinary(52), false)), files([b"a", b"b", b"a"])),
        (Arc::new(Column::new("raw", DataType::Int64, false)), numbers([1, 2, 1])),
    ]);
    let batch = RecordBatch::try_from_iter([
        ("id", numbers([0, 1, 2])),
        ("b", numbers([5, 6, 7])),
        ("r", Arc::new(record) as ArrayRef),
    ]);
    (fields, batch.unwrap())
}

#[tokio::test]
async fn an_operation_on_a_nested_blob_never_reads_its_descriptor() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    for (query, reason) in [
        ("SELECT id, length(t.r.b) AS n FROM t", "from physical type Struct"),
        ("SELECT id, length(r.b) AS n FROM t", "from physical type Struct"),
        ("SELECT id, substr(r.b, 1, 2) AS p FROM t", "requires String, but received Struct"),
    ] {
        match run(&sql, query, &records()).await {
            Err(Error::Schema(message)) => assert!(message.contains(reason), "{query}: {message}"),
            other => panic!("{query} read descriptor bytes: {other:?}"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn nested_blobs_compare_by_content() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 2)?;
    for query in [
        "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.r.# = y.r.# ORDER BY 1, 2",
        "SELECT x.id, y.id AS other, x.r.# <> y.r.# AS n FROM t x CROSS JOIN t y ORDER BY 1, 2",
        "SELECT min(id) AS id, count(*) AS n FROM t GROUP BY r.# ORDER BY 1",
        "SELECT count(DISTINCT r.#) AS n FROM t",
        "SELECT id FROM t x WHERE x.r.# = ANY (SELECT y.r.# FROM t y WHERE y.id = 2) ORDER BY 1",
        // Without `#` both runs state the same: whole records.
        "SELECT min(id) AS id, count(*) AS n FROM t GROUP BY r ORDER BY 1",
    ] {
        let blobs = run(&sql, &query.replace('#', "b"), &records()).await?;
        let numbers = run(&sql, &query.replace('#', "raw"), &records()).await?;
        let [blobs, numbers] = [blobs, numbers].map(|rows| pretty_format_batches(&rows).unwrap().to_string());
        assert_eq!(blobs, numbers, "{query}");
    }
    let groups = run(&sql, "SELECT count(*) AS n FROM t GROUP BY r ORDER BY 1", &records()).await?;
    let counts: Vec<_> = groups
        .iter()
        .flat_map(|g| g.column(0).as_primitive::<arrow_array::types::Int64Type>().values())
        .collect();
    assert_eq!(counts, [&1, &2]);
    Ok(())
}

#[tokio::test]
async fn choices_between_blob_lists_keep_the_tag_on_the_item() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let list = |values, optional| -> ArrayRef {
        let item = Arc::new(Column::new("item", DataType::FixedSizeBinary(52), optional));
        Arc::new(ListArray::new(item, OffsetBuffer::from_lengths([1; 3]), values, None))
    };
    let blobs = |item| TypeSpec::List(Box::new(item));
    // Items that may be null and items that may not meet in a common type.
    let optional = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let fields = vec![
        Field::new("id", TypeSpec::Int),
        Field::new("x", blobs(TypeSpec::Blob)),
        Field::new("y", blobs(TypeSpec::Blob)),
        Field::new("z", blobs(optional)),
    ];
    let columns = [
        ("id", numbers([0, 1, 2])),
        ("x", list(files([b"a", b"b", b"c"]), false)),
        ("y", list(files([b"d"; 3]), false)),
        ("z", list(files([b"e"; 3]), true)),
    ];
    let table = (fields, RecordBatch::try_from_iter(columns).unwrap());
    for (choice, first) in [
        ("CASE WHEN id = 0 THEN x ELSE y END", b"a"),
        ("CASE WHEN id = 0 THEN x END", b"a"),
        ("COALESCE(y, x)", b"d"),
        ("COALESCE(NULL, x)", b"a"),
        ("CASE WHEN id = 1 THEN NULL ELSE x END", b"a"),
        ("CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN z ELSE x END", b"a"),
        ("COALESCE(CASE WHEN id = 1 THEN NULL ELSE x END, z)", b"a"),
        ("CASE WHEN id = 0 THEN x ELSE z END", b"a"),
        ("CASE WHEN id = 1 THEN x ELSE z END", b"e"),
        ("COALESCE(x, z)", b"a"),
        ("COALESCE(z, x)", b"e"),
    ] {
        let pages = run(&sql, &format!("SELECT {choice} AS v FROM t ORDER BY id"), &table).await?;
        let schema = pages[0].schema();
        let DataType::List(item) = schema.field(0).data_type() else { panic!("{choice}: lost the list") };
        assert_eq!(item.metadata().get("tensorlane.type").map(String::as_str), Some(TAG), "{choice}");
        assert_eq!(item.data_type(), &DataType::FixedSizeBinary(52), "{choice}");
        let value = pages[0].column(0).as_list::<i32>().value(0);
        assert_eq!(&value.as_fixed_size_binary().value(0)[..32], blake3::hash(first).as_bytes());
    }
    Ok(())
}

/// A record that looks like the pair of representations is still a record.
#[tokio::test]
async fn a_record_of_bytes_and_a_blob_is_not_a_blob() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 1)?;
    let null = |ty| TypeSpec::Nullable(Box::new(ty));
    let members =
        vec![Field::new("inline", null(TypeSpec::Bytes)), Field::new("descriptor", null(TypeSpec::Blob))];
    let record = StructArray::from(vec![
        (
            Arc::new(Column::new("inline", DataType::Binary, true)),
            Arc::new(BinaryArray::from(vec![b"a".as_slice(), b"b", b"a"])) as ArrayRef,
        ),
        (Arc::new(Column::new("descriptor", DataType::FixedSizeBinary(52), true)), files([b"x", b"x", b"y"])),
    ]);
    let fields = vec![Field::new("r", TypeSpec::Record("Pair".into(), members))];
    let table = (fields, RecordBatch::try_from_iter([("r", Arc::new(record) as ArrayRef)]).unwrap());
    // As a blob, rows 0 and 2 would both be the inline value `a`.
    let pages = run(&sql, "SELECT count(*) AS n FROM (SELECT DISTINCT r FROM t) AS s", &table).await?;
    assert_eq!(pages[0].column(0).as_primitive::<arrow_array::types::Int64Type>().value(0), 3);
    let pages = run(&sql, "SELECT CASE WHEN true THEN r END AS r FROM t", &table).await?;
    let pair = pages[0].column(0).as_struct();
    assert_eq!(pair.column_names(), ["inline", "descriptor"]);
    assert_eq!(pair.column(1).null_count(), 0);
    Ok(())
}
