//! A blob compares by its content, whether a block holds it or refers to it.
use arrow_array::{
    ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, ListArray, RecordBatch, cast::AsArray,
};
use arrow_schema::{DataType, Field as Column};
use datafusion::arrow::{buffer::OffsetBuffer, util::pretty::pretty_format_batches};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_api::Query;
use tl_core::{Map, Result};
use tl_graph::{Field, TypeSpec};
use tl_sql::{CatalogView, DataFusion, Engine, InputSchema};

const ROWS: [Option<&[u8]>; 7] = [Some(b"a"), Some(b"b"), None, Some(b"a"), Some(b"c"), None, Some(b"b")];

fn descriptor(value: &[u8], hint: u8) -> [u8; 52] {
    let mut id = [hint; 52];
    id[..32].copy_from_slice(blake3::hash(value).as_bytes());
    id[44..].copy_from_slice(&(value.len() as u64).to_le_bytes());
    id
}

/// Which rows are inline. The others are descriptors, and two descriptors of
/// one value never state the same place.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Layout {
    FirstPage,
    Never,
}

fn pages(layout: Layout) -> Vec<RecordBatch> {
    let ids = Int64Array::from_iter_values(0..7);
    [(0, 3), (3, 4)]
        .map(|(start, len)| {
            let rows = &ROWS[start..start + len];
            let body: ArrayRef = if start == 0 && layout == Layout::FirstPage {
                Arc::new(BinaryArray::from_iter(rows))
            } else {
                let files = rows.iter().enumerate().map(|(i, v)| v.map(|v| descriptor(v, (start + i) as u8)));
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(files, 52).unwrap())
            };
            let item = Arc::new(Column::new("item", body.data_type().clone(), true));
            let list = ListArray::new(item, OffsetBuffer::from_lengths(vec![1; len]), body.clone(), None);
            let raw: ArrayRef = Arc::new(BinaryArray::from_iter(rows));
            let item = Arc::new(Column::new("item", DataType::Binary, true));
            let raws = ListArray::new(item, OffsetBuffer::from_lengths(vec![1; len]), raw.clone(), None);
            RecordBatch::try_from_iter_with_nullable([
                ("id", Arc::new(ids.slice(start, len)) as ArrayRef, false),
                ("body", body, true),
                ("raw", raw, true),
                ("bodies", Arc::new(list) as ArrayRef, false),
                ("raws", Arc::new(raws) as ArrayRef, false),
            ])
            .unwrap()
        })
        .into()
}

async fn run(sql: &DataFusion, statement: String, layout: Layout) -> Result<Vec<RecordBatch>> {
    let null = |ty| TypeSpec::Nullable(Box::new(ty));
    let list = |ty| TypeSpec::List(Box::new(null(ty)));
    let fields = vec![
        Field::new("id", TypeSpec::Int),
        Field::new("body", null(TypeSpec::Blob)),
        Field::new("raw", null(TypeSpec::Bytes)),
        Field::new("bodies", list(TypeSpec::Blob)),
        Field::new("raws", list(TypeSpec::Bytes)),
    ];
    let inline = match layout {
        Layout::FirstPage => Map::from([(1, 3), (3, 3)]),
        Layout::Never => Map::new(),
    };
    let schema = InputSchema::stored(fields, 7, &inline)?;
    let view = CatalogView {
        store: tl_run::StoreId("s".into()),
        commit: "c".into(),
        alias: None,
        tables: Map::from([("t".into(), ("root".into(), schema))]),
    };
    let request = Query { statement, parameters: Default::default() };
    let read = move |scan: tl_sql::Scan<'_>| {
        let columns = scan.projection.to_vec();
        stream::iter(pages(layout).into_iter().map(move |page| Ok(page.project(&columns).unwrap())))
    };
    sql.query(request, &[view], read).await?.try_collect().await
}

#[tokio::test]
async fn equal_blobs_match_across_representations() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 2)?;
    for query in [
        "SELECT a.id, b.id AS other FROM t a JOIN t b ON a.# = b.# ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM t a LEFT JOIN t b ON a.# = b.# AND a.id < b.id ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM t a JOIN t b ON a.# IS NOT DISTINCT FROM b.# ORDER BY 1, 2",
        "SELECT a.id, b.id AS other, a.# <> b.# AS r FROM t a CROSS JOIN t b ORDER BY 1, 2",
        "SELECT count(DISTINCT #) AS n, count(#) AS m FROM t",
        "SELECT min(id) AS id, count(*) AS n FROM t GROUP BY # ORDER BY 1",
        "SELECT min(id) AS id, count(*) AS n FROM t GROUP BY # HAVING # IS NOT NULL ORDER BY 1",
        "SELECT min(id) AS id, count(*) AS n, # IS NULL AS r FROM t GROUP BY ROLLUP(#) ORDER BY 1, 2",
        "SELECT count(*) AS n, count(x) AS m FROM (SELECT DISTINCT # AS x FROM t) s",
        "SELECT count(*) AS n FROM (SELECT # FROM t WHERE id < 3 UNION SELECT # FROM t WHERE id > 2) s",
        "SELECT count(*) AS n FROM (SELECT # FROM t WHERE id < 3 INTERSECT SELECT # FROM t WHERE id > 2) s",
        "SELECT count(*) AS n FROM (SELECT # FROM t WHERE id > 2 EXCEPT SELECT # FROM t WHERE id < 3) s",
        "SELECT id FROM t WHERE # IN (SELECT # FROM t WHERE id = 3) ORDER BY 1",
        "SELECT id FROM t WHERE # NOT IN (SELECT # FROM t WHERE id = 3) ORDER BY 1",
        "SELECT id, # IN (SELECT # FROM t WHERE id = 6) AS r FROM t ORDER BY 1",
        "SELECT id FROM t a WHERE EXISTS (SELECT 1 FROM t b WHERE b.# = a.# AND b.id = 6) ORDER BY 1",
        "SELECT id, row_number() OVER (PARTITION BY # ORDER BY id) AS r FROM t ORDER BY 1",
        "SELECT id FROM t a WHERE a.# = ANY (SELECT b.# FROM t b WHERE id = 3) ORDER BY 1",
        "SELECT id FROM t a WHERE a.# <> ALL (SELECT b.# FROM t b WHERE id = 3) ORDER BY 1",
        "SELECT a.id, b.id AS other, a.# IS DISTINCT FROM b.# AS r FROM t a CROSS JOIN t b ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM t a CROSS JOIN t b WHERE a.# IN (b.#) ORDER BY 1, 2",
        "SELECT a.id, b.id AS other, CASE a.# WHEN b.# THEN 1 ELSE 0 END AS r FROM t a CROSS JOIN t b ORDER BY 1, 2",
        "SELECT a.id, b.id AS other, nullif(a.#, b.#) IS NULL AS r FROM t a CROSS JOIN t b ORDER BY 1, 2",
        "SELECT a.id, b.id AS other FROM t a JOIN t b ON a.#s = b.#s ORDER BY 1, 2",
        "SELECT min(id) AS id, count(*) AS n FROM t GROUP BY #s ORDER BY 1",
    ] {
        for layout in [Layout::FirstPage, Layout::Never] {
            let blobs = run(&sql, query.replace("#s", "bodies").replace('#', "body"), layout).await?;
            let bytes = run(&sql, query.replace("#s", "raws").replace('#', "raw"), layout).await?;
            let [blobs, bytes] = [blobs, bytes].map(|rows| pretty_format_batches(&rows).unwrap().to_string());
            assert_eq!(blobs, bytes, "{layout:?}: {query}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_group_returns_one_of_its_blobs() -> Result<()> {
    let sql = DataFusion::new(32 << 20, 2)?;
    for query in [
        "SELECT body, min(id) AS id FROM t GROUP BY body ORDER BY 2",
        "SELECT body, id FROM (SELECT DISTINCT body, 0 AS id FROM t) s",
    ] {
        let (mut found, mut referenced) = (Vec::new(), Vec::<Option<[u8; 32]>>::new());
        for page in run(&sql, query.into(), Layout::FirstPage).await? {
            let pair = page.column(0).as_struct();
            for row in 0..page.num_rows() {
                let (inline, file) =
                    (pair.column(0).as_binary::<i32>(), pair.column(1).as_fixed_size_binary());
                found.push(match (inline.iter().nth(row).unwrap(), file.iter().nth(row).unwrap()) {
                    (Some(value), None) => Some(*blake3::hash(value).as_bytes()),
                    (None, Some(file)) => Some(file[..32].try_into().unwrap()),
                    (None, None) => None,
                    _ => panic!("two representations in one row"),
                });
            }
        }
        for page in run(&sql, query.into(), Layout::Never).await? {
            let tag = page.schema().field(0).metadata().get("tensorlane.type").cloned();
            assert_eq!(tag.as_deref(), Some(r#""Blob""#), "{query}");
            let files = page.column(0).as_fixed_size_binary();
            referenced.extend(files.iter().map(|file| file.map(|file| file[..32].try_into().unwrap())));
        }
        found.sort();
        referenced.sort();
        let mut expected: Vec<_> = [None, Some(b"a"), Some(b"b"), Some(b"c")]
            .map(|value| value.map(|value| *blake3::hash(value).as_bytes()))
            .into();
        expected.sort();
        assert_eq!(found, expected, "{query}");
        assert_eq!(referenced, expected, "{query}");
    }
    Ok(())
}
