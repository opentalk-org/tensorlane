//! DataFusion filters pushed into stored scans skip blocks by trusted Int64
//! extrema only. Every query must equal the same query without pruning.
use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, cast::AsArray,
};
use futures::TryStreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tl_api::Query;
use tl_core::{Hash, Map, Result};
use tl_graph::{Field, LineageId, TargetPort, TypeSpec as Ty};
use tl_pack::{ArtifactReader, Scoped};
use tl_sql::{CatalogView, DataFusion, PreparedQuery};
use tl_storage::Local;
use tl_store::{Edit, Editable, Store};

const ROWS: i64 = 20_000;

fn fields() -> Vec<Field> {
    let mut id = Field::new("id", Ty::Int);
    id.key = true;
    vec![
        id,
        Field::new("n", Ty::Nullable(Box::new(Ty::Int))),
        Field::new("s", Ty::Str),
        Field::new("ts", Ty::Timestamp),
    ]
}

fn rows() -> RecordBatch {
    // `id` ascends, so its block extrema are tight; `n` is NULL on every
    // seventh row and otherwise tracks `id`.
    let n = (0..ROWS).map(|i| (i % 7 != 0).then_some(i));
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(0..ROWS)) as ArrayRef),
        ("n", Arc::new(Int64Array::from_iter(n)) as ArrayRef),
        ("s", Arc::new(StringArray::from_iter_values((0..ROWS).map(|i| format!("k{i}")))) as ArrayRef),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from_iter_values((0..ROWS).map(|i| i * 1_000_000)))
                as ArrayRef,
        ),
    ])
    .unwrap()
}

struct Fixture {
    _temp: tempfile::TempDir,
    store: Store<Local>,
    views: Vec<CatalogView>,
}

async fn fixture() -> Result<(Fixture, LineageId)> {
    let temp = tempfile::tempdir().unwrap();
    let (fs, _) = Local::open(temp.path().join("objects"), 2, 32 << 20)?;
    let store = Store::create(temp.path().join("catalog"), fs)?;
    let id = LineageId("data".into());
    let root = store.tables().ingest(&id, &fields(), &rows()).await?;
    let commit = store.history().put_source(&store.head("main")?, &id, &root)?;
    let views = vec![view(&store, commit, root.content)];
    Ok((Fixture { _temp: temp, store, views }, id))
}

fn view(store: &Store<Local>, commit: String, root: Hash) -> CatalogView {
    CatalogView {
        store: store.store().clone(),
        alias: None,
        commit,
        tables: Map::from([("data".into(), (root, fields().into()))]),
    }
}

/// Rows rendered in output order, plus the number of stored blocks read.
async fn run(f: &Fixture, sql: &str, pruned: bool) -> Result<(Vec<String>, usize, u64)> {
    let db = DataFusion::new(64 << 20, 2)?;
    let request = PreparedQuery::parse(&Query { statement: sql.into(), parameters: Default::default() })?;
    let blocks = Arc::new(AtomicUsize::new(0));
    let (reader, counter) = (f.store.clone(), blocks.clone());
    let before = f.store.traffic().bytes_read;
    let output = db.query_pruned(request, &f.views, move |scan, prune| {
        let counter = counter.clone();
        let stream = if pruned { reader.scan_pruned(scan, prune) } else { reader.scan(scan) };
        stream.inspect_ok(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
        })
    })?;
    let batches = output.try_collect::<Vec<_>>().await?;
    let mut lines = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells = batch.columns().iter().map(|c| cell(c.as_ref(), row));
            lines.push(cells.collect::<Vec<_>>().join("|"));
        }
    }
    Ok((lines, blocks.load(Ordering::Relaxed), f.store.traffic().bytes_read - before))
}

// Render one cell without an extra formatting dependency.
fn cell(column: &dyn Array, row: usize) -> String {
    if column.is_null(row) {
        return "NULL".into();
    }
    if let Some(ints) = column.as_primitive_opt::<arrow_array::types::Int64Type>() {
        return ints.value(row).to_string();
    }
    if let Some(text) = column.as_string_opt::<i32>() {
        return text.value(row).into();
    }
    if let Some(ts) = column.as_primitive_opt::<arrow_array::types::TimestampMicrosecondType>() {
        return ts.value(row).to_string();
    }
    format!("{:?}", column.slice(row, 1))
}

async fn compare(f: &Fixture, sql: &str) -> Result<(usize, usize, u64, u64, usize)> {
    let (expected, all, all_bytes) = run(f, sql, false).await?;
    let (actual, read, bytes) = run(f, sql, true).await?;
    assert_eq!(actual, expected, "{sql}");
    eprintln!("{sql}\n  rows {} blocks {read}/{all} bytes {bytes}/{all_bytes}", expected.len());
    Ok((read, all, bytes, all_bytes, expected.len()))
}

#[tokio::test]
async fn pushed_filters_skip_blocks_without_changing_results() -> Result<()> {
    let (f, _) = fixture().await?;
    let pruned = [
        "SELECT id, n, s FROM data WHERE id = 12345",
        "SELECT id FROM data WHERE id < 50 OR id >= 19990 ORDER BY id",
        "SELECT id, s FROM data WHERE id BETWEEN 4000 AND 4010 ORDER BY id",
        "SELECT id FROM data WHERE id IN (7, 15000, NULL) ORDER BY id",
        "SELECT id, n FROM data WHERE n > 19980 ORDER BY id",
        "SELECT id, s FROM data WHERE s = 'k17000' AND id >= 16000",
        "SELECT count(*) AS c FROM data WHERE 100 > id",
        "WITH hot AS (SELECT id, s FROM data WHERE id >= 19900)
         SELECT a.id, b.s FROM hot a JOIN hot b ON a.id = b.id WHERE a.id < 19950 ORDER BY a.id",
        "SELECT a.id, b.n FROM data a JOIN data b ON a.id = b.id WHERE a.id <= 30 ORDER BY a.id",
    ];
    for sql in pruned {
        // Bytes are logged, not asserted: narrow columns of adjacent blocks
        // share one coalesced range read, so skipping blocks may not shrink it.
        let (read, all, _, _, _) = compare(&f, sql).await?;
        assert!(read < all, "{sql} did not prune: {read}/{all}");
    }
    // Shapes that prune only partly (or not at all) must still be correct.
    for sql in [
        "SELECT id FROM data WHERE n IS NULL AND id > 19950 ORDER BY id",
        "SELECT count(*) AS c FROM data WHERE id NOT IN (1, 2, 3)",
        "SELECT count(*) AS c FROM data WHERE NOT (id > 10)",
        "SELECT count(*) AS c FROM data WHERE id > 9223372036854775807",
        "SELECT count(*) AS c FROM data WHERE id > 5.5",
        "SELECT count(*) AS c FROM data WHERE id < 5 OR s = 'k19999'",
        "SELECT count(*) AS c FROM data WHERE ts >= TIMESTAMP '1970-01-01 05:30:00'",
    ] {
        compare(&f, sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn edited_columns_are_never_pruned_by_stale_bounds() -> Result<()> {
    let (mut f, id) = fixture().await?;
    // Write a value far outside block 2's original id range.
    let target = TargetPort { node: id.clone(), port: None };
    let values =
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![-5])) as ArrayRef)]).unwrap();
    let edit = Edit::Replace { block: 2, column: 1, positions: vec![3], values };
    let commit = f.store.edit(f.store.head("main")?, target, edit).await?;
    let root = f.store.history().snapshot(&commit)?.nodes[&id].tables[""].root.clone().unwrap();
    f.views = vec![view(&f.store, commit, root.content)];
    let (_, _, _, _, rows) = compare(&f, "SELECT id, n FROM data WHERE n = -5").await?;
    assert_eq!(rows, 1);
    compare(&f, "SELECT id, n FROM data WHERE n < 0 OR id = 3").await?;
    Ok(())
}

#[tokio::test]
async fn count_only_scans_keep_cardinality() -> Result<()> {
    let (f, _) = fixture().await?;
    let (lines, _, _) = run(&f, "SELECT count(*) AS c FROM data", true).await?;
    assert_eq!(lines, vec![ROWS.to_string()]);
    let (read, all, _, _, _) = compare(&f, "SELECT count(*) AS c FROM data WHERE id >= 19000").await?;
    assert!(read >= 1 && read < all);
    Ok(())
}
