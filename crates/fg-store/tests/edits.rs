//! Updates and literal sync re-insert rows into a new fragment and carry their cells there as one
//! run, in the same version as the delete. Which cells are carried is `edit_rules`.

use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, StringArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::{formats::CellRun, ids::FileId, ids::Key, ids::RowAddr, ids::TableId};
use fg_store::tables::{self, Carry, Change, FileKind, Reinsert};
use fg_store::{catalog::Catalog, cellrun_io, objstore::Store, sql};
use fg_testkit::TempStore;
use std::sync::Arc;

/// Rows `(_id, _pos, x)`.
fn rows(rows: &[(&str, [i64; 2], i64)]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0)));
    let pos = rows.iter().map(|r| Some(r.1.map(Some)));
    let pos: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(pos));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2)));
    RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("x", x)]).unwrap()
}

#[allow(dead_code)] // `.0` keeps the temp dir alive.
struct Env(TempStore, Store, Catalog, TableId);

/// Table `t`: fragment 16 holds `ids` at `[1, i]` with `x = i + 1`, and run 17 holds committed
/// cells `w = 100 (i + 1)` of a recipe that does not read `x`.
async fn table(ids: &[&str]) -> Env {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let path = s.dir.path().join("catalog.sqlite");
    let catalog = Catalog::open(path.to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    let mut data = vec![];
    for (i, id) in (0..).zip(ids) {
        data.push((*id, [1, i], i + 1));
    }
    let n = data.len() as i64;
    let run = CellRun {
        fragment: FileId(16),
        column: "w".into(),
        op_key: Key([7; 16]),
        recipe: Default::default(),
        offsets: (0..n as u32).collect(),
        keys: (0..n).map(|i| Key([i as u8; 16])).collect(),
        failed: vec![],
        values: Arc::new(Int64Array::from_iter_values((1..=n).map(|x| 100 * x))),
        value_meta: Default::default(),
    };
    catalog.set_recipe(t, "w", run.op_key, &Default::default()).await.unwrap();
    let data = tables::write_fragment(&store, t, FileId(16), &rows(&data)).await;
    let cells = cellrun_io::write(&store, t, FileId(17), &run).await;
    let change = Change { table: t, files: vec![data.unwrap(), cells.unwrap()], deletes: vec![], job: None };
    tables::commit(&store, &catalog, &[change]).await.unwrap();
    Env(s, store, catalog, t)
}

/// Re-inserts `rows` for rows `delete` of fragment 16, carrying `w` of `(old offset, new row)`.
/// Checks that it makes one version and writes fragment 19 and one cell run on it.
async fn reinsert(e: &Env, delete: &[u32], rows: RecordBatch, carry: &[(u32, u32)]) {
    let before = e.2.head(e.3).await.unwrap().unwrap();
    let at = |offset| RowAddr::new(FileId(16), offset);
    let (delete, ids) = (delete.iter().map(|&o| at(o)).collect(), 19..30);
    let mut edit = Reinsert { table: e.3, delete, rows, carry: vec![], ids, index: vec![] };
    for &(o, to) in carry {
        let (from, column) = (at(o), "w".to_owned());
        edit.carry.push(Carry { from, to, column });
    }
    let written = tables::reinsert(&e.1, &e.2, edit).await.unwrap();
    assert_eq!(e.2.head(e.3).await.unwrap(), Some(before + 1));
    let [data, cells] = &written[..] else { panic!("{written:?}") };
    assert!(matches!(data.kind, FileKind::Fragment));
    assert_eq!((data.id, cells.fragment()), (FileId(19), FileId(19)));
}

async fn rows_now(e: &Env) -> Vec<String> {
    let q = "SELECT concat(_id, ':', x, ':', w) FROM t ORDER BY _pos";
    let mut out = vec![];
    for b in sql::query(&e.1, &e.2, q).await.unwrap() {
        let col = b.column(0).as_string::<i32>();
        out.extend(col.iter().map(|v| v.unwrap().to_owned()));
    }
    out
}

#[tokio::test]
async fn update_reinserts_carried_cells_in_one_version() {
    let e = table(&["a", "b", "c"]).await;
    reinsert(&e, &[1], rows(&[("b", [1, 1], 5)]), &[(1, 0)]).await;
    assert_eq!(rows_now(&e).await, ["a:1:100", "b:5:200", "c:3:300"]);
}

#[tokio::test]
async fn literal_sync_reinserts_the_suffix_in_one_version() {
    let e = table(&["a", "b", "c", "d"]).await;
    // The literal becomes a, b, X, c, d: rows from k = 2 on are deleted and re-inserted after b.
    let suffix = rows(&[("X", [2, 0], 9), ("c", [2, 1], 3), ("d", [2, 2], 4)]);
    reinsert(&e, &[2, 3], suffix, &[(2, 1), (3, 2)]).await;
    let after = ["a:1:100", "b:2:200", "X:9:", "c:3:300", "d:4:400"];
    assert_eq!(rows_now(&e).await, after);
}

#[tokio::test]
async fn a_renamed_field_reads_the_same_files() {
    let e = table(&["a", "b"]).await;
    let lance = e.2.head_row(e.3).await.unwrap().unwrap().lance;
    let renamed = tables::rename_field(&e.1, e.3, lance, "x", Some("z")).await.unwrap();
    let at = [RowAddr::new(FileId(16), 1)];
    let z = tables::take(&e.1, e.3, renamed, &at, &["z"]).await.unwrap();
    assert_eq!((renamed, z.column(0).as_primitive::<Int64Type>().values().to_vec()), (lance + 1, vec![2]));
    assert!(tables::take(&e.1, e.3, renamed, &at, &["x"]).await.is_err(), "the old name is gone");
    let dropped = tables::rename_field(&e.1, e.3, renamed, "z", None).await.unwrap();
    assert!(tables::take(&e.1, e.3, dropped, &at, &["z"]).await.is_err(), "a dropped field is gone");
    assert!(tables::take(&e.1, e.3, dropped, &at, &["_id"]).await.is_ok(), "and the others stay");
}

#[tokio::test]
async fn a_change_voids_rows_it_writes_itself() {
    // A writer (a view, a refresh) voids rows it wrote earlier in the same part: on a table's first
    // commit and on a later one, those deletes land with the fragments.
    let e = table(&["a"]).await;
    let u = e.2.create_table("u").await.unwrap();
    let write = async |t, id: u64, data: &[(&str, [i64; 2], i64)]| {
        tables::write_fragment(&e.1, t, FileId(id), &rows(data)).await.unwrap()
    };
    let first = vec![
        write(u, 20, &[("p", [1, 0], 1), ("q", [1, 1], 2)]).await,
        write(u, 21, &[("r", [2, 0], 3)]).await,
    ];
    let deletes = vec![RowAddr::new(FileId(20), 0), RowAddr::new(FileId(21), 0)];
    tables::commit(&e.1, &e.2, &[Change { table: u, files: first, deletes, job: None }]).await.unwrap();
    let later = vec![write(e.3, 22, &[("b", [2, 0], 5), ("c", [2, 1], 6)]).await];
    let deletes = vec![RowAddr::new(FileId(22), 1)];
    tables::commit(&e.1, &e.2, &[Change { table: e.3, files: later, deletes, job: None }]).await.unwrap();
    let ids = async |q: &str| {
        let mut out = vec![];
        for b in sql::query(&e.1, &e.2, q).await.unwrap() {
            out.extend(b.column(0).as_string::<i32>().iter().map(|v| v.unwrap().to_owned()));
        }
        out
    };
    assert_eq!(ids("SELECT _id FROM u ORDER BY _pos").await, ["q"], "first commit");
    assert_eq!(ids("SELECT _id FROM t ORDER BY _pos").await, ["a", "b"], "later commit");
}

#[tokio::test]
async fn an_all_null_column_takes_its_first_type() {
    let e = table(&["a"]).await;
    let u = e.2.create_table("u").await.unwrap();
    let mut data = rows(&[("p", [1, 0], 1)]);
    data = data.project(&[0, 1]).unwrap(); // _id, _pos
    let n: arrow_array::ArrayRef = Arc::new(arrow_array::NullArray::new(1));
    let mut columns = data.columns().to_vec();
    columns.push(n);
    let mut fields: Vec<_> = data.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new("n", arrow_schema::DataType::Null, true)));
    let data = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap();
    let f = tables::write_fragment(&e.1, u, FileId(30), &data).await.unwrap();
    tables::commit(&e.1, &e.2, &[Change { table: u, files: vec![f], deletes: vec![], job: None }])
        .await
        .unwrap();
    let lance = e.2.head_row(u).await.unwrap().unwrap().lance;
    let to = arrow_schema::Field::new("n", arrow_schema::DataType::Utf8, true);
    assert!(tables::retype(&e.1, u, lance, "_id", &to).await.is_err(), "a column with values keeps its type");
    let retyped = tables::retype(&e.1, u, lance, "n", &to).await.unwrap();
    let at = [RowAddr::new(FileId(30), 0)];
    let n = tables::take(&e.1, u, retyped, &at, &["n"]).await.unwrap();
    assert_eq!((n.column(0).data_type(), n.column(0).null_count()), (&arrow_schema::DataType::Utf8, 1));
}

#[tokio::test]
async fn fragments_of_other_columns_widen_the_table() {
    // A writer yielding records of several types writes fragments of different columns.
    let e = table(&["a"]).await;
    let u = e.2.create_table("u").await.unwrap();
    let only = |b: RecordBatch, keep: &[&str]| {
        let idx: Vec<usize> = keep.iter().map(|c| b.schema().index_of(c).unwrap()).collect();
        b.project(&idx).unwrap()
    };
    let with_y = |b: RecordBatch| {
        let y: ArrayRef = Arc::new(StringArray::from_iter_values((0..b.num_rows()).map(|i| format!("y{i}"))));
        let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(arrow_schema::Field::new("y", arrow_schema::DataType::Utf8, true)));
        let columns = [b.columns().to_vec(), vec![y]].concat();
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap()
    };
    let write =
        async |t, id: u64, b: &RecordBatch| tables::write_fragment(&e.1, t, FileId(id), b).await.unwrap();
    let commit = async |t, files| {
        tables::commit(&e.1, &e.2, &[Change { table: t, files, deletes: vec![], job: None }]).await.unwrap()
    };
    // First commit: one fragment with x, one with y and no x.
    let first = vec![
        write(u, 40, &rows(&[("p", [1, 0], 1)])).await,
        write(u, 41, &only(with_y(rows(&[("q", [2, 0], 2)])), &["_id", "_pos", "y"])).await,
    ];
    commit(u, first).await;
    // A later commit brings a third column order: y before x.
    let later = only(with_y(rows(&[("r", [3, 0], 3)])), &["_id", "y", "_pos", "x"]);
    commit(u, vec![write(u, 42, &later).await]).await;
    let q = "SELECT concat(_id, ':', coalesce(CAST(x AS VARCHAR), '-'), ':', coalesce(y, '-')) FROM u ORDER BY _pos";
    let got = sql::query(&e.1, &e.2, q).await.unwrap();
    let got: Vec<&str> = got.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().flatten()).collect();
    assert_eq!(got, ["p:1:-", "q:-:y0", "r:3:y0"]);
}

#[tokio::test]
async fn a_column_widens_with_its_rows_and_cells_in_one_version() {
    // An append of a float into an int column: every fragment is rewritten with the column cast.
    let e = table(&["a", "b"]).await;
    tables::commit(
        &e.1,
        &e.2,
        &[Change { table: e.3, files: vec![], deletes: vec![RowAddr::new(FileId(16), 1)], job: None }],
    )
    .await
    .unwrap();
    let before = e.2.head(e.3).await.unwrap().unwrap();
    let n = tables::widen_ids(&e.2, e.3).await.unwrap();
    let cast = tables::Reshape::Cast("x", &arrow_schema::DataType::Float64);
    tables::rewrite_all(&e.1, &e.2, e.3, &cast, 50..50 + n).await.unwrap();
    assert_eq!(e.2.head(e.3).await.unwrap(), Some(before + 1), "one version");
    let x = arrow_schema::Field::new("x", arrow_schema::DataType::Float64, true);
    let mut later = rows(&[("c", [2, 0], 0)]);
    let float: ArrayRef = Arc::new(arrow_array::Float64Array::from(vec![3.5]));
    later = RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            later.schema().field(0).clone(),
            later.schema().field(1).clone(),
            x,
        ])),
        vec![later.column(0).clone(), later.column(1).clone(), float],
    )
    .unwrap();
    let f = tables::write_fragment(&e.1, e.3, FileId(90), &later).await.unwrap();
    tables::commit(&e.1, &e.2, &[Change { table: e.3, files: vec![f], deletes: vec![], job: None }])
        .await
        .unwrap();
    assert_eq!(rows_now(&e).await, ["a:1.0:100", "c:3.5:"], "values cast, cells carried, deletes kept");
    let q = "SELECT _id FROM t WHERE x > 1.5";
    let got = sql::query(&e.1, &e.2, q).await.unwrap();
    assert_eq!(got[0].column(0).as_string::<i32>().value(0), "c");
}

#[tokio::test]
async fn an_empty_first_fragment_keeps_its_schema() {
    // A view or expansion whose first run yields no row still has its columns.
    let e = table(&["a"]).await;
    let u = e.2.create_table("u").await.unwrap();
    let f = tables::write_fragment(&e.1, u, FileId(60), &rows(&[])).await.unwrap();
    tables::commit(&e.1, &e.2, &[Change { table: u, files: vec![f], deletes: vec![], job: None }])
        .await
        .unwrap();
    let got = sql::query(&e.1, &e.2, "SELECT x FROM u").await.unwrap();
    assert_eq!(got.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    assert_eq!(got.first().map(|b| b.schema().field(0).name().clone()), Some("x".into()));
}

#[tokio::test]
async fn a_manifest_put_retries_through_an_outage() {
    let e = table(&["a"]).await;
    let u = e.2.create_table("u").await.unwrap();
    let f = tables::write_fragment(&e.1, u, FileId(60), &rows(&[("b", [2, 0], 1)])).await.unwrap();
    let versions = format!("tables/{}/_versions", u.0);
    e.0.faults.inject(fg_testkit::Op::Put, &versions, fg_testkit::Action::Unavailable);
    let (store, catalog) = (e.1.clone(), e.2.clone());
    let change = Change { table: u, files: vec![f], deletes: vec![], job: None };
    let commit = tokio::spawn(async move { tables::commit(&store, &catalog, &[change]).await });
    let failed = |r: &fg_testkit::Request| {
        r.op == fg_testkit::Op::Put && r.path.contains("_versions") && r.range.is_empty()
    };
    let mut seen = 0;
    fg_testkit::eventually(std::time::Duration::from_secs(10), async || {
        seen += e.0.faults.take_requests().iter().filter(|r| failed(r)).count();
        seen > 0
    })
    .await;
    e.0.faults.clear(&versions); // the outage ends: the retried PUT lands
    commit.await.unwrap().expect("the commit outlasts the outage");
    assert_eq!(sql::query(&e.1, &e.2, "SELECT x FROM u").await.unwrap()[0].num_rows(), 1);
}
