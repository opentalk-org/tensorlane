use super::*;
use crate::catalog::Catalog;
use crate::commit::commit;
use arrow_array::{Int64Array, StringArray, cast::AsArray, types::Int64Type, types::UInt64Type};
use fg_model::ids::Key;
use fg_testkit::TempStore;
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::concat_batches;
use lance::table::format::Manifest;

struct Env(TempStore, Store, Catalog, TableId);

impl Env {
    async fn new() -> Env {
        let s = TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
        let t = catalog.create_table("t").await.unwrap();
        Env(s, store, catalog, t)
    }

    /// Writes fragment `id` of `t` with rows `ids` at `pos`, and `x` and `_u` (an op's) counting from 0.
    async fn write(&self, t: TableId, id: u64, ids: &[&str], pos: &[&[i64]]) -> Result<FileRef> {
        let id_column: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
        let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ids.len() as i64));
        let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| p_(p)).collect::<Vec<_>>()));
        let rows = [("_id", id_column), ("_pos", pos), ("x", x.clone()), ("_u", x)];
        write_fragment(&self.1, t, FileId(id), &RecordBatch::try_from_iter(rows)?).await
    }

    async fn put(&self, id: u64, ids: &[&str], pos: &[&[i64]]) -> Result<()> {
        self.commit(vec![self.write(self.3, id, ids, pos).await?], vec![]).await
    }

    async fn commit(&self, files: Vec<FileRef>, deletes: Vec<RowAddr>) -> Result<()> {
        commit(&self.1, &self.2, &[Change { table: self.3, files, deletes, job: None }]).await
    }
}

fn p_(v: &[i64]) -> Pos {
    Pos(v.to_vec())
}

#[tokio::test]
async fn scan_in_pos_order_across_fragments() -> Result<()> {
    let e = Env::new().await;
    // Children of rows of both fragments interleave across them.
    e.put(40, &["a0", "b0", "c"], &[&[1, 0], &[2, 0], &[3]]).await?;
    e.put(17, &["a1", "b1"], &[&[1, 1], &[2, 1]]).await?;
    let batches: Vec<RecordBatch> = scan(&e.1, &e.2, e.3).await?.try_collect().await?;
    let all = concat_batches(&batches[0].schema(), &batches)?;
    let ids: Vec<_> = all.column(0).as_string::<i32>().iter().flatten().collect();
    assert_eq!(ids, ["a0", "a1", "b0", "b1", "c"]);
    Ok(())
}

#[tokio::test]
async fn version_diff_deletes_carry_address_and_position() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a", "b", "c"], &[&[1, 0], &[1, 1], &[1, 2]]).await?;
    let from = e.2.head(e.3).await?.unwrap();
    let at = |offset| RowAddr::new(FileId(16), offset);
    e.commit(vec![], vec![at(2), at(0)]).await?;
    let to = e.2.head(e.3).await?.unwrap();
    let mut got = version_diff(&e.1, e.3, from, to).await?.deleted;
    got.sort_by_key(|d| d.0);
    assert_eq!(got, [(at(0), p_(&[1, 0])), (at(2), p_(&[1, 2]))]);
    e.put(17, &["d"], &[&[2]]).await?;
    let diff = version_diff(&e.1, e.3, to, to + 1).await?;
    assert_eq!((diff.deleted, diff.added), (vec![], vec![FileId(17)]));
    let taken = take(&e.1, e.3, to + 1, &[RowAddr::new(FileId(17), 0), at(1)], &["_id"]).await?;
    assert_eq!(taken.column(0).as_string::<i32>().iter().flatten().collect::<Vec<_>>(), ["d", "b"]);
    let after: Vec<RecordBatch> =
        scan_after(&e.1, e.3, to + 1, Some(&p_(&[1, 1])), &["_rowaddr", "_pos"]).await?.try_collect().await?;
    let addr = after.iter().flat_map(|b| b.column(0).as_primitive::<UInt64Type>().values().to_vec());
    assert_eq!(addr.collect::<Vec<_>>(), [u64::from(RowAddr::new(FileId(17), 0))], "only d is after [1, 1]");
    Ok(())
}

#[tokio::test]
async fn a_fragment_with_every_row_deleted_leaves_the_live_files() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a"], &[&[1]]).await?;
    e.put(17, &["b"], &[&[2]]).await?;
    e.commit(vec![], vec![RowAddr::new(FileId(16), 0)]).await?;
    let live = e.2.files(e.3, e.2.head(e.3).await?.unwrap()).await?;
    assert_eq!(live.iter().map(|f| f.id).collect::<Vec<_>>(), [FileId(17)], "Lance removed fragment 16");
    Ok(())
}

#[tokio::test]
async fn a_failed_round_can_be_retried() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a"], &[&[1]]).await?;
    let u = e.2.create_table("u").await?;
    let change = |table, f, job| Change { table, files: vec![f], deletes: vec![], job };
    let round = [
        change(e.3, e.write(e.3, 17, &["b"], &[&[2]]).await?, Some(fg_model::ids::JobId(3))),
        change(u, e.write(u, 18, &["c"], &[&[1]]).await?, None),
    ];
    // t's manifest lands; u's first does not.
    let second = format!("{}/_versions/{}.manifest", e.1.table_path(u), u64::MAX - 1);
    e.0.faults.inject(fg_testkit::Op::Put, &second, fg_testkit::Action::Deny);
    assert!(commit(&e.1, &e.2, &round).await.is_err());
    e.0.faults.clear(&second);
    let record = crate::catalog::RoundRecord { round: 7, ..Default::default() };
    crate::commit::commit_with(&e.1, &e.2, &round, record).await?;
    let tags = |m: &Manifest, k: &str| m.table_metadata.get(k).cloned().unwrap_or_default();
    let (mt, mu) = (e.1.manifest(e.3, 2).await?, e.1.manifest(u, 1).await?);
    let keys = ["fg.round", "fg.job", "fg.tables"];
    assert_eq!(keys.map(|k| tags(&mt, k)), ["7", "job-3", "2"].map(String::from), "reconcile reads these");
    assert_eq!(keys.map(|k| tags(&mu, k)), ["7", "", "2"].map(String::from), "an edit names no job");
    let q = "SELECT *, _job FROM t UNION ALL SELECT *, _job FROM u ORDER BY _id";
    let ids = crate::sql::query(&e.1, &e.2, q).await?;
    let col = |i| ids[0].column(i).as_string::<i32>().iter().map(|v| v.unwrap_or("-")).collect::<Vec<_>>();
    assert_eq!([col(0), col(2)], [["a", "b", "c"], ["-", "job-3", "-"]], "_job: the job of each fragment");
    let names: Vec<_> = ids[0].schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["_id", "x", "_job"], "`*`: `_id` and user columns");
    Ok(())
}

#[tokio::test]
async fn fragment_rows_carry_addresses_and_cells_without_a_catalog() -> Result<()> {
    let e = Env::new().await;
    e.put(16, &["a", "b", "c"], &[&[1], &[2], &[3]]).await?;
    let op = Key([7; 16]);
    let run = fg_model::formats::CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: op,
        recipe: Default::default(),
        offsets: vec![0, 2],
        keys: vec![Key([1; 16]), Key([2; 16])],
        failed: vec![],
        values: Arc::new(Int64Array::from(vec![10, 30])),
        value_meta: Default::default(),
    };
    e.2.set_recipe(e.3, "y", op, &Default::default()).await?;
    let cells = crate::cellrun_io::write(&e.1, e.3, FileId(17), &run).await?;
    e.0.faults.take_requests();
    e.commit(vec![cells], vec![]).await?;
    let puts = e.0.faults.take_requests().into_iter().filter(|r| r.op == fg_testkit::Op::Put).count();
    let h = e.2.head_row(e.3).await?.unwrap();
    assert_eq!((puts, h.version, h.lance), (0, 2, 1), "O-D1: a cell-only round writes no manifest");
    e.commit(vec![], vec![RowAddr::new(FileId(16), 1)]).await?;
    let log: Vec<_> = e.0.faults.take_requests().into_iter().map(|r| (r.op, r.path)).collect();
    let manifest = format!("tables/1/_versions/{}.manifest", u64::MAX - 2);
    assert_eq!(log, [(fg_testkit::Op::Put, manifest)], "a commit reads no manifest back");
    let h = e.2.head_row(e.3).await?.unwrap();
    let (files, recipes) = (e.2.files(e.3, h.version).await?, e.2.recipes(e.3).await?);
    let y = ["y".to_owned()];
    let only = fragment_rows(
        &e.1,
        e.3,
        h.lance,
        FileId(16),
        files.clone(),
        (recipes.clone(), &Default::default()),
        Some(&y),
    )
    .await?;
    let only: Vec<RecordBatch> = only.try_collect().await?;
    assert_eq!(
        only[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        ["y", "_rowaddr"]
    );
    let rows =
        fragment_rows(&e.1, e.3, h.lance, FileId(16), files, (recipes, &Default::default()), None).await?;
    let rows: Vec<RecordBatch> = rows.try_collect().await?;
    let rows = concat_batches(&rows[0].schema(), &rows)?;
    let names: Vec<String> = rows.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names.join(","), "_id,_pos,x,_u,y,_rowaddr");
    let addr = rows.column(5).as_primitive::<UInt64Type>().values().to_vec();
    assert_eq!(addr, [0, 2].map(|o| u64::from(RowAddr::new(FileId(16), o))), "the deleted row is gone");
    assert_eq!(rows.column(4).as_primitive::<Int64Type>().values(), &[10, 30]);
    Ok(())
}

#[tokio::test]
async fn a_name_recreated_after_drop_keeps_its_earlier_versions() -> Result<()> {
    let e = Env::new().await;
    e.put(1, &["a"], &[&[1]]).await?;
    let old = e.2.head(e.3).await?.unwrap();
    let edits = vec![e.2.dropped("t").await?];
    commit_with(&e.1, &e.2, &[], crate::catalog::RoundRecord { edits, ..Default::default() }).await?;
    let t = e.2.create_table("t").await?;
    let f = e.write(t, 2, &["b"], &[&[1]]).await?;
    commit(&e.1, &e.2, &[Change { table: t, files: vec![f], deletes: vec![], job: None }]).await?;
    let new = e.2.head(t).await?.unwrap();
    assert!(new > old + 1, "the new table's versions continue the name's, past the drop's own");
    assert_eq!((e.2.table_at("t", old).await?, e.2.table_at("t", new).await?), (Some(e.3), Some(t)));
    Ok(())
}

#[tokio::test]
async fn a_placed_table_moves_its_files_and_writes_and_reads_there() -> Result<()> {
    let e = Env::new().await;
    e.put(1, &["a"], &[&[1]]).await?;
    let (other, blocker) = (e.0.dir.path().join("other"), e.0.dir.path().join("c.sqlite"));
    let refused = crate::placement::open(blocker.join("under").to_str().unwrap()).await;
    assert!(refused.is_err_and(|e| e.to_string().contains("cannot hold a table")));
    crate::placement::place(&e.1, &e.2, e.3, other.to_str().unwrap()).await?;
    e.put(2, &["b"], &[&[2]]).await?;
    let data = |root: &std::path::Path| {
        std::fs::read_dir(root.join(format!("tables/{}/data", e.3.0))).map(|d| d.count())
    };
    assert_eq!(data(&other).unwrap(), 2, "both fragments live in the table's store");
    assert_eq!(data(e.0.dir.path()).unwrap(), 0, "the old copies are gone");
    let batches: Vec<RecordBatch> = scan(&e.1, &e.2, e.3).await?.try_collect().await?;
    let ids: Vec<_> = batches.iter().flat_map(|b| b.column(0).as_string::<i32>().iter().flatten()).collect();
    assert_eq!(ids, ["a", "b"]);
    assert_eq!(crate::placement::placed(&e.2, e.3).await?.as_deref(), other.to_str());
    Ok(())
}

#[tokio::test]
async fn a_computed_column_takes_its_ops_declared_type_before_any_cell() -> Result<()> {
    use arrow_schema::{DataType, Field, Fields};
    use lance::deps::datafusion::catalog::TableProvider;
    let e = Env::new().await;
    e.put(1, &["a"], &[&[1]]).await?;
    let declared = Field::new(
        "value",
        DataType::Struct(Fields::from(vec![Field::new("v", DataType::Int64, true)])),
        true,
    );
    let recipe = fg_model::record::Recipe {
        table_id: e.3,
        column_name: "r".into(),
        op_key: Key([7; 16]),
        job: None,
        defined: fg_model::record::Time(0),
        args: Default::default(),
        recipe: Key([8; 16]),
        removed: None,
    };
    let op = fg_model::fleet::Op {
        op_key: Key([7; 16]),
        name: "f".into(),
        code_hash: "c".into(),
        packages: None,
        reaches: None,
        init: None,
        args: None,
        defined_in_job: None,
        doc: None,
        returns: Some(serde_json::to_string(&declared).unwrap()),
        defined: fg_model::record::Time(0),
    };
    e.2.put(&[recipe]).await?;
    e.2.put(&[op]).await?;
    let table = crate::overlay::OverlayTable::open(&e.1, &e.2, e.3, None, &[]).await?;
    assert_eq!(table.schema().field_with_name("r")?.data_type(), declared.data_type(), "no cell stored yet");
    Ok(())
}

#[tokio::test]
async fn zz_thin_probe_list_null_under_list_int() -> Result<()> {
    use arrow_array::builder::{Int64Builder, ListBuilder, NullBuilder};
    let e = Env::new().await;
    let frag = |id: u64, ids: &[&str], v: ArrayRef| {
        let id_column: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
        let pos: ArrayRef =
            Arc::new(Pos::to_arrow(&(0..ids.len()).map(|i| p_(&[id as i64, i as i64])).collect::<Vec<_>>()));
        RecordBatch::try_from_iter([("_id", id_column), ("_pos", pos), ("v", v)]).unwrap()
    };
    let mut ints = ListBuilder::new(Int64Builder::new());
    ints.values().append_value(1);
    ints.append(true);
    let mut nulls = ListBuilder::new(NullBuilder::new());
    nulls.append(true);
    nulls.append(true);
    let a = write_fragment(&e.1, e.3, FileId(1), &frag(1, &["a"], Arc::new(ints.finish()))).await?;
    e.commit(vec![a], vec![]).await?;
    let b = write_fragment(&e.1, e.3, FileId(2), &frag(2, &["b", "c"], Arc::new(nulls.finish()))).await;
    println!("PROBE write {:?}", b.as_ref().map(|_| ()));
    let r = e.commit(vec![b?], vec![]).await;
    println!("PROBE commit {r:?}");
    let batches: Result<Vec<RecordBatch>> = scan(&e.1, &e.2, e.3).await?.try_collect().await;
    match batches {
        Ok(b) => {
            for x in &b {
                let v = x.column_by_name("v").unwrap();
                let shown: Vec<String> = (0..v.len())
                    .map(|i| {
                        lance::deps::datafusion::arrow::util::display::array_value_to_string(v, i).unwrap()
                            + if v.is_null(i) { "(null)" } else { "" }
                    })
                    .collect();
                println!("PROBE scan {:?} rows {:?}", v.data_type(), shown);
            }
        }
        Err(e) => println!("PROBE scan err {e}"),
    }
    Ok(())
}
