use super::*;
use crate::commit::{Change, commit};
use crate::objstore::Store;
use crate::sql::Params;
use arrow_array::{ArrayRef, Int64Array, StringArray, cast::AsArray};
use fg_model::formats::CellRun;
use fg_model::ids::{Domain, FileId, Key, Pos};
use fg_model::record::Time;

fn text(b: &RecordBatch, column: &str) -> Vec<String> {
    let c = lance::deps::datafusion::arrow::compute::cast(b.column_by_name(column).unwrap(), &DataType::Utf8);
    c.unwrap().as_string::<i32>().iter().map(|v| v.unwrap_or("NULL").to_owned()).collect()
}

#[tokio::test]
async fn system_provider_rows_from_catalog() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let (t, _) = (catalog.create_table("t").await?, catalog.create_table("u").await?);
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![0]), Pos(vec![1])]));
    let x: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let data = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", x)])?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &data);
    let (k1, k2) = (Key::derive(Domain::Op, &[b"1"]), Key::derive(Domain::Op, &[b"2"]));
    catalog.set_recipe(t, "y", k1, &Default::default()).await?;
    catalog.set_recipe(t, "_h", k2, &Default::default()).await?; // an unnamed op's column: hidden
    let run = CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: k1,
        recipe: Default::default(),
        offsets: vec![0, 1],
        keys: vec![k1, k2],
        failed: vec![],
        values: Arc::new(Int64Array::from(vec![1, 2])),
    };
    let cells = crate::cellrun_io::write(&store, t, FileId(17), &run).await?;
    for files in [vec![f.await?], vec![cells]] {
        let job = Some(fg_model::ids::JobId(1));
        commit(&store, &catalog, &[Change { table: t, files, deletes: vec![], job }]).await?;
    }
    let table = async |name| rows(&catalog, name).await.unwrap().unwrap();
    let get = |b: &RecordBatch, cs: &[&str]| cs.iter().map(|c| text(b, c)).collect::<Vec<_>>();
    let first_columns = |b: &RecordBatch| {
        let list = b.column_by_name("columns").unwrap().as_list::<i32>().value(0);
        RecordBatch::from(list.as_struct())
    };
    let versions = table("versions").await;
    let added = [["t", "t"], ["1", "2"], ["2", "2"], ["job-1", "job-1"]];
    assert_eq!(get(&versions, &["table_name", "version", "rows", "job"]), added, "rows each one added");
    let tables = table("tables").await;
    assert_eq!(get(&tables, &["name", "kind"]), [["t", "u"], ["editable", "editable"]]);
    assert_eq!(text(&tables, "op"), ["NULL", "NULL"], "table ops come with MVP 2 sources");
    assert_eq!(get(&first_columns(&tables), &["name", "type"]), [["y"], ["Int64"]]);
    catalog.set_recipe(t, "y", k2, &Default::default()).await?;
    let recipes = table("recipes").await;
    assert_eq!(text(&recipes, "op_key")[1..], [k1.to_string(), k2.to_string()], "after `_h`");
    assert_eq!(text(&recipes, "current")[1..], ["false", "true"]);
    assert_eq!(text(&first_columns(&table("tables").await), "type"), ["NULL"], "no cells of the recipe");
    assert!(rows(&catalog, "nope").await?.is_none());
    let (targets, inputs) = (r#"["t.y"]"#.into(), r#"[{"table":"t","version":1}]"#.into());
    let (status, submitted, git_commit, workers) =
        (fg_model::record::JobState::Running, Time(1), None, "{}".into());
    let (git_dirty_hash, bundle, client_host, ir, error) = (None, None, None, None, None);
    let (id, name, started, finished, pinned, project_id, options) =
        (fg_model::ids::JobId(1), None, None, None, false, 1, "{}".into());
    #[rustfmt::skip]
    catalog.put_job(&fg_model::record::Job { id, name, status, submitted, started, finished, git_commit,
        git_dirty_hash, bundle, client_host, pinned, project_id, ir, targets, inputs, options, workers, error }).await?;
    let jobs = table("jobs").await;
    let input = jobs.column_by_name("inputs").unwrap().as_list::<i32>().value(0);
    assert_eq!(text(&jobs, "targets"), [r#"[t.y]"#], "a job's targets");
    assert_eq!(get(&RecordBatch::from(input.as_struct()), &["table", "version"]), [["t"], ["1"]]);
    for name in ["ops", "workers", "edges", "projects", "nodes"] {
        assert_eq!(table(name).await.num_rows(), 0, "{name} reads an empty catalog");
    }
    let q = "SELECT c['name'] AS n FROM (SELECT unnest(columns) AS c FROM fg.tables WHERE name = 't')";
    assert_eq!(
        text(&crate::sql::query(&store, &catalog, q).await?[0], "n"),
        ["x", "y"],
        "data, then computed"
    );
    Ok(())
}

#[tokio::test]
async fn failure_records_are_the_errors_dataset() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url)?;
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let q = async |sql: &str| crate::sql::query(&store, &catalog, sql).await.unwrap();
    let strings = |v: &[&str]| Arc::new(StringArray::from(v.to_vec())) as ArrayRef;
    let names = |b: &RecordBatch| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let contract = "job,op,call,attempts,error_type,message,traceback,time,_id";
    let calls = "id,job,op,op_key,call_key,partition,worker,attempt,started,finished,status,rows_in,rows_out,\
                 rows_cached,cursor,gpu_seconds,wait_s,blob_s,worker_s,transfer_s,bytes_in,bytes_out,args,_id";
    let logs = "job,op,worker,process,time,stream,line,_id";
    for (name, columns) in [("errors", contract), ("calls", calls), ("logs", logs)] {
        let q = format!("SELECT * FROM fg.{name}");
        let none = crate::sql::plan(&store, &catalog, &Default::default(), &q, &Params::None).await?;
        let fields: Vec<_> = none.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(fields.join(","), columns, "fg.{name}, empty");
    }
    let t = system_table(&catalog, CALLS).await?;
    let stored = stored_schema(CALLS);
    let mut call: Vec<ArrayRef> = stored.fields().iter().map(|f| new_null_array(f.data_type(), 1)).collect();
    let n = call.len();
    (call[0], call[n - 2], call[n - 1]) =
        (strings(&["call-1"]), strings(&["c"]), Arc::new(Pos::to_arrow(&[Pos(vec![0])])));
    let call = RecordBatch::try_from_iter(stored.fields().iter().map(|f| f.name()).zip(call))?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &call).await?;
    commit(&store, &catalog, &[Change { table: t, files: vec![f], deletes: vec![], job: None }]).await?;
    let got = q("SELECT concat(id, '/', coalesce(cursor, '-')) AS c FROM fg.calls").await;
    assert_eq!(text(&got[0], "c"), ["call-1/-"], "calls store no cursor");
    let records = RecordBatch::try_from_iter([
        ("_id", strings(&["r1", "r2"])),
        ("column", strings(&["y", "y"])),
        ("error_type", strings(&["ValueError", "KeyError"])),
        ("message", strings(&["x is 3", "k"])),
        ("traceback", strings(&["tb", "tb"])),
    ])?;
    let t = errors_table(&catalog).await?;
    let rows = error_rows(&records, fg_model::ids::JobId(7), |c| Some(format!("{c}_op")), 1, Time(5))?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &rows).await?;
    let change = Change { table: t, files: vec![f], deletes: vec![], job: Some(fg_model::ids::JobId(7)) };
    commit(&store, &catalog, &[change]).await?;
    let all = q("SELECT * FROM fg.errors ORDER BY _pos").await;
    assert_eq!(names(&all[0]).join(","), contract);
    let got = ["job", "op", "error_type", "_id"].map(|c| text(&all[0], c));
    assert_eq!(got, [["job-7", "job-7"], ["y_op", "y_op"], ["ValueError", "KeyError"], ["r1", "r2"]]);
    assert_eq!(text(&q("SELECT count(*) AS n FROM fg.tables").await[0], "n"), ["0"], "not user tables");
    assert!(crate::sql::query(&store, &catalog, r#"SELECT * FROM "fg.calls""#).await.is_err());
    Ok(())
}
