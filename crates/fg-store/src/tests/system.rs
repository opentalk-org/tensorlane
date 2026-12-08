use super::*;
use crate::commit::{Change, commit};
use crate::objstore::Store;
use crate::sql::Params;
use arrow_array::builder::{MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, Int64Array, StringArray, cast::AsArray};
use fg_model::formats::CellRun;
use fg_model::ids::{Domain, FileId, Key, Pos};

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
        value_meta: Default::default(),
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
    let crate::catalog::Pool::Lite(pool) = &catalog.pool else { unreachable!() };
    let job = r#"INSERT INTO jobs (id, status, submitted, pinned, project_id, targets, inputs, options, workers)
        VALUES ('job-1', 'running', 1, 0, 1, '["t.y"]', '[{"table":"t","version":1}]', '{}', '{}')"#;
    sqlx::raw_sql(job).execute(pool).await.unwrap();
    let jobs = table("jobs").await;
    let input = jobs.column_by_name("inputs").unwrap().as_list::<i32>().value(0);
    assert_eq!(text(&jobs, "targets"), [r#"[t.y]"#], "a job's targets");
    assert_eq!(get(&RecordBatch::from(input.as_struct()), &["table", "version"]), [["t"], ["1"]]);
    // A call record of job-1 (the node's `_id`: `<call key>-<started>-<attempt>`) reads t as job-1 did.
    let record: ArrayRef = Arc::new(StringArray::from(vec![format!("{k1}-9-1")]));
    let stored = dataset_rows(CALLS, &RecordBatch::try_from_iter([("_id", record)])?, JobId(1), (1, 0))?;
    let call = &text(&stored, "_id")[0];
    assert_eq!((call, &text(&stored, "id")[0]), (&format!("call-1-{k1}-9-1"), call), "id is _id");
    let at = async |v: &str| crate::sql::version(&catalog, t, "t", v).await.unwrap();
    assert_eq!((at(call).await, at("job-1").await), (1, 2), "a call's version is what it read, not wrote");
    let follow = r#"INSERT INTO jobs (id, status, submitted, pinned, project_id, targets, inputs, options, workers)
        VALUES ('job-2', 'running', 1, 0, 1, '[]', '[{"table":"t","version":1},{"table":"t","version":2}]', '{}', '{}')"#;
    sqlx::raw_sql(follow).execute(pool).await.unwrap();
    let (early, late) = (format!("call-2-{k1}-9-1"), format!("call-2-{k1}-{}-1", i64::MAX));
    assert_eq!(
        (at(&early).await, at(&late).await),
        (1, 2),
        "a follow job's call: the last committed by its start"
    );
    sqlx::raw_sql("DELETE FROM jobs WHERE id = 'job-2'").execute(pool).await.unwrap();
    let dropped = crate::sql::version(&catalog, t, "t", &early).await;
    assert!(matches!(dropped, Err(fg_model::Error::Gone(_))), "a dropped job's call, as a job: {dropped:?}");
    let q = format!("SELECT count(*) AS n FROM t FOR VERSION AS OF '{call}'");
    assert_eq!(text(&crate::sql::query(&store, &catalog, &q).await?[0], "n"), ["2"]);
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
                 rows_cached,cursor,gpu_seconds,wait_s,blob_s,worker_s,transfer_s,bytes_in,bytes_out,peak_ram_bytes,peak_vram_bytes,args,_id";
    let logs = "job,op,worker,process,time,stream,line,_id";
    for (name, columns) in [("errors", contract), ("calls", calls), ("logs", logs)] {
        let q = format!("SELECT * FROM fg.{name}");
        let none = crate::sql::plan(&store, &catalog, &Default::default(), &q, &Params::None).await?;
        let fields: Vec<_> = none.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(fields.join(","), columns, "fg.{name}, empty");
    }
    let t = system_table(&catalog, CALLS).await?;
    let mut args = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    args.keys().append_value("k");
    args.values().append_value("3");
    args.append(true)?;
    let (id, key, args) = (strings(&["call-1"]), strings(&["k1"]), Arc::new(args.finish()) as ArrayRef);
    let call =
        RecordBatch::try_from_iter([("_id", strings(&["c"])), ("id", id), ("op_key", key), ("args", args)])?;
    let call = dataset_rows(CALLS, &call, fg_model::ids::JobId(7), (1, 0))?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &call).await?;
    commit(&store, &catalog, &[Change { table: t, files: vec![f], deletes: vec![], job: None }]).await?;
    let all = "concat(id, '/', job, '/', op_key, '/', args['k'], '/', coalesce(cursor, '-')) AS c";
    let got = q(&format!("SELECT {all} FROM fg.calls")).await;
    assert_eq!(text(&got[0], "c"), ["call-1/job-7/k1/3/-"], "a call's record; calls store no cursor");
    let records = RecordBatch::try_from_iter([
        ("_id", strings(&["r1", "r2"])),
        ("column", strings(&["y", "y"])),
        ("error_type", strings(&["ValueError", "KeyError"])),
        ("message", strings(&["x is 3", "k"])),
        ("traceback", strings(&["tb", "tb"])),
        ("op", strings(&["y_op", "y_op"])),
    ])?;
    let t = system_table(&catalog, ERRORS).await?;
    let rows = dataset_rows(ERRORS, &records, fg_model::ids::JobId(7), (1, 4))?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &rows).await?;
    let change = Change { table: t, files: vec![f], deletes: vec![], job: Some(fg_model::ids::JobId(7)) };
    commit(&store, &catalog, &[change]).await?;
    let all = q("SELECT * FROM fg.errors ORDER BY _pos").await;
    assert_eq!(names(&all[0]).join(","), contract);
    let got = ["job", "op", "error_type", "_id"].map(|c| text(&all[0], c));
    assert_eq!(got, [["job-7", "job-7"], ["y_op", "y_op"], ["ValueError", "KeyError"], ["r1", "r2"]]);
    assert_eq!(
        text(&q("SELECT CAST(_pos AS VARCHAR) AS p FROM fg.errors").await[0], "p"),
        ["[1, 4]", "[1, 5]"]
    );
    assert_eq!(text(&q("SELECT count(*) AS n FROM fg.tables").await[0], "n"), ["0"], "not user tables");
    assert!(crate::sql::query(&store, &catalog, r#"SELECT * FROM "fg.calls""#).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_dataset_has_its_full_schema_before_any_row() {
    let stored = Arc::new(
        MemTable::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, true)])), vec![vec![]])
            .unwrap(),
    );
    let errors = full(ERRORS, stored).unwrap();
    let names: Vec<String> = errors.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert!(names.contains(&"message".to_owned()) && names.contains(&"_pos".to_owned()), "{names:?}");
    let ctx = SessionContext::new();
    let rows =
        ctx.read_table(errors).unwrap().select_columns(&["_id", "message"]).unwrap().collect().await.unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 0);
    // Planning keeps the scan by its name (a view's node plans read it so), not an inlined `?table?`.
    let stored = Arc::new(
        MemTable::try_new(Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, true)])), vec![vec![]])
            .unwrap(),
    );
    ctx.register_table("e", full(ERRORS, stored).unwrap()).unwrap();
    let plan = ctx.state().create_logical_plan("SELECT message FROM e").await.unwrap();
    let plan = format!("{}", ctx.state().optimize(&plan).unwrap().display_indent());
    assert!(plan.contains("TableScan: e") && !plan.contains("?table?"), "{plan}");
}
