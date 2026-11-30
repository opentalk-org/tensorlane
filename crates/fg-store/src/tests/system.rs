use super::*;
use crate::commit::{Change, commit};
use crate::objstore::Store;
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
    let data = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos)])?;
    let f = crate::tables::write_fragment(&store, t, FileId(16), &data);
    let (k1, k2) = (Key::derive(Domain::Op, &[b"1"]), Key::derive(Domain::Op, &[b"2"]));
    catalog.set_recipe(t, "y", k1, &Default::default()).await?;
    let run = CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: k1,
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
    let added = [["t", "t"], ["2", "3"], ["2", "0"], ["job-1", "job-1"]];
    assert_eq!(get(&versions, &["table_name", "version", "rows", "job"]), added, "rows each one added");
    let tables = table("tables").await;
    assert_eq!(get(&tables, &["name", "kind"]), [["t", "u"], ["editable", "editable"]]);
    assert_eq!(text(&tables, "op"), ["NULL", "NULL"], "table ops come with MVP 2 sources");
    assert_eq!(get(&first_columns(&tables), &["name", "type"]), [["y"], ["Int64"]]);
    catalog.set_recipe(t, "y", k2, &Default::default()).await?;
    let recipes = table("recipes").await;
    assert_eq!(text(&recipes, "op_key"), [k1.to_string(), k2.to_string()]);
    assert_eq!(text(&recipes, "current"), ["false", "true"]);
    let no_cells = "the current recipe has no cells";
    assert_eq!(text(&first_columns(&table("tables").await), "type"), ["NULL"], "{no_cells}");
    assert!(rows(&catalog, "nope").await?.is_none());
    let q = "SELECT count(*) FROM fg.tables WHERE kind = 'editable'";
    assert_eq!(text(&crate::sql::query(&store, &catalog, q).await?[0], "count(*)"), ["2"]);
    Ok(())
}
