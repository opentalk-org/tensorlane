use super::*;
use arrow_array::{Float64Array, Int64Array};
use std::sync::Arc;
use tl_graph::{Field, LineageId, TypeSpec};
use tl_storage::Local;

fn store() -> Result<(tempfile::TempDir, Store<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let owner = Store::create(dir.path().join("catalog"), objects)?;
    Ok((dir, owner))
}

fn fields() -> Vec<Field> {
    vec![
        Field { name: "key".into(), ty: TypeSpec::Int, key: true },
        Field::new("x", TypeSpec::Float),
        Field::new("y", TypeSpec::Nullable(Box::new(TypeSpec::Int))),
    ]
}

fn batch(keys: Vec<i64>, x: Vec<f64>, y: Vec<Option<i64>>) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("key", Arc::new(Int64Array::from(keys)) as ArrayRef),
        ("x", Arc::new(Float64Array::from(x))),
        ("y", Arc::new(Int64Array::from(y))),
    ])
    .unwrap()
}

#[tokio::test]
async fn selected_outputs_match_clean_recomputation_with_holes() -> Result<()> {
    let (_dir, s) = store()?;
    let mut source = Table::new(&LineageId("source".into()), &fields())?;
    let input = batch((0..7).collect(), vec![1.; 7], vec![None; 7]);
    s.append_blocks(&mut source, &input).await?;
    s.delete_rows(&mut source, 0, Set::from([1]), &[0]).await?;
    let parent = s.write(|tx, _| source.save(tx, None))?;
    let ids = vec![10, 20, 30, 40, 50, 60];
    let initial = batch(ids.clone(), vec![0.; 6], vec![Some(1), None, Some(3), None, None, Some(6)]);
    let prior = s.aligned(&parent, &fields(), &initial).await?;
    let mut t = s.read(|tx, _| table(tx, &prior.content))?;
    let updates = batch(vec![10, 30, 50, 60], vec![-0., 0., 0., 9.], vec![Some(1), Some(3), Some(5), None]);
    codec::validate(&fields(), &updates)?;
    let before = s.traffic();
    let changed = s.merge_output(&mut t, 0, &[0, 2, 4, 5], &updates).await?;
    assert_eq!(changed.fields, Map::from([(1, vec![0, 5]), (2, vec![4, 5])]));
    assert_eq!(changed.rows, [0, 4, 5], "union of exactly changed live positions");
    assert_eq!(s.traffic().gets - before.gets, 1, "read the old block once");
    assert_eq!(s.traffic().puts - before.puts, 1, "pack both changed columns");
    let root = s.write(|tx, _| t.save(tx, Some(&parent)))?;
    assert_eq!(s.row_ids(&root.content, 0)?, [0, 2, 3, 4, 5, 6]);
    assert_eq!(root.domain, prior.domain);
    assert_eq!(root.columns[0], prior.columns[0]);
    let clean = batch(ids, vec![-0., 0., 0., 0., 0., 9.], vec![Some(1), None, Some(3), None, Some(5), None]);
    assert_eq!(root, s.aligned(&parent, &fields(), &clean).await?, "different logical result");
    let block = s.read(|tx, _| t.block(tx, 0))?;
    assert_eq!(s.arrays(&block, &[0, 1, 2]).await?, clean.columns());
    let old = s.read(|tx, _| table(tx, &prior.content)?.block(tx, 0))?;
    assert_eq!(s.arrays(&old, &[0, 1, 2]).await?, initial.columns());
    let writes = (s.traffic().puts, s.stats().writes);
    assert!(s.merge_output(&mut t, 0, &[0, 2, 4, 5], &updates).await?.rows.is_empty());
    assert_eq!((s.traffic().puts, s.stats().writes), writes, "rewrote equal cells");
    Ok(())
}

#[tokio::test]
async fn selected_outputs_reject_wrong_coverage_and_changed_keys() -> Result<()> {
    let (_dir, s) = store()?;
    let initial = batch(vec![10, 20], vec![1., 2.], vec![Some(1), None]);
    let root = s.ingest(&LineageId("map".into()), &fields(), &initial).await?;
    let mut t = s.read(|tx, _| table(tx, &root.content))?;
    let before = (s.traffic().puts, s.stats().writes);
    let gets = s.traffic().gets;
    for bad in [&[0, 0][..], &[1, 0], &[0, 2], &[0], &[]] {
        assert!(s.merge_output(&mut t, 0, bad, &initial).await.is_err(), "accepted {bad:?}");
    }
    let short = initial.project(&[0, 1]).unwrap();
    assert!(s.merge_output(&mut t, 0, &[0, 1], &short).await.is_err(), "missing column");
    assert_eq!(s.traffic().gets, gets, "coverage metadata before payload");
    let changed_key = batch(vec![10, 30], vec![42., 0.], vec![None, None]);
    let result = s.merge_output(&mut t, 0, &[0, 1], &changed_key).await;
    assert!(matches!(result, Err(Error::Definition(msg)) if msg.contains("key")), "key mutation");
    assert_eq!((s.traffic().puts, s.stats().writes), before);
    assert_eq!(s.write(|tx, _| t.save(tx, None))?, root);
    Ok(())
}

#[tokio::test]
async fn raw_replacements_still_validate_before_reading_the_old_block() -> Result<()> {
    let (_dir, s) = store()?;
    let initial = batch(vec![10, 20], vec![1., 2.], vec![Some(1), None]);
    let root = s.ingest(&LineageId("source".into()), &fields(), &initial).await?;
    let before = s.traffic().requests;
    let key = initial.column(0).slice(0, 1);
    assert!(s.replace_column(&root, 0, 0, &[0], &key).await.is_err(), "ordinary key edit");
    assert!(
        matches!(s.replace_column(&root, 0, 1, &[0], &key).await, Err(Error::Schema(_))),
        "wrong physical type accepted"
    );
    let null = Arc::new(Float64Array::from(vec![None])) as ArrayRef;
    assert!(
        matches!(s.replace_column(&root, 0, 1, &[0], &null).await, Err(Error::Schema(_))),
        "null in a required column"
    );
    assert_eq!(s.traffic().requests, before, "raw validation after payload read");
    Ok(())
}
