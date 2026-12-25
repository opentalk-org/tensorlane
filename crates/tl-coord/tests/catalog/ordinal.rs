use super::{ArrayRef, Edit, Editable, RecordBatch, Result, TargetPort, catalog};
use arrow_array::Int64Array;
use futures::TryStreamExt;
use std::sync::Arc;
use tl_graph::{Field, LineageId, TypeSpec};
use tl_pack::ArtifactReader;
use tl_work::Scan;

fn records(keys: Vec<i64>, values: Vec<i64>) -> RecordBatch {
    let array = |data| Arc::new(Int64Array::from(data)) as ArrayRef;
    RecordBatch::try_from_iter([("id", array(keys)), ("v", array(values))]).unwrap()
}

#[tokio::test]
async fn batched_edits_preserve_ordinals_across_lookup_windows() -> Result<()> {
    let (_root, s) = catalog();
    let mut schema = vec![Field::new("id", TypeSpec::Int), Field::new("v", TypeSpec::Int)];
    schema[0].key = true;
    let id = LineageId("source".into());
    let target = TargetPort { node: id.clone(), port: None };
    let n = 4097;
    let initial = records((0..n).collect(), vec![-1; n as usize]);
    let first = s.tables().ingest(&id, &schema, &initial).await?;
    s.history().put_source(&s.head("main")?, &id, &first)?;

    // The first and last existing key lie in different batches. Duplicate
    // rejection must cover the whole edit before any payload work.
    let keys: Vec<i64> = (0..n).rev().chain([-2, 6000, -3]).collect();
    let mut duplicates = keys.clone();
    duplicates[4096] = duplicates[0];
    let duplicate = records(duplicates, vec![100; keys.len()]);
    let head = s.head("main")?;
    let start = s.traffic().requests;
    assert!(matches!(
        s.edit(head.clone(), target.clone(), Edit::Upsert(duplicate)).await,
        Err(tl_core::Error::Definition(msg)) if msg.contains("duplicate edit key")
    ));
    assert_eq!(s.traffic().requests, start);
    assert_eq!(s.head("main")?, head);

    let input = records(keys.clone(), keys.iter().map(|k| k * 31).collect());
    let cost = s.stats();
    let updated = s
        .edit(head, target.clone(), Edit::Upsert(input))
        .await
        .expect("lost source row offsets while updating and appending across lookup batches");
    assert!(s.stats().pages_read - cost.pages_read < 2048, "one page read per edit key");
    let delete = records((0..2049).rev().chain([-999]).collect(), vec![0; 2050]).project(&[0]).unwrap();
    let removed = s.edit(s.head("main")?, target.clone(), Edit::DeleteKeys(delete)).await?;
    let mixed = records(vec![0, -999, -2, 2048], vec![0, -999 * 31, -62, 2048 * 31]);
    let restored = s.edit(s.head("main")?, target, Edit::Upsert(mixed)).await?;

    for (revision, start, extras) in [
        (updated, 0, vec![-2, 6000, -3]),
        (removed, 2049, vec![-2, 6000, -3]),
        (restored, 2049, vec![-2, 6000, -3, 0, -999, 2048]),
    ] {
        let keys: Vec<i64> = (start..n).chain(extras).collect();
        let wanted = records(keys.clone(), keys.iter().map(|k| k * 31).collect());
        let root = s.history().snapshot(&revision)?.nodes[&id].tables[""].root.clone().unwrap();
        let mut scan = s.scan(Scan { root: &root.content, schema: &schema, projection: &[0, 1] });
        let mut seen = 0;
        while let Some(block) = scan.try_next().await? {
            assert_eq!(block.columns(), wanted.slice(seen, block.num_rows()).columns());
            seen += block.num_rows();
        }
        assert_eq!(seen, wanted.num_rows());
    }
    Ok(())
}
