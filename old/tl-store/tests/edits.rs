mod common;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use common::{batch, schema, store};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_graph::{LineageId, TargetPort};
use tl_pack::ArtifactReader;
use tl_store::{Edit, Editable};
use tl_work::Scan;

#[tokio::test]
async fn one_cell_edit_reads_one_column_and_preserves_history() {
    let (_root, s) = store();
    let id = LineageId("source".into());
    let rows = 20_000;
    let original = s
        .tables()
        .ingest(&id, &schema(), &batch((0..rows).collect(), (0..rows).map(|i| i * 2).collect()))
        .await
        .unwrap();
    let first = s.history().put_source(&s.head("main").unwrap(), &id, &original).unwrap();
    let head = s.head("main").unwrap();
    let target = TargetPort { node: id.clone(), port: None };
    let value = Arc::new(Int64Array::from(vec![77])) as ArrayRef;
    let values = RecordBatch::try_from_iter([("v", value)]).unwrap();
    let requests = s.traffic();
    let updated = s
        .edit(head.clone(), target.clone(), Edit::Replace { block: 4, column: 1, positions: vec![8], values })
        .await
        .unwrap();
    let changed = s.traffic();
    assert_eq!(changed.gets - requests.gets, 1);
    assert_eq!(changed.puts - requests.puts, 1);
    let get =
        |commit: &str| s.history().snapshot(commit).unwrap().nodes[&id].tables[""].root.clone().unwrap();
    let edited = get(&updated);
    assert_eq!(get(&first), original);
    assert_eq!(edited.domain, original.domain);
    assert_eq!(edited.columns[0], original.columns[0]);
    assert_ne!(edited.columns[1], original.columns[1]);
    assert!(s.edit(head, target.clone(), Edit::Append(batch(vec![rows], vec![0]))).await.is_err());
    let append = s
        .edit(s.head("main").unwrap(), target.clone(), Edit::Append(batch(vec![rows], vec![0])))
        .await
        .unwrap();
    let appended = get(&append);
    assert_eq!(appended.rows, rows as u64 + 1);
    assert_eq!(
        s.tables().row_ids(&edited.content, 4).unwrap(),
        s.tables().row_ids(&appended.content, 4).unwrap()
    );
    let del = s
        .edit(
            s.head("main").unwrap(),
            target.clone(),
            Edit::DeleteKeys(batch(vec![1, 3], vec![0, 0]).project(&[0]).unwrap()),
        )
        .await
        .unwrap();
    let deleted = get(&del);
    assert_eq!(deleted.rows, rows as u64 - 1);
    assert_eq!(&s.tables().row_ids(&deleted.content, 0).unwrap()[..3], &[0, 2, 4]);
    let upsert =
        s.edit(s.head("main").unwrap(), target, Edit::Upsert(batch(vec![4, 1], vec![44, 12]))).await.unwrap();
    let after = get(&upsert);
    assert_eq!(after.rows, rows as u64);
    let first = s
        .scan(Scan { root: &after.content, schema: &schema(), projection: &[1] })
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(2), 44);
    assert_eq!(s.tables().row_ids(&after.content, after.blocks - 1).unwrap(), [rows as u64 + 1]);
}
#[tokio::test]
async fn empty_blocks_and_short_tails_preserve_alignment() {
    let (_root, s) = store();
    let id = LineageId("source".into());
    let t = TargetPort { node: id.clone(), port: None };
    let first = s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await.unwrap();
    s.history().put_source(&s.head("main").unwrap(), &id, &first).unwrap();
    s.edit(s.head("main").unwrap(), t.clone(), Edit::Append(batch(vec![3], vec![5]))).await.unwrap();
    s.edit(
        s.head("main").unwrap(),
        t,
        Edit::DeleteKeys(batch(vec![1, 2], vec![3, 4]).project(&[0]).unwrap()),
    )
    .await
    .unwrap();
    let root = s.history().snapshot("main").unwrap().nodes[&id].tables[""].root.clone().unwrap();
    s.tables().compact(&root.content, 0).await.unwrap();
    let output = s.tables().aligned(&root, &schema(), &batch(vec![3], vec![123])).await.unwrap();
    assert_eq!(output.domain, root.domain);
    assert_eq!(s.tables().row_ids(&output.content, 1).unwrap(), [2]);
    let rows = s
        .scan(Scan { root: &output.content, schema: &schema(), projection: &[0] })
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].num_rows(), 1);
}

#[tokio::test]
async fn append_masks_start_at_new_blocks_and_stop_at_the_tail() -> tl_core::Result<()> {
    use tl_catalog::ProbeSpec;
    use tl_core::Set;
    use tl_pack::Scoped;
    use tl_run::Caller;
    use tl_store::Catalog;
    let (_root, s) = store();
    let mut fields = schema();
    fields[0].key = false;
    let id = LineageId("append".into());
    let first = s.tables().ingest(&id, &fields, &batch(vec![1], vec![2])).await?;
    s.history().put_source(&s.head("main")?, &id, &first)?;
    let target = TargetPort { node: id.clone(), port: None };
    let len = 16 * 2048 + 5;
    let more = batch((0..len).collect(), vec![7; len as usize]);
    let head = s.head("main")?;
    let before = s.stats();
    let start = std::time::Instant::now();
    s.edit(head, target, Edit::Append(more)).await?;
    let after = s.stats();
    eprintln!(
        "append time={:?} queries={} tx={} pages={}/{}",
        start.elapsed(),
        after.queries - before.queries,
        after.transactions - before.transactions,
        after.pages_read - before.pages_read,
        after.pages_written - before.pages_written
    );
    let who = Caller::unlimited("owner", s.store().clone());
    let nodes = Set::from([id.clone()]);
    let base = s.base(&who, "main", None, None, &nodes).await?;
    let spec = ProbeSpec { nodes, binding: "append".into(), ..Default::default() };
    let facts = s.probe(&base, &spec).await?.0;
    let mask = &facts.appends[&id].selection;
    assert_eq!((mask.units, mask.rows), (17, len as u64));
    let units = s.changes(mask, 0, 17)?;
    assert_eq!(units[0].unit, tl_work::UnitKey::Chunk("0000000000000001".into()));
    assert_eq!(s.positions(mask, 0, 0)?.len(), 2048);
    assert_eq!(s.positions(mask, 16, 0)?, [0, 1, 2, 3, 4]);
    assert_eq!(s.traffic().gets, 0);
    Ok(())
}

#[tokio::test]
async fn wide_edit_preserves_both_column_proofs_across_page_boundaries() -> tl_core::Result<()> {
    edit_wide(512).await
}

#[tokio::test]
async fn block_metadata_spans_immutable_pages() -> tl_core::Result<()> {
    edit_wide(1024).await
}

async fn edit_wide(width: usize) -> tl_core::Result<()> {
    use tl_graph::{Field, TypeSpec};
    let (_root, s) = store();
    let id = LineageId("wide".into());
    let schema = (0..width).map(|i| Field::new(format!("col{i}"), TypeSpec::Int)).collect::<Vec<_>>();
    let original = Arc::new(Int64Array::from(vec![42])) as ArrayRef;
    let batch = RecordBatch::try_from_iter(schema.iter().map(|f| (&f.name, original.clone()))).unwrap();
    let first = s.tables().ingest(&id, &schema, &batch).await?;
    let old = s.history().put_source(&s.head("main")?, &id, &first)?;
    let new = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from(vec![39])) as ArrayRef)]).unwrap();
    let before = s.traffic();
    let commit = s
        .edit(
            s.head("main")?,
            TargetPort { node: id.clone(), port: None },
            Edit::Replace { block: 0, column: width - 1, positions: vec![0], values: new },
        )
        .await?;
    let stored = s.history().snapshot(&commit)?;
    let after = stored.nodes[&id].tables[""].root.as_ref().unwrap();
    assert_eq!(s.history().snapshot(&old)?.nodes[&id].tables[""].root.as_ref(), Some(&first));
    assert_eq!(&after.columns[..width - 1], &first.columns[..width - 1]);
    assert_ne!(after.columns[width - 1], first.columns[width - 1]);
    assert_eq!(s.traffic().gets - before.gets, 1);
    assert_eq!(s.traffic().puts - before.puts, 1);
    Ok(())
}

#[tokio::test]
async fn repeating_a_replacement_reports_no_new_source_positions() -> tl_core::Result<()> {
    use tl_catalog::ProbeSpec;
    use tl_core::Set;
    use tl_pack::Scoped;
    use tl_run::Caller;
    use tl_store::Catalog;
    let (_root, s) = store();
    let id = LineageId("changed".into());
    let initial = s.tables().ingest(&id, &schema(), &batch(vec![1, 2, 3], vec![8, 9, 10])).await?;
    s.history().put_source(&s.head("main")?, &id, &initial)?;
    let who = Caller::unlimited("owner", s.store().clone());
    let spec = ProbeSpec { nodes: Set::from([id.clone()]), binding: "edit".into(), ..Default::default() };
    let mut previous = None;
    for _ in 0..2 {
        let target = TargetPort { node: id.clone(), port: None };
        let values = batch(vec![2], vec![99]).project(&[1]).unwrap();
        s.edit(s.head("main")?, target, Edit::Replace { block: 0, column: 1, positions: vec![1], values })
            .await?;
        let base = s.base(&who, "main", None, None, &spec.nodes).await?;
        let (facts, _) = s.probe(&base, &spec).await?;
        if let Some(root) = previous {
            assert_eq!(facts.sources[&id], root);
            assert!(facts.changes.is_empty(), "reported prior positions as new source changes");
            assert!(facts.previous_sources.is_empty());
        } else {
            assert_eq!(s.positions(&facts.changes[&id].selection, 0, 0)?, [1]);
        }
        previous = Some(facts.sources[&id].clone());
    }
    Ok(())
}
