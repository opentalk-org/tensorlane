use super::*;
use crate::{
    table::{Block, Table},
    tables::tables,
};
use arrow_array::{ArrayRef, Float64Array, Int64Array};
use std::sync::Arc;
use tl_core::{Result, Set};
use tl_graph::{Field, LineageId, TypeSpec};
use tl_owner::Owner;
use tl_storage::Local;

fn store() -> Result<(tempfile::TempDir, Owner<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects)?;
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
    tables(&s).append_blocks(&mut source, &input).await?;
    tables(&s).delete_rows(&mut source, 0, Set::from([1]), &[0], &mut Affected::default()).await?;
    let parent = s.write(|tx, _| source.save(tx, None))?;
    let ids = vec![10, 20, 30, 40, 50, 60];
    let initial = batch(ids.clone(), vec![0.; 6], vec![Some(1), None, Some(3), None, None, Some(6)]);
    let prior = tables(&s).aligned(&parent, &fields(), &initial).await?;
    let mut t = s.read(|tx, _| Table::open(tx, &prior.content))?;
    let updates = batch(vec![10, 30, 50, 60], vec![-0., 0., 0., 9.], vec![Some(1), Some(3), Some(5), None]);
    tl_columns::validate_batch(&fields(), &updates)?;
    // Measure storage reads, not this process's recent writes.
    s.payloads().recent().clear();
    let before = s.traffic();
    let changed = tables(&s).merge_output(&mut t, 0, &[0, 2, 4, 5], &updates).await?;
    assert_eq!(changed.fields, Map::from([(1, vec![0, 5]), (2, vec![4, 5])]));
    assert_eq!(changed.rows, [0, 4, 5], "union of exactly changed live positions");
    assert_eq!(s.traffic().gets - before.gets, 1, "read the old block once");
    assert_eq!(s.traffic().puts - before.puts, 1, "pack both changed columns");
    let root = s.write(|tx, _| t.save(tx, Some(&parent)))?;
    assert_eq!(tables(&s).row_ids(&root.content, 0)?, [0, 2, 3, 4, 5, 6]);
    assert_eq!(root.domain, prior.domain);
    assert_eq!(root.columns[0], prior.columns[0]);
    let clean = batch(ids, vec![-0., 0., 0., 0., 0., 9.], vec![Some(1), None, Some(3), None, Some(5), None]);
    assert_eq!(root, tables(&s).aligned(&parent, &fields(), &clean).await?, "different logical result");
    let block = s.read(|tx, _| t.block(tx, 0))?;
    assert_eq!(tables(&s).arrays(&block, &[0, 1, 2]).await?, clean.columns());
    let old = s.read(|tx, _| Table::open(tx, &prior.content)?.block(tx, 0))?;
    assert_eq!(tables(&s).arrays(&old, &[0, 1, 2]).await?, initial.columns());
    let writes = (s.traffic().puts, s.stats().writes);
    assert!(tables(&s).merge_output(&mut t, 0, &[0, 2, 4, 5], &updates).await?.rows.is_empty());
    assert_eq!((s.traffic().puts, s.stats().writes), writes, "rewrote equal cells");
    Ok(())
}

#[tokio::test]
async fn selected_outputs_reject_wrong_coverage_and_changed_keys() -> Result<()> {
    let (_dir, s) = store()?;
    let initial = batch(vec![10, 20], vec![1., 2.], vec![Some(1), None]);
    let root = tables(&s).ingest(&LineageId("map".into()), &fields(), &initial).await?;
    let mut t = s.read(|tx, _| Table::open(tx, &root.content))?;
    let before = (s.traffic().puts, s.stats().writes);
    let gets = s.traffic().gets;
    for bad in [&[0, 0][..], &[1, 0], &[0, 2], &[0], &[]] {
        assert!(tables(&s).merge_output(&mut t, 0, bad, &initial).await.is_err(), "accepted {bad:?}");
    }
    let short = initial.project(&[0, 1]).unwrap();
    assert!(tables(&s).merge_output(&mut t, 0, &[0, 1], &short).await.is_err(), "missing column");
    assert_eq!(s.traffic().gets, gets, "coverage metadata before payload");
    let changed_key = batch(vec![10, 30], vec![42., 0.], vec![None, None]);
    let result = tables(&s).merge_output(&mut t, 0, &[0, 1], &changed_key).await;
    assert!(matches!(result, Err(Error::Definition(msg)) if msg.contains("key")), "key mutation");
    assert_eq!((s.traffic().puts, s.stats().writes), before);
    assert_eq!(s.write(|tx, _| t.save(tx, None))?, root);
    Ok(())
}

#[tokio::test]
async fn raw_replacements_still_validate_before_reading_the_old_block() -> Result<()> {
    let (_dir, s) = store()?;
    let initial = batch(vec![10, 20], vec![1., 2.], vec![Some(1), None]);
    let root = tables(&s).ingest(&LineageId("source".into()), &fields(), &initial).await?;
    let before = s.traffic().requests;
    let key = initial.column(0).slice(0, 1);
    assert!(tables(&s).replace_column(&root, 0, 0, &[0], &key).await.is_err(), "ordinary key edit");
    assert!(
        matches!(tables(&s).replace_column(&root, 0, 1, &[0], &key).await, Err(Error::Schema(_))),
        "wrong physical type accepted"
    );
    let null = Arc::new(Float64Array::from(vec![None])) as ArrayRef;
    assert!(
        matches!(tables(&s).replace_column(&root, 0, 1, &[0], &null).await, Err(Error::Schema(_))),
        "null in a required column"
    );
    assert_eq!(s.traffic().requests, before, "raw validation after payload read");
    Ok(())
}

#[tokio::test]
async fn rollback_uses_flat_artifact_slices_across_repacking_and_new_edits() -> Result<()> {
    let (_dir, s) = store()?;
    let (_clean_dir, clean) = store()?;
    let namespace = LineageId("changed".into());
    let keys = vec![5, 7, 9, 10];
    let base = batch(keys.clone(), vec![1., 2., 3., 4.], vec![None, Some(2), None, Some(4)]);
    let edits = batch(keys.clone(), vec![1., -0., 7., 8.], vec![None, None, Some(9), Some(8)]);
    let before = tables(&s).ingest(&namespace, &fields(), &base).await?;
    let live = tables(&s).aligned(&before, &fields(), &edits).await?;
    let original = s.read(|tx, _| Table::open(tx, &before.content))?;
    let mut t = s.read(|tx, _| Table::open(tx, &live.content))?;
    let expected = batch(keys.clone(), vec![1., -0., 3., 8.], vec![None, None, None, Some(8)]);
    let reference = tables(&clean).ingest(&namespace, &fields(), &expected).await?;
    // Measure storage reads, not this process's recent writes.
    s.payloads().recent().clear();
    let prior = s.traffic();
    tables(&s).undo_block(&mut t, &original, 0, &[2]).await?;
    let root = s.write(|tx, _| t.save(tx, Some(&before)))?;
    assert_eq!(root, reference);
    assert_eq!(s.traffic().puts, prior.puts);
    assert_eq!(s.traffic().gets - prior.gets, 2, "read one pack from each immutable view");
    assert!(s.read(|tx, _| t.block(tx, 0))?.slices.keys().copied().eq([1, 2]));
    tables(&s).compact(&root.content, 0).await?;
    let mixed = s.read(|tx, _| Table::open(tx, &root.content)?.block(tx, 0))?;
    // Force incremental reads on a small fixture as well as exercising
    // normal prefetched reads through arrays and scan.
    let locations = s.read(|tx, _| mixed.locations(tx, &[2]))?;
    let mut data = crate::reader::Projected::Deferred(locations.into_iter());
    let rebuilt = crate::overlay::select(&mixed.slices[&2], &s, &mut data, mixed.rows).await?;
    assert_eq!(&rebuilt, expected.column(2));
    let rebuilt = mixed.slices[&2]
        .assemble(
            mixed.rows,
            true,
            futures::stream::iter([Ok(edits.column(2).clone()), Ok(base.column(2).clone())]),
        )
        .await?;
    assert_eq!(&rebuilt, expected.column(2));
    assert!(mixed.slices[&2].assemble(mixed.rows, true, futures::stream::empty()).await.is_err());
    s.payloads().recent().clear();
    let gets = s.traffic().gets;
    assert_eq!(tables(&s).arrays(&mixed, &[0]).await?, &expected.columns()[..1]);
    assert_eq!(s.traffic().gets - gets, 1, "untouched key still has a direct location");
    let prior = s.traffic();
    tables(&s).undo_block(&mut t, &original, 0, &[1]).await?;
    let second = s.write(|tx, _| t.save(tx, Some(&before)))?;
    let narrowed = batch(keys.clone(), vec![1., 2., 3., 8.], vec![None, Some(2), None, Some(8)]);
    assert_eq!(second, tables(&clean).ingest(&namespace, &fields(), &narrowed).await?);
    assert_eq!(s.traffic().puts, prior.puts, "following a prior slice rewrote the payload");
    let values = Arc::new(Float64Array::from(vec![99.])) as ArrayRef;
    let new = tables(&s).replace_column(&second, 0, 1, &[3], &values).await?;
    let changed = batch(keys, vec![1., 2., 3., 99.], vec![None, Some(2), None, Some(8)]);
    assert_eq!(new, tables(&clean).ingest(&namespace, &fields(), &changed).await?);
    let block = s.read(|tx, _| Table::open(tx, &new.content)?.block(tx, 0))?;
    assert_eq!(tables(&s).arrays(&block, &[0, 1, 2]).await?, changed.columns());
    assert_eq!(tables(&s).arrays(&mixed, &[0, 1, 2]).await?, expected.columns());
    // Recomputing identical values in dense physical blocks does not
    // make an existing sliced view depend on those redundant objects.
    assert_eq!(tables(&s).ingest(&namespace, &fields(), &expected).await?, root);
    let extra = s.read(|tx, _| tl_owner::payload_location(tx, &mixed.columns[1]))?;
    s.lost(&extra)?;
    assert!(!s.read(|tx, _| tl_owner::is_lost(tx, &root.content))?);
    assert_eq!(tables(&s).arrays(&mixed, &[0, 1, 2]).await?, expected.columns());
    Ok(())
}

#[test]
fn visibility_encoding_preserves_logical_membership_at_density_boundary() -> Result<()> {
    let (_directory, owner) = store()?;
    owner.write(|tx, _| {
        let mut block = Block { rows: 2, ..Default::default() };
        for gap in [39u64, 40, 9, 1] {
            let positions = [101, 101 + gap];
            block.set_ids(tx, &positions)?;
            assert_eq!(block.row_ids(tx)?, positions);
            assert_eq!(block.visibility.is_some(), gap > 1 && gap <= 39);
            if gap > 1 {
                assert_eq!(block.ids, Some(tl_owner::page_address(&tl_db::encode(&positions)?)));
            }
        }
        block.set_ids(tx, &[20, 24])?;
        block.visibility = Some(tl_owner::save_page_bytes(tx, &[0b00101])?);
        assert!(block.row_ids(tx).is_err());
        Ok(())
    })
}

#[tokio::test]
async fn upstream_projection_preserves_positions_across_identity_page_gaps() -> Result<()> {
    let (_dir, store) = store()?;
    let fields = vec![
        Field::new("x", TypeSpec::Int),
        Field::new("_pos", TypeSpec::Int),
        Field::new("_id", TypeSpec::Str),
    ];
    let mut copy = Table::new(&LineageId("download".into()), &fields)?;
    let mut projection = crate::changes::dependency::Projection::new(&copy, None)?;
    let far = 50_000_000_000i64;
    let labels = ["ab".repeat(16), "cd".repeat(16), "ef".repeat(16)];
    for (positions, values) in [(vec![2, 6], &labels[..2]), (vec![far], &labels[2..])] {
        let input = RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(positions.clone())) as ArrayRef),
            ("_pos", Arc::new(Int64Array::from(positions))),
            ("_id", Arc::new(arrow_array::StringArray::from_iter_values(values))),
        ])
        .unwrap();
        tables(&store).append_blocks(&mut copy, &input).await?;
        assert!(projection.append(&store, &copy, &input)?);
    }
    store.write(|tx, _| {
        let root = copy.save(tx, None)?;
        projection.finish(tx, &copy)?;
        let key = format!("dependency/table/{}", root.content);
        let id = tx.get::<String>(tl_db::Relation::Authority, &key)?.unwrap();
        let data = Table::open(tx, &id)?;
        assert_eq!(data.block(tx, 0)?.row_ids(tx)?, [2, 6]);
        assert_eq!(data.block(tx, 1)?.row_ids(tx)?, [far as u64]);
        for (pos, id) in [2, 6, far as u64].into_iter().zip(labels) {
            assert_eq!(data.inspected_id(tx, pos)?, id);
        }
        Ok(())
    })
}

#[tokio::test]
async fn a_sparse_upstream_projection_may_have_many_gaps() -> Result<()> {
    // Regression: more than 64 gaps between blocks gave up the projection.
    let (_dir, store) = store()?;
    let fields = ["x", "_pos"].map(|name| Field::new(name, TypeSpec::Int));
    let fields = [fields.to_vec(), vec![Field::new("_id", TypeSpec::Str)]].concat();
    let mut copy = Table::new(&LineageId("download".into()), &fields)?;
    let mut projection = crate::changes::dependency::Projection::new(&copy, None)?;
    let positions = (0..100).map(|i| i * 4096).collect::<Vec<i64>>();
    let input = RecordBatch::try_from_iter([
        ("x", Arc::new(Int64Array::from(positions.clone())) as ArrayRef),
        ("_pos", Arc::new(Int64Array::from(positions))),
        ("_id", Arc::new(arrow_array::StringArray::from(vec!["ab".repeat(16); 100]))),
    ])
    .unwrap();
    tables(&store).append_blocks(&mut copy, &input).await?;
    assert!(projection.append(&store, &copy, &input)?);
    Ok(())
}
