use crate::{tables::tables, writer::offsets::*};
use arrow_array::{Int64Array, RecordBatch};
use std::sync::Arc;
use tl_graph::{Field, LineageId, TypeSpec};
use tl_owner::Owner;
use tl_storage::Local;

impl Offsets {
    async fn replay<S>(
        &self,
        store: &Owner<S>,
        root: &TableRoot,
        total: u64,
        children: &mut Children,
        active: impl Fn() -> Result<()>,
    ) -> Result<()> {
        Replay::run(&mut [Replay::new(self, total, None, children)], store, root, None, active).await
    }
}

#[tokio::test]
async fn replay_checks_each_parent_and_child_block_and_rejects_excess_before_writes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let lineage = LineageId("driver".into());
    let schema = vec![Field::new("x", TypeSpec::Int)];
    let rows = tl_owner::MAX_PAGE / 8 + 1;
    let batch = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from(vec![1; rows])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let all = tables(&store).ingest(&lineage, &schema, &batch).await?;
    let one = tables(&store).ingest(&lineage, &schema, &batch.slice(0, 1)).await?;
    let mut offsets = Offsets::default();
    for _ in 0..=BLOCK_ROWS {
        offsets.end(0);
    }
    let cancelled = || Err(tl_core::invalid("revoked"));
    let error = offsets.replay(&store, &all, 0, &mut Children::new(&lineage), cancelled).await.unwrap_err();
    assert!(error.to_string().contains("revoked"));
    for _ in BLOCK_ROWS + 1..rows {
        if offsets.full() {
            store.write(|tx, _| offsets.flush(tx))?;
        }
        offsets.end(0);
    }
    offsets.replay(&store, &all, 0, &mut Children::new(&lineage), || Ok(())).await?;

    let mut skewed = Offsets::default();
    let total = 2 * BLOCK_ROWS as u64;
    skewed.end(total);
    let before = store.stats().writes;
    let error =
        skewed.replay(&store, &one, total - 1, &mut Children::new(&lineage), cancelled).await.unwrap_err();
    assert!(matches!(error, Error::PlanStale));
    assert_eq!(store.stats().writes, before);
    let error =
        skewed.replay(&store, &one, total, &mut Children::new(&lineage), cancelled).await.unwrap_err();
    assert!(error.to_string().contains("revoked"));
    assert_eq!(store.stats().writes, before + 1);
    Ok(())
}

#[test]
fn read_tag_pages_and_non_byte_aligned_tail_in_order() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let mut tags = Tags::new(5);
    let count = tl_owner::MAX_PAGE * 3 + 3;
    let expected = [4, 1, 2, 4, 0, 3, 4];
    for i in 0..count {
        tags.append(&store, expected[i % expected.len()], 1)?;
    }
    assert!(tags.pages.next > 0 && tags.bits != 0);
    let mut cursor = Cursor::default();
    for i in 0..count {
        assert_eq!(cursor.next(&store, &tags)?, expected[i % expected.len()]);
    }
    Ok(())
}
