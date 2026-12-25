//! Grant partitioning across workers: broadcast, shuffle and key intervals.
use crate::{remote::*, tables::tables};
use futures::TryStreamExt;
use tl_owner::Owner;

#[test]
fn joins_change_distribution_at_both_broadcast_limits() {
    let block = |start, width| GrantBlock {
        ranges: Map::new(),
        fixed: true,
        start,
        rows: 2048,
        width,
        namespace: tl_graph::LineageId("n".into()),
        positions: None,
        ids: None,
        omitted: false,
        columns: Map::new(),
        slices: Map::new(),
    };
    let mut grants = IssuedGrants::default();
    grants.reads.blocks.insert("a".into(), vec![block(0, 1), block(2048, 1)]);
    grants.allow_ranges("a".into(), Map::from([("a".into(), 0), ("b".into(), 1)]));
    for (count, width, shuffle) in [(16, 2, false), (17, 2, true), (1, 510, true)] {
        grants.reads.blocks.insert("b".into(), (0..count).map(|i| block(i * 2048, width)).collect());
        let ranges = grants.partitions(8).unwrap();
        assert_eq!(ranges.len(), 2);
        for (i, part) in ranges.iter().enumerate() {
            assert_eq!(part.shuffle().is_some(), shuffle);
            assert_eq!(part.blocks.len(), if shuffle { 1 } else { 2 });
            assert_eq!(part.stream_boundaries(), (i == 0, i == 1));
        }
        assert!(grants.partitions(1).is_none());
    }
    // One small block of unknown decoded width is hashed, never repeated.
    grants.reads.blocks.insert("b".into(), vec![GrantBlock { fixed: false, ..block(0, 2) }]);
    let ranges = grants.partitions(8).unwrap();
    assert!(ranges.iter().all(|part| part.shuffle().is_some() && part.blocks.len() == 1));
    grants.keys.clear();
    assert!(grants.partitions(8).is_none());
    grants.reads.require_materialized().unwrap();
    grants.reads.blocks.get_mut("a").unwrap()[0].slices.insert(0, Default::default());
    let restored: IssuedGrants = serde_json::from_slice(&serde_json::to_vec(&grants).unwrap()).unwrap();
    assert!(matches!(restored.reads.require_materialized(), Err(Error::PermissionDenied(_))));
}

fn ranged(lo: i64, hi: i64) -> GrantBlock {
    GrantBlock {
        fixed: true,
        start: lo as u64,
        rows: 1,
        width: 1,
        namespace: tl_graph::LineageId("n".into()),
        positions: None,
        ids: None,
        omitted: false,
        columns: Map::new(),
        slices: Map::new(),
        ranges: Map::from([(0, (lo, hi))]),
    }
}

#[test]
fn keep_equal_keys_on_one_worker_and_reject_unknown_bounds() {
    let mut grants = IssuedGrants::default();
    let keys = Map::from([("a".into(), 0), ("b".into(), 0)]);
    grants.reads.blocks.insert("a".into(), vec![ranged(1, 5), ranged(8, 9)]);
    grants.reads.blocks.insert("b".into(), vec![ranged(2, 5), ranged(5, 6), ranged(7, 8)]);
    let parts = split_key_ranges(&grants.reads, &keys, true, 2).unwrap();
    let [front, back] = parts.as_slice() else { panic!("expected two parts") };
    assert_eq!(front.blocks["a"][0].start, 8);
    assert_eq!(front.blocks["b"][0].start, 7);
    assert_eq!(back.blocks["b"].len(), 2);
    assert_eq!(front.stream_boundaries(), (true, false));
    grants.reads.blocks.get_mut("a").unwrap()[0].ranges.clear();
    assert!(split_key_ranges(&grants.reads, &keys, true, 2).is_none());
    grants.reads.blocks.insert("a".into(), vec![ranged(1, 8)]);
    assert!(split_key_ranges(&grants.reads, &keys, false, 2).is_none());
}

#[test]
fn many_workers_receive_disjoint_balanced_key_intervals() {
    let mut grants = IssuedGrants::default();
    let keys = Map::from([("a".into(), 0), ("b".into(), 0)]);
    grants.reads.blocks.insert("a".into(), (0..8).map(|i| ranged(i * 10, i * 10 + 9)).collect());
    // The right side overlaps its own neighbour once: 30..=45 straddles 40.
    let right = [(0, 5), (12, 18), (30, 45), (60, 61), (75, 79)];
    grants.reads.blocks.insert("b".into(), right.iter().map(|&(lo, hi)| ranged(lo, hi)).collect());
    let parts = split_key_ranges(&grants.reads, &keys, false, 4).unwrap();
    assert_eq!(parts.len(), 4);
    let mut seen = 0;
    let mut previous = i64::MIN;
    for part in &parts {
        let mut low = i64::MAX;
        let mut high = i64::MIN;
        for pages in part.blocks.values() {
            for page in pages {
                low = low.min(page.ranges[&0].0);
                high = high.max(page.ranges[&0].1);
                seen += 1;
            }
        }
        assert!(low > previous, "overlapping key intervals");
        previous = high;
    }
    assert_eq!(seen, 13);
    // Blocks 30..=39, 40..=49 and 30..=45 share one worker.
    let shared = parts.iter().find(|p| p.blocks["b"].iter().any(|b| b.start == 30)).unwrap();
    assert!(shared.blocks["a"].iter().any(|b| b.start == 40));
    let single = Map::from([("a".into(), 0)]);
    grants.reads.blocks.remove("b");
    assert_eq!(split_key_ranges(&grants.reads, &single, false, 3).unwrap().len(), 3);
    assert!(split_key_ranges(&grants.reads, &single, false, 1).is_none());
    grants.allow_ranges("a".into(), single);
    assert_eq!(grants.partitions(3).unwrap().len(), 3);
    grants.reads.blocks.get_mut("a").unwrap()[0].ranges.clear();
    assert!(grants.partitions(3).is_none(), "a group must never split by rows");
}

#[tokio::test]
async fn large_inputs_are_granted_page_by_page_in_order() -> Result<()> {
    // Regression: a hosted job over 1M rows (489 blocks) failed with "query
    // exceeds signed range budget" because every block was signed at once.
    use arrow_array::{Array, Int64Array, cast::AsArray, types::Int64Type};
    use std::sync::{Arc, Mutex};
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let rows = 300 * 2048 + 7;
    let schema = vec![Field::new("a", TypeSpec::Int), Field::new("b", TypeSpec::Int)];
    let a = Arc::new(Int64Array::from_iter_values(0..rows)) as arrow_array::ArrayRef;
    let b = Arc::new(Int64Array::from_iter_values((0..rows).map(|v| -v))) as arrow_array::ArrayRef;
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let root = tables(&store).ingest(&LineageId("paged".into()), &schema, &batch).await?.content;
    let columns = Set::from([0usize]);
    assert!(IssuedGrants::needs_pages(&store, &root, columns.len(), true, &mut Default::default())?);
    // A whole-table grant still respects the message budget.
    let whole = IssuedGrants::selected(&store, &[root.clone()].into(), None, None, |_, i| i == 0);
    assert!(matches!(whole, Err(Error::Definition(_))));

    // Local disk grants read only through this receiver's private binding.
    let (objects_root, id) = (dir.path().to_path_buf(), tl_pack::Scoped::store(&store).clone());
    let bind = move |mut page: QueryGrants| -> Result<QueryGrants> {
        for (_, grant) in page.root_columns() {
            grant.bind_override(&objects_root, &id)?;
        }
        Ok(page)
    };
    let first = || {
        let page = IssuedGrants::page(&store, &root, &columns, 0, true)?;
        Ok::<_, Error>(IssuedGrants { reads: bind(page.reads)?, ..Default::default() })
    };
    let mut grants = IssuedGrants::default();
    grants.add_page(&root, first()?)?;
    assert_eq!(grants.reads.blocks[&root].len(), pages::RANGES / 2);
    let requested = Arc::new(Mutex::new(Vec::new()));
    let (source, log) = (store.clone(), requested.clone());
    let (columns_for_pages, bind_page) = (columns.clone(), bind.clone());
    grants.reads.set_pager(Arc::new(move |page_root, start| {
        log.lock().unwrap().push(start);
        let page = IssuedGrants::page(&source, &page_root, &columns_for_pages, start, true)
            .and_then(|page| bind_page(page.reads));
        Box::pin(async move { page })
    }));
    let scan = Scan { root: &root, projection: &[0], schema: &schema };
    let batches: Vec<RecordBatch> = grants.reads.assigned(scan).try_collect().await?;
    let values: Vec<i64> =
        batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
    assert_eq!(values, (0..rows).collect::<Vec<_>>());
    assert!(batches.iter().all(|b| b.column(0).null_count() == 0));
    // 301 blocks: one page with the assignment, one requested from block 256.
    assert_eq!(*requested.lock().unwrap(), [pages::RANGES as u64 / 2]);

    // Without a coordinator channel a paged scan fails rather than stopping short.
    let mut orphan = IssuedGrants::default();
    orphan.add_page(&root, first()?)?;
    let scan = Scan { root: &root, projection: &[0], schema: &schema };
    let result: Result<Vec<RecordBatch>> = orphan.reads.assigned(scan).try_collect().await;
    assert!(matches!(result, Err(Error::Definition(m)) if m.contains("coordinator channel")));
    Ok(())
}

#[tokio::test]
async fn stored_byte_values_are_approved_for_hosted_reads() -> Result<()> {
    // Regression: a hosted worker reading a stored 16 MiB `bytes` value got
    // "unassigned blob": only `blob` columns approved their descriptors.
    use arrow_array::BinaryArray;
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let values = BinaryArray::from_iter_values([vec![7u8; (64 << 10) + 1], vec![8u8; 3]]);
    let batch = RecordBatch::try_from_iter([("data", Arc::new(values) as arrow_array::ArrayRef)]).unwrap();
    let schema = vec![Field::new("data", TypeSpec::Bytes)];
    let root = tables(&store).ingest(&LineageId("bytes".into()), &schema, &batch).await?.content;
    let grants = IssuedGrants::selected(&store, &[root].into(), None, None, |_, _| true)?;
    assert!(!grants.approved.is_empty(), "the descriptor column must be approved");
    Ok(())
}

#[tokio::test]
async fn queries_without_id_leave_sparse_identities_out_of_grants() -> Result<()> {
    // Regression: hosted `SELECT COUNT(*), SUM(v)` over a 100k-row expansion
    // failed with "too many non-dense identities": each grant carried 16
    // bytes of identity per row although the query never read `_id`.
    use crate::{identity, table::Table};
    use arrow_array::{Int64Array, cast::AsArray, types::Int64Type};
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 64 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let schema = vec![Field::new("v", TypeSpec::Int)];
    let rows = 9000i64;
    let values = Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i * 3))) as arrow_array::ArrayRef;
    let batch = RecordBatch::try_from_iter([("v", values)]).unwrap();
    // An expansion's rows carry derived, non-dense identities.
    let namespace = LineageId("expanded".into());
    let mut table = Table::new(&namespace, &schema)?;
    tables(&store).append_blocks(&mut table, &batch).await?;
    let mut children = identity::Children::new(&namespace);
    for row in 0..rows {
        children.append(&store, b"parent", &row.to_le_bytes())?;
    }
    store.write(|tx, _| {
        children.finish(tx, &mut table)?;
        table.save_root(tx)
    })?;
    let child = table.root.content.clone();
    let roots = Set::from([child.clone()]);

    let with = IssuedGrants::queried(&store, &roots, None, None, true);
    assert!(matches!(with, Err(Error::Definition(m)) if m.contains("non-dense identities")));
    let mut grants = IssuedGrants::queried(&store, &roots, None, None, false)?;
    let id = tl_pack::Scoped::store(&store).clone();
    for (_, grant) in grants.reads.root_columns() {
        grant.bind_override(dir.path(), &id)?;
    }
    let mut fields = schema.clone();
    fields.push(Field::new("_pos", TypeSpec::Int));
    fields.push(Field::new("_id", TypeSpec::Str));
    let scan = Scan { root: &child, projection: &[0], schema: &fields };
    let batches: Vec<RecordBatch> = grants.reads.assigned(scan).try_collect().await?;
    let sum: i64 =
        batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).sum();
    assert_eq!(sum, (0..rows).map(|i| i * 3).sum::<i64>());
    // `_id` never renders from a grant that left identities out.
    let scan = Scan { root: &child, projection: &[2], schema: &fields };
    let ids: Result<Vec<RecordBatch>> = grants.reads.assigned(scan).try_collect().await;
    assert!(matches!(ids, Err(Error::Definition(m)) if m.contains("omits row identities")));
    Ok(())
}

#[tokio::test]
async fn interactive_queries_page_large_roots_from_the_pinned_snapshot() -> Result<()> {
    // Regression: hosted `tl sql` over a 1M-row table failed with "query
    // exceeds signed range budget"; only job inputs were paged.
    use arrow_array::{Int64Array, cast::AsArray, types::Int64Type};
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let rows = 300 * 2048 + 7;
    let schema = vec![Field::new("a", TypeSpec::Int)];
    let a = Arc::new(Int64Array::from_iter_values(0..rows)) as arrow_array::ArrayRef;
    let batch = RecordBatch::try_from_iter([("a", a)]).unwrap();
    let root = tables(&store).ingest(&LineageId("paged".into()), &schema, &batch).await?.content;
    let small = tables(&store).ingest(&LineageId("small".into()), &schema, &batch.slice(0, 5)).await?.content;
    let roots = Set::from([root.clone(), small.clone()]);
    let held = Arc::new(());
    let mut grants = IssuedGrants::interactive(&store, &roots, None, None, true, held.clone())?;
    assert!(grants.reads.paged() && grants.reads.contains(&small));
    let coordinator = grants.reads.pager().expect("a paged query answers its own pages");
    assert!(coordinator("unrelated".into(), 0).await.is_err(), "pages stay inside the query");
    // The node binds each page it receives, as hosted nodes sign R2 reads.
    let (objects_root, id) = (dir.path().to_path_buf(), tl_pack::Scoped::store(&store).clone());
    let bind = move |mut page: QueryGrants| -> Result<QueryGrants> {
        for (_, grant) in page.root_columns() {
            grant.bind_override(&objects_root, &id)?;
        }
        Ok(page)
    };
    for (_, grant) in grants.reads.root_columns() {
        grant.bind_override(dir.path(), tl_pack::Scoped::store(&store))?;
    }
    grants.reads.set_pager(Arc::new(move |root, start| {
        let (coordinator, bind) = (coordinator.clone(), bind.clone());
        Box::pin(async move { bind(coordinator(root, start).await?) })
    }));
    let scan = Scan { root: &root, projection: &[0], schema: &schema };
    let batches: Vec<RecordBatch> = grants.reads.assigned(scan).try_collect().await?;
    let sum: i64 =
        batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).sum();
    assert_eq!(sum, (0..rows).sum::<i64>());
    drop(grants);
    assert_eq!(Arc::strong_count(&held), 1, "the snapshot is held only while pages can be requested");
    Ok(())
}

/// A store holding 40 two-column blocks (`a` = position, `b` = -position)
/// and grants for all of them read from local storage.
async fn wide_grants() -> Result<(tempfile::TempDir, Hash, tl_graph::Schema, QueryGrants, i64)> {
    use arrow_array::Int64Array;
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let rows = 40 * 2048;
    let schema = vec![Field::new("a", TypeSpec::Int), Field::new("b", TypeSpec::Int)];
    let a = Arc::new(Int64Array::from_iter_values(0..rows)) as arrow_array::ArrayRef;
    let b = Arc::new(Int64Array::from_iter_values((0..rows).map(|v| -v))) as arrow_array::ArrayRef;
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let root = tables(&store).ingest(&LineageId("wide".into()), &schema, &batch).await?.content;
    let mut grants = IssuedGrants::selected(&store, &[root.clone()].into(), None, None, |_, _| true)?.reads;
    for (_, grant) in grants.root_columns() {
        grant.bind_override(dir.path(), tl_pack::Scoped::store(&store))?;
    }
    Ok((dir, root, schema, grants, rows))
}

#[tokio::test]
async fn granted_scans_keep_several_blocks_in_flight_in_order() -> Result<()> {
    // Regression: hosted scans fetched one block, and within it one column,
    // per storage round trip (parity B6h: 740 serial GETs over 1M rows).
    use arrow_array::{cast::AsArray, types::Int64Type};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let (_dir, root, schema, grants, rows) = wide_grants().await?;
    let (active, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (now, most) = (active.clone(), peak.clone());
    let read = move |grant: tl_pack::ReadGrant| {
        let (now, most) = (now.clone(), most.clone());
        async move {
            most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let data = grant.download().await;
            now.fetch_sub(1, Ordering::SeqCst);
            data
        }
    };
    let scan = Scan { root: &root, projection: &[0, 1], schema: &schema };
    let batches: Vec<RecordBatch> = grants.decode(scan, false, read).try_collect().await?;
    let a: Vec<i64> =
        batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
    assert_eq!(a, (0..rows).collect::<Vec<_>>(), "blocks arrive in order");
    let reads = peak.load(Ordering::SeqCst);
    assert!(reads >= 8, "only {reads} reads overlapped");
    assert_eq!(active.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn reads_ahead_release_their_request_slots_while_the_consumer_waits() -> Result<()> {
    // Regression: reads ahead were parked in an unpolled stream holding the
    // node's shared request slots, so the consumer's next upload waited for
    // a slot forever (parity B1h hung after its first output block).
    use std::sync::Arc;
    let (_dir, root, schema, grants, _) = wide_grants().await?;
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    let shared = slots.clone();
    let read = move |grant: tl_pack::ReadGrant| {
        let slots = shared.clone();
        async move {
            let _slot = slots.acquire_owned().await.map_err(tl_core::runtime)?;
            // Holding the slot across a suspension, as a transfer does.
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            grant.download().await
        }
    };
    let scan = Scan { root: &root, projection: &[0, 1], schema: &schema };
    let mut batches = grants.decode(scan, false, read);
    batches.try_next().await?.ok_or(Error::PlanStale)?;
    // The consumer now needs a slot while its stream sits unpolled.
    let upload = tokio::time::timeout(std::time::Duration::from_secs(5), slots.acquire());
    assert!(upload.await.is_ok(), "reads ahead kept every request slot");
    Ok(())
}
