use super::*;
use fg_store::catalog::Catalog;

async fn catalog(dir: &tempfile::TempDir) -> Catalog {
    Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap()
}

#[tokio::test]
async fn blocks_persist_before_grant_and_rise_across_runs() {
    let dir = tempfile::tempdir().unwrap();
    let (t, u) = (TableId(1), TableId(2));
    let b = Blocks::new(catalog(&dir).await);
    let mut first = vec![];
    for _ in 0..3 {
        first.push(b.next(Counter::Block(t)).await.unwrap());
    }
    assert!(first.is_sorted() && first[0] > 0, "{first:?}");
    assert_eq!(b.next(Counter::Block(u)).await.unwrap(), 1, "one counter per table");
    // A crash forgets the reserved chunk; the next run never reuses a block and sorts after.
    drop(b);
    let b = Blocks::new(catalog(&dir).await);
    let later = b.next(Counter::Block(t)).await.unwrap();
    assert!(later > *first.last().unwrap(), "{later} after {first:?}");
    let (j1, j2) = (b.next(Counter::Job).await.unwrap(), b.next(Counter::Job).await.unwrap());
    assert!(0 < j1 && j1 < j2);
}

#[tokio::test]
async fn file_ids_never_collide_across_gens() {
    let dir = tempfile::tempdir().unwrap();
    let b = Blocks::new(catalog(&dir).await);
    let (mut g1, mut g2) = (IdGrant::default(), IdGrant::default());
    let mut all = vec![];
    let mut sizes = vec![];
    for _ in 0..8 {
        let r = b.ids(&mut g1).await.unwrap();
        sizes.push(r.end - r.start);
        all.extend([r, b.ids(&mut g2).await.unwrap()]);
    }
    assert_eq!(sizes, [16, 32, 64, 128, 256, 512, 1024, 1024]);
    all.sort_by_key(|r| r.start);
    assert!(all[0].start > 0, "id 0 is Lance's");
    assert!(all.windows(2).all(|w| w[0].end <= w[1].start), "{all:?}");
    // A refill is due once half of the latest block is used.
    let last = g1.latest();
    assert!(!g1.refill_due(FileId(last.start)));
    assert!(g1.refill_due(FileId(last.start + 512)));
}

#[tokio::test]
async fn each_writer_keeps_its_own_rank_and_leases_get_fresh_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = catalog(&dir).await;
    let t = catalog.create_table("out").await.unwrap();
    let (first, second) = (catalog.rank(t, "a").await.unwrap(), catalog.rank(t, "b").await.unwrap());
    assert!(first >= 1 && second > first, "each writer of a table has its own rank: {first}, {second}");
    assert_eq!(catalog.rank(t, "a").await.unwrap(), first, "a writer keeps its rank across runs");
    let b = Blocks::new(catalog);
    let fresh = [b.block(t).await.unwrap(), b.block(t).await.unwrap()];
    assert!(fresh[1] > fresh[0], "leases get fresh blocks: {fresh:?}");
}

#[tokio::test]
async fn unrecorded_edits_reach_the_edit_log_within_their_bound_and_an_ack_waits_for_it() {
    use fg_store::reconcile::{CatalogEdit as E, PROJECT};
    let (c, store) = crate::leases::tests::coordinator().await;
    let log = store.dir.path().join("_catalog/edits");
    let objects = || std::fs::read_dir(&log).map_or(0, |d| d.count());
    let (token, _) = fg_store::auth::mint(fg_model::rpc::TokenKind::Client, None, &[], None);
    store.faults.take_requests();
    let since = std::time::Instant::now();
    defer(&c.0, vec![(PROJECT, E::Token(token.clone()))]).await.unwrap();
    assert_eq!((store.faults.take_requests(), objects()), (vec![], 0), "a deferred edit waits");
    fg_testkit::eventually(UNRECORDED_FOR * 5, async || objects() == 1).await;
    assert!(since.elapsed() >= UNRECORDED_FOR, "recorded once the bound passed, not before");
    let revoked = fg_model::fleet::Token { revoked: Some(crate::jobs::now()), ..token };
    edit(&c.0, vec![(PROJECT, E::Token(revoked))]).await.unwrap();
    assert_eq!(objects(), 2, "an admin edit is in the store when its call returns");
}

#[tokio::test]
async fn a_run_bundle_no_pack_holds_is_put_by_the_lease_it_rides_not_by_the_run() {
    use arrow_array::{ArrayRef, LargeBinaryArray, StringArray};
    use fg_model::{ids::GenId, wire::Carried};
    let (c, store) = crate::leases::tests::coordinator().await;
    let bytes = b"a zstd tar".as_slice();
    let hash = fg_store::blobs::hash(bytes);
    let hashes: ArrayRef = std::sync::Arc::new(StringArray::from(vec![hash.as_str()]));
    let data: ArrayRef = std::sync::Arc::new(LargeBinaryArray::from_vec(vec![bytes]));
    let rows = arrow_array::RecordBatch::try_from_iter([("hash", hashes), ("bytes", data)]).unwrap();
    store.faults.take_requests();
    c.0.put_blobs(&[rows], true).await.unwrap();
    let puts = store.faults.take_requests().into_iter().filter(|r| r.op == fg_testkit::Op::Put).count();
    assert_eq!(puts, 0, "the run PUTs no pack: its first lease does, beside its first files");
    assert!(matches!(c.0.carried(&hash, 1, GenId(1), false), Some(Carried::Put(b)) if b.0 == bytes));
    // Parallel jobs: a second lease on the same node before the pack has a location carries the
    // bytes too, or its node may start it before the first one's copy exists.
    let lease = fg_model::lease::Lease::new(
        JobId(1),
        GenId(1),
        TableId(7),
        fg_model::wire::Work::Graph(vec![]),
        0..1,
    );
    c.0.fleet.lock().unwrap().leases.insert(GenId(1), crate::leases::Held { node: 1, stream: None, lease });
    assert!(matches!(c.0.carried(&hash, 1, GenId(4), false), Some(Carried::Read(_))), "no location yet");
    c.0.bundle_stored(GenId(1), fg_model::ids::FileId(9));
    store.faults.take_requests();
    let at = fg_model::formats::blob_at(fg_model::formats::Span {
        pack: fg_model::ids::FileId(9),
        off: 0,
        len: 10,
    });
    assert_eq!(
        c.0.blob_at(&hash).await.unwrap(),
        Some(at),
        "a stored bundle is found where its lease put it"
    );
    assert!(store.faults.take_requests().is_empty(), "with no store read");
    assert!(matches!(c.0.carried(&hash, 2, GenId(2), true), Some(Carried::Read(_))), "stored: read only");
    assert!(c.0.carried(&hash, 2, GenId(3), true).is_none(), "located: once per node");
}

#[tokio::test]
async fn a_job_cancelled_before_any_output_still_stores_its_bundle() {
    let (c, _store) = crate::leases::tests::coordinator().await;
    let job = crate::leases::tests::run(&c).await; // no node: no lease writes, none puts the bundle
    c.cancel(job).await;
    let at = c.0.blob_at(&crate::leases::tests::bundle()).await.unwrap().expect("run history holds the code");
    let span = fg_model::formats::blob_span(&at);
    assert_eq!(
        &fg_store::blobs::read(&c.0.store, span, 0..span.len).await.unwrap()[..],
        crate::leases::tests::BUNDLE
    );
}

#[tokio::test]
async fn a_round_notice_carries_the_manifests_of_followed_tables_only() {
    let (c, _store) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let head = c.0.catalog.head(t).await.unwrap().unwrap();
    for follow in [false, true] {
        let mut lease =
            fg_model::lease::Lease::new(JobId(1), GenId(1), t, fg_model::wire::Work::Graph(vec![]), 0..1);
        (lease.heads, lease.options.follow) = (vec![("t".into(), t, Some(head))], follow);
        c.0.fleet
            .lock()
            .unwrap()
            .leases
            .insert(GenId(1), crate::leases::Held { node: 1, stream: None, lease });
        let mut notices = c.0.notices.subscribe();
        c.0.notify_round([(t, head)].into(), vec![]).await;
        let n = notices.recv().await.unwrap();
        assert!(n.manifests.is_empty(), "the ring of notices holds no manifest: each grows with its table");
        let carried: Vec<TableId> = c.0.manifests_of(&n.lance).iter().map(|m| m.0).collect();
        assert_eq!(
            carried,
            if follow { vec![t] } else { vec![] },
            "follow={follow}: a follower opens it with no GET"
        );
    }
}

#[tokio::test]
async fn an_edit_round_carries_the_unrecorded_project_edits() {
    use fg_store::reconcile::{CatalogEdit as E, PROJECT};
    let (c, store) = crate::leases::tests::coordinator().await;
    let log = store.dir.path().join("_catalog/edits");
    let (token, _) = fg_store::auth::mint(fg_model::rpc::TokenKind::Client, None, &[], None);
    defer(&c.0, vec![(PROJECT, E::Token(token))]).await.unwrap(); // as a define's client packs
    let id: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::StringArray::from(vec!["a"]));
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", id)]).unwrap();
    let frames = Box::pin(futures::stream::iter([Ok(rows)]));
    crate::literal::define(&c.0, "t", &Default::default(), frames).await.unwrap();
    flush(&c.0).await.unwrap();
    assert_eq!(std::fs::read_dir(&log).map_or(0, |d| d.count()), 0, "the define's manifest holds them");
}

#[tokio::test]
async fn unrecorded_edits_wait_one_commit_interval_more_for_a_due_round() {
    use fg_store::reconcile::{CatalogEdit as E, PROJECT};
    let (c, store) = crate::leases::tests::coordinator().await;
    let log = store.dir.path().join("_catalog/edits");
    let objects = || std::fs::read_dir(&log).map_or(0, |d| d.count());
    let (token, _) = fg_store::auth::mint(fg_model::rpc::TokenKind::Client, None, &[], None);
    defer(&c.0, vec![(PROJECT, E::Token(token))]).await.unwrap();
    let mut grant = IdGrant::default();
    grant.push(10..20);
    c.0.intake.lock().unwrap().lease(GenId(1), JobId(1), grant);
    c.0.intake.lock().unwrap().accept(crate::intake::tests::part(1, 7, 1, &[15])).unwrap();
    c.0.blocks.unrecorded.lock().await.since = Some(std::time::Instant::now() - UNRECORDED_FOR);
    flush_old(&c.0).await.unwrap();
    assert_eq!(objects(), 0, "the round its parts are due in carries them");
    c.0.intake.lock().unwrap().drop_pending(GenId(1));
    let lease = fg_model::lease::Lease::new(
        JobId(1),
        GenId(1),
        TableId(7),
        fg_model::wire::Work::Graph(vec![]),
        0..1,
    );
    c.0.fleet.lock().unwrap().leases.insert(GenId(1), crate::leases::Held { node: 1, stream: None, lease });
    flush_old(&c.0).await.unwrap();
    assert_eq!(objects(), 0, "a running lease's round carries them too");
    c.0.fleet.lock().unwrap().leases.clear();
    flush_old(&c.0).await.unwrap();
    assert_eq!(objects(), 1, "with no round due, the log takes them past the bound");
}

#[tokio::test]
async fn a_new_tables_row_and_first_blocks_ride_its_first_round() {
    let (c, _store) = crate::leases::tests::coordinator().await;
    let id: arrow_array::ArrayRef = std::sync::Arc::new(arrow_array::StringArray::from(vec!["a"]));
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", id)]).unwrap();
    for (name, rows) in [("t", rows.clone()), ("empty", rows.slice(0, 0))] {
        let frames = Box::pin(futures::stream::iter([Ok(rows)]));
        crate::literal::define(&c.0, name, &Default::default(), frames).await.unwrap();
        assert!(c.0.catalog.table_id(name).await.unwrap().is_some(), "{name} is made");
    }
    assert!(c.0.blocks.unrecorded.lock().await.made.is_empty());
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    // A restarted coordinator never hands out the block the define took.
    let fresh = Blocks::new(c.0.catalog.clone());
    assert!(fresh.next(Counter::Block(t)).await.unwrap() > CHUNK, "the round raised the counter");
}

#[tokio::test]
async fn a_submit_makes_the_system_tables_without_logging_their_rows() {
    let (c, _store) = crate::leases::tests::coordinator().await;
    crate::leases::tests::run(&c).await; // cold: its lease waits for a node
    let mut made = vec![];
    for name in [fg_store::system::ERRORS, fg_store::system::CALLS, fg_store::system::LOGS] {
        made.push(c.0.catalog.table_id(name).await.unwrap().expect("made with the submit"));
    }
    // A table's first manifest carries its row; one never written is not logged (contracts.md §8.16),
    // so its row sets no log deadline that would PUT after the run, as a rerun runs.
    let q = c.0.blocks.unrecorded.lock().await;
    assert!(!q.edits.iter().any(|e| made.contains(&e.0)), "{:?}", q.edits);
}
