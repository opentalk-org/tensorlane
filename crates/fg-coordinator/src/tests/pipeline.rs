use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::wire::{Part, Round};
use std::sync::Arc;
use std::time::Duration;

/// A client writer gen on table `t` of `coordinator()`, its catalog edits flushed: it sends parts
/// of one row each, every part asking for a round of its own.
struct Writer {
    c: crate::Coordinator,
    store: fg_testkit::TempStore,
    t: TableId,
    w: fg_model::rpc::WriteGrant,
    link: fg_link::Link,
    publish: fg_link::Stream,
    before: u64,
}

impl Writer {
    async fn new() -> Writer {
        let (c, store) = crate::leases::tests::coordinator().await; // t: a, b
        let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
        let reply = c.control(fg_model::rpc::Rpc::Append { table: "t".into() }, vec![]).await.unwrap().reply;
        let fg_model::wire::Reply::Write(w) = reply else { panic!("a write grant") };
        let (client, link) = fg_link::pair(fg_link::Carrier::Mem(fg_link::Faults::default())).await.unwrap();
        let served = c.clone();
        tokio::spawn(async move { served.serve_client(client, None).await });
        let publish = link.open(&format!("publish/{}/{}", w.generation.0, w.table.0)).await.unwrap();
        crate::blocks::flush(&c.0).await.unwrap(); // the grant's catalog edits ride no round of the test
        let mut r = Writer { c, store, t, w, link, publish, before: 0 };
        // Part 1 relaxes the table's schema (its file lacks `__fg_h`): a round that widens ends its
        // chain, so the tests' rounds come after it.
        r.send(1).await;
        r.acked(1).await;
        crate::blocks::flush(&r.c.0).await.unwrap(); // its edits too: an edit waiting for `t` ends chains
        r.before = r.c.0.catalog.head(t).await.unwrap().unwrap();
        r
    }

    /// Waits for the ack of part `seq`.
    async fn acked(&self, seq: u64) {
        loop {
            let ack = tokio::time::timeout(Duration::from_secs(5), self.publish.recv()).await.expect("acks");
            if let Ok(Some(fg_model::wire::Msg::Ack { seq: k, .. })) = ack
                && k >= seq
            {
                return;
            }
        }
    }

    async fn send(&self, seq: u64) {
        let (id, pos, s) = (FileId(self.w.ids.start + seq), Pos(vec![9, seq as i64]), &self.c.0);
        let rows = arrow_array::RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(arrow_array::StringArray::from(vec![format!("n{seq}")])) as arrow_array::ArrayRef,
            ),
            ("_pos", Arc::new(Pos::to_arrow(&[pos]))),
            ("x", Arc::new(arrow_array::Int64Array::from(vec![seq as i64]))),
        ])
        .unwrap();
        let f = fg_store::tables::write_fragment(&s.store, self.t, id, &rows).await.unwrap();
        let columns = f.schema.fields().iter().map(|c| (c.name().clone(), fg_store::schema::field_text(c)));
        let (rows, size, tail, extra, columns) = (f.rows, f.size, f.tail, f.extra, columns.collect());
        let file = fg_model::wire::DataFile { id, rows, size, tail, columns, extra, span: None };
        let (generation, table) = (self.w.generation, self.w.table);
        let part = Part { generation, table, seq, files: vec![file], round: Round::Now, ..Part::default() };
        self.publish.send(fg_model::wire::Msg::Part(Box::new(part))).await.unwrap();
    }

    /// Whether `cond` holds within 5 s (checked every millisecond until then).
    async fn within(cond: impl AsyncFn() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !cond().await {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        true
    }

    /// The manifest path of Lance version `ahead` past the head's.
    async fn manifest(&self, ahead: u64) -> String {
        let lance = self.c.0.catalog.lance_version(self.t, self.before).await.unwrap().unwrap();
        format!("tables/{}/_versions/{}", self.t.0, u64::MAX - (lance + ahead))
    }
}

#[tokio::test]
async fn a_rounds_manifest_put_starts_while_the_previous_rounds_is_in_flight() {
    // Rounds over one table pipeline: round 2 builds its manifest on round 1's, before round 1's
    // lands; both record in round order, at consecutive versions.
    let r = Writer::new().await;
    let (s, faults, t) = (&r.c.0, &r.store.faults, r.t);
    let manifests = format!("tables/{}/_versions", t.0);
    faults.inject(fg_testkit::Op::Put, &manifests, fg_testkit::Action::Block);
    r.send(2).await;
    Writer::within(async || faults.blocked() >= 1).await; // part 3 needs a round of its own
    r.send(3).await;
    let pipelined = Writer::within(async || faults.blocked() >= 2).await;
    faults.clear(&manifests);
    assert!(pipelined, "round 2's manifest PUT waited for round 1's ({} in flight)", faults.blocked());
    r.acked(3).await;
    let head = s.catalog.head(t).await.unwrap().unwrap();
    assert_eq!(head, r.before + 2, "one version per round, in order");
    let files = s.catalog.files(t, head).await.unwrap();
    assert!(
        (2..=3).all(|k| files.iter().any(|f| f.id == FileId(r.w.ids.start + k))),
        "both rounds' fragments"
    );
}

#[tokio::test]
async fn a_round_on_a_failed_round_records_nothing_and_its_parts_are_refused() {
    // Round 2 built on round 1's manifest; round 1's PUT then fails for good. Round 2's PUT
    // landed, but it never records: the head stays, and its part goes back to its writer.
    let r = Writer::new().await;
    let (s, faults, t) = (&r.c.0, &r.store.faults, r.t);
    let (first, second) = (r.manifest(1).await, r.manifest(2).await);
    faults.inject(fg_testkit::Op::Put, &first, fg_testkit::Action::Block);
    faults.inject(fg_testkit::Op::Put, &second, fg_testkit::Action::Block);
    r.send(2).await;
    Writer::within(async || faults.blocked() >= 1).await; // part 3 needs a round of its own
    r.send(3).await;
    let pipelined = Writer::within(async || faults.blocked() >= 2).await;
    faults.clear(&second);
    Writer::within(async || faults.blocked() < 2).await; // round 2's manifest landed
    // The held PUT fails: a Deny on a shorter prefix, which `clear(&first)` keeps, takes over.
    faults.inject(fg_testkit::Op::Put, &first[..first.len() - 1], fg_testkit::Action::Deny);
    faults.clear(&first);
    assert!(pipelined, "round 2 waited for round 1");
    let refused = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match r.publish.recv().await {
                Ok(Some(fg_model::wire::Msg::Refused(f))) if f.seq == 3 => return true,
                Ok(Some(fg_model::wire::Msg::Ack { seq, .. })) if seq >= 3 => return false,
                Ok(Some(_)) => {}
                _ => return false,
            }
        }
    });
    assert!(refused.await.unwrap_or(false), "round 2's part is refused, never acked");
    assert_eq!(s.catalog.head(t).await.unwrap(), Some(r.before), "neither round recorded");
    drop(r.link);
}

#[tokio::test]
async fn a_failed_round_leaves_the_round_before_it_to_record() {
    // Round 2 fails while round 1's manifest PUT is held: round 1 still records, alone.
    let r = Writer::new().await;
    let (s, faults, t) = (&r.c.0, &r.store.faults, r.t);
    let (first, second) = (r.manifest(1).await, r.manifest(2).await);
    faults.inject(fg_testkit::Op::Put, &first, fg_testkit::Action::Block);
    faults.inject(fg_testkit::Op::Put, &second, fg_testkit::Action::Deny);
    r.send(2).await;
    Writer::within(async || faults.blocked() >= 1).await; // part 3 needs a round of its own
    r.send(3).await;
    let (mut acked, mut refused) = (0, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while acked < 2 && tokio::time::Instant::now() < deadline {
        let Ok(Ok(Some(m))) = tokio::time::timeout_at(deadline, r.publish.recv()).await else { break };
        match m {
            fg_model::wire::Msg::Refused(f) if f.seq == 3 => {
                refused = true;
                faults.clear(&first); // round 2 failed; now round 1's PUT lands
            }
            fg_model::wire::Msg::Ack { seq, .. } => acked = acked.max(seq),
            _ => {}
        }
    }
    faults.clear(&first);
    assert!(refused, "round 2's part is refused");
    assert_eq!(acked, 2, "round 1's part is acked");
    assert_eq!(s.catalog.head(t).await.unwrap(), Some(r.before + 1), "round 1 recorded alone");
}

#[test]
fn a_chained_rounds_rows_the_catalog_already_holds_are_validated_once() {
    // The round before recorded between the chain's take and the round's `_id` probe: the probe
    // already returns its rows, so the chain adds none of them again ("written twice" else).
    let (t, job) = (TableId(1), fg_model::ids::JobId(1));
    let at = (Pos(vec![1, 1]), fg_model::formats::Row { file: FileId(7), row: 0 });
    let (seen, new) = ((Key([1; 16]), at.clone()), (Key([2; 16]), (Pos(vec![1, 2]), at.1)));
    let links = super::Links::default();
    links.0.lock().unwrap().insert(
        t,
        super::Link {
            base: None,
            sides: vec![(job, vec![seen.clone(), new.clone()])],
            gone: Default::default(),
            schemas: vec![],
            issued: 2,
            finished: [0].into(),
            through: tokio::sync::watch::channel(1).0,
            failed: None,
            closed: false,
            _lock: None,
        },
    );
    let mut hits = crate::validate::Hits::from([(t, vec![(job, vec![seen.clone()])])]);
    links.context(&super::Tickets(vec![(t, 1)]), &mut hits, &mut Default::default());
    let ids: Vec<_> = hits[&t].iter().flat_map(|(_, ids)| ids).map(|(k, _)| *k).collect();
    assert_eq!(ids, vec![seen.0, new.0]);
    // A restarted call's row and its void in one part of the round before: its rewrite in this
    // round finds no row ("written twice, at [1, 0, 2] and [1, 0, 2]" else).
    let voided = (Key([3; 16]), (Pos(vec![1, 0, 2]), fg_model::formats::Row { file: FileId(8), row: 0 }));
    if let Some(l) = links.0.lock().unwrap().get_mut(&t) {
        l.sides = vec![(job, vec![voided])];
        l.gone = [fg_model::ids::RowAddr::new(FileId(8), 0)].into();
    }
    let mut hits = crate::validate::Hits::new();
    links.context(&super::Tickets(vec![(t, 1)]), &mut hits, &mut Default::default());
    assert!(hits[&t].iter().all(|(_, ids)| ids.is_empty()), "{:?}", hits[&t]);
}

#[tokio::test]
async fn a_round_whose_store_stays_unavailable_fails_instead_of_refusing_forever() {
    // The store answers every manifest PUT "unavailable" (its client's retries spent): a transient
    // refusal would have the writer send the part again, round after round; it is refused for good.
    let r = Writer::new().await;
    let manifests = format!("tables/{}/_versions", r.t.0);
    r.store.faults.inject(fg_testkit::Op::Put, &manifests, fg_testkit::Action::Unavailable);
    r.send(2).await;
    let refused = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match r.publish.recv().await {
                Ok(Some(fg_model::wire::Msg::Refused(f))) => return f,
                Ok(Some(_)) => {}
                other => panic!("the publish stream ended: {other:?}"),
            }
        }
    });
    let refused = refused.await.expect("an answer within 60 s");
    r.store.faults.clear(&manifests);
    assert_ne!(refused.kind, fg_model::wire::ErrorKind::Transient, "{refused:?}");
}

/// Stages a round with `tickets` on `links` whose base is version `version` of table `t`.
fn stage(
    links: &super::Links,
    (t, version): (TableId, u64),
    tickets: &super::Tickets,
    guards: &mut super::Guards,
) {
    let schema = lance::datatypes::Schema::try_from(&arrow_schema::Schema::empty()).unwrap();
    let format = lance::table::format::DataStorageFormat::default();
    let manifest = lance::table::format::Manifest::new(schema, Arc::new(vec![]), format, Default::default());
    let head = fg_model::record::Head { table_id: t, version, lance: version };
    let base = fg_store::tables::Base { head, manifest: Arc::new(manifest), files: vec![] };
    let (job, deletes) = (|_: &crate::intake::StreamId| fg_model::ids::JobId(1), Default::default());
    let next = fg_store::tables::Bases::from([(t, base)]);
    let staged = super::Staged { next, kept: &[], job: &job, deletes: &deletes, changes: &[], open: true };
    links.staged(staged, tickets, guards);
}

#[tokio::test]
async fn a_chain_takes_no_round_while_its_newest_round_has_not_staged() {
    // Round 2 took its ticket on round 1's base; round 1 then recorded before round 2 staged. A
    // round 3 taken now would build on round 1's base too: rounds 2 and 3 advance from one head,
    // and the later fails its job ("commit: table 3: head is not Some(2)" in the 503 sweep).
    let (t, locks, links) = (TableId(3), super::Locks::default(), super::Links::default());
    let mut guards = std::collections::BTreeMap::from([(t, locks.lock([t]).await.remove(0))]);
    stage(&links, (t, 1), &super::Tickets::default(), &mut guards); // round 1 starts the chain
    let mut first = super::Tickets::default();
    links.started(&mut first, [t]);
    let only = std::collections::BTreeSet::from([t]);
    assert_eq!(links.open(&locks), only, "round 1 staged: round 2 may build on it");
    let second = links.reserve(&only);
    links.finish(first, true);
    assert!(links.open(&locks).is_empty(), "round 2 has not staged: its base is not the chain's yet");
    stage(&links, (t, 2), &second, &mut Default::default());
    assert_eq!(links.open(&locks), only, "round 2 staged");
    let third = links.reserve(&only);
    let bases = links.context(&third, &mut Default::default(), &mut Default::default());
    assert_eq!(bases[&t].head.version, 2, "round 3 builds on round 2");
}
