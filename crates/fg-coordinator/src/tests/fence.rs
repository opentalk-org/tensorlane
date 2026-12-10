use super::*;
use crate::intake::{Pending, StreamId};
use crate::leases::tests::{coordinator, hello, lease, node, run};
use crate::validate::{Hits, plan};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, TableId};
use fg_model::rpc::Rpc;
use fg_model::wire::{CellFile, Part};

#[tokio::test]
async fn fence_steps() {
    let frontier = vec![(TableId(3), 2)];
    assert_eq!(message(GenId(1), Why::Cancel, frontier.clone()).frontier, None, "a cancel has no frontier");
    assert_eq!(message(GenId(1), Why::Lost, frontier.clone()).frontier, Some(frontier));
    assert!(!relet_due(4, 4, 0) && relet_due(4, 5, 0), "a relet waits for a round started after the fence");
    // A round started later may end first (an empty take, other tables): the relet's chains read
    // the catalog, so they wait for the gen's parts in flight to commit, or a link is written twice.
    assert!(!relet_due(4, 5, 1), "and for the gen's parts in flight");
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let n = node(&c).await;
    let (stream, l) = lease(&n).await;
    let publish = n.open(&format!("publish/{}/{}", l.generation.0, l.table.0)).await.unwrap();
    let (generation, table, deps) = (l.generation, l.table, vec![FileId(l.ids.start)]);
    let part = |seq| Part { generation, table, seq, deps: deps.clone(), ..Part::default() };
    publish.send(Msg::Part(Box::new(part(1)))).await.unwrap();
    let received = async || c.0.intake.lock().unwrap().streams().next().is_some();
    fg_testkit::eventually(std::time::Duration::from_secs(5), received).await;
    // A cancel, a second cancel and a failure of the same job send one fence, with no frontier.
    c.cancel(job).await;
    c.cancel(job).await;
    c.0.fail(job, "again".into()).await;
    let Ok(Some(Msg::Fence(f))) = stream.recv().await else { panic!("a fence") };
    assert_eq!(f, Fence { generation, frontier: None });
    // The cancelled gen drains at the next round, which closes its publish stream: part 2 meets a
    // refusal, or the close when the drain came first. Either way it is never queued.
    let _ = publish.send(Msg::Part(Box::new(part(2)))).await;
    match publish.recv().await {
        Ok(Some(Msg::Refused(r))) => assert_eq!(r.seq, 2, "later parts are refused"),
        Ok(None) | Err(_) => {}
        other => panic!("a refusal or the close, not {other:?}"),
    }
    assert!(c.0.intake.lock().unwrap().received(generation).values().all(|s| *s < 2), "never queued");
    assert!(matches!(stream.recv().await, Ok(None)), "the drained lease closes, not relet");
}

#[test]
fn column_types_keep_their_field_metadata() {
    use arrow_schema::{DataType as T, Field};
    let tag = |f: Field, t: &str| f.with_metadata([("fg".to_owned(), t.to_owned())].into());
    let point =
        tag(Field::new("p", T::Struct(vec![Field::new("x", T::Int64, true)].into()), true), "record:P");
    let f = tag(Field::new("y", T::Struct(vec![point].into()), true), "tensor:numpy");
    assert_eq!(crate::validate::value_type("y", &serde_json::to_string(&f).unwrap()).unwrap(), f);
}

#[test]
fn validation_error_fails_the_job_not_fenced() {
    let part = |g: u64, id: u8, file: u64, ty: &str| {
        let ty = serde_json::to_string(&arrow_schema::Field::new("y", ty.parse().unwrap(), true)).unwrap();
        let cell = CellFile { id: FileId(file), column: "y".into(), value_type: ty, ..CellFile::default() };
        let part =
            Part { generation: GenId(g), table: TableId(7), seq: 1, cells: vec![cell], ..Part::default() };
        let at = (Pos(vec![file as i64]), Row { file: FileId(file), row: 0 });
        ((GenId(g), TableId(7)), vec![Pending { part, ids: vec![(Key([id; 16]), at)], probed: 0 }])
    };
    let job = |id: StreamId| JobId(if id.0.0 < 3 { 1 } else { id.0.0 });
    let taken = [part(1, 5, 16, "Int64"), part(2, 5, 17, "Int64"), part(3, 6, 18, "Int64")];
    let p = plan(&taken, job, &Hits::new(), &Default::default(), &[]);
    assert_eq!(p.keep, [0, 0, 1], "the failed job's parts are dropped, the other commits");
    assert!(p.failed.len() == 1 && p.failed[0].0 == JobId(1) && p.failed[0].1.contains("written twice"));
    let taken = [part(1, 5, 16, "Int64"), part(3, 6, 18, "Utf8")];
    let p = plan(&taken, job, &Hits::new(), &Default::default(), &[]);
    assert!(p.keep == [1, 0] && p.failed[0].0 == JobId(3) && p.failed[0].1.contains("Int64 and Utf8"));
}

#[test]
fn parts_typing_a_column_alike_but_tagging_it_otherwise_both_commit() {
    // Types compare by data type; field metadata (codec tags) from network input never panics a round.
    let part = |g: u64, file: u64, tag: &str| {
        let f = arrow_schema::Field::new("y", arrow_schema::DataType::Int64, true);
        let ty = serde_json::to_string(&f.with_metadata([("fg".to_owned(), tag.to_owned())].into())).unwrap();
        let cell = CellFile { id: FileId(file), column: "y".into(), value_type: ty, ..CellFile::default() };
        let part =
            Part { generation: GenId(g), table: TableId(7), seq: 1, cells: vec![cell], ..Part::default() };
        ((GenId(g), TableId(7)), vec![Pending { part, ids: vec![], probed: 0 }])
    };
    let taken = [part(1, 16, "a"), part(2, 17, "b")];
    let p = plan(&taken, |id: StreamId| JobId(id.0.0), &Hits::new(), &Default::default(), &[]);
    assert!(p.keep == [1, 1] && p.failed.is_empty(), "{p:?}");
}

#[tokio::test]
async fn silent_node_is_fenced_with_its_frontier_and_relet() {
    let (c, _store) = coordinator().await;
    let n = node(&c).await;
    let _beats = hello(&n, "n1", false).await;
    run(&c).await;
    let (stream, l) = lease(&n).await;
    let query = "SELECT CAST(leases[1]['generation'] AS BIGINT) FROM fg.nodes WHERE id = 'n1'".into();
    let q = Rpc::Sql { query, params: String::new(), ir: None };
    let rows = c.control(q, vec![]).await.unwrap().rows;
    use arrow_array::cast::AsArray;
    let listed = rows[0].column(0).as_primitive::<arrow_array::types::Int64Type>().value(0);
    assert_eq!(listed as u64, l.generation.0, "fg.nodes lists the node's live lease");
    // No Beat for the lease TTL (600 ms): the node's gen is fenced as lost, keeping its frontier.
    let fence = tokio::time::timeout(std::time::Duration::from_secs(5), stream.recv()).await.unwrap();
    let Ok(Some(Msg::Fence(f))) = fence else { panic!("a fence") };
    assert_eq!((f.generation, f.frontier.is_some()), (l.generation, true));
    let other = node(&c).await;
    let (_s, relet) = lease(&other).await;
    assert!(relet.generation > l.generation && relet.work == l.work, "its work is relet");
}

#[tokio::test]
async fn a_failed_lease_fails_its_job() {
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let (stream, l) = lease(&node(&c).await).await;
    use fg_model::wire::{Ended, ErrorKind, Failure, Outcome};
    let outcome = Outcome::Failed(Failure { kind: ErrorKind::Arrow, message: "boom".into() });
    stream.send(Msg::Ended(Ended { generation: l.generation, last: vec![], outcome })).await.unwrap();
    let (state, why) = c.0.status(job, crate::control::Wait::End).await.unwrap();
    assert!(state == fg_model::record::JobState::Failed && why.unwrap().contains("boom"), "not Succeeded");
}

#[tokio::test]
async fn a_job_whose_store_is_lost_settles_failed_within_one_outage() {
    // Every store request fails "unavailable": the job's failure records (its `fg.errors` row,
    // bundle, job record) pay one `OUTAGE` in all, not one each, and `wait` then hears the reason.
    let (c, store) = coordinator().await;
    let job = run(&c).await;
    let (stream, l) = lease(&node(&c).await).await;
    for op in [fg_testkit::Op::Put, fg_testkit::Op::Get, fg_testkit::Op::Head] {
        store.faults.inject(op, "", fg_testkit::Action::Unavailable);
    }
    use fg_model::wire::{Ended, ErrorKind, Failure, Outcome};
    let outcome = Outcome::Failed(Failure { kind: ErrorKind::Failed, message: "S3 is gone".into() });
    stream.send(Msg::Ended(Ended { generation: l.generation, last: vec![], outcome })).await.unwrap();
    let within = crate::tables::OUTAGE.deadline + std::time::Duration::from_secs(5);
    let status = c.0.status(job, crate::control::Wait::End);
    let settled = tokio::time::timeout(within, status).await.expect("settled within one outage");
    let (state, why) = settled.unwrap();
    assert_eq!(state, fg_model::record::JobState::Failed);
    let why = why.unwrap();
    assert!(why.contains("S3 is gone"), "the lease's failure is the reason: {why}");
}

#[tokio::test]
async fn a_round_naming_a_retired_pack_is_refused_for_a_rewrite() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let n = node(&c).await;
    let (_lease, l) = lease(&n).await;
    // A writer's pack that no file names: a whole GC sweep marks it, and a round naming it is refused.
    use crate::blobs::{PackWriter, hash, key};
    let (mut pack, (table, generation)) = (PackWriter::new(FileId(7777)), (l.table, l.generation));
    pack.push(key(&hash(b"x")).unwrap(), fg_deps_dylib::fg_deps::bytes::Bytes::from_static(b"x"));
    let packs = vec![pack.finish(&c.0.store).await.unwrap()];
    let publish = n.open(&format!("publish/{}/{}", generation.0, table.0)).await.unwrap();
    let part = |seq| Part { generation, table, seq, packs: packs.clone(), ..Part::default() };
    let answer = async |seq| {
        publish.send(Msg::Part(Box::new(part(seq)))).await.unwrap();
        let got = tokio::time::timeout(std::time::Duration::from_secs(5), publish.recv()).await;
        got.unwrap().unwrap().unwrap()
    };
    // Reusing a live pack, again and again, commits.
    assert!(matches!(answer(1).await, Msg::Ack { seq: 1, .. }));
    assert!(matches!(answer(2).await, Msg::Ack { seq: 2, .. }));
    let plan = crate::gc::gc::GcPlan { grace: u64::MAX / 2, ..Default::default() };
    crate::gc::gc::sweep(&c.0.store, &c.0.catalog, &plan).await.unwrap();
    let Msg::Refused(r) = answer(3).await else { panic!("a refusal") };
    assert_eq!((r.seq, r.kind), (3, fg_model::wire::ErrorKind::Transient), "{r:?}");
    // The writer sends it again: the stream takes seq 3 again, and (still marked) refuses it again.
    assert!(matches!(answer(3).await, Msg::Refused(r) if r.seq == 3));
}

#[tokio::test]
async fn a_failed_start_records_its_failure_or_says_it_could_not() {
    // jobs.rs swallowed the failed job's records (`let _ =`): a lost write left no trace of why.
    use fg_testkit::{Action, Op};
    let (c, s) = coordinator().await;
    let unsent = || {
        let mut g = fg_logic::ir::GraphSpec::default();
        g.column("t", "y", &fg_logic::ir::OpSpec::new("f", Key([7; 16]), "python", "m:f"), &["x"]);
        let bundle = Some(crate::blobs::hash(b"never sent"));
        let meta = fg_model::rpc::JobMeta { bundle, ..Default::default() };
        Rpc::Run(Box::new(fg_model::rpc::Submit { ir: g.encode(), meta, ..Default::default() }))
    };
    let t = crate::tables::system_table(&c.0.catalog, crate::tables::ERRORS).await.unwrap();
    let errors = "groups/".to_owned();
    s.faults.inject(Op::Put, &errors, Action::Deny);
    let e = c.control(unsent(), vec![]).await.unwrap_err().to_string();
    assert!(e.contains("was not sent") && e.contains("not recorded"), "a lost record is reported: {e}");
    // Denied until the first try fails: the write is tried again and lands.
    s.faults.take_requests();
    let put = |r: &fg_testkit::Request| r.op == Op::Put && r.path.starts_with(&errors);
    let clear = async {
        fg_testkit::eventually(std::time::Duration::from_secs(5), async || {
            s.faults.take_requests().iter().any(put)
        })
        .await;
        s.faults.clear(&errors);
    };
    let head = c.0.catalog.head(t).await.unwrap();
    let (e, ()) = tokio::join!(c.control(unsent(), vec![]), clear);
    let e = e.unwrap_err().to_string();
    assert!(e.contains("was not sent") && !e.contains("not recorded"), "{e}");
    assert_ne!(c.0.catalog.head(t).await.unwrap(), head, "the failure row is in fg.errors");
}

#[tokio::test]
async fn a_part_that_read_an_append_which_then_fails_is_dropped_and_relet() {
    // A follow lease reads a client append once it is accepted (`Notice::accepted`), before it
    // commits. The append's job then fails: the lease's part must never commit, and its work is relet.
    let (c, _store) = coordinator().await;
    run(&c).await;
    let n = node(&c).await;
    let (lease_stream, l) = lease(&n).await;
    let append = c
        .control(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: false }, vec![])
        .await
        .unwrap()
        .reply;
    let fg_model::wire::Reply::Write(w) = append else { panic!("a write grant") };
    let (client, link) = fg_link::pair(fg_link::Carrier::Mem(fg_link::Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client, None).await });
    let writer = link.open(&format!("publish/{}/{}", w.generation.0, w.table.0)).await.unwrap();
    // Its fragment, held from committing by a pack whose PUT never lands.
    let x =
        serde_json::to_string(&arrow_schema::Field::new("x", arrow_schema::DataType::Int64, true)).unwrap();
    let (f, columns) = (FileId(w.ids.start), vec![("x".into(), x)]);
    let file =
        fg_model::part::DataFile { id: f, rows: 1, size: 1, tail: 0..1, columns, ..Default::default() };
    let (generation, table, pending) = (w.generation, w.table, vec![FileId(w.ids.start + 1)]);
    let held = Part { generation, table, seq: 1, files: vec![file], pending, ..Part::default() };
    writer.send(Msg::Part(Box::new(held))).await.unwrap();
    let received = async |g| c.0.intake.lock().unwrap().received(g).values().any(|s| *s == 1);
    fg_testkit::eventually(std::time::Duration::from_secs(5), async || received(generation).await).await;
    // The lease's part read it live.
    let publish = n.open(&format!("publish/{}/{}", l.generation.0, l.table.0)).await.unwrap();
    let derived = Part { generation: l.generation, table: l.table, seq: 1, deps: vec![f], ..Part::default() };
    publish.send(Msg::Part(Box::new(derived))).await.unwrap();
    fg_testkit::eventually(std::time::Duration::from_secs(5), async || received(l.generation).await).await;
    let tag = *c.0.writers.lock().unwrap().get(&generation).expect("a writer");
    c.0.fail(tag, "the append failed in its round".into()).await;
    let fence = tokio::time::timeout(std::time::Duration::from_secs(5), lease_stream.recv()).await.unwrap();
    let Ok(Some(Msg::Fence(fence))) = fence else { panic!("the reader is fenced") };
    assert_eq!(fence.generation, l.generation);
    // Rounds go on; the part never commits (no Ack), and the lease's work is relet.
    let relet = tokio::time::timeout(std::time::Duration::from_secs(5), lease(&n)).await.expect("a relet");
    assert!(relet.1.generation > l.generation && relet.1.work == l.work, "its work is relet");
    let ack = tokio::time::timeout(std::time::Duration::from_millis(500), publish.recv()).await;
    assert!(
        !matches!(ack, Ok(Ok(Some(Msg::Ack { .. })))),
        "the part that read the failed append committed: {ack:?}"
    );
}

#[test]
fn a_relet_reader_keeps_a_live_input_whose_writer_is_relet_in_the_same_pass() {
    // The writer's old gen drained and was released while the pass relet the reader: only its
    // relet still writes the table, and the reader must keep following it.
    let (job, t) = (JobId(1), TableId(5));
    let writer = fg_model::lease::Lease::new(job, GenId(3), t, fg_model::wire::Work::Graph(vec![]), 0..1);
    let fleet = crate::leases::Fleet::default();
    assert!(!fleet.written(job, t, &[]), "no writer: read from the store");
    assert!(fleet.written(job, t, &[&writer]), "the writer's relet still writes it");
    assert!(!fleet.written(JobId(2), t, &[&writer]), "another job's writer does not count");
}

#[tokio::test]
async fn a_followed_head_rides_the_jobs_next_round_with_no_transaction_of_its_own() {
    let (c, store) = coordinator().await;
    let job = run(&c).await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let head = c.0.catalog.head(t).await.unwrap().unwrap();
    let mut lease = fg_model::lease::Lease::new(job, GenId(9), t, fg_model::wire::Work::Graph(vec![]), 0..1);
    (lease.heads, lease.options.follow) = (vec![("t".into(), t, Some(head))], true);
    let held = crate::leases::Held { node: 1, stream: None, lease };
    c.0.fleet.lock().unwrap().leases.insert(GenId(9), held);
    crate::blocks::flush(&c.0).await.unwrap(); // the submit's edits
    let db = store.dir.path().join("c.sqlite");
    let before = fg_testkit::transactions(&db);
    c.0.notify_round([(t, head + 1)].into(), vec![]).await;
    assert_eq!(fg_testkit::transactions(&db), before, "a round of a following job is one transaction");
    let jobs: std::collections::HashMap<StreamId, JobId> = [((GenId(9), t), job)].into();
    let input = serde_json::json!({"table": "t", "version": head + 1});
    let names = |e: &(TableId, CatalogEdit)| match &e.1 {
        CatalogEdit::Job(r) => r.inputs.contains(&input.to_string()),
        _ => false,
    };
    assert!(c.0.round_edits(&[], &jobs, true).1.iter().any(names), "the job's next round records it");
}
