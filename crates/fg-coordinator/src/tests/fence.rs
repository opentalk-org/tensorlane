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
    assert!(!relet_due(4, 4) && relet_due(4, 5), "a relet waits for a round started after the fence");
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
    publish.send(Msg::Part(Box::new(part(2)))).await.unwrap();
    let Ok(Some(Msg::Refused(r))) = publish.recv().await else { panic!("a refusal") };
    assert_eq!(r.seq, 2, "later parts are refused");
    assert!(matches!(stream.recv().await, Ok(None)), "the drained lease closes, not relet");
}

#[test]
fn validation_error_fails_the_job_not_fenced() {
    let part = |g: u64, id: u8, file: u64, ty: &str| {
        let cell =
            CellFile { id: FileId(file), column: "y".into(), value_type: ty.into(), ..CellFile::default() };
        let part =
            Part { generation: GenId(g), table: TableId(7), seq: 1, cells: vec![cell], ..Part::default() };
        let at = (Pos(vec![file as i64]), Row { file: FileId(file), row: 0 });
        ((GenId(g), TableId(7)), vec![Pending { part, ids: vec![(Key([id; 16]), at)], probed: 0 }])
    };
    let job = |id: StreamId| JobId(if id.0.0 < 3 { 1 } else { id.0.0 });
    let taken = [part(1, 5, 16, "Int64"), part(2, 5, 17, "Int64"), part(3, 6, 18, "Int64")];
    let p = plan(&taken, job, &Hits::new());
    assert_eq!(p.keep, [0, 0, 1], "the failed job's parts are dropped, the other commits");
    assert!(p.failed.len() == 1 && p.failed[0].0 == JobId(1) && p.failed[0].1.contains("written twice"));
    let taken = [part(1, 5, 16, "Int64"), part(3, 6, 18, "Utf8")];
    let p = plan(&taken, job, &Hits::new());
    assert!(p.keep == [1, 0] && p.failed[0].0 == JobId(3) && p.failed[0].1.contains("Int64 and Utf8"));
}

#[tokio::test]
async fn silent_node_is_fenced_with_its_frontier_and_relet() {
    let (c, _store) = coordinator().await;
    let n = node(&c).await;
    let _beats = hello(&n, "n1", false).await;
    run(&c).await;
    let (stream, l) = lease(&n).await;
    let q = Rpc::Sql {
        query: "SELECT CAST(leases[1]['generation'] AS BIGINT) FROM fg.nodes WHERE id = 'n1'".into(),
        params: String::new(),
        ir: None,
    };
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
    let failure = fg_model::wire::Failure { kind: fg_model::wire::ErrorKind::Arrow, message: "boom".into() };
    let ended = fg_model::wire::Ended {
        generation: l.generation,
        last: vec![],
        outcome: fg_model::wire::Outcome::Failed(failure),
    };
    stream.send(Msg::Ended(ended)).await.unwrap();
    let (state, why) = c.0.status(job, crate::control::Wait::End).await.unwrap();
    assert!(state == fg_model::record::JobState::Failed && why.unwrap().contains("boom"), "not Succeeded");
}

#[tokio::test]
async fn a_round_naming_a_retired_pack_is_refused_for_a_rewrite() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let n = node(&c).await;
    let (_lease, l) = lease(&n).await;
    // A pack nothing names: a whole GC sweep marks it, and a round naming it is refused.
    c.0.put_blobs(&[crate::leases::tests::blob_rows(b"spare")]).await.unwrap();
    let at = c.0.blob_at(&fg_store::blobs::hash(b"spare")).await.unwrap().unwrap();
    let (id, table, generation) = (fg_model::formats::blob_span(&at).pack, l.table, l.generation);
    let plan = fg_store::gc::GcPlan { grace: u64::MAX / 2, ..Default::default() };
    fg_store::gc::sweep(&c.0.store, &c.0.catalog, &plan).await.unwrap();
    let publish = n.open(&format!("publish/{}/{}", generation.0, table.0)).await.unwrap();
    let packs = vec![fg_model::part::PackFile { id, size: 1, tail: 0..1 }];
    let part = |seq| Part { generation, table, seq, packs: packs.clone(), ..Part::default() };
    publish.send(Msg::Part(Box::new(part(1)))).await.unwrap();
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), publish.recv()).await;
    let Ok(Ok(Some(Msg::Refused(r)))) = got else { panic!("a refusal: {got:?}") };
    assert_eq!((r.seq, r.kind), (1, fg_model::wire::ErrorKind::Transient), "{r:?}");
    // The writer sends it again: the stream takes seq 1 again, and (still marked) refuses it again.
    publish.send(Msg::Part(Box::new(part(1)))).await.unwrap();
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), publish.recv()).await;
    assert!(matches!(got, Ok(Ok(Some(Msg::Refused(ref r)))) if r.seq == 1), "{got:?}");
}
