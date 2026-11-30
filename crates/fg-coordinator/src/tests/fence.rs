use super::*;
use crate::intake::{Pending, StreamId};
use crate::leases::tests::{coordinator, lease, node, run};
use crate::validate::{Hits, plan};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, TableId};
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
