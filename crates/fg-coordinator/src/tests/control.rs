use super::*;
use crate::leases::tests::{coordinator, run};
use fg_link::{Carrier, Faults, pair};
use fg_model::ids::FileId;
use fg_model::record::{Coverage, File, VersionKind};
use fg_model::wire::{ErrorKind, Mark, Msg, Subscribe};
use fg_store::catalog::{Advance, RoundRecord};

/// Records that every fragment of `t` has `y` under the op key `run` uses, as a round would.
async fn cover(s: &Shared) {
    let (t, ctx) = (s.table("t").await.unwrap(), sql::context(&s.store, &s.catalog).await.unwrap());
    let v = s.catalog.head(t).await.unwrap().unwrap();
    s.facts.columns(&ctx, t, "t", Some(v)).await.unwrap();
    let fragment = s.catalog.files(t, v).await.unwrap()[0].id;
    let (column_name, op_key) = ("y".to_owned(), fg_model::ids::Key([7; 16]));
    let (column, key) = (Some(column_name.clone()), Some(op_key));
    let (id, version, files_read) = (FileId(900), v + 1, format!("f{}", fragment.0));
    let file = File {
        table_id: t,
        id,
        fragment,
        column_name: column,
        op_key: key,
        value_type: None,
        version,
        rows: 2,
        tail_start: 0,
        tail_end: 0,
        size: 0,
        retired: None,
        extra: "[]".into(),
    };
    let coverage = vec![Coverage {
        table_id: t,
        fragment,
        column_name,
        op_key,
        files_read,
        sample: None,
        recipe: op_key,
    }];
    let advance = Advance {
        table: t,
        from: Some(v),
        to: v + 1,
        lance: None,
        kind: VersionKind::Job,
        rows: 0,
        job: None,
        files: vec![file],
        coverage,
    };
    s.catalog.commit(&RoundRecord { round: 1, advances: vec![advance], ..Default::default() }).await.unwrap();
    let change = fg_store::tables::Change { table: t, files: vec![], deletes: vec![], job: None };
    s.facts.committed(&[change], &[(t, v + 1)].into());
}

#[tokio::test]
async fn warm_rerun_makes_no_lease_and_no_store_request() {
    let (c, store) = coordinator().await;
    let (client, link) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client).await });
    let notices = link.open("notice").await.unwrap();
    notices.send(Msg::Subscribe(Subscribe::default())).await.unwrap();
    cover(&c.0).await;
    store.faults.take_requests();
    let job = run(&c).await;
    let ten = std::time::Duration::from_secs(10);
    assert_eq!(
        tokio::time::timeout(ten, c.wait(job)).await.expect("no lease to wait for").unwrap(),
        JobState::Succeeded
    );
    assert_eq!(store.faults.take_requests(), [], "planning reads the catalog and the head cache only");
    assert!(c.0.fleet.lock().unwrap().gens().is_empty(), "no lease");
    let Ok(Ok(Some(Msg::Notice(n)))) = tokio::time::timeout(ten, notices.recv()).await else {
        panic!("a notice")
    };
    assert_eq!(n.jobs, [(job, JobState::Succeeded)]);
    // Answers on rpc streams: rows then the end, or one failure with its kind.
    let ask = async |n: u32, rpc: Rpc| {
        let s = link.open(&format!("rpc/{n}")).await.unwrap();
        s.send(Msg::Rpc(rpc)).await.unwrap();
        s.send(Msg::Mark(Mark::End)).await.unwrap();
        let mut got = vec![];
        while let Ok(Some(m)) = s.recv().await {
            got.push(m);
        }
        got
    };
    let got = ask(1, Rpc::Sql { query: "SELECT x FROM t WHERE x > $1".into(), params: "[1]".into() }).await;
    assert!(
        matches!(&got[..], [Msg::Reply(Reply::Done), Msg::Batch(b), Msg::Mark(Mark::End)] if b.num_rows() == 1)
    );
    let got = ask(2, Rpc::Status { job: JobId(99) }).await;
    assert!(matches!(&got[..], [Msg::Failed(f)] if f.kind == ErrorKind::NotFound));
    let got = ask(3, Rpc::Status { job }).await;
    assert!(matches!(&got[..], [Msg::Reply(Reply::Status { state: JobState::Succeeded, error: None }), _]));
}
