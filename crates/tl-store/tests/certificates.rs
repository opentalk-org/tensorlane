mod common;
use common::{batch, schema, store};
use serde_json::Value;
use tl_catalog::ProbeSpec;
use tl_core::{Error, Result, Set};
use tl_graph::LineageId;
use tl_pack::Scoped;
use tl_run::Caller;
use tl_storage::Local;
use tl_store::{Catalog, Store};

async fn inspect(s: &Store<Local>, id: LineageId) -> Result<()> {
    let caller = Caller::unlimited("owner", s.store().clone());
    let nodes = Set::from([id]);
    let base = s.base(&caller, "main", None, None, &nodes).await?;
    let spec = ProbeSpec { nodes: nodes.clone(), binding: "verify".into(), ..Default::default() };
    let probe = s.probe(&base, &spec).await;
    let read = s.history().read_tables(&s.history().read_branch("main")?, &nodes);
    assert_eq!(s.traffic().requests, 0);
    assert!(matches!(probe, Err(Error::PlanStale)), "accepted damaged coverage on a probe");
    assert!(matches!(read, Err(Error::PlanStale)), "accepted damaged coverage for a read");
    Ok(())
}

#[tokio::test]
async fn dense_coverage_is_bound_to_the_actual_ports_and_order() -> Result<()> {
    for case in ["root", "order", "routes", "counts"] {
        let (dir, s) = store();
        let id = LineageId("source".into());
        let root = s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![3, 4])).await?;
        let commit = s.history().put_source(&s.head("main")?, &id, &root)?;
        drop(s);
        let db = dir.path().join("catalog");
        {
            let conn = rusqlite::Connection::open(db.join("catalog.sqlite")).unwrap();
            let raw: Vec<u8> = conn.query_row("SELECT body FROM completions", [], |row| row.get(0)).unwrap();
            let mut cert: Value = serde_json::from_slice(&raw).unwrap();
            let coverage = &mut cert["proof"]["coverage"];
            assert_eq!(coverage["scopes"], 2);
            if case == "counts" {
                coverage["scopes"] = 1.into();
                coverage["completed"] = 1.into();
            } else {
                coverage[case] = "a".repeat(64).into();
            }
            let bytes = serde_json::to_vec(&cert).unwrap();
            assert_eq!(conn.execute("UPDATE completions SET body=?1", [bytes]).unwrap(), 1);
        }
        let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20).unwrap();
        let reopened = Store::open(&db, objects)?;
        eprintln!("checking {case}");
        inspect(&reopened, id).await?;
        assert_eq!(reopened.head("main")?.expected, Some(commit));
    }
    Ok(())
}
