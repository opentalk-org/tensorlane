use crate::leases::tests::coordinator;
use fg_model::rpc::{Rpc, TableOptions};

/// `doc=` and `disk_cache=` of a define or declare land on the table's row; a later open without
/// them (`None`) keeps what is stored, and one with them replaces it.
#[tokio::test]
async fn table_options_persist_until_overridden() {
    let (c, _s) = coordinator().await;
    let declare = async |doc: Option<&str>, disk_cache: Option<bool>| {
        let options = TableOptions { doc: doc.map(str::to_owned), disk_cache, ..Default::default() };
        c.control(Rpc::Declare { table: "t".into(), options }, vec![]).await.unwrap();
        let row = c.0.catalog.tables().await.unwrap().into_iter().find(|t| t.name == "t").unwrap();
        (row.doc, row.disk_cache)
    };
    assert_eq!(declare(None, None).await, (None, false), "a new table does not cache");
    assert_eq!(declare(Some("rows"), Some(true)).await, (Some("rows".into()), true));
    assert_eq!(declare(None, None).await, (Some("rows".into()), true), "reopening keeps them");
    assert!(!declare(None, Some(false)).await.1);
}

/// A table declared by name only (`p.table("samples")`) and then given a writer is an op output:
/// the job writing it asks for an Op table (a loop's `samples` failed "Editable, not Op").
#[tokio::test]
async fn a_name_only_table_given_a_writer_becomes_an_op_table() {
    let (c, _s) = coordinator().await;
    c.control(Rpc::Declare { table: "samples".into(), options: TableOptions::default() }, vec![])
        .await
        .unwrap();
    crate::indexes::define_writer(&c.0.catalog, "samples", "explorer".into(), None, (b"{}", None))
        .await
        .unwrap();
    let kind = fg_model::record::TableKind::Op;
    assert!(c.0.catalog.table("samples", kind).await.is_ok(), "the writer's table is an op output");
}

/// An append to a followed table names its fragment in a notice before it commits. A follow
/// lease's part that read it never commits if the append then fails, whether the part arrived
/// before the failure or after it: the gen is relet.
#[tokio::test]
async fn a_part_that_read_a_failed_append_early_is_dropped_and_relet() {
    use crate::leases::tests::{lease, node};
    use fg_model::wire::{Msg, Part, Reply};
    let (c, s) = coordinator().await;
    let mut g = fg_logic::ir::GraphSpec::default();
    g.view("v", "SELECT _id, x * 10 AS y FROM t");
    let options = fg_model::rpc::RunOptions { follow: true, ..Default::default() };
    let submit = fg_model::rpc::Submit { ir: g.encode(), options, ..Default::default() };
    let Reply::Job(_) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else { panic!() };
    let n = node(&c).await;
    let (lease_stream, l) = lease(&n).await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let mut notices = c.0.notices.subscribe();
    s.faults.inject(fg_testkit::Op::Put, &format!("tables/{}/_versions", t.0), fg_testkit::Action::Deny);
    let (id, x): (arrow_array::ArrayRef, arrow_array::ArrayRef) = (
        std::sync::Arc::new(arrow_array::StringArray::from(vec!["c"])),
        std::sync::Arc::new(arrow_array::Int64Array::from(vec![3])),
    );
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
    let (append, accepted) = tokio::join!(c.control(Rpc::Append { table: "t".into() }, vec![rows]), async {
        loop {
            let n = notices.recv().await.unwrap();
            if let Some((table, files)) = n.accepted.first() {
                break (*table, files.clone());
            }
        }
    });
    assert!(append.is_err(), "the denied commit fails the append");
    let [(f, size)] = accepted.1[..] else { panic!("one fragment: {accepted:?}") };
    assert!(accepted.0 == t && size > 0, "named with its size, before the commit");
    let publish = n.open(&format!("publish/{}/{}", l.generation.0, l.table.0)).await.unwrap();
    let derived = Part { generation: l.generation, table: l.table, seq: 1, deps: vec![f], ..Part::default() };
    publish.send(Msg::Part(Box::new(derived))).await.unwrap();
    let fence = tokio::time::timeout(std::time::Duration::from_secs(5), lease_stream.recv()).await.unwrap();
    assert!(matches!(fence, Ok(Some(Msg::Fence(ref f))) if f.generation == l.generation), "{fence:?}");
    let relet = tokio::time::timeout(std::time::Duration::from_secs(5), lease(&n)).await.expect("a relet");
    assert!(relet.1.generation > l.generation && relet.1.work == l.work, "its work is relet");
    let ack = tokio::time::timeout(std::time::Duration::from_millis(500), publish.recv()).await;
    assert!(!matches!(ack, Ok(Ok(Some(Msg::Ack { .. })))), "the part that read it committed: {ack:?}");
}
