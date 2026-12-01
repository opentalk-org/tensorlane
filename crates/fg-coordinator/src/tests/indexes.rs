use super::*;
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
    assert_eq!(declare(None, Some(false)).await.1, false);
}
