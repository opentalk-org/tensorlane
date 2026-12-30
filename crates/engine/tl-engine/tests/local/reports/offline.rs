//! What the store says of itself while the stores that it fetched from are gone.
use std::sync::Arc;

use tl_core::Map;
use tl_engine::{Engine, StorageBreakdown};

use super::storage::{LOOP, breakdown, stored};
use crate::rig::{Rig, caller, compile};
use crate::stores::{Stores, request};
use crate::worker::Calls;

#[tokio::test(flavor = "multi_thread")]
async fn storage_needs_no_store_that_something_was_fetched_from() {
    let up = Rig::new();
    up.run(&compile(&up.engine, &format!("{LOOP}let extra = inc(after.value)\n"))).await;
    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    here.run(&compile(&here.engine, LOOP)).await;
    let before = breakdown(&here).await;
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    drop(up);

    let check = |storage: &StorageBreakdown| {
        for table in &before.tables {
            let now = stored(storage, &table.names[0]);
            assert_eq!((now.bytes, now.source, now.imported), (table.bytes, table.source, false), "{now:?}");
        }
        let extra = stored(storage, "a.tlane:extra");
        assert_eq!((extra.bytes, extra.source, extra.imported), (0, false, true), "{extra:?}");
        assert_eq!(storage.other.intermediates_bytes, before.other.intermediates_bytes);
    };
    check(&breakdown(&here).await);
    // Another process does not even know how to open it.
    check(&breakdown(&Rig::reopen(here.dir.clone(), Calls::usual(), |builder| builder)).await);
}
