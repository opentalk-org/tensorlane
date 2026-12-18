use tl_storage::Local;
use tl_store::{Scoped, Store};
#[test]
fn no_reinitialize_and_old_grants_fenced() {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 2, 1024).unwrap();
    let dir = root.path().join("owner");
    assert!(Store::open(&dir, local.clone()).is_err());
    let mut store = Store::create(&dir, local.clone()).unwrap();
    let id = store.store().clone();
    let head = store.head("main").unwrap();
    store.revoke().unwrap();
    assert_ne!(head.authorization, store.head("main").unwrap().authorization);
    assert!(Store::create(&dir, local.clone()).is_err());
    assert!(Store::open(&dir, local.clone()).is_err());
    drop(store);
    let reopened = Store::open(dir, local).unwrap();
    assert_eq!(reopened.store(), &id);
    assert!(reopened.head("main").unwrap().owner_term > head.owner_term);
    assert_eq!(reopened.traffic().requests, 0);
}
