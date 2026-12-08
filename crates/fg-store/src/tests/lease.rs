use super::*;

#[tokio::test]
async fn a_store_root_holds_one_project() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    claim(&store, "a").await.unwrap();
    let marker = store.inner.get(&Path::from("_fieldgraph.json")).await.unwrap().bytes().await.unwrap();
    let doc: serde_json::Value = serde_json::from_slice(&marker).unwrap();
    assert_eq!(doc["layout"], 5);
    drop(s.faults.take_requests());
    claim(&store, "a").await.unwrap();
    assert!(s.faults.take_requests().is_empty(), "a root claimed here is not read again");
    let other = claim(&store, "b").await.unwrap_err().to_string();
    assert!(other.contains("\"a\""), "{other}");
}

#[tokio::test]
async fn two_first_claims_race_and_one_loses() {
    // R1-10: a head then an unconditional put let both first openers claim the root.
    for _ in 0..5 {
        let s = fg_testkit::TempStore::default();
        let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
        let (a, b) = tokio::join!(claim(&store, "a"), claim(&store, "b"));
        assert!(a.is_ok() != b.is_ok(), "exactly one project holds the root: {a:?} {b:?}");
    }
}
