use super::*;

#[tokio::test]
async fn a_store_root_holds_one_project() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    claim(&store, "a").await.unwrap();
    claim(&store, "a").await.unwrap();
    let other = claim(&store, "b").await.unwrap_err().to_string();
    assert!(other.contains("\"a\""), "{other}");
}
