//! How many objects a listing of refs reads.
use std::sync::atomic::Ordering;

use tl_refs::{ObjectRefs, Refs};

use super::store::Probe;
use super::{body, keys, objects};

#[tokio::test]
async fn a_listing_reads_only_the_refs_it_returns_and_the_tombstones_between_them() {
    let dir = tempfile::tempdir().unwrap();
    let counted = Probe::new(objects(&dir));
    let refs = ObjectRefs::new(counted.clone());
    for i in 0..80 {
        // Three live refs, two tombstones and live refs again.
        let value = if (3..5).contains(&i) { None } else { body("x") };
        assert!(refs.cas(&format!("refs/tags/{i:02}"), None, value).await.unwrap());
    }
    for (limit, gets, lists) in
        [(0, 0, 0), (1, 1, 1), (3, 3, 1), (4, 6, 1), (40, 42, 2), (78, 80, 2), (100, 80, 1)]
    {
        counted.gets.store(0, Ordering::Relaxed);
        counted.lists.store(0, Ordering::Relaxed);
        assert_eq!(keys(&refs, "refs/tags/", None, limit).await.len(), limit.min(78));
        let seen = (counted.gets.load(Ordering::Relaxed), counted.lists.load(Ordering::Relaxed));
        assert_eq!(seen, (gets, lists), "limit {limit}");
    }
}
