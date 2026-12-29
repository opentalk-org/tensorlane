//! Both ref backends through one set of assertions, on a real directory and, with `TL_TEST_PG_URL`,
//! a real Postgres.
mod fence;
mod postgres;
mod reads;
mod store;

use std::sync::Arc;

use bytes::Bytes;
use tl_core::Error;
use tl_objects::{LocalObjects, LocalObjectsConfig, Objects, Payload};
use tl_refs::{ObjectRefs, RefKeys, RefState, Refs};
use tl_types::CasToken;

fn objects(dir: &tempfile::TempDir) -> Arc<dyn Objects> {
    let config = LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
    Arc::new(LocalObjects::open(config).unwrap())
}

fn body(text: &str) -> Option<Bytes> {
    Some(Bytes::copy_from_slice(text.as_bytes()))
}

async fn keys(refs: &dyn Refs, prefix: &str, after: Option<&str>, limit: usize) -> Vec<String> {
    refs.list(prefix, after, limit).await.unwrap().into_iter().map(|entry| entry.key).collect()
}

async fn check_lifecycle(refs: &dyn Refs) {
    let key = "refs/heads/t/main";
    assert_eq!(refs.get(key).await.unwrap(), RefState::default());
    assert!(refs.cas(key, None, body("a")).await.unwrap());
    assert!(!refs.cas(key, None, body("b")).await.unwrap());
    let first = refs.get(key).await.unwrap();
    assert_eq!((first.body.clone(), first.generation), (body("a"), 1));
    assert!(refs.cas(key, first.token.as_ref(), body("b")).await.unwrap());
    assert!(!refs.cas(key, first.token.as_ref(), body("c")).await.unwrap());

    let second = refs.get(key).await.unwrap();
    assert!(refs.cas(key, second.token.as_ref(), None).await.unwrap());
    let tombstone = refs.get(key).await.unwrap();
    assert_eq!((tombstone.body.clone(), tombstone.generation), (None, 3));
    // Only the tombstone's token recreates the ref, and the generation keeps rising.
    assert!(!refs.cas(key, None, body("d")).await.unwrap());
    assert!(!refs.cas(key, second.token.as_ref(), body("d")).await.unwrap());
    assert!(refs.cas(key, tombstone.token.as_ref(), body("a")).await.unwrap());
    let recreated = refs.get(key).await.unwrap();
    assert_eq!((recreated.body.clone(), recreated.generation), (body("a"), 4));
    // Equal content under an older generation is a different version.
    assert!(!refs.cas(key, first.token.as_ref(), body("e")).await.unwrap());
    let foreign = CasToken { etag: "other".into(), provider_gen: None };
    assert!(!refs.cas(key, Some(&foreign), body("e")).await.unwrap());
    assert!(refs.cas("../escape", None, body("x")).await.is_err());
    // An empty body is live.
    assert!(refs.cas(key, recreated.token.as_ref(), body("")).await.unwrap());
    assert_eq!(refs.get(key).await.unwrap().body, body(""));
}

async fn check_list(refs: &dyn Refs) {
    let prefix = "refs/runs/t/".to_owned();
    let name = |i: usize| format!("{prefix}{i:03}");
    // Three live refs separated by more tombstones than one page holds.
    let live = [0, 60, 119];
    for i in 0..120 {
        let value = if live.contains(&i) { body("x") } else { None };
        assert!(refs.cas(&name(i), None, value).await.unwrap());
    }
    assert!(refs.cas("refs/runs/t0", None, body("x")).await.unwrap());
    assert_eq!(keys(refs, &prefix, None, 2).await, [name(0), name(60)]);
    assert_eq!(keys(refs, &prefix, Some(&name(60)), 2).await, [name(119)]);
    assert_eq!(keys(refs, &prefix, None, 3).await, live.map(name));
    assert_eq!(keys(refs, &prefix, None, usize::MAX).await, live.map(name));
    assert_eq!(keys(refs, &prefix, Some(&name(119)), 5).await, [""; 0]);
    assert_eq!(keys(refs, &prefix, None, 0).await, [""; 0]);
    for limit in [0, 5] {
        assert!(matches!(refs.list("../", None, limit).await, Err(Error::Definition(_))));
    }
    let entry = &refs.list(&prefix, None, 1).await.unwrap()[0];
    assert_eq!(entry.state, refs.get(&name(0)).await.unwrap());
    // The time of the write by the clock of the store, which every write moves.
    let written_ms = entry.modified_ms;
    assert!(written_ms > 1_600_000_000_000, "{written_ms}");
    assert!(refs.cas(&name(0), entry.state.token.as_ref(), body("x")).await.unwrap());
    assert!(refs.list(&prefix, None, 1).await.unwrap()[0].modified_ms >= written_ms);
    // Byte order, not locale order.
    for tail in ["b", "B", "a-b", "a/b"] {
        assert!(refs.cas(&format!("refs/tags/t/{tail}"), None, body("x")).await.unwrap());
    }
    let tags = keys(refs, "refs/tags/t/", None, 9).await;
    assert_eq!(tags, ["B", "a-b", "a/b", "b"].map(|tail| format!("refs/tags/t/{tail}")));
}

async fn check_kv(refs: &dyn Refs) {
    let (a, b, c) = ("t/a", "t/b", "t/c");
    let value = |text: &'static str| Bytes::from_static(text.as_bytes());
    refs.batch_put(&[(b, value("1")), (a, value("2")), (b, value("3"))]).await.unwrap();
    refs.batch_put(&[]).await.unwrap();
    let got = refs.batch_get(&[a, c, b, a]).await.unwrap();
    assert_eq!(got, [body("2"), None, body("3"), body("2")]);
    assert_eq!(refs.batch_get(&[]).await.unwrap(), []);
}

/// Every increment succeeds exactly once across handles that race on one ref.
async fn check_races(handles: Vec<Arc<dyn Refs>>) {
    let key = RefKeys::head("race");
    let (workers, rounds) = (handles.len() as u64, 15);
    let tasks: Vec<_> = handles
        .iter()
        .map(|refs| {
            let (refs, key) = (refs.clone(), key.clone());
            tokio::spawn(async move {
                let mut won = 0;
                while won < rounds {
                    let state = refs.get(&key).await.unwrap();
                    let count: u64 =
                        state.body.map_or(0, |body| std::str::from_utf8(&body).unwrap().parse().unwrap());
                    let next = Bytes::from((count + 1).to_string());
                    won += u64::from(refs.cas(&key, state.token.as_ref(), Some(next)).await.unwrap());
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    let end = handles[0].get(&key).await.unwrap();
    assert_eq!((end.generation, end.body), (workers * rounds, body(&(workers * rounds).to_string())));
}

#[tokio::test(flavor = "multi_thread")]
async fn object_refs() {
    let dir = tempfile::tempdir().unwrap();
    let refs = ObjectRefs::new(objects(&dir));
    check_lifecycle(&refs).await;
    check_list(&refs).await;
    check_kv(&refs).await;
    let handles = (0..4).map(|_| Arc::new(ObjectRefs::new(objects(&dir))) as Arc<dyn Refs>);
    check_races(handles.collect()).await;
}

/// `migrate_in` is not part of `Refs`, since only a migration needs it.
macro_rules! check_explicit_generations {
    ($refs:expr) => {
        let (refs, key) = ($refs, RefKeys::head("copied"));
        assert!(!refs.migrate_in(&key, None, body("a"), 0).await.unwrap());
        assert!(refs.migrate_in(&key, None, body("a"), 7).await.unwrap());
        assert!(!refs.migrate_in(&key, None, body("b"), 9).await.unwrap());
        let state = refs.get(&key).await.unwrap();
        assert_eq!((state.generation, state.body.clone()), (7, body("a")));
        for stale in [6, 7] {
            assert!(!refs.migrate_in(&key, state.token.as_ref(), body("b"), stale).await.unwrap());
        }
        assert!(refs.cas(&key, state.token.as_ref(), body("b")).await.unwrap());
        let state = refs.get(&key).await.unwrap();
        assert_eq!(state.generation, 8);
        assert!(refs.migrate_in(&key, state.token.as_ref(), None, 20).await.unwrap());
        let state = refs.get(&key).await.unwrap();
        assert_eq!((state.generation, state.body), (20, None));
    };
}
use check_explicit_generations;

#[tokio::test]
async fn explicit_generations_only_move_forward() {
    let dir = tempfile::tempdir().unwrap();
    check_explicit_generations!(&ObjectRefs::new(objects(&dir)));
}

#[tokio::test]
async fn a_corrupt_ref_is_an_error_not_an_absent_ref() {
    let dir = tempfile::tempdir().unwrap();
    let store = objects(&dir);
    store.put(RefKeys::config(), Payload::Bytes(Bytes::from_static(b"junk"))).await.unwrap();
    let refs = ObjectRefs::new(store);
    assert!(refs.get(RefKeys::config()).await.is_err());
    assert!(refs.list("refs/", None, 5).await.is_err());
}

#[test]
fn inbox_keys_list_in_the_order_of_their_numbers() {
    let keys: Vec<String> = [0, 2, 9, 10, 1_700_000_000_000, u64::MAX]
        .iter()
        .map(|seq| RefKeys::inbox_entry("a/b", "peer", *seq))
        .collect();
    assert!(keys.is_sorted() && keys.iter().all(|key| key.starts_with(&RefKeys::inbox("a/b"))), "{keys:?}");
    assert_eq!(RefKeys::parse_inbox_entry("a/b", &keys[3]), Some(("peer".into(), 10)));
    let dashed = RefKeys::inbox_entry("a/b", "peer-7", 3);
    assert_eq!(RefKeys::parse_inbox_entry("a/b", &dashed), Some(("peer-7".into(), 3)));
    for other in [RefKeys::inbox_entry("a", "peer", 3), RefKeys::inbox("a/b"), "refs/heads/a".into()] {
        assert_eq!(RefKeys::parse_inbox_entry("a/b", &other), None, "{other}");
    }
}
