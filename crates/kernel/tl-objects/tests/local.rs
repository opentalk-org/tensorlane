//! `LocalObjects` on a real directory.
// A list holding one byte range is what these calls take.
#![allow(clippy::single_range_in_vec_init)]

use std::fs;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, runtime};
use tl_objects::{ByteStream, InputFiles, LocalObjects, LocalObjectsConfig, Objects, Payload};

fn open(dir: &Path) -> LocalObjects {
    let config = LocalObjectsConfig { root: dir.join("store"), lock_dir: dir.join("locks") };
    LocalObjects::open(config).unwrap()
}

fn body(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn pattern(len: usize) -> Bytes {
    (0..len).map(|i| (i % 253) as u8).collect::<Vec<_>>().into()
}

fn files(dir: &Path) -> usize {
    fs::read_dir(dir).unwrap().count()
}

async fn keys(store: &LocalObjects, prefix: &str, after: Option<&str>, limit: usize) -> Vec<String> {
    store.list(prefix, after, limit).await.unwrap().into_iter().map(|entry| entry.key).collect()
}

#[tokio::test]
async fn round_trips_small_and_large_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for len in [0, 5, 1 << 20, (1 << 20) + 1, 5 << 20] {
        let data = pattern(len);
        let chunks: Vec<_> = data.chunks(300_000).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
        let stream: ByteStream = Box::pin(stream::iter(chunks));
        for payload in [Payload::Bytes(data.clone()), Payload::Stream { len: len as u64, stream }] {
            let token = store.put("packs/s/a.pk", payload).await.unwrap();
            let meta = store.head("packs/s/a.pk").await.unwrap().unwrap();
            assert_eq!((meta.len, &meta.token), (len as u64, &token));
            assert_eq!(store.get("packs/s/a.pk").await.unwrap(), Some((data.clone(), token.clone())));
            for pin in [None, Some(&token)] {
                let read = store.get_stream("packs/s/a.pk", None, pin).await.unwrap();
                assert_eq!(read.try_collect::<Vec<_>>().await.unwrap().concat(), data);
            }
        }
    }
    let part = store.get_stream("packs/s/a.pk", Some(1_048_570..3_000_000), None).await.unwrap();
    assert_eq!(part.try_collect::<Vec<_>>().await.unwrap().concat(), pattern(5 << 20)[1_048_570..3_000_000]);
    assert!(store.get_stream("packs/s/a.pk", Some(0..(5 << 20) + 1), None).await.is_err());
    assert_eq!(files(&dir.path().join("store/.staging")), 0);
    store.sync().await.unwrap();
}

#[tokio::test]
async fn failed_streams_leave_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let ends: [(u64, Vec<tl_core::Result<Bytes>>); 3] = [
        (9, vec![Ok(body("four"))]),
        (3, vec![Ok(body("four"))]),
        (4, vec![Ok(body("fo")), Err(runtime("source failed"))]),
    ];
    for (len, items) in ends {
        let stream = Box::pin(stream::iter(items));
        assert!(store.put("a", Payload::Stream { len, stream }).await.is_err());
        assert_eq!(files(&dir.path().join("store/.staging")), 0);
        assert_eq!(store.head("a").await.unwrap(), None);
    }
}

#[tokio::test]
async fn ranges_check_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for len in [4000_u64, 3 << 20] {
        let data = pattern(len as usize);
        let token = store.put("a", Payload::Bytes(data.clone())).await.unwrap();
        let ranges = [len - 3..len, 0..10, 7..7, 5..2000];
        for pin in [None, Some(&token)] {
            let parts = store.get_ranges("a", &ranges, pin).await.unwrap();
            for (range, part) in ranges.iter().zip(parts) {
                assert_eq!(part, data[range.start as usize..range.end as usize]);
            }
            assert!(store.get_ranges("a", &[0..1, len..len + 1], pin).await.is_err());
        }
        // Same length, written at once: the clock cannot tell these versions apart.
        let mut changed = data.to_vec();
        changed[1] ^= 1;
        store.put("a", Payload::Bytes(changed.into())).await.unwrap();
        assert_eq!(store.get_ranges("a", &ranges, Some(&token)).await, Err(Error::PlanStale));
        assert_eq!(store.get_stream("a", None, Some(&token)).await.err(), Some(Error::PlanStale));
    }
    assert!(matches!(store.get_ranges("b", &[0..1], None).await, Err(Error::NotFound(_))));
    assert!(matches!(store.get_stream("a/b", None, None).await, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn an_open_stream_keeps_its_version_and_notices_edits_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let data = pattern(3 << 20);
    let token = store.put("a", Payload::Bytes(data.clone())).await.unwrap();
    let replaced = store.get_stream("a", None, Some(&token)).await.unwrap();
    store.put("a", Payload::Bytes(body("new"))).await.unwrap();
    assert_eq!(replaced.try_collect::<Vec<_>>().await.unwrap().concat(), data);

    let token = store.put("a", Payload::Bytes(data)).await.unwrap();
    let mut edited = store.get_stream("a", None, Some(&token)).await.unwrap();
    edited.next().await.unwrap().unwrap();
    fs::write(dir.path().join("store/a"), pattern((3 << 20) + 1)).unwrap();
    assert_eq!(edited.next().await.unwrap(), Err(Error::PlanStale));
}

#[tokio::test(flavor = "multi_thread")]
async fn conditional_writes_have_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    // Separate handles stand for separate processes: they share only the lock files.
    let stores: Vec<_> = (0..8).map(|_| Arc::new(open(dir.path()))).collect();
    let race = async |expected: Option<tl_types::CasToken>, round: usize| {
        let tasks: Vec<_> = stores
            .iter()
            .enumerate()
            .map(|(i, store)| {
                let (store, expected, data) =
                    (store.clone(), expected.clone(), body(&format!("{round}-{i}")));
                tokio::spawn(async move {
                    let won = match &expected {
                        Some(token) => store.put_if_match("refs/heads/main", token, data).await,
                        None => store.put_if_absent("refs/heads/main", data).await,
                    };
                    won.unwrap()
                })
            })
            .collect();
        let mut winners = Vec::new();
        for task in tasks {
            winners.extend(task.await.unwrap());
        }
        assert_eq!(winners.len(), 1);
        winners.pop().unwrap()
    };
    let mut token = race(None, 0).await;
    for round in 1..20 {
        token = race(Some(token), round).await;
    }
    assert_eq!(stores[0].head("refs/heads/main").await.unwrap().unwrap().token, token);
    assert_eq!(files(&dir.path().join("locks")), 0);
    assert_eq!(files(&dir.path().join("store/.staging")), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn large_payloads_are_created_once() {
    let dir = tempfile::tempdir().unwrap();
    let key = "packs/s/a.pk";
    for round in 0..10 {
        let writers: Vec<_> = (0..8_u8)
            .map(|byte| {
                // Every other one is small, and takes the way of a ref.
                let (store, len) = (open(dir.path()), if byte % 2 == 0 { 3 << 20 } else { 9 });
                let data = Bytes::from(vec![byte; len]);
                let parts: Vec<_> = data.chunks(300_000).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
                let payload = Payload::Stream { len: len as u64, stream: Box::pin(stream::iter(parts)) };
                (data, tokio::spawn(async move { store.put_payload_if_absent(key, payload).await.unwrap() }))
            })
            .collect();
        let mut winners = Vec::new();
        for (data, writer) in writers {
            winners.extend(writer.await.unwrap().map(|token| (data, token)));
        }
        assert_eq!(winners.len(), 1, "round {round}");
        let store = open(dir.path());
        assert_eq!(store.get(key).await.unwrap(), winners.pop());
        assert_eq!(["locks", "store/.staging"].map(|left| files(&dir.path().join(left))), [0, 0]);
        store.delete_batch(&[key.into()]).await.unwrap();
    }
}

#[tokio::test]
async fn deletes_and_recreates() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let old = store.put_if_absent("refs/a", body("1")).await.unwrap().unwrap();
    assert_eq!(store.put_if_absent("refs/a", body("2")).await.unwrap(), None);
    assert_eq!(store.delete_batch(&["refs/a".into(), "refs/none/x".into()]).await.unwrap(), 2);
    assert_eq!(store.head("refs/a").await.unwrap(), None);
    assert_eq!(store.put_if_match("refs/a", &old, body("3")).await.unwrap(), None);
    assert!(store.put_if_absent("refs/a", body("4")).await.unwrap().is_some());
    assert_eq!(store.put_if_match("refs/a", &old, body("5")).await.unwrap(), None);
    // One bad key rejects the batch before anything is deleted.
    assert!(store.delete_batch(&["refs/a".into(), "../x".into()]).await.is_err());
    assert_eq!(store.get("refs/a").await.unwrap().unwrap().0, "4");
    // A directory is not an object, and deletes become durable even below directories that are gone.
    assert_eq!(store.delete_batch(&["refs".into(), "refs/a".into()]).await.unwrap(), 2);
    fs::remove_dir(dir.path().join("store/refs")).unwrap();
    store.sync().await.unwrap();
}

#[tokio::test]
async fn lists_in_byte_order_without_staging() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let mut expected = vec!["a-b", "a/x", "a/y/z", "a0", "b/.staging/k", "refs/heads/exp", "refs/heads/main"];
    for key in &expected {
        store.put(key, Payload::Bytes(body(key))).await.unwrap();
    }
    fs::write(dir.path().join("store/.staging/leftover"), "x").unwrap();
    fs::create_dir(dir.path().join("store/a/empty")).unwrap();
    assert_eq!(keys(&store, "", None, usize::MAX).await, expected);
    let mut paged: Vec<String> = Vec::new();
    loop {
        let page = keys(&store, "", paged.last().map(String::as_str), 2).await;
        if page.is_empty() {
            break;
        }
        paged.extend(page);
    }
    assert_eq!(paged, expected);
    expected.retain(|key| key.starts_with("refs/heads/m"));
    assert_eq!(keys(&store, "refs/heads/m", None, 9).await, expected);
    assert_eq!(keys(&store, "a/", Some("a/x"), 9).await, ["a/y/z"]);
    assert_eq!(keys(&store, "none/", None, 9).await, [""; 0]);
    for limit in [0, 9] {
        assert!(store.list("../", None, limit).await.is_err());
    }
    assert_eq!(keys(&store, "", None, 0).await, [""; 0]);
    let entry = &store.list("a-b", None, 1).await.unwrap()[0];
    assert_eq!(entry.len, 3);
    assert!(store.server_time_ms().await.unwrap().abs_diff(entry.modified_ms) < 60_000);
}

#[tokio::test]
async fn rejects_keys_that_leave_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for key in ["", "/etc/x", "../x", "a/../../x", "a\\b", "a\0b", ".staging/x"] {
        assert!(store.put(key, Payload::Bytes(Bytes::new())).await.is_err(), "{key:?}");
        assert!(store.put_if_absent(key, Bytes::new()).await.is_err(), "{key:?}");
        assert!(store.head(key).await.is_err(), "{key:?}");
        assert!(store.get_ranges(key, &[], None).await.is_err(), "{key:?}");
        assert!(store.get_stream(key, None, None).await.is_err(), "{key:?}");
    }
}

#[test]
fn locks_stay_outside_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let at = |path: &str| dir.path().join(path);
    fs::create_dir_all(at("real/store")).unwrap();
    std::os::unix::fs::symlink(at("real"), at("link")).unwrap();
    for (root, locks) in [
        ("store", "store/locks"),
        ("link/store", "real/store/locks"),
        ("real/store", "link/store/a/b"),
        ("link/new", "real/new/locks"),
        ("store", "missing/../store/locks"),
    ] {
        let config = LocalObjectsConfig { root: at(root), lock_dir: at(locks) };
        assert!(LocalObjects::open(config).is_err(), "{root} {locks}");
    }
    // Nothing was created for the rejected configurations.
    assert!(!at("store").exists() && !at("real/new").exists());
    let config = LocalObjectsConfig { root: at("link/store"), lock_dir: at("real/locks") };
    LocalObjects::open(config).unwrap();
}

#[tokio::test]
async fn symbolic_links_never_lead_out_of_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let (root, outside) = (dir.path().join("store"), dir.path().join("outside"));
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("secret"), "secret").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("dir")).unwrap();
    std::os::unix::fs::symlink(outside.join("secret"), root.join("file")).unwrap();
    store.put("kept", Payload::Bytes(body("x"))).await.unwrap();
    for key in ["dir/secret", "file"] {
        assert!(!matches!(store.head(key).await, Ok(Some(_))), "{key}");
        assert!(!matches!(store.get(key).await, Ok(Some(_))), "{key}");
        assert!(store.get_ranges(key, &[0..1], None).await.is_err(), "{key}");
        assert!(store.get_stream(key, None, None).await.is_err(), "{key}");
        assert!(store.put_if_absent(key, body("new")).await.is_err(), "{key}");
    }
    assert!(store.put("dir/new", Payload::Bytes(body("new"))).await.is_err());
    // A link itself may be replaced or removed. Its target stays.
    store.put("file", Payload::Bytes(body("new"))).await.unwrap();
    store.delete_batch(&["dir/secret".into(), "dir".into()]).await.unwrap();
    assert_eq!(files(&outside), 1);
    assert_eq!(fs::read(outside.join("secret")).unwrap(), b"secret");
    std::os::unix::fs::symlink(&outside, root.join("dir")).unwrap();
    assert_eq!(keys(&store, "", None, 9).await, ["file", "kept"]);
    assert_eq!(keys(&store, "dir/", None, 9).await, [""; 0]);
    store.sync().await.unwrap();
}

#[tokio::test]
async fn ranges_follow_the_same_rules_as_in_the_cloud() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let reversed = std::ops::Range { start: 2, end: 1 };
    let refused = store.get_stream("a", Some(reversed), None).await;
    assert!(matches!(refused, Err(Error::Definition(_))));
    for len in [3, 2 << 20] {
        let token = store.put("a", Payload::Bytes(pattern(len))).await.unwrap();
        for pin in [None, Some(&token)] {
            for range in [0..0, 9 << 30..9 << 30] {
                let read = store.get_stream("a", Some(range), pin).await.unwrap();
                assert_eq!(read.count().await, 0);
            }
            assert!(store.get_stream("a", Some(u64::MAX - 1..u64::MAX), pin).await.is_err());
        }
    }
    assert!(matches!(store.get_stream("b", Some(0..0), None).await, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn a_plain_copy_is_the_same_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    store.put("packs/s/a.pk", Payload::Bytes(pattern(2 << 20))).await.unwrap();
    let token = store.put_if_absent("refs/heads/main", body("head")).await.unwrap().unwrap();
    let other = tempfile::tempdir().unwrap();
    let copied = std::process::Command::new("cp")
        .arg("-r")
        .arg(dir.path().join("store"))
        .arg(other.path().join("store"))
        .status();
    assert!(copied.unwrap().success());
    let copy = open(other.path());
    assert_eq!(keys(&copy, "", None, 9).await, keys(&store, "", None, 9).await);
    assert_eq!(copy.get("packs/s/a.pk").await.unwrap().unwrap().0, pattern(2 << 20));
    assert!(copy.put_if_match("refs/heads/main", &token, body("next")).await.unwrap().is_some());
}

#[tokio::test]
async fn opening_sweeps_only_abandoned_writes() {
    let dir = tempfile::tempdir().unwrap();
    open(dir.path());
    let staging = dir.path().join("store/.staging");
    fs::write(staging.join("live"), "x").unwrap();
    let old = fs::File::create(staging.join("old")).unwrap();
    old.set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(48 * 3600)).unwrap();
    open(dir.path());
    assert!(staging.join("live").exists() && !staging.join("old").exists());
}

#[tokio::test]
async fn inputs_come_from_the_places_that_somebody_allowed() {
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in [("project/data/a", "one"), ("shared/b", "two"), ("secret", "three")] {
        let path = dir.path().join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    std::os::unix::fs::symlink(dir.path().join("secret"), dir.path().join("project/link")).unwrap();
    let place = |name: &str| Arc::new(LocalObjects::read_only(&dir.path().join(name)).unwrap());
    let shared = place("shared");
    let files = InputFiles::default().allow("", place("project")).allow("file:///shared/", shared.clone());
    let read = async |uri: &str| {
        let version = files.version(uri).await?;
        Ok::<_, Error>(files.read(uri, &version).await?.try_collect::<Vec<_>>().await?.concat())
    };
    assert_eq!(read("data/a").await.unwrap(), b"one");
    assert_eq!(read("file:///shared/b").await.unwrap(), b"two");
    assert!(matches!(read("data/none").await, Err(Error::NotFound(_))));
    for outside in ["file:///other/b", "s3://bucket/b", "/shared/b", "@dep/b"] {
        assert!(matches!(read(outside).await, Err(Error::PermissionDenied(_))), "{outside}");
    }
    for escape in ["../secret", "link", "file:///shared/../secret"] {
        assert!(read(escape).await.is_err(), "{escape}");
    }

    let version = files.version("data/a").await.unwrap();
    assert_eq!(files.size("data/a", &version).await.unwrap(), 3);
    assert_eq!(files.read_ranges("data/a", &version, &[1..3, 0..1]).await.unwrap(), ["ne", "o"]);
    fs::write(dir.path().join("project/data/a"), "new").unwrap();
    assert!(matches!(files.read("data/a", &version).await, Err(Error::PlanStale)));
    assert!(matches!(files.size("data/a", &version).await, Err(Error::PlanStale)));
    let part = files.read_ranges("data/a", &version, std::slice::from_ref(&(0..1))).await;
    assert!(matches!(part, Err(Error::PlanStale)));
    // Nothing is written next to the files of somebody else.
    for refused in [
        shared.put("c", Payload::Bytes(body("x"))).await.map(drop),
        shared.put_if_absent("c", body("x")).await.map(drop),
        shared.delete_batch(&["b".to_owned()]).await.map(drop),
    ] {
        assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    }
    assert_eq!(files_in(&dir.path().join("shared")), ["b"]);
}

fn files_in(dir: &Path) -> Vec<String> {
    fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect()
}
