use super::*;
use crate::stage::retry;
use fg_model::config::Backoff;
use fg_testkit::{Action, Op, TempStore};

fn store(s: &TempStore) -> Store {
    Store::new(Arc::new(s.faults.clone()), &s.url).unwrap()
}

#[tokio::test]
async fn put_or_multipart_by_size() {
    let mib = 1 << 20;
    assert_eq!(pieces(SINGLE_PUT), vec![0..SINGLE_PUT]);
    assert_eq!(pieces(40 * mib), [0..16 * mib, 16 * mib..32 * mib, 32 * mib..40 * mib]);
    assert_eq!(window(64 * mib as u64), 128 << 20);
    let s = TempStore::default();
    let st = store(&s);
    // A multipart upload logs its start, each part and its completion as PUTs.
    let parts = pieces(SINGLE_PUT + 1).into_iter().map(|r| 0..(r.end - r.start) as u64);
    let (none, small) = (std::iter::once(0..0), std::iter::once(0..1000));
    let big: Vec<_> = none.clone().chain(parts).chain(none).collect();
    for (name, len, logged) in [("small", 1000, small.collect()), ("big", SINGLE_PUT + 1, big)] {
        s.faults.take_requests();
        st.put(&name.into(), Bytes::from(vec![7u8; len])).await.unwrap();
        let log: Vec<_> = s.faults.take_requests().into_iter().map(|r| (r.op, r.range)).collect();
        assert_eq!(log, logged.into_iter().map(|r| (Op::Put, r)).collect::<Vec<_>>());
        assert_eq!(&st.get(&name.into(), len as u64 - 2..len as u64).await.unwrap()[..], &[7, 7]);
    }
}

#[tokio::test]
async fn transient_errors_retry_on_the_backoff_schedule() {
    let s = TempStore::default();
    let st = store(&s);
    let a = Path::from("a");
    st.put(&a, Bytes::from_static(b"abc")).await.unwrap();
    assert_eq!((st.head(&a).await.unwrap(), st.head(&"none".into()).await.unwrap()), (Some(3), None));
    let ms = std::time::Duration::from_millis;
    let backoff = Backoff { first: ms(1), cap: ms(4), deadline: ms(60) };
    let get = || st.get(&a, 0..3);
    s.faults.take_requests();
    s.faults.inject(Op::Get, "a", Action::Unavailable);
    let err = retry(&backoff, get).await.unwrap_err();
    assert!(matches!(err, Error::Transient(_)), "{err}");
    assert!(s.faults.take_requests().len() > 3, "retried until the deadline");
    s.faults.clear("a");
    s.faults.inject(Op::Get, "a", Action::Deny);
    assert!(matches!(retry(&backoff, get).await, Err(Error::Failed(_))));
    assert_eq!(s.faults.take_requests().len(), 1, "a permanent error is not retried");
    s.faults.clear("a");
    assert_eq!(&retry(&backoff, get).await.unwrap()[..], b"abc");
    s.faults.inject(Op::Delete, "none", Action::NotFound);
    st.delete(vec!["none".into(), a.clone()]).await.unwrap();
    assert_eq!(st.head(&a).await.unwrap(), None, "a missing object stops no delete");
}

#[test]
fn lru_plain_files_within_budget() {
    let dir = tempfile::tempdir().unwrap();
    let files = |c: &DiskCache| std::fs::read_dir(&c.dir).unwrap().map(|f| f.unwrap().path());
    let size = |c: &DiskCache| files(c).map(|f| f.metadata().unwrap().len()).sum::<u64>();
    let cache = DiskCache::open(dir.path(), 300).unwrap();
    for k in ["a", "b", "c"] {
        cache.put(k, &[k.as_bytes()[0]; 100]);
    }
    assert!(cache.get("a").is_some(), "a is now the most recent");
    cache.put("d", &[b'd'; 100]);
    assert!(size(&cache) <= 300);
    assert_eq!(cache.get("b"), None, "the least recent is evicted");
    drop(cache);
    let cache = DiskCache::open(dir.path(), 300).unwrap();
    for k in ["a", "c", "d"] {
        assert_eq!(cache.get(k).unwrap()[..], [k.as_bytes()[0]; 100], "{k} survives a restart");
    }
    assert_eq!(cache.get("b"), None);
    let plain = files(&cache).any(|f| std::fs::read(f).unwrap() == [b'a'; 100]);
    assert!(plain, "entries are plain files");
}

#[tokio::test]
async fn sink_streams_parts_past_the_window() {
    // More than the window in 1 MiB writes: parts must land while writing goes on.
    let s = TempStore::default();
    let mut sink = store(&s).sink(Path::from("big"));
    let mib = vec![1u8; 1 << 20];
    let write = async {
        for _ in 0..(WINDOW_FLOOR as usize + 4 * PART) >> 20 {
            sink.write(&mib).await.unwrap();
        }
        sink.finish().await.unwrap()
    };
    let deadline = std::time::Duration::from_secs(60);
    let len = tokio::time::timeout(deadline, write).await.expect("no deadlock");
    assert_eq!(len, WINDOW_FLOOR + 4 * PART as u64);
}

#[tokio::test]
async fn connect_by_url_over_tls() {
    let s = TempStore::default();
    Store::connect(&s.url, &[]).unwrap().put(&"x".into(), Bytes::from_static(b"1")).await.unwrap();
    assert_eq!(store(&s).head(&"x".into()).await.unwrap(), Some(1));
    let r2 = [("aws_endpoint", "https://127.0.0.1:9"), ("aws_region", "auto")];
    Store::connect("s3://bucket/root", &r2).expect("an HTTPS client needs a crypto provider");
}

#[tokio::test]
async fn a_table_version_opens_with_one_get_once_or_none_when_carried() {
    let s = TempStore::default();
    let catalog =
        crate::catalog::Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    let id: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["a"]));
    let pos: arrow_array::ArrayRef = Arc::new(fg_model::ids::Pos::to_arrow(&[fg_model::ids::Pos(vec![1])]));
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("_pos", pos)]).unwrap();
    let f = crate::tables::write_fragment(&store(&s), t, fg_model::ids::FileId(16), &rows).await.unwrap();
    let change = crate::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
    crate::commit::commit(&store(&s), &catalog, &[change]).await.unwrap();
    let (node, _) = (store(&s), s.faults.take_requests());
    let ds = node.dataset(t, 1).await.unwrap();
    let log: Vec<_> = s.faults.take_requests().into_iter().map(|r| (r.op, r.path)).collect();
    assert_eq!(ds.manifest.fragments.len(), 1);
    assert_eq!(log, [(Op::Get, format!("tables/{}/_versions/{}.manifest", t.0, u64::MAX - 1))]);
    node.dataset(t, 1).await.unwrap();
    assert!(s.faults.take_requests().is_empty(), "a manifest is read once per store");
    let carried = crate::lancefile::manifest_files(&node, &[(t, 1)]).await;
    let other = (store(&s), s.faults.take_requests()).0;
    crate::lancefile::hold_manifests(&other, &carried).await.unwrap();
    assert_eq!(other.dataset(t, 1).await.unwrap().manifest.fragments.len(), 1);
    let log: Vec<_> = s.faults.take_requests().into_iter().map(|r| (r.op, r.path)).collect();
    assert!(log.is_empty(), "a lease's manifest files open their versions: {log:?}");
}

#[tokio::test]
async fn a_node_holds_only_the_manifests_its_leases_and_newest_notices_read() {
    let s = TempStore::default();
    let catalog =
        crate::catalog::Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    for (i, n) in [16, 17, 18, 19].into_iter().enumerate() {
        let id: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec![format!("{n}")]));
        let p = [fg_model::ids::Pos(vec![i as i64])];
        let pos: arrow_array::ArrayRef = Arc::new(fg_model::ids::Pos::to_arrow(&p));
        let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("_pos", pos)]).unwrap();
        let f = crate::tables::write_fragment(&store(&s), t, fg_model::ids::FileId(n), &rows).await.unwrap();
        let change = crate::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
        crate::commit::commit(&store(&s), &catalog, &[change]).await.unwrap();
    }
    let node = store(&s);
    for v in 1..=4 {
        node.dataset(t, v).await.unwrap();
    }
    let (st, nd) = (&s, &node);
    let read = move |v: u64| async move {
        let (s, node) = (st, nd);
        let path = format!("tables/{}/_versions/{}.manifest", t.0, u64::MAX - v);
        let _ = s.faults.take_requests();
        node.dataset(t, v).await.unwrap();
        s.faults.take_requests().into_iter().any(|r| r.op == Op::Get && r.path == path)
    };
    let pin = node.pin_manifests(&[(t, 1)]);
    node.release_manifests(t, 3);
    node.release_manifests(t, 4);
    // Version 1 is pinned by a live lease, 3 and 4 are the newest notices; 2 is read again.
    assert_eq!([read(1).await, read(3).await, read(4).await, read(2).await], [false, false, false, true]);
    drop(pin);
    node.release_manifests(t, 4);
    assert!(read(1).await, "an ended lease pins nothing");
}
