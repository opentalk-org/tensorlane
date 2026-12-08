use super::*;
use fg_model::formats::{Span, blob_at};
use fg_model::ids::FileId;

#[tokio::test]
async fn bundle_is_fetched_once_checked_and_held_against_gc() {
    let (s, dir) = (fg_testkit::TempStore::default(), tempfile::tempdir().unwrap());
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let (bytes, hash) = (b"a zstd tar".to_vec(), fg_store::store::blob_hash(b"a zstd tar"));
    let mut pack = crate::storage::PackWriter::new(FileId(3));
    pack.push(crate::storage::blob_key(&hash).unwrap(), bytes.clone().into());
    pack.finish(&store).await.unwrap();
    let at = blob_at(Span { pack: FileId(3), off: 0, len: bytes.len() as u64 });
    let envs = Arc::new(Envs::new(dir.path()));
    let path = envs.bundle(&store, &hash, Some(at), None).await.unwrap();
    assert_eq!(
        (path.clone(), std::fs::read(&path).unwrap()),
        (dir.path().join(format!("bundles/{hash}.tar.zst")), bytes)
    );
    std::fs::remove_dir_all(s.dir.path()).unwrap(); // a second ask reads nothing
    assert_eq!(envs.bundle(&store, &hash, Some(at), None).await.unwrap(), path);
    let wrong = envs.bundle(&store, &"0".repeat(64), Some(at), None).await.is_err(); // the bytes must match the hash
    assert!(wrong && envs.bundle(&store, "../x", Some(at), None).await.is_err());
    let (other, nowhere) =
        (fg_store::store::blob_hash(b"carried"), blob_at(Span { pack: FileId(9), off: 0, len: 7 }));
    let carried = |b: &[u8]| Some(fg_model::lease::Base64(b.to_vec()));
    let got = envs.bundle(&store, &other, Some(nowhere), carried(b"carried").as_ref()).await.unwrap();
    assert_eq!(std::fs::read(&got).unwrap(), b"carried", "the lease's bytes, with no store read");
    std::fs::remove_file(got).unwrap(); // gc below counts the first bundle only
    assert!(
        envs.bundle(&store, &other.replace('a', "b"), Some(nowhere), carried(b"carried").as_ref())
            .await
            .is_err()
    );
    let none = envs.bundle(&store, &other.replace('a', "c"), None, None).await;
    assert!(none.is_err_and(|e| e.to_string().contains("but not where it is")), "no bytes, no at");
    let unpacked = dir.path().join(format!("bundles/{hash}"));
    std::fs::create_dir_all(&unpacked).unwrap(); // the worker's unpacked copy
    std::fs::create_dir_all(dir.path().join("bundles/.x.1")).unwrap(); // a staging dir of a live pid (1)
    let held = envs.hold(path.clone());
    assert!(envs.gc().is_empty() && unpacked.exists(), "a held bundle keeps its tar and its unpacked dir");
    drop(held);
    assert_eq!(envs.gc().len(), 2, "then both go; the live staging dir stays");
    assert!(!path.exists() && !unpacked.exists() && dir.path().join("bundles/.x.1").exists());
}

#[test]
fn a_rank_gets_its_rank_env_from_the_region() {
    let peers = ["10.0.0.1:20064", "10.0.0.2:20065", "10.0.0.2:20066"].map(String::from).to_vec();
    let region = |rank| fg_model::wire::Region { rank, peers: peers.clone(), ..Default::default() };
    let env: std::collections::BTreeMap<_, _> =
        crate::drivers::ranks(&region(Some((2, 3)))).into_iter().collect();
    let want = [
        ("LOCAL_RANK", "1"),
        ("MASTER_ADDR", "10.0.0.1"),
        ("MASTER_PORT", "20064"),
        ("PEERS", "10.0.0.1:20064,10.0.0.2:20065,10.0.0.2:20066"),
        ("RANK", "2"),
        ("WORLD_SIZE", "3"),
    ];
    assert_eq!(env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect::<Vec<_>>(), want);
    assert!(crate::drivers::ranks(&region(None)).is_empty(), "no rank, no rank env");
}

#[tokio::test]
async fn prewarm_envs_starts_every_bundle_env_in_parallel() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    for (k, lock) in [("a", "lock-a"), ("b", "lock-b")] {
        let d = src.join("_fg_envs").join(k);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("uv.lock"), lock).unwrap();
    }
    let hash = "a".repeat(64);
    let tar = tmp.path().join("bundles").join(format!("{hash}.tar.zst"));
    std::fs::create_dir_all(tar.parent().unwrap()).unwrap();
    let ok = Command::new("tar")
        .args(["-I", "zstd", "-cf"])
        .arg(&tar)
        .arg("-C")
        .arg(&src)
        .arg("_fg_envs")
        .status()
        .unwrap()
        .success();
    assert!(ok, "create test bundle tar.zst");
    let envs = Arc::new(Envs::new(tmp.path()));
    crate::host::prewarm_envs(envs.clone(), Some(tar), &[], "python3");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let want: Vec<String> = ["lock-a", "lock-b"]
        .into_iter()
        .map(|l| Key::derive(Domain::Cell, &[b"uv.lock", l.as_bytes()]).to_string())
        .collect();
    while std::time::Instant::now() < deadline {
        let keys: Vec<String> = envs.builds.lock().unwrap().keys().cloned().collect();
        if want.iter().all(|w| keys.contains(w)) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("prewarm_envs did not register both planned envs: {:?}", envs.builds.lock().unwrap().keys());
}
