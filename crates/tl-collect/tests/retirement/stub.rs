//! Retirement against the in-memory S3 endpoint (`benches/parity/stub`),
//! over the same signed HTTP requests R2 receives: the key-scoped purge,
//! multipart aborts, a presigned upload landing after retirement, a crash
//! mid-purge and other stores' objects.
use std::{
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
};
use tl_collect::{GRANT_QUIET_S, PurgeStep, Retired, Standing, store_standing};
use tl_core::Error;
use tl_db::Relation;
use tl_owner::{Owner, PendingUpload};
use tl_pack::{Scoped, WriteGrant};
use tl_storage::{
    Bucket, BucketKeys, Condition, Multipart, ObjectDeleter, ObjectReader, ObjectStore, ObjectWriter, R2,
};

pub(super) const AT: u64 = 1_000_000;
pub(super) const LATER: u64 = AT + GRANT_QUIET_S;

/// The stub binary, built on first use exactly as `benches/parity/stub.py` does.
fn binary() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
    let target = root.join("target/parity/stub");
    let built = target.join("release/parity-stub");
    if !built.exists() {
        let status = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()))
            .args(["build", "--release", "--offline", "--quiet"])
            .current_dir(root.join("benches/parity/stub"))
            .env("CARGO_TARGET_DIR", &target)
            .status()
            .unwrap();
        assert!(status.success(), "building the S3 stub failed");
    }
    built
}

pub(super) struct Stub {
    child: Child,
    _dir: tempfile::TempDir,
    endpoint: String,
}

impl Stub {
    pub(super) fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new(binary())
            .args(["--control", dir.path().join("stub.sock").to_str().unwrap(), "--bucket", "retire"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
        let address = line.trim().strip_prefix("listening ").expect("the stub reports its address");
        Stub { child, _dir: dir, endpoint: format!("http://{address}") }
    }

    pub(super) fn r2(&self) -> R2 {
        let bucket: Bucket = serde_json::from_value(
            serde_json::json!({"provider": "r2", "name": "retire", "endpoint": self.endpoint}),
        )
        .unwrap();
        let keys: BucketKeys = serde_json::from_value(
            serde_json::json!({"access_key_id": "stub-access", "secret_access_key": "stub-secret"}),
        )
        .unwrap();
        bucket.open(keys, 8, 64 << 20).unwrap()
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(super) async fn put(r2: &R2, keys: impl IntoIterator<Item = String>) {
    for key in keys {
        r2.put(&key, key.as_bytes(), Condition::Absent).await.unwrap();
    }
}

pub(super) async fn listed(r2: &R2, prefix: &str) -> usize {
    let (mut count, mut after) = (0, None::<String>);
    loop {
        let page = r2.list(prefix, after.as_deref(), 1000).await.unwrap();
        let Some(last) = page.last() else { return count };
        count += page.len();
        after = Some(last.key.clone());
    }
}

async fn drain(retired: &Retired<R2>, now: u64) -> Vec<PurgeStep> {
    let mut purger = retired.purger().unwrap();
    let mut steps = Vec::new();
    loop {
        let step = retired.purge(&mut purger, now).await.unwrap();
        let end = matches!(step, PurgeStep::Done | PurgeStep::WaitUntil(_));
        steps.push(step);
        if end {
            return steps;
        }
    }
}

#[tokio::test]
async fn a_retired_store_is_fenced_and_purged_by_key_over_s3() {
    let stub = Stub::start();
    let r2 = stub.r2();
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let store = Owner::create(&catalog, r2.clone()).unwrap();
    let id = store.store().0.clone();
    assert_eq!(store_standing(&catalog, None).unwrap(), Standing::Live);
    put(&r2, (0..1300).map(|i| format!("{id}/data/edges/{i:05}"))).await;
    put(&r2, ["other-store/data/x".to_owned(), "backups/7/archive".to_owned()]).await;
    // An upload in flight: a multipart upload and its pending record.
    let key = format!("{id}/blobs/standalone/pending");
    let upload = r2.begin(&key, Condition::Absent).await.unwrap();
    let upload_id = upload.recovery_id().unwrap().to_owned();
    store
        .write(|tx, f| tx.put(Relation::Upload, &key, &PendingUpload(f.term(), f.epoch(), Some(upload_id))))
        .unwrap();
    // A grant signed before retirement, used after it.
    let late = format!("{id}/blobs/standalone/0-late");
    let grant = WriteGrant::issue(&r2, &late, 4).unwrap();
    let session = store.clone();

    let retired = Retired::begin(store, AT, false).unwrap();
    // Every other handle is fenced: no reservation, no read of the old term.
    assert!(matches!(session.reserve_payload("data/chunks"), Err(Error::PlanStale)));
    assert!(matches!(session.head("main"), Err(Error::PlanStale)));
    drop(session);
    // The capability deletes only under this store's prefix.
    let mut purger = retired.purger().unwrap();
    let outside = r2.head("other-store/data/x").await.unwrap();
    assert!(purger.delete(&[outside]).await.is_err());

    let steps = drain(&retired, AT).await;
    assert_eq!(steps[..3], [PurgeStep::Uploads(1), PurgeStep::Objects(1000), PurgeStep::Objects(300)]);
    assert_eq!(steps.last(), Some(&PurgeStep::WaitUntil(LATER)));
    assert!(upload.upload(1, b"too late").await.is_err(), "the multipart upload was aborted");
    // The presigned grant still works until it expires, before the cursor.
    grant.upload(bytes::Bytes::from_static(b"late")).await.unwrap();
    // Crash mid-purge: drop every handle and resume from the durable record.
    drop(retired);
    assert!(Owner::open(&catalog, r2.clone()).err().unwrap().to_string().contains("retired"));
    assert_eq!(store_standing(&catalog, None).unwrap(), Standing::Retired);
    let retired = Retired::open(&catalog, r2.clone()).unwrap();
    assert_eq!(retired.record().unwrap().objects, 1300);
    let steps = drain(&retired, LATER).await;
    assert_eq!(steps[..2], [PurgeStep::LastPass, PurgeStep::Objects(1)], "the late upload is found");
    assert_eq!(steps.last(), Some(&PurgeStep::Done));
    assert_eq!(listed(&r2, &format!("{id}/")).await, 0);
    assert_eq!(listed(&r2, "other-store/").await, 1);
    assert_eq!(listed(&r2, "backups/").await, 1);
    drop(retired);
    assert_eq!(store_standing(&catalog, None).unwrap(), Standing::Purged, "nothing of the catalog remains");
    assert!(Retired::open(&catalog, r2).is_err());
}

#[tokio::test]
async fn a_crash_between_pages_resumes_from_the_cursor_over_s3() {
    let stub = Stub::start();
    let r2 = stub.r2();
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("catalog");
    let store = Owner::create(&catalog, r2.clone()).unwrap();
    let id = store.store().0.clone();
    put(&r2, (0..2100).map(|i| format!("{id}/data/maps/{i:05}"))).await;
    let retired = Retired::begin(store, AT, false).unwrap();
    let mut purger = retired.purger().unwrap();
    assert_eq!(retired.purge(&mut purger, AT).await.unwrap(), PurgeStep::Objects(1000));
    drop((purger, retired));
    let retired = Retired::open(&catalog, r2.clone()).unwrap();
    let record = retired.record().unwrap();
    assert_eq!(record.cursor, Some(format!("{id}/data/maps/00999")));
    assert_eq!(listed(&r2, &format!("{id}/")).await, 1100);
    let steps = drain(&retired, LATER).await;
    assert_eq!(steps[..2], [PurgeStep::Objects(1000), PurgeStep::Objects(100)]);
    assert_eq!(steps.last(), Some(&PurgeStep::Done));
    assert_eq!(listed(&r2, &format!("{id}/")).await, 0);
}

/// Deletion by key is reachable only through `Retired::purger`. The type
/// system cannot stop a crate from naming the public constructor, so this
/// source check does: the type appears only where it is defined, exported
/// and minted, which leaves GC no path to it.
#[test]
fn only_a_retired_store_mints_deletion_by_key() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..").canonicalize().unwrap();
    // Assembled, so this file does not match itself.
    let needle = ["Unver", "sioned"].concat();
    let (mut pending, mut users) = (vec![crates.clone()], Vec::new());
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() && !path.ends_with("target") {
                pending.push(path);
            } else if path.extension().is_some_and(|e| e == "rs")
                && std::fs::read_to_string(&path).unwrap().contains(&needle)
            {
                users.push(path.strip_prefix(&crates).unwrap().to_str().unwrap().to_owned());
            }
        }
    }
    users.sort();
    let expected = [
        "tl-collect/src/retire.rs",
        "tl-storage/src/lib.rs",
        "tl-storage/src/r2/mod.rs",
        "tl-storage/src/r2/purge.rs",
    ];
    assert_eq!(users, expected);
}
