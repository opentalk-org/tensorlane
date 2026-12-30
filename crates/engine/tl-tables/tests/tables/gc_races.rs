//! Refs that change while a collection deletes, and collections that stop halfway.
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use tl_core::{Error, Result, runtime};
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_refs::{ObjectRefs, RefKeys, RefListEntry, RefState, Refs};
use tl_run::{Eviction, GcPolicy, RunId};
use tl_tables::{CommitRef, GitRef, HeadRef, RunCost, RunHooks, TableStore, Tables, encode_cbor};
use tl_types::{CasToken, Commit, GcMode};

use crate::gc::{HOUR, detached, set, table};
use crate::support::*;

/// Refs where somebody else writes one while a collection holds its lease.
struct Raced {
    inner: ObjectRefs,
    objects: Arc<Counted>,
    next: Mutex<Option<Race>>,
    /// How long every scan for new refs takes.
    scan_s: u64,
    /// How often the lease was taken or renewed.
    leases: AtomicUsize,
}

struct Race {
    /// The ref that the collection wrote, or the refs that it is about to list.
    at: String,
    /// How long the collection was held up before.
    seconds: u64,
    key: String,
    body: Bytes,
}

impl Raced {
    async fn reach(&self, at: &str) -> Result<()> {
        if self.inner.get(&RefKeys::control("gc")).await?.body.is_none() {
            return Ok(());
        }
        if at == RefKeys::runs() {
            self.objects.wait(self.scan_s);
        }
        let next = self.next.lock().unwrap().take_if(|race| race.at == at);
        if let Some(Race { seconds, key, body, .. }) = next {
            self.objects.wait(seconds);
            let token = self.inner.get(&key).await?.token;
            assert!(self.inner.cas(&key, token.as_ref(), Some(body)).await?);
        }
        Ok(())
    }
}

#[async_trait]
impl Refs for Raced {
    async fn get(&self, key: &str) -> Result<RefState> {
        self.inner.get(key).await
    }
    async fn swap(
        &self,
        key: &str,
        expected: Option<&CasToken>,
        value: Option<Bytes>,
    ) -> Result<Option<CasToken>> {
        if key == RefKeys::control("gc") && value.is_some() {
            self.leases.fetch_add(1, Ordering::SeqCst);
        }
        let done = self.inner.swap(key, expected, value).await?;
        self.reach(key).await?;
        Ok(done)
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.reach(prefix).await?;
        self.inner.list(prefix, after, limit).await
    }
    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.inner.batch_get(keys).await
    }
    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.inner.batch_put(entries).await
    }
}

/// The same store for a collection during which `key` gets this content, as soon as the lease is there.
fn raced(fixture: &Fixture, key: String, body: &impl Serialize) -> TableStore {
    delayed(fixture, (RefKeys::control("gc"), 0), key, body)
}

fn delayed(
    fixture: &Fixture,
    (at, seconds): (String, u64),
    key: String,
    body: &impl Serialize,
) -> TableStore {
    let objects = fixture.objects.clone();
    let race = Race { at, seconds, key, body: encode_cbor(body).unwrap().into() };
    over(fixture, refs_with(objects, Some(race), 0))
}

fn refs_with(objects: Arc<Counted>, race: Option<Race>, scan_s: u64) -> Arc<Raced> {
    let inner = ObjectRefs::new(objects.clone());
    Arc::new(Raced { inner, objects, next: Mutex::new(race), scan_s, leases: AtomicUsize::new(0) })
}

fn over(fixture: &Fixture, refs: Arc<Raced>) -> TableStore {
    TableStore::new(fixture.store.storage().clone(), ObjectRouter::new(fixture.objects.clone()), refs)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_made_while_commits_go_keeps_its_commit() {
    let fixture = fixture(0);
    let refs = &ObjectRefs::new(fixture.objects.clone());
    let (wanted, rows) = detached(&fixture.store, &fixture.objects, refs, "wanted").await;
    let (orphan, _) = detached(&fixture.store, &fixture.objects, refs, "orphan").await;
    fixture.objects.wait(2 * HOUR);
    let store = raced(&fixture, RefKeys::pin("p"), &CommitRef { commit: wanted.clone() });
    let report = store.gc(GcMode::Manual, false, &GcPolicy::default()).await.unwrap();
    assert_eq!(report.deleted_objects, 2, "the orphan and its pack");
    assert!(store.read_commit(0, &orphan).await.unwrap().is_none());
    assert!(store.read_commit(0, &wanted).await.unwrap().is_some());
    assert_eq!(pairs(&store, &rows).await.len(), 50);
    assert!(refs.get(&RefKeys::control("gc")).await.unwrap().body.is_none(), "the lease ended");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_outlasts_its_lease_is_repeated() {
    // The lease is over, or too short for a request that deletes.
    for seconds in [61, 45] {
        let fixture = fixture(0);
        let refs = &ObjectRefs::new(fixture.objects.clone());
        let (wanted, rows) = detached(&fixture.store, &fixture.objects, refs, "wanted").await;
        detached(&fixture.store, &fixture.objects, refs, "orphan").await;
        fixture.objects.wait(2 * HOUR);
        // The scan has the pins behind it when this one comes.
        let at = (RefKeys::runs().to_owned(), seconds);
        let store = delayed(&fixture, at, RefKeys::pin("p"), &CommitRef { commit: wanted.clone() });
        let report = store.gc(GcMode::Manual, false, &GcPolicy::default()).await.unwrap();
        assert_eq!(report.deleted_objects, 2, "the orphan and its pack");
        assert!(store.read_commit(0, &wanted).await.unwrap().is_some());
        assert_eq!(pairs(&store, &rows).await.len(), 50);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collection_gives_up_where_every_scan_outlasts_the_lease() {
    let fixture = fixture(0);
    let refs = &ObjectRefs::new(fixture.objects.clone());
    let (orphan, _) = detached(&fixture.store, &fixture.objects, refs, "orphan").await;
    fixture.objects.wait(2 * HOUR);
    let slow = refs_with(fixture.objects.clone(), None, 40);
    let store = over(&fixture, slow.clone());
    let failed = store.gc(GcMode::Manual, false, &GcPolicy::default()).await.unwrap_err();
    assert!(failed.to_string().contains("3 times in a row"), "{failed}");
    assert_eq!(slow.leases.load(Ordering::SeqCst), 3, "taken once and renewed twice");
    // Nothing went, and nobody waits any more.
    assert!(refs.get(&RefKeys::control("gc")).await.unwrap().body.is_none());
    let body = Bytes::from(encode_cbor(&CommitRef { commit: orphan.clone() }).unwrap());
    assert!(store.keep(&RefKeys::pin("p"), (None, None), body, &orphan).await.unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collection_that_lost_its_lease_deletes_nothing() {
    for seconds in [0, 61] {
        let fixture = fixture(0);
        let refs = &ObjectRefs::new(fixture.objects.clone());
        detached(&fixture.store, &fixture.objects, refs, "orphan").await;
        fixture.objects.wait(2 * HOUR);
        let until_ms = fixture.objects.server_time_ms().await.unwrap() + HOUR * 1000;
        let control = RefKeys::control("gc");
        let at = (RefKeys::runs().to_owned(), seconds);
        let store = delayed(&fixture, at, control.clone(), &Lease { until_ms });
        let failed = store.gc(GcMode::Manual, false, &GcPolicy::default()).await.unwrap_err();
        assert!(failed.to_string().contains("took over"), "{failed}");
        assert_eq!(fixture.objects.keys("commits/").await.len(), 1);
        assert_eq!(fixture.objects.keys("packs/").await.len(), 1);
        assert!(refs.get(&control).await.unwrap().body.is_some(), "the lease of the other one stays");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_branch_protected_while_commits_go_keeps_its_history() {
    let fixture = fixture(0);
    let mut ids = Vec::new();
    for version in ["a", "b", "c"] {
        let next = commit([(target("t"), table(&fixture.store, version).await)], version);
        ids.push(publish(&fixture.store, &fixture.objects, "main", next).await);
    }
    fixture.objects.wait(2 * HOUR);
    let head = HeadRef { head: ids.last().cloned(), protected: true };
    let store = raced(&fixture, RefKeys::head("main"), &head);
    let ttl = GcPolicy { eviction: Eviction::Ttl { seconds: HOUR }, ..GcPolicy::default() };
    let report = store.gc(GcMode::Auto, false, &ttl).await.unwrap();
    assert_eq!(report.deleted_objects, 0);
    for id in &ids {
        let commit = store.read_commit(0, id).await.unwrap().unwrap();
        assert_eq!(pairs(&store, &commit.tables[&target("t")]).await.len(), 50);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ref_to_a_deleted_commit_is_taken_back() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (old, _) = detached(store, objects, refs, "old").await;
    let key = RefKeys::tag("v1");
    set(refs, &key, Some(&CommitRef { commit: old.clone() })).await;
    let before = refs.get(&key).await.unwrap();
    let gone = "0".repeat(64);
    let body = Bytes::from(encode_cbor(&CommitRef { commit: gone.clone() }).unwrap());
    let place = (before.token.as_ref(), before.body.clone());
    let kept = store.keep(&key, place, body.clone(), &gone).await;
    assert!(matches!(kept, Err(Error::VersionGone(_))), "{kept:?}");
    assert_eq!(refs.get(&key).await.unwrap().body, before.body);
    // Somebody else was faster, so nothing changes.
    let place = (before.token.as_ref(), before.body.clone());
    assert!(!store.keep(&key, place, body.clone(), &gone).await.unwrap());
    // A new ref goes again.
    let pin = RefKeys::pin("p");
    assert!(store.keep(&pin, (None, None), body, &gone).await.is_err());
    assert!(refs.get(&pin).await.unwrap().body.is_none());
}

#[derive(Serialize)]
struct Lease {
    until_ms: u64,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_ref_waits_for_a_collection_and_not_for_a_dead_one() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let (id, _) = detached(store, objects, refs, "kept").await;
    let until_ms = objects.server_time_ms().await.unwrap() + HOUR * 1000;
    set(refs, &RefKeys::control("gc"), Some(&Lease { until_ms })).await;
    // Another collection does not start to delete in the meantime.
    let far = detached(store, objects, refs, "orphan").await.0;
    let body = Bytes::from(encode_cbor(&CommitRef { commit: id.clone() }).unwrap());
    let pin = RefKeys::pin("p");
    let keep = store.keep(&pin, (None, None), body, &id);
    tokio::pin!(keep);
    let written = async {
        while refs.get(&pin).await.unwrap().body.is_none() {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        done = &mut keep => panic!("did not wait: {done:?}"),
        () = written => {}
    }
    // Whoever held it never comes back.
    objects.wait(2 * HOUR);
    assert!(keep.await.unwrap());
    let report = store.gc(GcMode::Manual, false, &GcPolicy::default()).await.unwrap();
    assert_eq!(report.deleted_objects, 2, "a lapsed lease can be taken over");
    assert!(store.read_commit(0, &far).await.unwrap().is_none());
}

/// An archive that cannot be reached at first.
#[derive(Default)]
struct Archive {
    up: AtomicBool,
    released: Mutex<Vec<RunId>>,
}

#[async_trait]
impl RunHooks for Archive {
    async fn cost(&self, _: &Commit) -> Result<Option<RunCost>> {
        Ok(None)
    }
    async fn release(&self, run: &RunId) -> Result<()> {
        if !self.up.load(Ordering::SeqCst) {
            return Err(runtime("the archive is down"));
        }
        self.released.lock().unwrap().push(run.clone());
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_was_not_released_is_released_by_the_next_collection() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = &ObjectRefs::new(objects.clone());
    let git = GitRef { git_sha: "0".into(), pack_hashes: vec!["aa".into()] };
    set(refs, &RefKeys::git("lost"), Some(&git)).await;
    for suffix in ["pack", "idx"] {
        objects.put(&format!("git/packs/aa.{suffix}"), Payload::Bytes(noise(9, 10))).await.unwrap();
    }
    table(store, "orphan").await;
    objects.wait(2 * HOUR);
    let archive = Archive::default();
    let collect = async |dry| store.collect(GcMode::Manual, dry, &GcPolicy::default(), Some(&archive)).await;
    let failed = collect(false).await;
    assert!(failed.unwrap_err().to_string().contains("the archive is down"));
    assert!(refs.get(&RefKeys::git("lost")).await.unwrap().body.is_some());
    assert_eq!(objects.keys("git/packs/").await.len(), 2, "whoever repeats the release still finds them");
    assert!(objects.keys("packs/").await.is_empty(), "the rest does not wait for the archive");

    archive.up.store(true, Ordering::SeqCst);
    assert_eq!(collect(true).await.unwrap().released_git_runs, ["lost"]);
    assert!(archive.released.lock().unwrap().is_empty(), "a dry run releases nothing");
    assert_eq!(collect(false).await.unwrap().released_git_runs, ["lost"]);
    assert_eq!(*archive.released.lock().unwrap(), ["lost"]);
    assert!(refs.get(&RefKeys::git("lost")).await.unwrap().body.is_none());
    assert!(objects.keys("git/packs/").await.is_empty());
}
