//! `ObjectRefs` behind the write fence of a cutover to another backend.
use std::sync::Arc;

use tl_core::Error;
use tl_refs::{ObjectRefs, RefKeys, Refs};

use super::store::Probe;
use super::{body, objects};

#[tokio::test]
async fn a_fence_stops_every_write_but_its_own_removal() {
    let dir = tempfile::tempdir().unwrap();
    let (stale, admin) = (ObjectRefs::new(objects(&dir)), ObjectRefs::new(objects(&dir)));
    let (fence, main, new) = (RefKeys::migrated_to(), RefKeys::head("main"), RefKeys::head("new"));
    assert!(stale.cas(&main, None, body("a")).await.unwrap());
    let before = stale.get(&main).await.unwrap();
    let deleted = RefKeys::head("deleted");
    assert!(stale.cas(&deleted, None, None).await.unwrap());
    admin.fence("postgres").await.unwrap();
    admin.fence("postgres").await.unwrap();
    assert_eq!(admin.fence("elsewhere").await, Err(Error::PlanStale));

    assert_eq!(stale.cas(&main, before.token.as_ref(), body("b")).await, Err(Error::PlanStale));
    assert_eq!(stale.cas(&main, before.token.as_ref(), None).await, Err(Error::PlanStale));
    assert_eq!(stale.cas(&new, None, body("b")).await, Err(Error::PlanStale));
    let sealed = stale.get(&main).await.unwrap();
    assert_eq!((&sealed.body, sealed.generation), (&before.body, before.generation));
    // Neither does the current token help, nor that of a tombstone.
    assert_eq!(stale.cas(&main, sealed.token.as_ref(), body("b")).await, Err(Error::PlanStale));
    let gone = stale.get(&deleted).await.unwrap();
    assert_eq!(stale.cas(&deleted, gone.token.as_ref(), body("b")).await, Err(Error::PlanStale));
    assert_eq!(stale.get(&new).await.unwrap(), Default::default());

    let fenced = admin.get(fence).await.unwrap();
    assert!(admin.cas(fence, fenced.token.as_ref(), None).await.unwrap());
    assert!(!stale.cas(&main, before.token.as_ref(), body("b")).await.unwrap());
    assert!(stale.cas(&main, sealed.token.as_ref(), body("b")).await.unwrap());
    assert_eq!(stale.get(&main).await.unwrap().generation, before.generation + 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cutover_loses_no_confirmed_write() {
    let dir = tempfile::tempdir().unwrap();
    let refs = Arc::new(ObjectRefs::new(objects(&dir)));
    let fence = RefKeys::migrated_to();
    for round in 0..20 {
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (refs, key) = (refs.clone(), format!("refs/heads/{round}/{writer}"));
                tokio::spawn(async move {
                    let mut confirmed = 0;
                    loop {
                        let token = refs.get(&key).await.unwrap().token;
                        match refs.cas(&key, token.as_ref(), body("x")).await {
                            Ok(won) => assert!(won),
                            Err(error) => {
                                assert_eq!(error, Error::PlanStale);
                                return (key, confirmed);
                            }
                        }
                        confirmed += 1;
                    }
                })
            })
            .collect();
        let prefix = format!("refs/heads/{round}/");
        while refs.list(&prefix, None, 9).await.unwrap().len() < 4 {
            tokio::task::yield_now().await;
        }
        refs.fence("postgres").await.unwrap();
        let copied = refs.list(&prefix, None, 9).await.unwrap();
        for writer in writers {
            let (key, confirmed) = writer.await.unwrap();
            let found = copied.iter().find(|entry| entry.key == key).unwrap();
            // Only the write that creates a ref can fail and still be there.
            assert_eq!(found.state.generation, confirmed.max(1), "{key}");
        }
        assert_eq!(refs.list(&prefix, None, 9).await.unwrap(), copied, "round {round}");
        let fenced = refs.get(fence).await.unwrap();
        assert!(refs.cas(fence, fenced.token.as_ref(), None).await.unwrap());
    }
}

#[tokio::test]
async fn a_ref_created_across_the_fence_can_never_be_written() {
    let dir = tempfile::tempdir().unwrap();
    let (slow, key) = (Probe::new(objects(&dir)), RefKeys::head("new"));
    *slow.held.lock().unwrap() = Some(key.clone());
    let first = {
        let (refs, key) = (ObjectRefs::new(slow.clone()), key.clone());
        tokio::spawn(async move { refs.cas(&key, None, body("first")).await })
    };
    // The first writer has seen no fence, and its write is on the way.
    slow.arrived.notified().await;
    let (admin, second) = (ObjectRefs::new(objects(&dir)), ObjectRefs::new(objects(&dir)));
    admin.fence("postgres").await.unwrap();
    slow.gate.notify_one();
    assert_eq!(first.await.unwrap(), Err(Error::PlanStale));
    let leaked = second.get(&key).await.unwrap();
    assert_eq!(second.cas(&key, leaked.token.as_ref(), body("second")).await, Err(Error::PlanStale));
    assert_eq!(second.get(&key).await.unwrap(), leaked);
    // It is sealed as well: a repeated fence finds nothing left to do.
    admin.fence("postgres").await.unwrap();
    assert_eq!(second.get(&key).await.unwrap(), leaked);
}

#[tokio::test]
async fn a_writer_that_died_across_the_fence_leaves_a_ref_nobody_can_write() {
    let dir = tempfile::tempdir().unwrap();
    let (slow, key) = (Probe::new(objects(&dir)), RefKeys::head("new"));
    // Made elsewhere, so that its envelope is the one of an unsealed ref.
    let elsewhere = tempfile::tempdir().unwrap();
    assert!(ObjectRefs::new(objects(&elsewhere)).cas(&key, None, body("x")).await.unwrap());
    let (envelope, _) = objects(&elsewhere).get(&key).await.unwrap().unwrap();
    let admin = ObjectRefs::new(slow.clone());
    // It appears behind the page that the fence is reading, and the next sweep seals it.
    *slow.late.lock().unwrap() = Some((key.clone(), envelope.clone()));
    admin.fence("postgres").await.unwrap();
    assert_ne!(objects(&dir).get(&key).await.unwrap().unwrap().0, envelope);
    // One that appears after the last sweep stays unsealed, and still nobody gets a write confirmed.
    let last = RefKeys::head("last");
    objects(&dir).put_if_absent(&last, envelope).await.unwrap();
    let found = admin.get(&last).await.unwrap();
    assert_eq!(admin.cas(&last, found.token.as_ref(), body("y")).await, Err(Error::PlanStale));
}

#[tokio::test]
async fn a_migration_writes_behind_the_fence_and_reads_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let refs = ObjectRefs::new(objects(&dir));
    let (live, gone) = (RefKeys::head("live"), RefKeys::head("gone"));
    assert!(refs.cas(&gone, None, None).await.unwrap());
    refs.fence("postgres").await.unwrap();
    let old = refs.get(&gone).await.unwrap();
    assert!(refs.migrate_in(&gone, old.token.as_ref(), None, 9).await.unwrap());
    assert!(refs.migrate_in(&live, None, body("x"), 4).await.unwrap());
    let token = refs.get(&live).await.unwrap().token;
    assert_eq!(refs.cas(&live, token.as_ref(), body("y")).await, Err(Error::PlanStale));
    let mut found = Vec::new();
    while let Some(entry) =
        refs.versions(found.last().map(|(key, ..): &(String, _, _)| key.as_str()), 1).await.unwrap().pop()
    {
        found.push((entry.key, entry.state.generation, entry.state.body));
    }
    let fence = (RefKeys::migrated_to().to_owned(), 1, body("postgres"));
    assert_eq!(found, [fence, (gone, 9, None), (live, 4, body("x"))]);
}
