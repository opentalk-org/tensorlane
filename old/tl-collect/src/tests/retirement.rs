//! Retirement against the local provider: the same list, delete and
//! catalog paths a bucket uses, without network or credentials.
use crate::{GRANT_QUIET_S, PurgeStep, Retired};
use tl_core::Error;
use tl_db::Relation;
use tl_owner::Owner;
use tl_pack::Scoped;
use tl_storage::{Condition, Local, ObjectReader, ObjectWriter};

const AT: u64 = 1_000_000;
const LATER: u64 = AT + GRANT_QUIET_S;

struct Fixture {
    _dir: tempfile::TempDir,
    catalog: std::path::PathBuf,
    local: Local,
    deleter: tl_storage::Delete,
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (local, deleter) = Local::open(dir.path().join("objects"), 4, 1 << 20).unwrap();
    let catalog = dir.path().join("catalog");
    Fixture { _dir: dir, catalog, local, deleter }
}

async fn put(local: &Local, keys: impl IntoIterator<Item = String>) {
    for key in keys {
        local.put(&key, key.as_bytes(), Condition::Absent).await.unwrap();
    }
}

async fn listed(local: &Local, prefix: &str) -> usize {
    local.list(prefix, None, 1000).await.unwrap().len()
}

/// Drive the purge to its end, returning every step taken.
async fn drain(retired: &Retired<Local>, deleter: &mut tl_storage::Delete, now: u64) -> Vec<PurgeStep> {
    let mut steps = Vec::new();
    loop {
        let step = retired.purge(deleter, now).await.unwrap();
        let end = matches!(step, PurgeStep::Done | PurgeStep::WaitUntil(_));
        steps.push(step);
        if end {
            return steps;
        }
    }
}

#[tokio::test]
async fn retirement_blocks_owners_and_grants_and_purges_only_its_prefix() {
    let Fixture { _dir, catalog, local, mut deleter } = fixture();
    let store = Owner::create(&catalog, local.clone()).unwrap();
    let id = store.store().0.clone();
    let reserved = store.reserve_payload("data/chunks").unwrap();
    let head = store.head("main").unwrap();
    put(&local, (0..1500).map(|i| format!("{id}/data/edges/{i:05}"))).await;
    put(&local, ["other-store/data/x".to_owned(), "backups/7/archive".to_owned()]).await;
    // Retirement needs the only handle: a clone could still sign grants.
    let alive = store.clone();
    let retired = Retired::begin(store, AT, false).unwrap();
    // Every other handle is fenced at once.
    assert!(matches!(alive.head("main"), Err(Error::PlanStale)));
    assert!(alive.reserve_payload("data/chunks").is_err());
    drop(alive);
    // The grants of the old fence are revoked.
    assert!(reserved.key().starts_with(&id));
    assert!(head.owner_term < retired.0.head("main").unwrap().owner_term);
    assert_ne!(head.authorization, retired.0.head("main").unwrap().authorization);
    // No new owner term, ever: the catalog refuses an ordinary open.
    drop(retired);
    let error = Owner::open(&catalog, local.clone()).err().unwrap().to_string();
    assert!(error.contains("retired"), "{error}");
    let retired = Retired::open(&catalog, local.clone()).unwrap();

    let steps = drain(&retired, &mut deleter, AT).await;
    assert_eq!(steps[0], PurgeStep::Uploads(1));
    assert_eq!(steps[1..3], [PurgeStep::Objects(1000), PurgeStep::Objects(500)]);
    // Grants signed before retirement may still upload: wait them out.
    assert_eq!(steps.last(), Some(&PurgeStep::WaitUntil(LATER)));
    assert_eq!(listed(&local, &format!("{id}/")).await, 0);
    let steps = drain(&retired, &mut deleter, LATER).await;
    assert_eq!(steps[0], PurgeStep::LastPass);
    assert!(steps[1..steps.len() - 1].iter().all(|s| matches!(s, PurgeStep::Rows(_))));
    assert_eq!(steps.last(), Some(&PurgeStep::Done));
    // Other stores and exported backups are untouched.
    assert_eq!(listed(&local, "other-store/").await, 1);
    assert_eq!(listed(&local, "backups/").await, 1);
    drop(retired);
    // Nothing of the catalog remains: neither an owner nor a retirement.
    assert!(Owner::open(&catalog, local.clone()).is_err());
    assert!(Retired::open(&catalog, local).is_err());
}

#[tokio::test]
async fn a_purge_resumes_after_a_crash_and_catches_late_uploads() {
    let Fixture { _dir, catalog, local, mut deleter } = fixture();
    let store = Owner::create(&catalog, local.clone()).unwrap();
    let id = store.store().0.clone();
    put(&local, (0..1200).map(|i| format!("{id}/data/maps/{i:05}"))).await;
    let retired = Retired::begin(store, AT, false).unwrap();
    assert_eq!(retired.purge(&mut deleter, AT).await.unwrap(), PurgeStep::Objects(1000));
    // Crash: drop every handle, then reopen. The cursor survived.
    drop(retired);
    let retired = Retired::open(&catalog, local.clone()).unwrap();
    let record = retired.record().unwrap();
    assert_eq!((record.objects, record.cursor.as_deref()), (1000, Some(&*format!("{id}/data/maps/00999"))));
    assert_eq!(retired.purge(&mut deleter, AT).await.unwrap(), PurgeStep::Objects(200));
    // A grant signed before retirement lands late, before the cursor.
    put(&local, [format!("{id}/blobs/late")]).await;
    assert_eq!(retired.purge(&mut deleter, AT).await.unwrap(), PurgeStep::WaitUntil(LATER));
    let steps = drain(&retired, &mut deleter, LATER).await;
    assert_eq!(steps[..2], [PurgeStep::LastPass, PurgeStep::Objects(1)]);
    assert_eq!(steps.last(), Some(&PurgeStep::Done));
    assert_eq!(listed(&local, &format!("{id}/")).await, 0);
}

#[tokio::test]
async fn a_backup_export_blocks_retirement_unless_forced() {
    let Fixture { _dir, catalog, local, .. } = fixture();
    let store = Owner::create(&catalog, local.clone()).unwrap();
    store.write(|tx, _| tx.put(Relation::Authority, "backup/k/1", &true)).unwrap();
    let error = Retired::begin(store, AT, false).err().unwrap().to_string();
    assert!(error.contains("backup"), "{error}");
    // Refused before anything changed: the store opens as before.
    let store = Owner::open(&catalog, local).unwrap();
    Retired::begin(store, AT, true).unwrap();
}
