use crate::{jobs::jobs, service::*};
use tl_core::{Error, Result};
use tl_owner::Owner;
use tl_pack::Scoped;
use tl_run::{Caller, GitRevision, Preview};
use tl_storage::Local;
use tl_stream::{ActorCall, ActorJournal};

const HANDLE: &str = "0123456789abcdef0123456789abcdef";

fn open(dir: &tempfile::TempDir, create: bool) -> Result<Owner<Local>> {
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 64 << 20)?;
    let path = dir.path().join("catalog");
    if create { Owner::create(path, objects) } else { Owner::open(path, objects) }
}

fn grant(store: &Owner<Local>, actor: &str) -> Result<ActorLog<Local>> {
    let caller = Caller::unlimited("user", store.store().clone());
    let tree = Preview::Tree(GitRevision::parse(&"1".repeat(40))?);
    ActorLog::grant(store.clone(), &caller, &store.head("main")?, actor, HANDLE, &tree, "session")
}

fn call(i: u64) -> ActorCall {
    ActorCall {
        request: format!("increment-{i}").into_bytes(),
        tag: if i == 3 { b'E' } else { b'V' },
        reply: format!("result-{i}").into_bytes(),
        state: (i + 1).to_string().into_bytes(),
    }
}

#[tokio::test]
async fn batched_actor_replies_survive_reopen() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir, true)?;
        let mut writer = grant(&store, "actor")?;
        assert!(grant(&store, "actor").is_err(), "two active actors in one lifetime");
        assert!(writer.resume().await?.is_none());
        for (start, end) in [(0, 2), (2, 66), (66, 67)] {
            let batch = (start..end).map(call).collect::<Vec<_>>();
            writer.seal(start, start.to_string().as_bytes(), &batch).await?;
            assert_eq!(writer.next(), end);
        }
        assert_eq!(store.traffic().requests, 0);
    }
    let store = open(&dir, false)?;
    assert!(grant(&store, "other").is_err(), "different declaration");
    let mut writer = grant(&store, "actor")?;
    assert_eq!(writer.next(), 67);
    assert_eq!(writer.resume().await?.unwrap(), b"67");
    for i in (0..67).rev() {
        let c = call(i);
        assert_eq!(writer.lookup(i, &c.request).await?, Some((c.tag, c.reply)));
    }
    assert!(writer.lookup(30, b"other").await.is_err(), "changed replay request");
    assert_eq!(writer.lookup(67, b"incomplete").await?, None);
    assert_eq!(store.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn invalid_actor_segments_cannot_advance_state() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut store = open(&dir, true)?;
    let mut writer = grant(&store, "actor")?;
    writer.seal(0, b"0", &[call(0)]).await?;
    assert!(writer.seal(0, b"1", &[call(1)]).await.is_err(), "duplicate sequence");
    assert!(writer.seal(2, b"1", &[call(2)]).await.is_err(), "skipped sequence");
    assert!(writer.seal(1, b"0", &[call(1)]).await.is_err(), "discontinuous state");
    assert!(writer.seal(1, b"1", &[]).await.is_err(), "empty batch");
    assert!(writer.seal(1, b"1", &(1..66).map(call).collect::<Vec<_>>()).await.is_err(), "oversized batch");
    let mut bad = call(2);
    bad.tag = b'?';
    assert!(writer.seal(1, b"1", &[call(1), bad]).await.is_err(), "bad reply");
    assert_eq!(writer.resume().await?.unwrap(), b"1");
    assert_eq!(writer.next(), 1);
    store.revoke()?;
    assert_eq!(writer.seal(1, b"1", &[call(1)]).await, Err(Error::PlanStale));
    assert_eq!(writer.lookup(0, &call(0).request).await, Err(Error::PlanStale));
    drop(writer);
    assert!(grant(&store, "actor").is_err(), "reissued authorization");
    Ok(())
}

#[tokio::test]
async fn large_reply_uses_the_shared_payload_path() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, true)?;
    let mut writer = grant(&store, "actor")?;
    let mut c = call(0);
    c.reply = vec![42; 80000];
    writer.seal(0, b"0", &[c]).await?;
    assert_eq!(store.traffic().puts, 1);
    drop(writer);
    drop(store);
    let reopened = open(&dir, false)?;
    let mut writer = grant(&reopened, "actor")?;
    assert_eq!(writer.lookup(0, &call(0).request).await?, Some((b'V', vec![42; 80000])));
    assert_eq!(reopened.traffic().gets, 1);
    Ok(())
}

#[tokio::test]
async fn moving_a_branch_fences_outstanding_actor_batches() -> Result<()> {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use std::sync::Arc;
    use tl_graph::{Field, LineageId, TypeSpec};
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, true)?;
    let mut writer = grant(&store, "actor")?;
    writer.seal(0, b"0", &[call(0)]).await?;
    let id = LineageId("source".into());
    let schema = vec![Field::new("x", TypeSpec::Int)];
    let batch = RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![4])) as ArrayRef)]).unwrap();
    let source = tl_table::tables(&store).ingest(&id, &schema, &batch).await?;
    let cancelled = writer.cancellation();
    tl_history::history(&store).put_source(&store.head("main")?, &id, &source)?;
    assert!(cancelled.has_changed().is_err(), "blocked session missed branch movement");
    assert!(writer.cancellation().has_changed().is_err(), "move before dispatch");
    assert_eq!(
        writer.seal(1, b"1", &[call(1)]).await,
        Err(Error::PlanStale),
        "late seal after branch movement"
    );
    assert_eq!(writer.next(), 1);
    assert_eq!(writer.resume().await, Err(Error::PlanStale), "stale actor state");
    assert_eq!(writer.lookup(0, &call(0).request).await, Err(Error::PlanStale), "stale actor reply");
    drop(writer);
    assert!(grant(&store, "actor").is_err(), "reopen on moved branch");
    Ok(())
}

#[tokio::test]
async fn recovering_one_packed_batch_requires_one_read() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir, true)?;
        let mut writer = grant(&store, "actor")?;
        let mut calls = (0..6).map(call).collect::<Vec<_>>();
        calls[0].reply = vec![42; 5 << 20];
        writer.seal(0, b"0", &calls).await?;
        assert_eq!(store.traffic().puts, 1);
    }
    let store = open(&dir, false)?;
    let mut writer = grant(&store, "actor")?;
    assert_eq!(writer.resume().await?.unwrap(), b"6");
    for i in 0..6 {
        let original = call(i);
        let (tag, reply) = writer.lookup(i, &original.request).await?.unwrap();
        assert_eq!(original.tag, tag);
        if i == 0 {
            assert_eq!(reply, vec![42; 5 << 20]);
        } else {
            assert_eq!(reply, original.reply);
        }
    }
    assert_eq!(store.traffic().gets, 1, "reread durable actor segment");
    Ok(())
}

#[test]
fn actor_assignment_requires_the_grant_owner() -> Result<()> {
    use std::sync::Arc;
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let owner = open(&a, true)?;
    let other = open(&b, true)?;
    let assignment = Arc::new("captured activation");
    let grant_a = grant(&owner, "actor")?;
    assert!(
        matches!(jobs(&other).bind_actor(assignment.clone(), grant_a), Err(Error::PermissionDenied(_))),
        "unrelated owner rebound an actor grant"
    );
    let grant_a = grant(&owner, "actor")?;
    let activation = jobs(&owner.clone()).bind_actor(assignment.clone(), grant_a)?;
    let (bound, log) = activation.into_parts();
    assert!(Arc::ptr_eq(&bound, &assignment), "assignment replaced");
    assert_eq!(log.next(), 0);
    Ok(())
}

#[test]
fn actor_capability_cannot_cross_activations() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, true)?;
    let writer = grant(&store, "actor")?;
    let head = store.head("main")?;
    let term = head.owner_term;
    let auth = &head.authorization;
    let epoch = head.eviction_epoch;
    let id = store.store();
    assert!(writer.permits("actor", "session", id, term, auth, epoch));
    assert!(!writer.permits("other", "session", id, term, auth, epoch), "foreign actor");
    assert!(!writer.permits("actor", "other", id, term, auth, epoch), "foreign activation");
    assert!(
        !writer.permits("actor", "session", &tl_run::StoreId("other".into()), term, auth, epoch),
        "foreign store"
    );
    assert!(!writer.permits("actor", "session", id, term + 1, auth, epoch), "foreign owner");
    assert!(!writer.permits("actor", "session", id, term, "other", epoch), "foreign authorization");
    assert!(!writer.permits("actor", "session", id, term, auth, epoch + 1), "foreign epoch");
    Ok(())
}

#[test]
fn actor_cancellation_tracks_only_committed_head_changes() -> Result<()> {
    use tl_db::Relation;
    let dir = tempfile::tempdir().unwrap();
    let mut store = open(&dir, true)?;
    let writer = grant(&store, "one")?;
    let cancelled = writer.cancellation();
    let caller = Caller::unlimited("user", store.store().clone());
    let tree = Preview::Tree(GitRevision::parse(&"1".repeat(40))?);
    let sibling = ActorLog::grant(
        store.clone(),
        &caller,
        &store.head("dev/other")?,
        "two",
        &"2".repeat(32),
        &tree,
        "other",
    )?;
    let other = sibling.cancellation();
    let rollback = store.write(|tx, _| {
        tx.put(Relation::Branch, "main", &tl_owner::Branch::default())?;
        Err::<(), _>(Error::PlanStale)
    });
    assert_eq!(rollback, Err(Error::PlanStale));
    assert!(cancelled.has_changed().is_ok(), "rolled back branch change");
    assert!(other.has_changed().is_ok());
    let before = store.stats();
    store.revoke()?;
    assert!(cancelled.has_changed().is_err(), "held actor missed revocation");
    assert!(other.has_changed().is_err(), "other authorized branch missed revocation");
    assert!(writer.cancellation().has_changed().is_err(), "revocation lost before dispatch");
    assert_eq!(store.stats().transactions - before.transactions, 1);
    Ok(())
}
