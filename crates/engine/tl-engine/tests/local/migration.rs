//! Moving refs to another backend.
use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use bytes::Bytes;
use tempfile::TempDir;
use tl_core::{Error, Result};
use tl_engine::{Engine, MigratableRefs, MigrateRefsResult, RefsOpener};
use tl_refs::{RefKeys, RefsBackend};
use tl_tables::{EditOp, encode_cbor};
use tl_types::{InboxEntry, ReadSet, TargetKey};

use crate::rig::{Rig, caller, compile, integers, numbers, objects, target};
use crate::stores::Backends;
use crate::worker::Calls;

/// A store with a pinned branch of two commits, which can move to other refs.
struct Move {
    rig: Rig,
    numbers: TargetKey,
    backends: Arc<Backends>,
    _other: TempDir,
}

impl Move {
    async fn new(postgres: Option<String>) -> Self {
        let (rig, other) = (Rig::new(), tempfile::tempdir().unwrap());
        let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
        rig.run(&source).await;
        let numbers = target(&source, "numbers");
        rig.append(&numbers, [1]).await;
        rig.engine.pin(&caller(), "main", None).await.unwrap();
        let (first, second) = (objects(rig.dir.path()), objects(other.path()));
        let backends = Backends { postgres, ..Backends::between(first, second) };
        Self { rig, numbers, backends: Arc::new(backends), _other: other }
    }

    async fn go(&self) -> Result<MigrateRefsResult> {
        let backends = self.backends.clone();
        let rig =
            Rig::reopen(self.rig.dir.clone(), Calls::default(), |builder| builder.refs_opener(backends));
        rig.engine.migrate_refs(&caller(), RefsBackend::Postgres).await
    }

    async fn sides(&self) -> (Arc<dyn MigratableRefs>, Arc<dyn MigratableRefs>) {
        let open = |backend| self.backends.open(backend);
        (open(RefsBackend::Object).await.unwrap(), open(RefsBackend::Postgres).await.unwrap())
    }

    /// Whether an ordinary writer can use the new refs.
    async fn is_open(&self) -> bool {
        let new = self.sides().await.1;
        let state = new.get("refs/tags/probe").await.unwrap();
        new.cas("refs/tags/probe", state.token.as_ref(), None).await.is_ok()
    }

    /// Take a commit out of the objects.
    async fn hide(&self, id: &str) -> Bytes {
        let commit = self.sides().await.0.read_commit(id).await.unwrap().unwrap();
        let path = self.rig.dir.path().join(format!("store/commits/{id}.cbor"));
        std::fs::remove_file(path).unwrap();
        commit
    }
}

async fn cutover(postgres: Option<String>) {
    let store = Move::new(postgres).await;
    let result = store.go().await.unwrap();
    assert_eq!(
        (result.from, result.to, result.commits_mirrored),
        (RefsBackend::Object, RefsBackend::Postgres, 2)
    );
    // The branch, its pin and the unit cache.
    assert_eq!(result.refs_copied, 3);

    let (old, new) = store.sides().await;
    let key = RefKeys::head("main");
    let (before, after) = (old.get(&key).await.unwrap(), new.get(&key).await.unwrap());
    assert_eq!((before.body, before.generation), (after.body.clone(), after.generation));
    let late = EditOp::Append(numbers([2]));
    assert!(store.rig.engine.edit(&caller(), "main", &integers(&store.numbers), &[late]).await.is_err());
    // The new backend goes on counting where the old one stopped.
    let generation = after.generation;
    assert!(new.cas(&key, after.token.as_ref(), after.body).await.unwrap());
    assert!(new.get(&key).await.unwrap().generation > generation);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cutover_keeps_generations_and_closes_the_old_refs() {
    cutover(None).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cutover_to_postgres() {
    match std::env::var("TL_TEST_PG_URL") {
        Ok(url) => cutover(Some(url)).await,
        Err(_) => eprintln!("skipped: TL_TEST_PG_URL is not set"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_commit_stops_a_cutover_and_one_that_only_the_source_has_does_not() {
    let store = Move::new(None).await;
    let head = store.rig.head().await.unwrap();
    let commit = store.hide(&head).await;
    let error = store.go().await.unwrap_err();
    assert!(matches!(error, Error::VersionGone(_)), "{error:?}");
    assert!(!store.is_open().await, "the copy is not complete");

    // Now the old refs know it, although the objects do not.
    store.backends.kept.lock().unwrap().insert(head.clone(), commit.clone());
    store.go().await.unwrap();
    assert!(store.is_open().await);
    assert_eq!(store.sides().await.1.read_commit(&head).await.unwrap(), Some(commit));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_cutover_stays_closed_until_it_is_repeated() {
    let store = Move::new(None).await;
    store.backends.broken.store(true, SeqCst);
    assert!(store.go().await.is_err());
    assert!(!store.is_open().await);
    let row = EditOp::Append(numbers([2]));
    let edit = store.rig.engine.edit(&caller(), "main", &integers(&store.numbers), &[row]).await;
    assert!(edit.is_err(), "the old refs are closed as well");

    store.backends.broken.store(false, SeqCst);
    assert_eq!(store.go().await.unwrap().refs_copied, 3);
    assert!(store.is_open().await);
}

#[tokio::test(flavor = "multi_thread")]
async fn deleted_refs_and_waiting_commits_move_too() {
    let store = Move::new(None).await;
    let (engine, old) = (&store.rig.engine, store.sides().await.0);
    let (pin, _) = engine.pin(&caller(), "main", None).await.unwrap();
    assert!(engine.unpin(&caller(), &pin).await.unwrap());
    let key = RefKeys::pin(&pin);
    let gone = old.get(&key).await.unwrap();
    assert!(gone.body.is_none() && gone.generation > 0);

    // A commit that only an inbox entry names.
    let head = store.rig.head().await.unwrap();
    let mut waiting: tl_types::Commit =
        tl_tables::decode_cbor(&old.read_commit(&head).await.unwrap().unwrap()).unwrap();
    waiting.git.run_id = "waiting".into();
    let data = Bytes::from(encode_cbor(&waiting).unwrap());
    let id: String = tl_core::raw_hash(&data).iter().map(|byte| format!("{byte:02x}")).collect();
    old.mirror_commit(&id, data.clone()).await.unwrap();
    let entry = InboxEntry {
        branch: "main".into(),
        peer_id: "z".into(),
        seq: 1,
        run_id: "waiting".into(),
        commit: id.clone(),
        read_set: ReadSet::default(),
    };
    let place = RefKeys::inbox_entry("main", "z", 1);
    store.backends.first.put_if_absent(&place, encode_cbor(&entry).unwrap().into()).await.unwrap().unwrap();

    assert_eq!(store.go().await.unwrap().commits_mirrored, 3);
    let new = store.sides().await.1;
    let moved = new.get(&key).await.unwrap();
    assert!(moved.body.is_none() && moved.generation >= gone.generation, "{moved:?} after {gone:?}");
    assert_eq!(new.read_commit(&id).await.unwrap(), Some(data));
}
