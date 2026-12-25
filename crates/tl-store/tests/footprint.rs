use tl_core::Result;
use tl_pack::Scoped;
use tl_run::{Caller, GitRevision, Preview};
use tl_storage::Local;
use tl_store::{Store, Usage};
use tl_stream::{ActorCall, ActorJournal};

/// Storage accounting covers every payload kind, including actor state packs.
#[tokio::test]
async fn footprint_counts_actor_state_packs() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 64 << 20)?;
    let store = Store::create(dir.path().join("catalog"), objects)?;
    let caller = Caller::unlimited("user", store.store().clone());
    let tree = Preview::Tree(GitRevision::parse(&"1".repeat(40))?);
    let handle = "0123456789abcdef0123456789abcdef";
    let mut writer = store.grant_actor(&caller, &store.head("main")?, "actor", handle, &tree, "session")?;
    // A large reply is written as a pack rather than inline in the catalog.
    let call = ActorCall {
        request: b"increment-0".to_vec(),
        tag: b'V',
        reply: vec![42; 80000],
        state: b"1".to_vec(),
    };
    writer.seal(0, b"0", &[call]).await?;
    let footprint = store.footprint()?;
    let kinds = footprint.kinds.keys().map(String::as_str).collect::<Vec<_>>();
    assert!(kinds.iter().any(|k| k.starts_with("actors/")), "actor packs are accounted: {kinds:?}");
    Ok(())
}
