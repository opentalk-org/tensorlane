//! Shares, their withdrawal, and collection.
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use tl_core::Error;
use tl_engine::Engine;
use tl_run::{Eviction, GcPolicy};
use tl_tables::ShareRequest;
use tl_types::GcMode;

use crate::rig::{Rig, caller, compile, target};

/// All files below a directory.
fn stored(dir: &Path) -> Vec<PathBuf> {
    let paths = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    paths.flat_map(|path| if path.is_dir() { stored(&path) } else { vec![path] }).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_shows_chosen_rows_until_it_is_withdrawn() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 1..=6).await;
    let commit = rig.run(&source).await.commit.unwrap();
    let request = ShareRequest {
        share_id: "partner".into(),
        source_commit: commit,
        target: target(&source, "a"),
        columns: vec!["value".into()],
        filter_sql: Some("value > 6".into()),
    };
    let share = rig.engine.share(&caller(), request.clone()).await.unwrap();
    assert_eq!((share.share_id.as_str(), share.filter_sql.as_deref()), ("partner", Some("value > 6")));
    let files = rig.dir.path().join("store/shared/partner");
    assert!(!stored(&files).is_empty());

    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    assert!(rig.engine.revoke_share(&caller(), "partner").await.unwrap());
    assert!(!rig.engine.revoke_share(&caller(), "partner").await.unwrap());
    let again = rig.engine.share(&caller(), request).await.unwrap_err();
    assert!(matches!(again, Error::Definition(_)), "an ID is never used twice: {again:?}");

    let tester = caller();
    let collect = |mode, dry_run| rig.engine.gc(&tester, mode, dry_run, &policy);
    let fresh = collect(GcMode::Manual, false).await.unwrap();
    assert_eq!(fresh.deleted_objects, 0, "objects of the last hour may belong to a run in progress");
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    for path in stored(&rig.dir.path().join("store")) {
        std::fs::File::options().write(true).open(path).unwrap().set_modified(old).unwrap();
    }
    let planned = collect(GcMode::Manual, true).await.unwrap();
    assert!(planned.deleted_objects > 0 && !stored(&files).is_empty(), "a dry run deletes nothing");
    let done = collect(GcMode::Manual, false).await.unwrap();
    assert_eq!(planned.deleted_objects, done.deleted_objects);
    assert!(stored(&files).is_empty(), "nothing of a withdrawn share stays");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10, 12]);
    for mode in [GcMode::Compact, GcMode::Full, GcMode::Auto] {
        rig.engine.gc(&caller(), mode, false, &policy).await.unwrap();
        assert_eq!(rig.ints("SELECT sum(value) FROM \"a.tlane:a\"").await, [42]);
    }
    // What was proven stays proven for repacked data.
    assert_eq!(rig.run(&source).await.dispatched_units, 0);
}
