//! Overview peeks read another owner's catalog without locking or writing it.
use super::*;
use std::{fs, path::Path};
use tl_store::{RunPhase, peek_branch};

/// Every file below `dir` with its size and modification time.
fn files(dir: &Path) -> Vec<(std::path::PathBuf, u64, std::time::SystemTime)> {
    let mut all = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            } else {
                all.push((entry.path(), meta.len(), meta.modified().unwrap()));
            }
        }
    }
    all.sort();
    all
}

#[tokio::test]
async fn peeks_report_run_phases_and_never_touch_the_store() -> Result<()> {
    let (root, s) = store();
    let dir = root.path();
    let peek = |known| peek_branch(dir, "main", known).unwrap().unwrap();
    let empty = peek(None);
    assert_eq!((empty.head, empty.run, empty.commit), (None, None, None));

    // Live owner: the WAL side files exist and the peek reads through them.
    let id = source(&s).await?;
    let manifest = proposal(&s, &id, "first")?;
    let before = files(dir);
    let running = peek(None);
    assert_eq!(files(dir), before, "a peek beside a live owner writes nothing");
    let run = running.run.unwrap();
    assert_eq!((run.id.as_str(), run.phase), ("first", RunPhase::Admitted));

    let head = s.head("main")?;
    assert!(matches!(s.publish(head, manifest).await?, Publication::Advanced(_)));
    let done = peek(None);
    let commit = done.head.clone().unwrap();
    assert_eq!(done.run.unwrap().phase, RunPhase::Succeeded);
    let facts = done.commit.unwrap();
    assert_eq!(facts.git_sha, git("first").git_sha);
    assert!(!facts.archived_elsewhere);
    // A caller that already holds the head's facts skips decoding them.
    assert_eq!(peek(Some(&commit)).commit, None);

    let mut failed = proposal(&s, &id, "second")?;
    failed.status = "failed".into();
    assert!(matches!(s.publish(s.head("main")?, failed).await?, Publication::FailedRef { .. }));
    let after = peek(Some(&commit));
    assert_eq!(after.head.as_ref(), Some(&commit), "a failed run leaves the head");
    assert_eq!(after.run.unwrap().phase, RunPhase::Failed);

    // An admitted run whose owner exited is interrupted, not running. The
    // clean exit removed the WAL, so this peek reads the main file only.
    proposal(&s, &id, "third")?;
    drop(s);
    let closed = files(dir);
    assert!(!closed.iter().any(|(p, ..)| p.to_string_lossy().ends_with("-wal")));
    assert_eq!(peek(Some(&commit)).run.unwrap().phase, RunPhase::Admitted);
    assert_eq!(files(dir), closed, "a peek of a closed store creates no side files");
    let (objects, _) = Local::open(dir.join("objects"), 4, 128 << 20)?;
    let reopened = Store::open(dir.join("catalog"), objects)?;
    assert_eq!(peek(Some(&commit)).run.unwrap().phase, RunPhase::Interrupted);
    drop(reopened);

    assert!(peek_branch(&dir.join("absent"), "main", None)?.is_none());
    assert!(peek_branch(dir, "../main", None).is_err());
    Ok(())
}
