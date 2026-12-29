//! The sources of runs in a Git repository, and what the store keeps of them.
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use tl_engine::{Engine, GitArchive, RunArchive, RunSubmission};
use tl_objects::Payload;
use tl_refs::RefKeys;
use tl_repo::{Capture, GitRepository, Repository, RunHistory};
use tl_run::{GitRevision, GitRun};
use tl_tables::{GitRef, decode_cbor, encode_cbor, git_pack_keys};
use tl_types::RunStatus;

use crate::rig::{OPS, Rig, caller, objects, submission};
use crate::stores::{Stores, request};
use crate::worker::Calls;

const SOURCE: &str = "from \"ops.py\" import double\nlet first = [1, 2, 3]\nlet a = double(first.value)\n";

fn git(dir: &Path, args: &[&str]) -> String {
    let who = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid"];
    let output = Command::new("git").current_dir(dir).args(who).args(args).output().unwrap();
    assert!(output.status.success(), "{args:?} {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

/// Commit these operations and capture a run of them, like a client that submits it.
fn captured(dir: &Path, ops: &str, run: &str) -> (GitRun, tl_repo::GitVfs) {
    let (work, bare) = (dir.join("work"), dir.join("sources"));
    if !work.exists() {
        std::fs::create_dir_all(&bare).unwrap();
        git(&bare, &["init", "-q", "--bare", "-b", "main"]);
        git(dir, &["init", "-q", "-b", "main", "work"]);
    }
    std::fs::write(work.join("a.tlane"), SOURCE).unwrap();
    std::fs::write(work.join("ops.py"), ops).unwrap();
    git(&work, &["add", "-A"]);
    git(&work, &["commit", "-q", "--allow-empty", "-m", "change"]);
    git(&work, &["push", "-q", "../sources", "main"]);
    let base = GitRevision::parse(&git(&work, &["rev-parse", "HEAD"])).unwrap();
    let mut repo = GitRepository::open(&bare).unwrap();
    let vfs = repo.at_commit(&base, &Default::default()).unwrap();
    let request = Capture { run: run.into(), message: "test".into(), deps_overridden: false };
    let run = repo.capture(&vfs, request).unwrap();
    (run, vfs)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_leaves_its_source_in_the_store() {
    let archived = |builder: tl_engine::EngineBuilder, dir: &Path| {
        builder.archive(Arc::new(GitArchive::new(dir.join("sources"))))
    };
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let here = Rig::reopen(dir.clone(), Calls::usual(), |builder| archived(builder, dir.path()));
    let id = uuid::Uuid::now_v7().simple().to_string();
    let (run, vfs) = captured(dir.path(), OPS, &id);
    let source = here.engine.compile(&vfs).unwrap();
    let outcome =
        here.engine.run(RunSubmission { git: run.clone(), ..submission(None) }, &source).await.unwrap();
    assert_eq!((outcome.status, &outcome.run_id), (RunStatus::Succeeded, &id));

    // The pack can be read with nothing but the store.
    let entry = here.engine.stores().refs().get(&RefKeys::git(&id)).await.unwrap().body.unwrap();
    let entry: GitRef = decode_cbor(&entry).unwrap();
    assert_eq!(entry.git_sha, run.git_sha);
    let keys = git_pack_keys(&entry.pack_hashes[0]);
    let empty = tempfile::tempdir().unwrap();
    git(empty.path(), &["init", "-q", "--bare"]);
    for (key, name) in keys.iter().zip(["pack-run.pack", "pack-run.idx"]) {
        let (data, _) = objects(dir.path()).get(key).await.unwrap().unwrap();
        std::fs::write(empty.path().join("objects/pack").join(name), data).unwrap();
    }
    assert_eq!(git(empty.path(), &["show", &format!("{}:a.tlane", run.git_sha)]), SOURCE.trim());

    // A push takes the source along.
    let up = Rig::new();
    let known = Stores([("store://up".to_owned(), up.dir.path().to_owned())].into());
    let here = Rig::reopen(dir.clone(), Calls::usual(), |builder| {
        archived(builder, dir.path()).remotes(Arc::new(known))
    });
    here.engine.push(&caller(), request(None)).await.unwrap();
    assert!(up.engine.stores().refs().get(&RefKeys::git(&id)).await.unwrap().body.is_some());
    for key in &keys {
        assert!(objects(up.dir.path()).head(key).await.unwrap().is_some(), "{key}");
    }

    // A run has one source for good, whatever another store says.
    let other = Rig::new();
    let known = Stores([("store://up".to_owned(), other.dir.path().to_owned())].into());
    let there = Rig::reopen(dir.clone(), Calls::usual(), |builder| builder.remotes(Arc::new(known)));
    let refs = other.engine.stores().refs();
    let wrong = GitRef { git_sha: "0".repeat(40), pack_hashes: vec!["0".repeat(64)] };
    let wrong = bytes::Bytes::from(encode_cbor(&wrong).unwrap());
    assert!(refs.cas(&RefKeys::git(&id), None, Some(wrong.clone())).await.unwrap());
    let refused = there.engine.push(&caller(), request(None)).await.unwrap_err();
    assert!(refused.to_string().contains("another source of the run"), "{refused}");
    assert_eq!(refs.get(&RefKeys::git(&id)).await.unwrap().body, Some(wrong.clone()));
    assert_eq!(other.head().await, None);
    // Neither store may have another source than the commit names, even if the other store has none at all.
    let ours = here.engine.stores().refs();
    let good = ours.get(&RefKeys::git(&id)).await.unwrap();
    assert!(ours.cas(&RefKeys::git(&id), good.token.as_ref(), None).await.unwrap());
    let refused = there.engine.push(&caller(), request(None)).await.unwrap_err();
    assert!(refused.to_string().contains("another source of the run"), "{refused}");
    for (refs, body) in [(refs, None), (ours, Some(wrong))] {
        let now = refs.get(&RefKeys::git(&id)).await.unwrap().token;
        assert!(refs.cas(&RefKeys::git(&id), now.as_ref(), body).await.unwrap());
    }
    let refused = there.engine.push(&caller(), request(None)).await.unwrap_err();
    assert!(refused.to_string().contains("this store already has another source of the run"), "{refused}");
    let now = ours.get(&RefKeys::git(&id)).await.unwrap().token;
    assert!(ours.cas(&RefKeys::git(&id), now.as_ref(), good.body).await.unwrap());

    // A damaged pack is not passed on.
    let third = Rig::new();
    let known = Stores([("store://up".to_owned(), third.dir.path().to_owned())].into());
    let there = Rig::reopen(dir.clone(), Calls::usual(), |builder| builder.remotes(Arc::new(known)));
    let store = objects(dir.path());
    let (good, _) = store.get(&keys[0]).await.unwrap().unwrap();
    let mut bad = good.to_vec();
    bad[20] ^= 1;
    store.put(&keys[0], Payload::Bytes(bad.into())).await.unwrap();
    assert!(there.engine.push(&caller(), request(None)).await.is_err());
    assert!(objects(third.dir.path()).head(&keys[0]).await.unwrap().is_none());
    store.put(&keys[0], Payload::Bytes(good)).await.unwrap();

    // Another process knows the old code from the repository alone.
    let next = uuid::Uuid::now_v7().simple().to_string();
    let (run, vfs) = captured(dir.path(), &OPS.replace("x * 2", "x + x"), &next);
    let source = here.engine.compile(&vfs).unwrap();
    let keep = RunSubmission { git: run, ..submission(Some("KEEP a.tlane:a")) };
    let kept = here.engine.run(keep, &source).await.unwrap();
    assert_eq!((kept.status, kept.dispatched_units), (RunStatus::Succeeded, 0));

    let archive = GitArchive::new(dir.path().join("sources"));
    // A commit that somebody pushed is packed without a run of its own, but never in place of another source.
    let pushed = git(&dir.path().join("work"), &["rev-parse", "HEAD"]);
    let of = |run_id: &str| GitRun { run_id: run_id.into(), git_sha: pushed.clone(), ..GitRun::default() };
    assert!(archive.pack(&of(&"e".repeat(32))).await.unwrap().is_some());
    assert!(archive.pack(&of(&id)).await.is_err());
    assert_eq!(archive.compile(&of("")).await.unwrap().graph.nodes.len(), source.graph.nodes.len());
    let sources = || GitRepository::open(&dir.path().join("sources")).unwrap();
    assert!(sources().find_run(&id).unwrap().is_some());
    // A run of another repository changes nothing.
    for released in [&id, &id, &"f".repeat(32)] {
        archive.release(released).await.unwrap();
    }
    assert!(sources().find_run(&id).unwrap().is_none() && sources().find_run(&next).unwrap().is_some());
}
