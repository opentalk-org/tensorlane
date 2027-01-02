//! What a server is asked to run from a checkout, and from elsewhere.
use std::{
    process::Command,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{MAX_UPLOAD, Operation, Reply};
use tl_core::Result;
use tl_run::{Caller, Preview};
use tl_server::Extension;

use crate::{
    host::{Host, OPERATOR, Options},
    tl::{Desk, Said},
};

fn git(desk: &Desk, args: &[&str]) -> String {
    let mut command = Command::new("git");
    command.args(["-c", "user.name=t", "-c", "user.email=t@example.com"]).args(args).current_dir(desk.root());
    let done = command.output().unwrap();
    assert!(done.status.success(), "{args:?} {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap().trim().to_owned()
}

fn commit(desk: &Desk) -> String {
    git(desk, &["add", "-A"]);
    git(desk, &["commit", "-q", "-m", "all"]);
    git(desk, &["rev-parse", "HEAD"])
}

/// Run `work` on a desk with a login for the server, and return the branches whose code the server was asked for.
async fn branches(desk: Desk, work: impl FnOnce(&Desk) + Send + 'static) -> Vec<String> {
    served(desk, None, work).await
}

async fn served(
    desk: Desk,
    extension: Option<Arc<dyn Extension>>,
    work: impl FnOnce(&Desk) + Send + 'static,
) -> Vec<String> {
    let host = Host::with(Options { extension, ..Options::default() }).await;
    let address = host.address.clone();
    let desk = Arc::new(desk);
    let done = tokio::task::spawn_blocking(move || {
        desk.feed(&format!("auth --name up login {address}"), OPERATOR).ok();
        work(&desk);
    });
    done.await.unwrap();
    host.frozen.lock().unwrap().clone()
}

fn up(desk: &Desk, line: &str) -> Said {
    desk.tl(&format!("--store up:demo {line}"))
}

/// A commit that was asked for, or sent with a pack of this size.
type Staged = (String, Option<usize>);

#[derive(Clone, Default)]
struct Sent(Arc<Mutex<Vec<Staged>>>);

impl Sent {
    fn take(&self) -> Vec<Staged> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

#[async_trait]
impl Extension for Sent {
    async fn answer(&self, _: &Caller, _: Operation) -> Result<Option<Vec<Reply>>> {
        Ok(None)
    }

    async fn stage(&self, source: Preview, pack: Option<Bytes>) -> Result<bool> {
        let Preview::Commit(sha) = source else { panic!("a tree has no base") };
        let (mut sent, sha) = (self.0.lock().unwrap(), sha.as_str().to_owned());
        assert!(pack.as_ref().is_none_or(|pack| pack.starts_with(b"PACK")));
        let known = sent.iter().any(|(known, pack)| *known == sha && pack.is_some());
        sent.push((sha, pack.as_ref().map(Bytes::len)));
        Ok(pack.is_none() && !known)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_gets_this_checkout_as_it_is_and_only_once() {
    let sent = Sent::default();
    let desk = Desk::new();
    let seen = sent.clone();
    let asked = served(desk, Some(Arc::new(sent)), move |desk| {
        let head = commit(desk);
        // This server has the code of its tests and no other, so what follows the upload fails.
        let unknown = || {
            let said = up(desk, "run a.tlane:a").failed();
            assert!(said.contains("no such commit"), "{said}")
        };
        unknown();
        unknown();
        let clean = seen.take();
        assert!(clean.iter().all(|(sha, _)| *sha == head), "{clean:?}");
        let packs: Vec<_> = clean.iter().map(|(_, pack)| pack.is_some()).collect();
        assert_eq!(packs, [false, true, false], "the second run only asks");

        let ops = std::fs::read_to_string(desk.root().join("ops.py")).unwrap() + "\n# changed\n";
        desk.write("ops.py", &ops);
        let before = git(desk, &["status", "--porcelain"]);
        unknown();
        assert!(up(desk, "plan quick").failed().contains("no such commit"), "a preset of this checkout");
        let dirty = seen.take();
        let changed = dirty[0].0.clone();
        assert!(changed != head && dirty.iter().all(|(sha, _)| *sha == changed), "{dirty:?}");
        assert_eq!(dirty.len(), 3, "the same changes are the same commit: {dirty:?}");
        assert_eq!(git(desk, &["rev-parse", &format!("{changed}^")]), head);
        assert_eq!(git(desk, &["show", &format!("{changed}:ops.py")]), ops.trim());
        assert_eq!(git(desk, &["rev-parse", "HEAD"]), head);
        assert_eq!(git(desk, &["status", "--porcelain"]), before);

        desk.write("tl.local.toml", "[deps.override.lib]\npath = \"../lib\"\n");
        let overridden = up(desk, "run a.tlane:a").failed();
        assert!(overridden.contains("[deps.override]"), "{overridden}");
        assert!(seen.take().is_empty(), "nothing of it reached the server");
    })
    .await;
    assert_eq!(asked.len(), 4);
}

/// Bytes of the Git pack that has all of a commit.
fn packed(desk: &Desk) -> usize {
    let list = desk.root().join(".git/list");
    std::fs::write(&list, "HEAD\n").unwrap();
    let mut command = Command::new("git");
    command.args(["pack-objects", "--stdout", "--revs", "--threads=1", "-q"]).current_dir(desk.root());
    let done = command.stdin(std::fs::File::open(list).unwrap()).output().unwrap();
    assert!(done.status.success());
    done.stdout.len()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkout_that_only_fits_without_its_name_is_not_sent() {
    let sent = Sent::default();
    let seen = sent.clone();
    served(Desk::new(), Some(Arc::new(sent)), move |desk| {
        // Packs then have the size of their files.
        git(desk, &["config", "core.compression", "0"]);
        git(desk, &["config", "pack.compression", "0"]);
        commit(desk);
        // The name takes 54 bytes of the request.
        let goal = MAX_UPLOAD - 20;
        let mut noise = goal - packed(desk) - 10_000;
        for _ in 0..4 {
            std::fs::write(desk.root().join("noise.bin"), vec![b'x'; noise]).unwrap();
            git(desk, &["add", "-A"]);
            git(desk, &["commit", "-q", "--amend", "-m", "all"]);
            let size = packed(desk);
            if size.abs_diff(goal) < 15 {
                break;
            }
            noise = noise + goal - size;
        }
        assert!(packed(desk).abs_diff(goal) < 15);
        let refused = up(desk, "run a.tlane:a").failed();
        let sha = git(desk, &["rev-parse", "HEAD"]);
        assert!(refused.contains("up to 64 MiB") && refused.contains(&format!("push {sha}")), "{refused}");
        assert!(seen.take().iter().all(|(_, pack)| pack.is_none()));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_server_could_not_run_is_not_sent() {
    let sent = Sent::default();
    let seen = sent.clone();
    served(Desk::new(), Some(Arc::new(sent)), move |desk| {
        let sends = || seen.take().iter().filter(|(_, pack)| pack.is_some()).count();
        for place in ["/home/me/rows.jsonl", "file:///home/me/rows.jsonl"] {
            let pipeline = std::fs::read_to_string(desk.root().join("a.tlane")).unwrap();
            let own = format!("let mine: int = jsonl(\"{place}\")\nlet twice = double(mine.value)\n");
            desk.write("a.tlane", &format!("{pipeline}{own}"));
            desk.tl("check --codegen --update-lock").ok();
            commit(desk);
            for target in ["a.tlane:twice", "a.tlane"] {
                let refused = up(desk, &format!("run {target}")).failed();
                assert!(refused.contains("repository-relative"), "{refused}");
                assert_eq!(sends(), 0);
            }
            desk.write("a.tlane", &pipeline);
        }
        // Only what the target needs counts.
        git(desk, &["checkout", "-q", "a.tlane"]);
        assert!(up(desk, "run a.tlane:a").failed().contains("no such commit"));
        assert_eq!(sends(), 1);

        desk.write(".git/info/exclude", "hidden.tlane\n");
        desk.write("hidden.tlane", "let one = [1]\n");
        assert!(up(desk, "run hidden.tlane:one").failed().contains("Git ignores hidden.tlane"));
        desk.write("tl.toml", "this is no TOML");
        let broken = up(desk, "run quick").failed();
        assert!(broken.contains("tl.toml"), "{broken}");
        assert!(seen.take().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_checkout_of_something_else_does_not_change_what_a_server_runs() {
    let desk = Desk::empty();
    git(&desk, &["init", "-q"]);
    desk.write("notes/x.txt", "");
    branches(desk, |desk| {
        // Neither its folder nor its uncommitted files are part of the target.
        let mut below = desk.command(&["--store", "up:demo", "--json", "run", "a.tlane:numbers"]);
        below.current_dir(desk.root().join("notes"));
        assert_eq!(Desk::finish(below, "").json()["status"], "succeeded");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn broken_settings_of_a_folder_do_not_stop_commands_for_a_server() {
    let desk = Desk::empty();
    desk.write("tl.toml", "this is no TOML");
    branches(desk, |desk| {
        assert_eq!(up(desk, "--json run a.tlane:numbers").json()["status"], "succeeded");
        assert_eq!(up(desk, "--json log").json().as_array().unwrap().len(), 1);
        assert!(up(desk, "log").err.contains("warning"));
        assert_ne!(desk.tl("log").code, 0, "a local project needs them");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_server_decides_the_branch_that_nobody_named() {
    let desk = Desk::empty();
    desk.write("tl.local.toml", "branch = \"mine\"\n");
    let asked = branches(desk, |desk| {
        // A preset of the server comes before the settings of this folder, and what is typed before both.
        up(desk, "plan quick").ok();
        up(desk, "--branch typed plan quick").ok();
        up(desk, "plan a.tlane:a").ok();
        std::fs::remove_file(desk.root().join("tl.local.toml")).unwrap();
        up(desk, "plan a.tlane:a").ok();
    })
    .await;
    assert_eq!(asked, ["main", "typed", "mine", "main"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_is_of_the_branch_that_was_named() {
    branches(Desk::empty(), |desk| {
        up(desk, "--branch dev run a.tlane:numbers").ok();
        assert_ne!(up(desk, "pin a.tlane:numbers").code, 0, "main has no version");
        let pins = up(desk, "--branch dev --json pin a.tlane:numbers").json();
        let head = up(desk, "--branch dev --json log").json()[0]["commit"].clone();
        assert_eq!(pins[0]["Pin"]["commit"], head);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_includes_the_first_look() {
    branches(Desk::empty(), |desk| {
        up(desk, "run a.tlane:numbers").ok();
        let run = up(desk, "--json status").json()["run_id"].as_str().unwrap().to_owned();
        assert_eq!(up(desk, &format!("wait {run} --timeout 1ms")).code, 0);
        assert_eq!(up(desk, "wait --timeout 10s").code, 0);
        assert!(up(desk, "wait nothing --timeout 1s").failed().len() > 5);
        assert_eq!(up(desk, &format!("--json cancel {run}")).json()["cancelled"], false);
    })
    .await;
}
