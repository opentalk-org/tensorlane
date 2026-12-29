//! What a server is asked to run from a checkout, and from elsewhere.
use std::{process::Command, sync::Arc};

use crate::{
    host::{Host, OPERATOR},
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
    let host = Host::new().await;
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

#[tokio::test(flavor = "multi_thread")]
async fn a_server_runs_this_checkout_only_as_it_is_committed() {
    let asked = branches(Desk::new(), |desk| {
        for command in ["run", "plan"] {
            let dirty = up(desk, &format!("{command} a.tlane:a")).failed();
            assert!(
                dirty.contains("uncommitted changes") && dirty.contains("outside the checkout"),
                "{dirty}"
            );
        }
        assert!(up(desk, "run quick").failed().contains("uncommitted changes"), "a preset of this checkout");

        let head = commit(desk);
        let unknown = up(desk, "run a.tlane:a").failed();
        assert!(unknown.contains("no such commit") && unknown.contains(&head), "{unknown}");

        desk.write("tl.local.toml", "[deps.override.lib]\npath = \"../lib\"\n");
        let overridden = up(desk, "run a.tlane:a").failed();
        assert!(overridden.contains("[deps.override]"), "{overridden}");
        std::fs::remove_file(desk.root().join("tl.local.toml")).unwrap();

        desk.write("ops.py", "def double(x: int) -> int: return x * 3\n");
        assert!(up(desk, "run a.tlane:a").failed().contains("uncommitted changes"));
    })
    .await;
    assert_eq!(asked.len(), 1, "only the committed source reached the server: {asked:?}");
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
