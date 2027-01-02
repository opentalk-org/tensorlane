//! Code of a checkout that nobody pushed, on a server.
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Service};
use crate::server::hosted;

const BARE: &str = "root = \"./state\"\nlisten = \"127.0.0.1:0\"\n[project.audio]\n";

/// A project with one commit, and a server with a repository of its own.
fn beside(config: &str) -> (Desk, Service) {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    desk.git(&["clone", "-q", ".", "../theirs"]);
    let server = hosted(&desk, config, &[]);
    (desk, server)
}

/// Both kinds of repository that a server can have.
fn kinds() -> [String; 2] {
    [BARE.to_owned(), format!("{BARE}source = \"theirs\"\n")]
}

/// Where the server has the code.
fn repository(desk: &Desk, config: &str) -> PathBuf {
    desk.folder().join(if config == BARE { "state/repositories/audio" } else { "theirs" })
}

fn git(dir: &Path, args: &[&str]) -> String {
    let done = Command::new("git").args(args).current_dir(dir).output().unwrap();
    assert!(done.status.success(), "{args:?}: {}", String::from_utf8_lossy(&done.stderr));
    String::from_utf8(done.stdout).unwrap()
}

/// Lose every staged source, as if many others had come after it.
fn forget(repository: &Path) {
    tl_repo::GitRepository::open(repository).unwrap().prune_staged(0).unwrap();
    assert!(git(repository, &["for-each-ref", "refs/tl/staged"]).is_empty());
    git(repository, &["gc", "--quiet", "--prune=now"]);
}

fn strict(desk: &Desk) -> String {
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    let strict = manifest.replace("[project]\n", "[project]\nrequire_clean_git_refs = [\"release/*\"]\n");
    assert_ne!(strict, manifest);
    strict
}

fn head(desk: &Desk) -> String {
    desk.git(&["rev-parse", "HEAD"]).trim().to_owned()
}

fn version(desk: &Desk, branch: &str) -> String {
    let log = desk.tl(&format!("--branch {branch} --json log --store c:audio")).json();
    log[0]["commit"].as_str().unwrap().to_owned()
}

fn files(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
    for path in std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()) {
        if path.is_dir() { files(&path, found) } else { found.push(path) }
    }
}

/// Files of the store whose path has `part`.
fn stored(desk: &Desk, part: &str) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    files(&desk.folder().join("state/stores/audio"), &mut found);
    found.retain(|path| path.to_str().unwrap().contains(part));
    found
}

/// What the archive in the store has for a file of a commit, without the repository of anybody.
fn archived(desk: &Desk, sha: &str, file: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let git = |args: &[&str], input: Stdio| {
        let done = Command::new("git").args(args).current_dir(dir.path()).stdin(input).output().unwrap();
        assert!(done.status.success(), "{args:?}: {}", String::from_utf8_lossy(&done.stderr));
        String::from_utf8(done.stdout).unwrap()
    };
    git(&["init", "-q"], Stdio::null());
    for path in stored(desk, "git/packs/") {
        if std::fs::read(&path).unwrap().starts_with(b"PACK") {
            git(&["index-pack", "--stdin", "--fix-thin"], std::fs::File::open(path).unwrap().into());
        }
    }
    git(&["show", &format!("{sha}:{file}")], Stdio::null())
}

#[test]
fn a_commit_that_nobody_pushed_runs() {
    for config in kinds() {
        let (desk, _server) = beside(&config);
        let changed = SQL.replace("n * 10", "n * 20");
        desk.write("q.tlane", &changed);
        desk.commit();
        desk.tl("plan q.tlane:big --store c:audio").ok();
        let run = desk.run("q.tlane:big --store c:audio");
        assert_eq!((&run["status"], &run["git_sha"]), (&json!("succeeded"), &json!(head(&desk))));
        assert_eq!(desk.sql("SELECT m FROM \"q.tlane:big\"", &["--store", "c:audio"]), json!([{"m": 100}]));
        let packs = stored(&desk, "git/packs/");
        assert_eq!(desk.run("q.tlane:big --store c:audio")["leases"], 0);
        assert_eq!(stored(&desk, "git/packs/"), packs);
        assert_eq!(archived(&desk, &head(&desk), "q.tlane"), changed);
    }
}

#[test]
fn uncommitted_changes_run_and_stay_what_they_were() {
    for config in kinds() {
        let (desk, _server) = beside(&config);
        let on = "--branch exp/v1 --store c:audio";
        desk.run(&format!("q.tlane:big {on}"));
        let (base, before) = (head(&desk), version(&desk, "exp/v1"));

        let bad = "let bad = sql`SELECT 10 / (n - 2) AS q FROM ${raw}`\n";
        let changed = format!("{}{bad}", SQL.replace("n * 10", "n * 30"));
        desk.write("q.tlane", &changed);
        let run = desk.run(&format!("q.tlane:big {on}"));
        let (id, sha) = (run["run_id"].as_str().unwrap(), run["git_sha"].as_str().unwrap());
        assert!(run["status"] == "succeeded" && sha != base, "{run}");
        assert_eq!(head(&desk), base);
        assert_eq!(desk.run(&format!("q.tlane:big {on}"))["leases"], 0);

        let about = format!("SELECT git_sha, base_git_sha, dirty_worktree FROM jobs WHERE id = '{id}'");
        let recorded = desk.sql(&about, &on.split(' ').collect::<Vec<_>>());
        assert_eq!(recorded, json!([{ "git_sha": sha, "base_git_sha": base, "dirty_worktree": true }]));
        assert_eq!(stored(&desk, &format!("refs/git/{id}")).len(), 1);
        assert_eq!(archived(&desk, sha, "q.tlane"), changed);

        let failed = desk.tl(&format!("--json run q.tlane:bad {on}"));
        assert_ne!(failed.code, 0);
        let failed: Value = serde_json::from_str(&failed.out).unwrap();

        // From here on only the server has these changes, and keeps them for its runs alone.
        forget(&repository(&desk, &config));
        desk.write("q.tlane", "this is no pipeline");
        let between = desk.tl(&format!("diff {before}..{} {on}", version(&desk, "exp/v1"))).ok();
        // Only the archive of a bare repository compares lines. Over a checkout a diff names both commits.
        let shown = if config == BARE { "n * 30" } else { sha };
        assert!(between.contains(shown), "{between}");
        let ask = json!({ "id": 1, "method": "source", "run": id, "file": "q.tlane" });
        let said: Value =
            serde_json::from_str(&desk.feed(&format!("{on} __editor"), &format!("{ask}\n")).ok()).unwrap();
        assert!(said.to_string().contains("n * 30"), "{said}");
        let of = failed["run_id"].as_str().unwrap();
        let again = desk.tl(&format!("--json retry {of} {on}"));
        let again: Value = serde_json::from_str(&again.out).unwrap_or_else(|_| panic!("{}", again.err));
        assert_eq!((&again["status"], &again["retry_of"]), (&json!("failed"), &json!(of)), "{again}");
    }
}

#[test]
fn a_protected_branch_takes_commits_only() {
    let (desk, _server) = beside(BARE);
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    let strict = strict(&desk);
    desk.write("tl.toml", &strict);
    desk.commit();
    desk.write("q.tlane", &SQL.replace("n * 10", "n * 40"));
    let run = |branch: &str| desk.tl(&format!("run q.tlane:big --branch {branch} --store c:audio"));
    // Nor do the changes themselves say otherwise.
    for rules in [strict, manifest] {
        desk.write("tl.toml", &rules);
        for branch in ["main", "v2", "release/a"] {
            let refused = run(branch).failed();
            assert!(refused.contains("protected") && refused.contains("uncommitted"), "{branch}: {refused}");
            let planned = desk.tl(&format!("plan q.tlane:big --branch {branch} --store c:audio"));
            assert!((planned.out + &planned.err).contains("protected"), "a plan says so first");
        }
    }
    let heads = || desk.tl("--json branch --store c:audio").json();
    assert_eq!(heads(), json!([]), "nothing is published");
    assert!(stored(&desk, "git/packs/").is_empty());

    run("exp/v1").ok();
    desk.commit();
    run("main").ok();
    run("release/a").ok();
    assert_eq!(heads().as_array().unwrap().len(), 3);
}

#[test]
fn replaced_dependencies_stay_at_home() {
    let (desk, _server) = beside(BARE);
    desk.write("tl.local.toml", "[deps.override.lib]\npath = \"../lib\"\n");
    let refused = desk.tl("run q.tlane:big --branch exp/v1 --store c:audio").failed();
    assert!(refused.contains("[deps.override]"), "{refused}");
}

#[tokio::test(flavor = "multi_thread")]
async fn code_needs_a_token_for_code_on_every_branch() {
    let (desk, server) = beside(BARE);
    let url = server.said["url"].as_str().unwrap();
    let stage = async |token: &str, body: Vec<u8>| {
        let request = reqwest::Client::new().post(format!("{url}/v1/audio/StageSource"));
        request.bearer_auth(token).body(body).send().await.unwrap().status().as_u16()
    };
    let ask = json!({ "Commit": head(&desk) }).to_string();
    let with_pack = [ask.as_bytes(), b"\nPACK"].concat();
    for (name, role) in [("editor", "--role editor"), ("branch", "--role developer --only-branch exp/*")] {
        let made = format!("--json auth --name c token create {name} {role} --store c:audio");
        let made = desk.tl(&made).json();
        let secret = made["token"].as_str().unwrap();
        for body in [ask.clone().into_bytes(), with_pack.clone()] {
            assert_eq!(stage(secret, body).await, 403, "{name}");
        }
        desk.feed(&format!("auth --name {name} login {url}"), secret).ok();
        desk.tl(&format!("run q.tlane:big --branch exp/v1 --store {name}:audio")).failed();
    }
    let all = desk.tl("--json auth --name c token create all --role developer --store c:audio").json();
    assert_eq!(stage(all["token"].as_str().unwrap(), ask.into_bytes()).await, 200);
    let repository = desk.folder().join("state/repositories/audio");
    let refs = desk.git(&["--git-dir", repository.to_str().unwrap(), "for-each-ref"]);
    assert!(refs.is_empty(), "nobody left anything: {refs}");
}

#[test]
fn the_committed_rules_of_the_server_hold_for_code_that_has_others() {
    for config in kinds() {
        let (desk, _server) = beside(&config);
        let refused = |line: &str| {
            let said = desk.tl(&format!("{line} --store c:audio")).failed();
            assert!(said.contains("protected") && said.contains("uncommitted"), "{line}: {said}");
        };
        let release = "--branch release/a --store c:audio";
        desk.run(&format!("q.tlane:big {release}"));
        // A run with changes fails while nothing protects its branch.
        let bad = "let bad = sql`SELECT 10 / (n - 2) AS q FROM ${raw}`\n";
        desk.write("q.tlane", &format!("{SQL}{bad}"));
        let failed = desk.tl(&format!("--json run q.tlane:bad {release}"));
        assert_ne!(failed.code, 0);
        let failed: Value = serde_json::from_str(&failed.out).unwrap();
        desk.write("q.tlane", &SQL.replace("n * 10", "n * 60"));
        desk.run("q.tlane:big --branch exp/v1 --from release/a --store c:audio");

        // Then somebody else commits the rule to the server.
        let (elsewhere, theirs) = (desk.folder().join("elsewhere"), repository(&desk, &config));
        git(desk.folder(), &["clone", "-q", "work", "elsewhere"]);
        std::fs::write(elsewhere.join("tl.toml"), strict(&desk)).unwrap();
        let me = ["-c", "user.name=t", "-c", "user.email=t@example.com"];
        git(&elsewhere, &[&me[..], &["commit", "-qam", "strict"]].concat());
        let ours = git(&elsewhere, &["symbolic-ref", "--short", "HEAD"]);
        if config == BARE {
            let to = format!("HEAD:{}", git(&theirs, &["symbolic-ref", "HEAD"]).trim());
            git(&elsewhere, &["push", "-q", theirs.to_str().unwrap(), &to]);
        } else {
            git(&theirs, &["pull", "-q", "--ff-only", elsewhere.to_str().unwrap(), ours.trim()]);
        }

        let heads = desk.tl("--json branch --store c:audio").json();
        // These changes start from a commit without the rule, and then from one that has nothing in common with it.
        for orphan in [false, true] {
            if orphan {
                desk.git(&["checkout", "-q", "--orphan", "other"]);
                desk.commit();
                desk.write("q.tlane", &SQL.replace("n * 10", "n * 70"));
            }
            refused("run q.tlane:big --branch release/a");
            refused("run q.tlane:big --branch release/new");
            let plan = desk.tl(&format!("plan q.tlane:big {release}"));
            assert!((plan.out + &plan.err).contains("protected"));
        }
        refused(&format!("retry {} --branch release/a", failed["run_id"].as_str().unwrap()));
        refused("branch release/a --fast-forward exp/v1");
        desk.commit();
        for line in ["run", "plan"] {
            refused(&format!("{line} q.tlane:big --branch release/a --from exp/v1"));
        }
        assert_eq!(desk.tl("--json branch --store c:audio").json(), heads);
        desk.run(&format!("q.tlane:big {release}"));
    }
}

#[test]
fn a_clean_run_brings_no_uncommitted_data_to_a_protected_branch() {
    let (desk, _server) = beside(BARE);
    let start = || desk.tl("run q.tlane:big --branch main --from exp/v1 --store c:audio");
    desk.write("q.tlane", &SQL.replace("n * 10", "n * 50"));
    desk.run("q.tlane:big --branch exp/v1 --store c:audio");
    desk.write("q.tlane", SQL);
    assert!(start().failed().contains("uncommitted"), "a new branch would start as a copy of it");
    desk.run("q.tlane:big --branch main --store c:audio");
    let before = version(&desk, "main");
    assert!(start().failed().contains("uncommitted"));
    assert_eq!(version(&desk, "main"), before);
    // What main itself already has is fine, also where the other branch has gone on.
    desk.run("q.tlane:big --branch exp/v2 --from main --store c:audio");
    desk.run("q.tlane:big --branch main --from exp/v2 --store c:audio");

    // Neither does it get there over a branch whose own runs all have a commit.
    desk.run("q.tlane:big --branch exp/v3 --from main --store c:audio");
    desk.write("q.tlane", &SQL.replace("n * 10", "n * 90"));
    desk.commit();
    desk.run("q.tlane:big --branch exp/v3 --from exp/v1 --store c:audio");
    let before = version(&desk, "main");
    let forward = desk.tl("branch main --fast-forward exp/v3 --store c:audio").failed();
    assert!(forward.contains("uncommitted"), "{forward}");
    assert_eq!(version(&desk, "main"), before);
}

#[test]
fn a_continuous_run_keeps_the_source_that_it_repeats() {
    let (desk, _server) = beside(BARE);
    let line = "run q.tlane:big --branch exp/v1 --store c:audio";
    desk.tl(line).ok();
    let (theirs, staged) = (repository(&desk, BARE), "--format=%(objectname)");
    let before = git(&theirs, &["for-each-ref", staged, "refs/tl/staged"]);
    // Nothing that the target needs changes, so no run keeps this version.
    desk.write("notes.txt", "more");
    let mut going = desk.command(&format!("{line} --continuous --debounce 20ms")).spawn().unwrap();
    let limit = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let kept = loop {
        let refs = git(&theirs, &["for-each-ref", staged, "refs/tl/staged"]);
        let new = refs.lines().find(|sha| !before.contains(sha)).map(str::to_owned);
        if let Some(sha) = new
            && !git(&theirs, &["for-each-ref", &format!("refs/tl/sources/{sha}")]).is_empty()
        {
            break sha;
        }
        assert!(std::time::Instant::now() < limit, "nothing keeps it");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    forget(&theirs);
    assert_eq!(git(&theirs, &["show", &format!("{kept}:notes.txt")]), "more");
    going.kill().unwrap();
    going.wait().unwrap();
}

#[test]
fn a_checkout_on_a_server_shows_no_files_and_stays_as_it_is() {
    let config = &kinds()[1];
    let (desk, _server) = beside(config);
    let theirs = repository(&desk, config);
    let private = "{\"id\": 7}\n";
    std::fs::write(theirs.join("private.jsonl"), private).unwrap();
    let state = |dir: &Path| {
        let index = std::fs::read(dir.join(".git/index")).unwrap();
        (git(dir, &["status", "--porcelain"]), git(dir, &["rev-parse", "HEAD"]), index)
    };
    desk.write(".gitignore", ".tensorlane/\nsecret.txt\nhidden.tlane\n");
    desk.commit();
    desk.write("secret.txt", "a password");
    desk.write("hidden.tlane", SQL);
    desk.write("new.tlane", "let rows: int = jsonl(\"private.jsonl\")\n");
    desk.tl("check --update-lock").ok();
    desk.write("q.tlane", &SQL.replace("n * 10", "n * 80"));
    desk.git(&["status"]);
    let (ours, before) = (state(desk.root()), state(&theirs));

    let on = "--branch exp/v1 --store c:audio";
    let ran = desk.run(&format!("q.tlane:big {on}"));
    let read = desk.tl(&format!("run new.tlane:rows {on}")).failed();
    assert!(read.contains("private.jsonl"), "{read}");
    let ignored = desk.tl(&format!("run hidden.tlane:big {on}")).failed();
    assert!(ignored.contains("Git ignores hidden.tlane"), "{ignored}");

    let sent = git(&theirs, &["ls-tree", "-r", "--name-only", ran["git_sha"].as_str().unwrap()]);
    assert!(sent.contains("new.tlane") && !sent.contains("secret") && !sent.contains("hidden"), "{sent}");
    assert_eq!(state(desk.root()), ours);
    assert_eq!(state(&theirs), before);
    assert_eq!(std::fs::read_to_string(theirs.join("private.jsonl")).unwrap(), private);
}
