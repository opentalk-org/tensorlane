//! `tl code`: the archived code of a version comes back without the checkout that it ran from.
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Said, finish, mode};
use crate::s3::S3;
use crate::server::{CONFIG, hosted};

pub type Files = BTreeMap<String, Vec<u8>>;

const OPS: &str = "def double(x: int) -> int:\n    return x * 3  # not committed\n";

/// Every file below a directory, hidden ones too.
pub fn files(root: &Path) -> Files {
    let (mut found, mut open) = (Files::new(), vec![root.to_owned()]);
    while let Some(dir) = open.pop() {
        for entry in std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap()) {
            let (path, kind) = (entry.path(), entry.file_type().unwrap());
            let name = path.strip_prefix(root).unwrap().to_str().unwrap().to_owned();
            match name.as_str() {
                ".git" | ".tensorlane" if root.ends_with("work") => {}
                _ if kind.is_dir() => open.push(path),
                _ => {
                    assert!(kind.is_file(), "{name}");
                    found.insert(name, std::fs::read(&path).unwrap());
                }
            }
        }
    }
    found
}

/// A project with files of every kind, some of them changed since the last Git commit.
fn project(desk: &Desk) -> Files {
    desk.write("q.tlane", "let raw = [{ id: 1, n: 2 }]\n");
    desk.write("ops.py", "def double(x: int) -> int:\n    return x * 2\n");
    desk.write("prompts/deep/a b.txt", "hello\n");
    desk.write("tool.sh", "#!/bin/sh\n");
    std::fs::write(desk.root().join("weights.bin"), [0, 159, 146, 150, 255]).unwrap();
    std::fs::set_permissions(desk.root().join("tool.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    desk.commit();
    desk.write("q.tlane", SQL);
    desk.write("ops.py", OPS);
    desk.write("new/untracked.md", "# new\n");
    files(desk.root())
}

/// Lose what the project was, so that only the archive still has it.
fn ruin(desk: &Desk) {
    desk.write("q.tlane", "let other = [{ id: 9 }]\n");
    for name in ["pipeline.tlane", "ops.py", "tool.sh", "prompts/deep/a b.txt", "new/untracked.md"] {
        std::fs::remove_file(desk.root().join(name)).unwrap();
    }
}

/// A directory that is no project and has no Git repository.
fn nowhere(desk: &Desk) -> PathBuf {
    let dir = desk.folder().join("nowhere");
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn from(desk: &Desk, dir: &Path, line: &str) -> Said {
    let mut command = desk.command(line);
    command.current_dir(dir);
    finish(command, "")
}

/// The only ref of a run's source in the store of this project.
fn source_ref(desk: &Desk, run: &str) -> PathBuf {
    let mut open = vec![desk.root().join(".tensorlane")];
    while let Some(dir) = open.pop() {
        for path in std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()) {
            if path.to_str().unwrap().contains(&format!("refs/git/{run}")) {
                return path;
            }
            if path.is_dir() {
                open.push(path);
            }
        }
    }
    panic!("no source of {run}")
}

#[test]
fn a_version_comes_back_after_its_checkout_changed() {
    let desk = Desk::new();
    let before = project(&desk);
    let ran = desk.run("q.tlane:big");
    ruin(&desk);
    let said = desk.tl("code main --out ../main").ok();
    assert!(said.starts_with(&format!("Extracted {} files (", before.len())), "{said}");
    assert!(said.ends_with(") to ../main\n"), "{said}");
    let main = desk.folder().join("main");
    assert_eq!(files(&main), before);
    assert_eq!([mode(&main.join("tool.sh")) & 0o111, mode(&main.join("ops.py")) & 0o133], [0o111, 0]);

    // The next version has other code, and the first stays what it was.
    desk.run("q.tlane:other");
    let (run, commit) = (ran["run_id"].as_str().unwrap(), ran["commit"].as_str().unwrap());
    for reference in [run, commit] {
        let out = desk.folder().join(format!("by-{}", reference.len()));
        std::fs::create_dir_all(&out).unwrap();
        let said = desk.tl(&format!("--json code {reference} --out {}", out.display())).json();
        assert_eq!([&said["reference"], &said["commit"], &said["run_id"]], [reference, commit, run]);
        assert_eq!(said["files"], json!(before.keys().collect::<Vec<_>>()));
        assert_eq!(files(&out), before, "{reference}");
        std::fs::remove_dir_all(out).unwrap();
    }
    assert_ne!(desk.tl("code main q.tlane").ok(), SQL);

    // A run that was never archived still has its code in the repository of the checkout.
    std::fs::remove_file(source_ref(&desk, run)).unwrap();
    desk.tl(&format!("code {commit} --out ../again")).ok();
    assert_eq!(files(&desk.folder().join("again")), before);
}

#[test]
fn files_are_listed_and_printed() {
    let desk = Desk::new();
    let before = project(&desk);
    desk.run("q.tlane:big");
    ruin(&desk);
    let names: Vec<_> = before.keys().cloned().collect();
    assert_eq!(desk.tl("code").ok().lines().collect::<Vec<_>>(), names);
    let listed = desk.tl("--json code main").json();
    assert_eq!(listed["files"], json!(names));
    assert_eq!(listed["git_sha"].as_str().unwrap().len(), 40);
    assert_eq!(desk.tl("code main q.tlane").ok(), SQL);
    let mut same = listed.clone();
    let fields = same.as_object_mut().unwrap();
    fields.remove("files");
    fields.extend([("path".to_owned(), json!("ops.py")), ("content".to_owned(), json!(OPS))]);
    assert_eq!(desk.tl("--json code main ops.py").json(), same);
    let raw = desk.command("code main weights.bin").output().unwrap();
    assert_eq!(raw.stdout, before["weights.bin"]);
    assert!(desk.tl("--json code main weights.bin").failed().contains("UTF-8"));
    assert!(desk.tl("code main none.py").failed().contains("has no file none.py"));
}

#[test]
fn nothing_outside_a_new_directory_is_touched() {
    let desk = Desk::new();
    project(&desk);
    desk.run("q.tlane:big");
    for path in
        ["../secret", "/etc/passwd", "a/../../b", ".git/config", ".GIT/config", ".Tensorlane/x", "@x/y.py"]
    {
        assert!(desk.tl(&format!("code main {path}")).failed().contains("expected"), "{path}");
    }
    let (full, target) = (desk.folder().join("full"), desk.folder().join("target"));
    std::fs::create_dir(&full).unwrap();
    std::fs::create_dir(&target).unwrap();
    std::fs::write(full.join(".kept"), "mine").unwrap();
    let refused = desk.tl("code main --out ../full").failed();
    assert!(refused.contains("full already exists and is not empty"), "{refused}");
    let refused = desk.tl(&format!("code main --out {}", full.display())).failed();
    assert!(refused.contains("full already exists and is not empty"), "{refused}");
    assert_eq!(files(&full), Files::from([(".kept".to_owned(), b"mine".to_vec())]));
    std::os::unix::fs::symlink(&target, desk.folder().join("link")).unwrap();
    std::os::unix::fs::symlink(desk.folder().join("gone"), desk.folder().join("dangling")).unwrap();
    for out in ["../link", "../link/", "../link/.", "../dangling", "../full/.kept"] {
        let refused = desk.tl(&format!("code main --out {out}")).failed();
        assert!(refused.contains("is not a directory"), "{out}: {refused}");
    }
    // Neither does a link on the way lead anywhere, however the path is written.
    let below = desk.folder().join("link/new/deep");
    for out in ["../link/new", "../link/../new", "../link/new/..", below.to_str().unwrap()] {
        let refused = desk.tl(&format!("code main --out {out}")).failed();
        assert!(refused.contains("a link is on the way"), "{out}: {refused}");
    }
    assert!(!desk.folder().join("new").exists());
    let refused = desk.tl("code main --out /").failed();
    assert!(refused.contains("the directory already exists and is not empty"), "{refused}");
    // Most systems have this link.
    if std::fs::symlink_metadata("/bin").unwrap().is_symlink() {
        for out in ["/bin/../lib", "/bin/x/../../lib", "/bin/..", "/bin"] {
            let refused = desk.tl(&format!("code main --out {out}")).failed();
            assert!(refused.contains("a link is on the way"), "{out}: {refused}");
        }
        assert!(desk.tl("code main --out /bin/sh/x").failed().contains("x is not a directory"));
    }
    let mut nameless = desk.command("code main --out");
    nameless.arg("");
    finish(nameless, "").failed();
    desk.tl("code main --out ../some/new/dir").ok();
    assert!(desk.folder().join("some/new/dir/q.tlane").exists());
    assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    assert!(!desk.folder().join("gone").exists());
}

#[test]
fn a_version_without_code_says_so() {
    let desk = Desk::new();
    desk.write("n.tlane", "external notes: { key id: str, n: int }\n");
    desk.tl("check --update-lock").ok();
    desk.feed("edit n.tlane:notes append", "{\"id\":\"a\",\"n\":4}\n").ok();
    let refused = desk.tl("code main --out ../none").failed();
    assert!(refused.contains("version main has no archived code"), "{refused}");
    assert!(!desk.folder().join("none").exists());
    let refused = desk.tl("code never").failed();
    assert!(refused.contains("no branch, tag or commit never"), "{refused}");
}

#[test]
fn a_bucket_has_all_code_of_a_pushed_branch() {
    let (desk, s3) = (Desk::new(), S3::start("key-a"));
    let config = desk.home().join(".config/tensorlane");
    std::fs::create_dir_all(&config).unwrap();
    let keys = config.join("company.keys");
    std::fs::write(&keys, "access_key_id = 'key-a'\nsecret_access_key = 'hidden-a'").unwrap();
    std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
    let profile = "[bucket.company]\nprovider = 'r2'\nbucket = 'data'\ncredentials = 'company.keys'\n";
    std::fs::write(config.join("config.toml"), format!("{profile}endpoint = '{}'\n", s3.endpoint)).unwrap();
    let before = project(&desk);
    let ran = desk.run("q.tlane:big --branch exp/a");
    desk.tl("--store bucket:company branch").ok();
    desk.tl("push exp/a --to bucket:company").ok();
    ruin(&desk);
    let dir = nowhere(&desk);
    from(&desk, &dir, "code exp/a --store bucket:company --out all").ok();
    assert_eq!(files(&dir.join("all")), before);
    let run = ran["run_id"].as_str().unwrap();
    from(&desk, &dir, &format!("code {run} --branch exp/a --store bucket:company --out run")).ok();
    assert_eq!(files(&dir.join("run")), before);

    // This checkout has the commit too, but what the bucket lost is not found here.
    s3.remove(&format!("refs/git/{run}"));
    desk.tl("code exp/a --branch exp/a").ok();
    let refused = desk.tl("code exp/a --store bucket:company").failed();
    assert!(refused.contains("version exp/a has no archived code"), "{refused}");
}

#[test]
fn a_server_sends_all_code_to_who_may_read_all_of_it() {
    let desk = Desk::new();
    project(&desk);
    desk.commit();
    let before = files(desk.root());
    let server = hosted(&desk, CONFIG, &[]);
    let ran = desk.run("q.tlane:big --store c:audio");
    let again = desk.run("q.tlane:big --store c:audio");
    let make = "--json auth --name c token create --role viewer --only-branch main --store c:audio";
    let made: Value = desk.tl(make).json();
    let login = format!("auth --name viewer login {}", server.said["url"].as_str().unwrap());
    desk.feed(&login, made["token"].as_str().unwrap()).ok();
    ruin(&desk);
    let dir = nowhere(&desk);
    from(&desk, &dir, "code main --store c:audio --out all").ok();
    assert_eq!(files(&dir.join("all")), before);
    // A run that found everything done has the code of the version that it found.
    let run = again["run_id"].as_str().unwrap();
    from(&desk, &dir, &format!("code {run} --store c:audio --out again")).ok();
    assert_eq!(files(&dir.join("again")), before);

    // A token for one branch does not reach the packs, and is told what it does not see.
    let said = from(&desk, &dir, "code main --store viewer:audio --out some");
    assert!(said.err.contains("only pipelines and operators"), "{}", said.err);
    said.ok();
    let some = files(&dir.join("some"));
    assert_eq!([&some["q.tlane"], &some["ops.py"]], [SQL.as_bytes(), OPS.as_bytes()]);
    assert!(!some.contains_key("weights.bin"));
    assert_eq!(from(&desk, &dir, "code main q.tlane --store viewer:audio").ok(), SQL);
    for run in [&ran, &again] {
        let line = format!("code {} q.tlane --store viewer:audio", run["run_id"].as_str().unwrap());
        assert_eq!(from(&desk, &dir, &line).ok(), SQL);
    }
    let refused = from(&desk, &dir, "code secret --store viewer:audio").failed();
    assert!(refused.contains("token"), "{refused}");

    // Who may read everything still does not reach packs whose refs are in a database of the server.
    let fence = b"\xa3\x63gen\x01\x64body\x48postgres\x6aupdated_ms\x01";
    std::fs::write(desk.folder().join("state/stores/audio/refs/_migrated_to"), fence).unwrap();
    let said = from(&desk, &dir, "code main q.tlane --store c:audio");
    assert!(said.err.contains("PostgreSQL"), "{}", said.err);
    assert_eq!(said.ok(), SQL);
}

#[test]
fn tags_and_failed_runs_have_code() {
    let desk = Desk::new();
    let before = project(&desk);
    desk.run("q.tlane:big");
    desk.tl("tag v1").ok();
    std::fs::remove_file(desk.root().join("pipeline.tlane")).unwrap();
    let broken = "let raw = [{ id: \"x\" }]\nlet bad = sql`SELECT CAST(id AS INT) AS n FROM ${raw}`\n";
    desk.write("q.tlane", broken);
    let failed: Value = serde_json::from_str(&desk.tl("--json run q.tlane:bad").failed()).unwrap();
    desk.tl("code v1 --out ../tagged").ok();
    assert_eq!(files(&desk.folder().join("tagged")), before);
    let run = failed["run_id"].as_str().unwrap();
    assert_eq!(desk.tl(&format!("code {run} q.tlane")).ok(), broken);
}

#[test]
fn a_fetched_version_keeps_its_code_without_the_store_it_came_from() {
    let desk = Desk::new();
    project(&desk);
    desk.commit();
    let before = files(desk.root());
    let server = hosted(&desk, CONFIG, &[]);
    desk.run("q.tlane:big --store c:audio");
    let other = desk.beside("other");
    other.tl("fetch c:audio").ok();
    assert_eq!(server.stop(), Some(0));
    std::fs::rename(desk.folder().join("state"), desk.folder().join("lost")).unwrap();
    other.tl("code remote:c-audio/main --out ../fetched").ok();
    assert_eq!(files(&desk.folder().join("fetched")), before);
}

#[test]
fn a_damaged_pack_is_no_code() {
    let desk = Desk::new();
    project(&desk);
    desk.run("q.tlane:big");
    let packs = std::fs::read_dir(desk.root().join(".tensorlane/git/packs")).unwrap();
    let mut packs = packs.map(|entry| entry.unwrap().path());
    let pack = packs.find(|path| path.extension().is_some_and(|kind| kind == "pack")).unwrap();
    let mut bytes = std::fs::read(&pack).unwrap();
    bytes[20] ^= 1;
    std::fs::set_permissions(&pack, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(&pack, bytes).unwrap();
    let refused = desk.tl("code main").failed();
    assert!(refused.contains("is damaged"), "{refused}");
}

#[test]
fn a_reader_may_leave_before_the_end_of_a_file() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.write("large.txt", &"line\n".repeat(1 << 20));
    desk.run("q.tlane:big");
    let mut child = desk.command("code main large.txt").spawn().unwrap();
    drop(child.stdout.take());
    let done = child.wait_with_output().unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
}
