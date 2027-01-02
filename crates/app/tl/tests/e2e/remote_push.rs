//! Branches of a server that go to a store which only the person who asks can open.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Said, Service, finish};
use crate::s3::S3;
use crate::server::{CONFIG, hosted};

mod tables;

const BIG: &str = "SELECT id, m FROM \"q.tlane:big\"";
const RAW: &str = "SELECT id, n FROM \"q.tlane:raw\" ORDER BY id";
const SLICE: &str = "SELECT * FROM \"q.tlane:raw\" WHERE n > 3";

/// A server with a branch, and a bucket with keys that the settings of a person have.
struct Parties {
    desk: Desk,
    bucket: S3,
    server: Service,
    /// What the run on the server said.
    run: Value,
}

impl Parties {
    fn new() -> Self {
        let desk = Desk::new();
        desk.write("q.tlane", SQL);
        desk.commit();
        // It starts before there is any profile, and never learns of one.
        let server = hosted(&desk, &format!("{CONFIG}[project.other]\nsource = \"work\"\n"), &[]);
        let run = desk.run("q.tlane:big --store c:audio --branch exp/v1");
        let parties = Self { desk, bucket: S3::start("key-a"), server, run };
        parties.profile("company", &parties.bucket.endpoint);
        parties
    }

    /// Add a `[bucket.<name>]` to the settings of the person.
    fn profile(&self, name: &str, endpoint: &str) {
        let config = self.desk.home().join(".config/tensorlane");
        std::fs::create_dir_all(&config).unwrap();
        let keys = config.join("a.keys");
        std::fs::write(&keys, "access_key_id = 'key-a'\nsecret_access_key = 'hidden-a'").unwrap();
        std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
        let settings = config.join("config.toml");
        let known = std::fs::read_to_string(&settings).unwrap_or_default();
        let added = format!(
            "[bucket.{name}]\nprovider = 'r2'\nbucket = 'data'\nendpoint = '{endpoint}'\ncredentials = 'a.keys'\n"
        );
        std::fs::write(settings, known + &added).unwrap();
    }

    fn tl(&self, line: &str, more: &[&str]) -> Said {
        let mut command = self.desk.command(line);
        command.args(more);
        finish(command, "")
    }

    /// The first use of a store makes it.
    fn start(&self, store: &str) {
        self.tl(&format!("--store {store} branch"), &[]).ok();
    }

    fn rows(&self, store: &str, query: &str) -> Value {
        self.tl(&format!("--json --store {store} --branch exp/v1 sql"), &[query]).json()
    }

    /// Nothing of the transfer went through a store of the checkout, and the server kept what it had.
    fn done(self) {
        assert!(!self.desk.root().join(".tensorlane").exists(), "no copy stays here");
        assert_eq!(self.bucket.strangers(), 0);
        assert_eq!(self.server.stop(), Some(0));
    }
}

/// Set the protection of a branch in the bytes of its ref.
fn protected(mut head: Vec<u8>) -> Vec<u8> {
    let (name, no, yes) = (b"protected", 0xf4, 0xf5);
    let at = head.windows(name.len()).position(|part| part == name).unwrap() + name.len();
    assert_eq!(std::mem::replace(&mut head[at], yes), no);
    head
}

#[test]
fn a_branch_of_a_server_goes_to_a_bucket_that_the_server_cannot_open() {
    for line in [
        "--json push c:audio/exp/v1 --to bucket:company",
        "--json push exp/v1 --store c:audio --to bucket://company",
        "--json push --store c:audio --branch exp/v1 --to bucket:company",
    ] {
        let parties = Parties::new();
        parties.start("bucket:company");
        let pushed = parties.tl(line, &[]).json();
        let copied = pushed["objects_copied"].as_u64().unwrap();
        let commit = &parties.run["commit"];
        assert_eq!(pushed, json!({ "branch": "exp/v1", "commit": commit, "objects_copied": copied }));
        assert!(copied > 0);
        let keys = parties.bucket.keys();
        for kind in ["packs/", "commits/", "git/packs/", "refs/git/", "refs/heads/exp/v1"] {
            assert!(keys.iter().any(|key| key.starts_with(kind)), "{line}: {kind} {keys:?}");
        }
        assert!(!keys.iter().any(|key| key.starts_with("refs/control/")), "{keys:?}");
        assert_eq!(parties.rows("bucket:company", BIG), json!([{ "id": 2, "m": 50 }]));
        assert_eq!(parties.tl(line, &[]).json()["objects_copied"], 0, "it is there already");
        parties.done();
    }
}

#[test]
fn only_selected_rows_of_a_server_reach_a_bucket() {
    let parties = Parties::new();
    parties.start("bucket:company");
    for line in ["push c:audio/exp/v1 --to bucket:company", "push exp/v1 --store c:audio --to bucket:company"]
    {
        parties.tl(&format!("{line} --slice"), &[SLICE]).ok();
        assert_eq!(parties.rows("bucket:company", RAW), json!([{ "id": 2, "n": 5 }]));
        parties.tl("--store bucket:company --branch exp/v1 sql", &[BIG]).failed();
    }
    let before = parties.bucket.keys();
    for wrong in ["SELECT 1", "SELECT id FROM \"other\".\"q.tlane:raw\""] {
        let refused = parties.tl("push c:audio/exp/v1 --to bucket:company --slice", &[wrong]).failed();
        assert!(refused.contains("a slice has to read a table of the branch"), "{refused}");
    }
    assert_eq!(parties.bucket.keys(), before);
    parties.done();
}

#[test]
fn a_branch_of_a_server_goes_to_a_directory_and_to_the_address_of_a_bucket() {
    let parties = Parties::new();
    let other = parties.desk.beside("other");
    other.tl("branch").ok();
    // Both the project and its store directory name the store.
    for dir in [other.root.clone(), other.root.join(".tensorlane")] {
        let to = format!("push c:audio/exp/v1 --to file://{}", dir.display());
        parties.tl(&to, &[]).ok();
    }
    let store = other.root.join(".tensorlane");
    assert_eq!(parties.rows(store.to_str().unwrap(), BIG), json!([{ "id": 2, "m": 50 }]));

    let with_keys = |line: &str| {
        let mut command = parties.desk.command(line);
        command.env("TL_R2_ENDPOINT", &parties.bucket.endpoint);
        command.env("TL_R2_ACCESS_KEY_ID", "key-a").env("TL_R2_SECRET_ACCESS_KEY", "hidden-a");
        finish(command, "")
    };
    let missing = with_keys("push c:audio/exp/v1 --to r2://data").failed();
    assert!(missing.contains("there is no store at"), "{missing}");
    assert_eq!(parties.bucket.keys(), [""; 0]);
    parties.start("bucket:company");
    with_keys("push c:audio/exp/v1 --to r2://data").ok();
    assert_eq!(parties.rows("bucket:company", BIG), json!([{ "id": 2, "m": 50 }]));
    parties.done();
}

#[test]
fn a_push_from_a_server_makes_no_store() {
    let parties = Parties::new();
    let empty = parties.desk.folder().join("empty");
    std::fs::create_dir(&empty).unwrap();
    let nowhere = parties.desk.folder().join("nowhere");
    let refused = |to: &str| {
        for source in ["c:audio/exp/v1", "exp/v1 --store c:audio"] {
            let said = parties.tl(&format!("push {source} --to {to}"), &[]).failed();
            assert!(said.contains("there is no store at"), "{to}: {said}");
        }
    };
    refused(&format!("file://{}", empty.display()));
    refused(&format!("file://{}", nowhere.display()));
    refused("bucket:company");
    assert_eq!(std::fs::read_dir(&empty).unwrap().count(), 0);
    assert!(!nowhere.exists());
    assert_eq!(parties.bucket.keys(), [""; 0]);

    // Also where this machine remembers a store that is gone.
    parties.start("bucket:company");
    parties.bucket.wipe();
    refused("bucket:company");
    assert_eq!(parties.bucket.keys(), [""; 0]);
    parties.done();
}

#[test]
fn a_slice_of_a_server_never_replaces_its_own_table() {
    let parties = Parties::new();
    parties.start("bucket:company");
    // The bucket is the store of the server under another name.
    let behind = parties.desk.folder().join("state/stores/audio");
    parties.bucket.put("store.toml", &std::fs::read(behind.join("store.toml")).unwrap());
    let before = parties.bucket.keys();
    for to in ["bucket:company".to_owned(), format!("file://{}", behind.display())] {
        let refused = parties.tl(&format!("push c:audio/exp/v1 --to {to} --slice"), &[SLICE]).failed();
        assert!(refused.contains("within the same store"), "{to}: {refused}");
    }
    assert_eq!(parties.bucket.keys(), before);
    assert_eq!(parties.rows("c:audio", RAW), json!([{ "id": 1, "n": 2 }, { "id": 2, "n": 5 }]));
    parties.done();
}

#[test]
fn a_protected_branch_takes_no_selected_rows_of_a_server() {
    let parties = Parties::new();
    parties.start("bucket:company");
    parties.tl("push c:audio/exp/v1 --to bucket:company", &[]).ok();
    let (bucket, head) = (&parties.bucket, "refs/heads/exp/v1");
    bucket.put(head, &protected(bucket.get(head)));
    let (keys, content) = (bucket.keys(), bucket.get(head));
    let refused = parties.tl("push c:audio/exp/v1 --to bucket:company --slice", &[SLICE]).failed();
    assert!(refused.contains("is protected and takes no selected rows"), "{refused}");
    assert_eq!((bucket.keys(), bucket.get(head)), (keys, content));
    parties.done();
}

#[test]
fn a_branch_that_diverged_stays_as_it_is() {
    let parties = Parties::new();
    parties.start("bucket:company");
    parties.tl("push c:audio/exp/v1 --to bucket:company --slice", &[SLICE]).ok();
    let head = parties.bucket.get("refs/heads/exp/v1");
    let refused = parties.tl("push c:audio/exp/v1 --to bucket:company", &[]).failed();
    assert!(refused.contains("diverged"), "{refused}");
    assert_eq!(parties.bucket.get("refs/heads/exp/v1"), head);
    parties.done();
}

#[test]
fn what_stays_on_servers_is_still_up_to_them() {
    let parties = Parties::new();
    parties.desk.run("q.tlane:big --store c:audio");
    let ahead = parties.desk.run("q.tlane:big --store c:audio --branch next --from main");
    for source in ["c:audio/next", "next --store c:audio"] {
        let moved = parties.tl(&format!("--json push {source} --to c:audio --branch main"), &[]).json();
        let commit = &ahead["commit"];
        assert_eq!(moved, json!({ "branch": "main", "commit": commit, "objects_copied": 0 }));
        let refused = format!("push {source} --to c:audio --branch main --slice");
        assert!(parties.tl(&refused, &[SLICE]).failed().contains("within the same store"));
        let refused = parties.tl(&format!("push {source} --to c:other"), &[]).failed();
        assert!(refused.contains("a hosted project has no login for other stores"), "{refused}");
    }
    let gone = parties.tl("push c:audio/nothing --to bucket:company", &[]).failed();
    assert!(gone.contains("there is no store at"), "{gone}");
    parties.start("bucket:company");
    let gone = parties.tl("push c:audio/nothing --to bucket:company", &[]).failed();
    assert!(gone.contains("no branch nothing"), "{gone}");
    assert!(!Path::new(&parties.desk.root().join(".tensorlane")).exists());
    parties.done();
}

#[test]
fn a_push_from_a_server_uses_the_login_that_it_names() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let made = parties.tl("--json auth --name c token create --preset viewer --store c:audio", &[]).json();
    let url = parties.server.said["url"].as_str().unwrap();
    let secret = made["token"].as_str().unwrap();
    parties.desk.feed(&format!("auth --name viewer login {url}"), secret).ok();
    let before = parties.bucket.keys();
    for source in ["viewer:audio/exp/v1", "exp/v1 --store viewer:audio"] {
        let to = format!("--json push {source} --to bucket:company");
        // Nothing falls back to the other login, which may do this.
        for refused in [parties.tl(&to, &[]), parties.tl(&format!("{to} --slice"), &[SLICE])] {
            let refused = refused.failed();
            assert!(refused.contains("\"code\":\"PermissionDenied\""), "{refused}");
        }
    }
    let other = parties.tl("push viewer:other/exp/v1 --to bucket:company", &[]).failed();
    assert!(other.contains("the login viewer is for the project audio, not other"), "{other}");
    assert_eq!(parties.bucket.keys(), before);

    // The viewer was made for the project, and still is no better than the login with this name.
    for source in ["c:audio/exp/v1", "exp/v1 --store c:audio"] {
        parties.tl(&format!("push {source} --to bucket:company"), &[]).ok();
    }
    for source in ["c:audio/exp/v1", "exp/v1 --store c:audio"] {
        parties.tl(&format!("push {source} --to bucket:company --slice"), &[SLICE]).ok();
    }

    // Without a name in the address, the login of the environment comes before the saved ones.
    let address = format!("fetch {url}/audio exp/v1 --store bucket:company");
    let fetch = |token: &str| {
        let mut command = parties.desk.command(&address);
        command.env("TL_SERVER", url).env("TL_AUTH_TOKEN", token);
        finish(command, "")
    };
    let admin = std::fs::read_to_string(parties.desk.folder().join("state/bootstrap.token")).unwrap();
    fetch(admin.trim()).ok();
    fetch("wrong").failed();
    parties.done();
}

#[test]
fn a_push_from_a_server_names_one_source() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let before = parties.bucket.keys();
    for store in ["c:other", "bucket:company"] {
        let line = format!("push c:audio/exp/v1 --store {store} --to bucket:company");
        let refused = parties.tl(&line, &[]).failed();
        assert!(refused.contains("cannot name two source stores"), "{refused}");
    }
    assert_eq!(parties.bucket.keys(), before);
    parties.tl("push c:audio/exp/v1 --store c:audio --to bucket:company", &[]).ok();
    parties.done();
}

#[test]
fn inputs_of_pipelines_have_no_say_in_a_push_from_a_server() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let with_inputs = |line: &str| {
        let mut command = parties.desk.command(line);
        command.env("TL_INPUT_ORIGINS", "r2://data").env("TL_R2_ENDPOINT", &parties.bucket.endpoint);
        command.env("TL_R2_ACCESS_KEY_ID", "key-a").env("TL_R2_SECRET_ACCESS_KEY", "hidden-a");
        finish(command, "")
    };
    with_inputs("--store bucket:company branch").failed();
    with_inputs("push c:audio/exp/v1 --to bucket:company").ok();
    parties.done();
}

#[test]
fn a_bucket_that_names_another_one_is_not_the_store() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let header = String::from_utf8(parties.bucket.header()).unwrap();
    parties.bucket.put("store.toml", format!("bucket = 's3://elsewhere/a'\n{header}").as_bytes());
    let before = parties.bucket.keys();
    let refused = parties.tl("push c:audio/exp/v1 --to bucket:company", &[]).failed();
    assert!(refused.contains("the data of"), "{refused}");
    assert_eq!(parties.bucket.keys(), before);
    parties.done();
}

#[test]
fn a_push_from_a_server_takes_the_default_branch_and_no_other_name() {
    let parties = Parties::new();
    parties.start("bucket:company");
    let run = parties.desk.run("q.tlane:big --store c:audio");
    let pushed = parties.tl("--json push --store c:audio --to bucket:company", &[]).json();
    assert_eq!((&pushed["branch"], &pushed["commit"]), (&json!("main"), &run["commit"]));
    let before = parties.bucket.keys();
    for source in ["c:audio/exp/v1", "exp/v1 --store c:audio"] {
        parties.tl(&format!("push {source} --to bucket:company --branch other"), &[]).failed();
    }
    assert_eq!(parties.bucket.keys(), before);
    parties.done();
}

#[test]
fn a_protected_branch_takes_no_uncommitted_code_of_a_server() {
    let parties = Parties::new();
    parties.start("bucket:company");
    parties.tl("push c:audio/exp/v1 --to bucket:company", &[]).ok();
    let (bucket, head) = (&parties.bucket, "refs/heads/exp/v1");
    bucket.put(head, &protected(bucket.get(head)));
    let before = (bucket.keys(), bucket.get(head));
    parties.desk.write("q.tlane", &SQL.replace("raw", "raw2"));
    // A server runs commits only, but its store takes the run of another one on a branch that is not protected.
    let scratch = parties.desk.folder().join("scratch");
    let behind = parties.desk.folder().join("state/stores/audio");
    let on = format!("--store {}", scratch.display());
    parties.tl(&format!("pull c:audio exp/v1 {on}"), &[]).ok();
    parties.desk.run(&format!("q.tlane:big {on} --branch exp/v1"));
    parties.tl(&format!("push exp/v1 {on} --to file://{}", behind.display()), &[]).ok();
    let refused = parties.tl("push c:audio/exp/v1 --to bucket:company", &[]).failed();
    assert!(refused.contains("uncommitted changes"), "{refused}");
    assert_eq!((bucket.keys(), bucket.get(head)), before);
    parties.done();
}
