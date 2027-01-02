//! Making projects: a new folder, which needs no store, and projects of a server while it runs.
use std::os::unix::fs::PermissionsExt;

use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Service, finish};
use crate::s3::S3;
use crate::server::hosted;

/// A server without any project, whose code may run there.
const EMPTY: &str = "root = \"./state\"\nlisten = \"127.0.0.1:0\"\n";

#[test]
fn a_fresh_project_is_checked_and_formatted() {
    let desk = Desk::new();
    assert!(desk.root().join("tl.toml").is_file() && desk.root().join("pipeline.tlane").is_file());
    desk.write("q.tlane", SQL);
    desk.tl("fmt").ok();
    assert_eq!(desk.tl("--json check").json()["ok"], true);
    desk.write("b.tlane", "let   raw=[1,2]\n");
    assert_eq!(desk.tl("fmt --check").code, 1);
    assert_eq!(desk.tl("--json fmt").json()["changed"][0], "b.tlane");
    assert_eq!(desk.tl("fmt --check").code, 0);
    desk.write("b.tlane", "let x = nothing.value\n");
    assert_eq!(desk.tl("check").code, 1);
    assert!(!desk.root().join(".tensorlane").exists(), "no tool may create a store");
}

/// Push the code of the desk to a project of the server, and run it there.
fn pushed(desk: &Desk, project: &str) -> Value {
    let to = desk.folder().join("state/repositories").join(project);
    desk.git(&["push", "-q", to.to_str().unwrap(), "HEAD:refs/heads/main"]);
    desk.run(&format!("q.tlane:big --store c:{project}"))
}

fn rows(desk: &Desk, project: &str) -> Value {
    desk.sql("SELECT m FROM \"q.tlane:big\"", &["--store", &format!("c:{project}")])
}

/// Names and states of the projects that the login `c` opens.
fn listed(desk: &Desk) -> Vec<(String, String)> {
    let listed = desk.tl("--json project ls c").json();
    let text = |value: &Value| value.as_str().unwrap().to_owned();
    listed.as_array().unwrap().iter().map(|one| (text(&one["name"]), text(&one["state"]))).collect()
}

fn open(names: &[&str]) -> Vec<(String, String)> {
    names.iter().map(|name| ((*name).into(), "open".into())).collect()
}

#[test]
fn a_server_without_projects_makes_them_while_it_runs_and_finds_them_again() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let server = hosted(&desk, EMPTY, &[]);
    assert_eq!(listed(&desk), []);
    let made = desk.tl("--json project create c:audio").json();
    assert!(made["name"] == "audio" && made["bucket"].is_null() && made["store"].is_string(), "{made}");
    assert_eq!(listed(&desk), open(&["audio"]));
    assert!(desk.tl("project ls c").ok().starts_with("audio  open"));
    assert_eq!(pushed(&desk, "audio")["leases"], 2);
    for (name, why) in [("audio", "already"), ("../x", "cannot name"), ("control", "cannot name")] {
        let refused = desk.tl(&format!("project create c:{name}")).failed();
        assert!(refused.contains(why), "{refused}");
    }
    assert!(desk.tl("project create c:x --bucket raw").failed().contains("[bucket.raw]"));
    assert_eq!(server.stop(), Some(0));

    // What is no project of this server stays unseen, and a broken one says so.
    let stores = desk.folder().join("state/stores");
    for (name, header) in [(".hidden", Some("x")), ("empty", None), ("broken", Some("x"))] {
        std::fs::create_dir(stores.join(name)).unwrap();
        if let Some(header) = header {
            std::fs::write(stores.join(name).join("store.toml"), header).unwrap();
        }
    }
    let _server = hosted(&desk, EMPTY, &[]);
    assert_eq!(rows(&desk, "audio"), json!([{"m": 50}]), "the first request opens it");
    assert_eq!(listed(&desk), [("audio".into(), "open".into()), ("broken".into(), "failed".into())]);
    assert_eq!(desk.run("q.tlane:big --store c:audio")["leases"], 0);
}

#[test]
fn a_directory_is_all_that_a_server_needs() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let start = || -> Service {
        let mut command = desk.command("--json server --listen 127.0.0.1:0 --root");
        command.arg(desk.folder().join("state"));
        let server = desk.serve(command);
        let url = server.said["url"].as_str().unwrap();
        let mut login = desk.command(&format!("auth --name c login {url} --token-file"));
        login.arg(desk.folder().join("state/bootstrap.token"));
        finish(login, "").ok();
        server
    };
    let server = start();
    desk.tl("project create c:audio").ok();
    assert_eq!(pushed(&desk, "audio")["status"], "succeeded");
    // The login is for the server, also once that has a project.
    drop(server);
    let _server = start();
    desk.tl("project create c:video").ok();
    assert_eq!(listed(&desk), open(&["audio", "video"]));
    assert_eq!(rows(&desk, "audio"), json!([{"m": 50}]));
    assert!(!desk.root().join("server.toml").exists());
}

#[test]
fn a_token_of_one_project_makes_no_others() {
    let desk = Desk::new();
    let server = hosted(&desk, EMPTY, &[]);
    desk.tl("project create c:audio").ok();
    desk.tl("project create c:video").ok();
    let url = server.said["url"].as_str().unwrap();
    for (name, preset) in [("owner", "admin"), ("viewer", "viewer")] {
        let line = format!("--json auth --name c token create {name} --preset {preset} --store c:audio");
        let made = desk.tl(&line).json();
        desk.feed(&format!("auth --name {name} login {url}"), made["token"].as_str().unwrap()).ok();
        let refused = desk.tl(&format!("project create {name}:more")).failed();
        assert!(refused.contains("for one project"), "{refused}");
        let seen = desk.tl(&format!("project ls {name}")).ok();
        assert!(seen.contains("audio") && !seen.contains("video"), "{seen}");
    }
    assert!(!desk.folder().join("state/stores/more").exists());
}

#[test]
fn projects_are_in_the_buckets_that_the_server_has_for_them() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let s3 = S3::start("key-a");
    let keys = desk.folder().join("a.keys");
    std::fs::write(&keys, "access_key_id = 'key-a'\nsecret_access_key = 'hidden'").unwrap();
    std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
    let bucket = |name: &str, more: &str| {
        format!(
            "[bucket.{name}]\nprovider = 'r2'\nname = 'data'\nendpoint = '{}'\nprefix = '{name}'\n\
             credentials = 'a.keys'\n{more}\n",
            s3.endpoint
        )
    };
    let marked = "projects = true";
    let buckets = bucket("alpha", marked) + &bucket("beta", marked) + &bucket("raw", "");
    let config = format!("{EMPTY}default_bucket = 'beta'\n{buckets}[control]\nbucket = 'beta'\n");
    let server = hosted(&desk, &config, &[]);
    let made = desk.tl("--json project create c:audio --bucket alpha").json();
    assert_eq!(made["bucket"], "alpha");
    assert_eq!(desk.tl("--json project create c:video").json()["bucket"], "beta");
    assert_eq!(pushed(&desk, "audio")["status"], "succeeded");
    let refused = desk.tl("project create c:x --bucket raw").failed();
    assert!(refused.contains("holds no projects"), "{refused}");
    let keys = s3.keys();
    assert!(
        ["alpha/audio/store.toml", "beta/video/store.toml"].iter().all(|key| keys.iter().any(|at| at == key))
    );
    assert!(!keys.iter().any(|key| key.starts_with("raw/")), "{keys:?}");
    let refused = desk.tl("project create c:audio --bucket beta").failed();
    assert!(refused.contains("already"), "{refused}");
    assert_eq!(server.stop(), Some(0));

    // Another machine with the same buckets finds them, and never picks one of two with the same name.
    std::fs::rename(desk.folder().join("state/stores"), desk.folder().join("gone")).unwrap();
    for (index, bucket) in ["alpha", "beta"].iter().enumerate() {
        let id = format!("00000000-0000-7000-8000-00000000000{index}");
        let header = format!("store_id = \"{id}\"\nversion = 2\nblock_rows = 65536\n");
        s3.put(&format!("{bucket}/twice/store.toml"), header.as_bytes());
    }
    s3.put("raw/other/store.toml", b"x");
    let server = hosted(&desk, &config, &[]);
    assert_eq!(rows(&desk, "audio"), json!([{"m": 50}]));
    let mut expected = open(&["audio", "video"]);
    expected.push(("twice".into(), "failed".into()));
    assert_eq!(listed(&desk), expected);
    for line in ["project create c:twice", "run q.tlane:big --store c:twice"] {
        let refused = desk.tl(line).failed();
        assert!(refused.contains("bucket.alpha"), "{refused}");
    }
    assert_eq!(server.stop(), Some(0));
    // An entry decides.
    let chosen = format!("{config}[project.audio]\nbucket = 'alpha'\n");
    let _server = hosted(&desk, &chosen, &[]);
    assert_eq!(rows(&desk, "audio"), json!([{"m": 50}]));
}

#[test]
fn a_new_project_takes_workers_at_once() {
    let desk = Desk::new();
    let server = hosted(&desk, &format!("{EMPTY}[worker.preview]\n"), &[]);
    desk.tl("project create c:audio").ok();
    let workers = desk.sql("SELECT count(*) AS n FROM workers", &["--store", "c:audio"]);
    assert_eq!(workers, json!([{"n": 1}]), "the server is in the cluster of the project");
    assert_eq!(server.stop(), Some(0), "it leaves the cluster");
}
