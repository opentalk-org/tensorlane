//! What a server does with projects in its storage that are broken, linked, copied, or made by another server.
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::path::Path;

use serde_json::Value;

use crate::desk::{Desk, SQL, Service, finish};
use crate::s3::S3;
use crate::server::hosted;

const EMPTY: &str = "root = \"./state\"\nlisten = \"127.0.0.1:0\"\n";

fn listed(desk: &Desk, login: &str) -> Vec<Value> {
    desk.tl(&format!("--json project ls {login}")).json().as_array().unwrap().clone()
}

fn states(listed: &[Value]) -> Vec<(&str, &str)> {
    listed.iter().map(|one| (one["name"].as_str().unwrap(), one["state"].as_str().unwrap())).collect()
}

/// Two buckets for projects in one account, as a server configuration names them.
fn buckets(desk: &Desk, s3: &S3) -> String {
    let keys = desk.folder().join("a.keys");
    std::fs::write(&keys, "access_key_id = 'key-a'\nsecret_access_key = 'hidden'").unwrap();
    std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
    let bucket = |name: &str| {
        format!(
            "[bucket.{name}]\nprovider = 'r2'\nname = 'data'\nendpoint = '{}'\nprefix = '{name}'\n\
             credentials = 'a.keys'\nprojects = true\n",
            s3.endpoint
        )
    };
    bucket("alpha") + &bucket("beta")
}

/// Another server of this desk, with a login of its name.
fn replica(desk: &Desk, name: &str, buckets: &str) -> Service {
    let config = desk.folder().join(format!("{name}.toml"));
    let text = format!(
        "root = './{name}'\nlisten = '127.0.0.1:0'\ndefault_bucket = 'alpha'\n{buckets}[control]\nbucket = 'alpha'\n"
    );
    std::fs::write(&config, text).unwrap();
    let mut command = desk.command("--json server --config");
    command.arg(config);
    let server = desk.serve(command);
    let url = server.said["url"].as_str().unwrap();
    let mut login = desk.command(&format!("auth --name {name} login {url} --token-file"));
    login.arg(desk.folder().join(name).join("bootstrap.token"));
    finish(login, "").ok();
    server
}

/// Everything in a directory, with what the files hold.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let entries = std::fs::read_dir(dir).unwrap().map(Result::unwrap);
    let mut all: Vec<_> = entries
        .map(|entry| (entry.file_name().into_string().unwrap(), std::fs::read(entry.path()).unwrap()))
        .collect();
    all.sort();
    all
}

#[test]
fn links_in_the_storage_lead_nowhere() {
    let desk = Desk::new();
    let (state, away) = (desk.folder().join("state"), desk.folder().join("away"));
    std::fs::DirBuilder::new().mode(0o700).create(&state).unwrap();
    for dir in [&away, &state.join("stores"), &state.join("repositories"), &state.join("stores/header")] {
        std::fs::create_dir(dir).unwrap();
    }
    let header = "store_id = \"00000000-0000-7000-8000-000000000001\"\nversion = 2\nblock_rows = 65536\n";
    std::fs::write(away.join("store.toml"), header).unwrap();
    symlink(&away, state.join("stores/linked")).unwrap();
    symlink(away.join("store.toml"), state.join("stores/header/store.toml")).unwrap();
    symlink(&away, state.join("repositories/code")).unwrap();
    symlink(desk.folder().join("none"), state.join("repositories/dangling")).unwrap();
    std::fs::write(state.join("stores/note"), "a stray file").unwrap();
    let before = contents(&away);

    let _server = hosted(&desk, EMPTY, &[]);
    assert_eq!(states(&listed(&desk, "c")), [("header", "failed"), ("linked", "failed")]);
    for name in ["linked", "header", "code", "dangling"] {
        let refused = desk.tl(&format!("project create c:{name}")).failed();
        assert!(refused.contains("symbolic link"), "{name}: {refused}");
    }
    let config = desk.folder().join("server.toml");
    for name in ["linked", "header", "code"] {
        std::fs::write(&config, format!("{EMPTY}[project.{name}]\n")).unwrap();
        let mut command = desk.command("server --config");
        command.arg(&config);
        let refused = finish(command, "").failed();
        assert!(refused.contains("symbolic link"), "an entry changes nothing: {name}: {refused}");
    }
    assert_eq!(contents(&away), before);
    assert!(!desk.folder().join("none").exists() && !state.join("stores/code").exists());
}

#[test]
fn two_names_never_open_the_same_store() {
    let desk = Desk::new();
    for config in [EMPTY.to_owned(), format!("{EMPTY}[worker.preview]\n")] {
        let server = hosted(&desk, &config, &[]);
        desk.tl("project create c:a").ok();
        assert_eq!(server.stop(), Some(0));
        let stores = desk.folder().join("state/stores");
        for copy in ["b", "c", "d"] {
            std::fs::create_dir(stores.join(copy)).unwrap();
            std::fs::copy(stores.join("a/store.toml"), stores.join(copy).join("store.toml")).unwrap();
        }
        let server = hosted(&desk, &config, &[]);
        // A list opens several at once.
        let listed = listed(&desk, "c");
        let open = listed.iter().filter(|one| one["state"] == "open").count();
        assert_eq!((listed.len(), open), (4, 1), "{listed:?}");
        for failed in listed.iter().filter(|one| one["state"] != "open") {
            assert!(failed["overview"]["error"].as_str().unwrap().contains("another project"), "{failed}");
        }
        assert_eq!(server.stop(), Some(0));
        std::fs::remove_dir_all(desk.folder().join("state")).unwrap();
    }
}

#[test]
fn a_project_that_did_not_open_opens_once_its_key_is_back() {
    let desk = Desk::new();
    for config in [EMPTY.to_owned(), format!("{EMPTY}[worker.preview]\n")] {
        let server = hosted(&desk, &config, &[]);
        let made = desk.tl("--json project create c:audio").json();
        assert_eq!(server.stop(), Some(0));
        let keys = desk.home().join(".config/tensorlane/keys");
        let key = keys.join(format!("{}.kek", made["store"].as_str().unwrap()));
        let kept = std::fs::read(&key).unwrap();
        std::fs::write(&key, "damaged").unwrap();
        let server = hosted(&desk, &config, &[]);
        for _ in 0..2 {
            let listed = listed(&desk, "c");
            let said = listed[0]["overview"]["error"].as_str().unwrap();
            assert!(said.contains("32 random bytes"), "it holds nothing that is in its own way: {said}");
        }
        std::fs::write(&key, kept).unwrap();
        assert_eq!(states(&listed(&desk, "c")), [("audio", "open")]);
        assert_eq!(server.stop(), Some(0));
        std::fs::remove_dir_all(desk.folder().join("state")).unwrap();
    }
}

#[test]
fn servers_that_share_their_buckets_make_a_project_once() {
    let (desk, s3) = (Desk::new(), S3::start("key-a"));
    let buckets = buckets(&desk, &s3);
    let (_one, _two) = (replica(&desk, "one", &buckets), replica(&desk, "two", &buckets));
    let names: Vec<_> = (0..6).map(|index| format!("p{index}")).collect();
    for name in &names {
        let create = |login: &str, bucket: &str| {
            let command = desk.command(&format!("project create {login}:{name} --bucket {bucket}"));
            std::thread::spawn(move || finish(command, "").code == 0)
        };
        let (first, second) = (create("one", "alpha"), create("two", "beta"));
        let made = [first.join().unwrap(), second.join().unwrap()];
        assert_eq!(made.iter().filter(|made| **made).count(), 1, "{name}: {made:?}");
        let keys = s3.keys();
        let at = ["alpha", "beta"].map(|bucket| keys.contains(&format!("{bucket}/{name}/store.toml")));
        assert_eq!(at, made, "{name} is where it was made");
    }
    let open: Vec<_> = names.iter().map(|name| (name.as_str(), "open")).collect();
    for login in ["one", "two"] {
        // Each may still know an older list.
        for name in &names {
            desk.tl(&format!("token ls --store {login}:{name}")).ok();
        }
        assert_eq!(states(&listed(&desk, login)), open);
    }
}

#[test]
fn a_directory_that_points_to_a_lost_store_holds_nothing_back() {
    let (desk, s3) = (Desk::new(), S3::start("key-a"));
    let buckets = buckets(&desk, &s3);
    let server = replica(&desk, "one", &buckets);
    desk.tl("project create one:audio --bucket alpha").ok();
    assert_eq!(server.stop(), Some(0));
    s3.wipe();
    let _server = replica(&desk, "one", &buckets);
    desk.tl("project create one:audio --bucket beta").ok();
    assert!(s3.keys().contains(&"beta/audio/store.toml".to_owned()));
    assert_eq!(states(&listed(&desk, "one")), [("audio", "open")]);
}

#[test]
fn a_token_of_one_project_cannot_tell_a_broken_one_from_none() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    let state = desk.folder().join("state");
    let server = hosted(&desk, EMPTY, &[]);
    desk.tl("project create c:audio").ok();
    let made = desk.tl("--json auth --name c token create t --preset admin --store c:audio").json();
    let url = server.said["url"].as_str().unwrap();
    desk.feed(&format!("auth --name own login {url}"), made["token"].as_str().unwrap()).ok();
    std::fs::create_dir(state.join("stores/broken")).unwrap();
    std::fs::write(state.join("stores/broken/store.toml"), "x").unwrap();
    symlink(desk.folder(), state.join("stores/linked")).unwrap();
    std::fs::write(state.join("stores/note"), "x").unwrap();
    let said = |name: &str| desk.tl(&format!("log --store own:{name}")).failed().replace(name, "it");
    for name in ["broken", "linked", "note"] {
        assert_eq!(said(name), said("none"));
    }
    assert!(desk.tl("log --store c:broken").failed().contains("store.toml"), "the operator does");
    let long = "a".repeat(300);
    assert!(desk.tl(&format!("project create c:{long}")).failed().contains("cannot name a project"));
}

#[test]
fn gateways_say_which_project_is_missing() {
    let desk = Desk::new();
    let config = desk.folder().join("server.toml");
    std::fs::write(&config, EMPTY).unwrap();
    let mut command = desk.command("server --config");
    command.arg(config).env("TL_METRICS_LISTEN", "127.0.0.1:0").env("TL_PROJECT", "gone");
    let refused = finish(command, "").failed();
    assert!(refused.contains("there is no project gone"), "{refused}");
}

#[test]
fn the_environment_makes_no_input_of_projects() {
    let (desk, s3) = (Desk::new(), S3::start("key-a"));
    let config = desk.folder().join("server.toml");
    let text = format!("{EMPTY}{}[control]\nbucket = 'alpha'\n", buckets(&desk, &s3));
    std::fs::write(&config, text).unwrap();
    for (origin, name) in [("r2://data/beta/audio", "beta"), ("r2://data", "alpha")] {
        let mut command = desk.command("server --config");
        // The same endpoint, written in another way.
        command
            .arg(&config)
            .env("TL_INPUT_ORIGINS", origin)
            .env("TL_R2_ENDPOINT", format!("{}/", s3.endpoint));
        command.env("TL_R2_ACCESS_KEY_ID", "key-a").env("TL_R2_SECRET_ACCESS_KEY", "hidden");
        let refused = finish(command, "").failed();
        assert!(refused.contains(&format!("the projects in [bucket.{name}]")), "{origin}: {refused}");
    }
    assert!(s3.keys().is_empty());
}
