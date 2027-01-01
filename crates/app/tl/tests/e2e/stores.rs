//! The background server of a store, and removing one.
use serde_json::{Value, json};

use crate::desk::{Desk, SQL, mode, python};

#[test]
fn an_app_reads_what_it_declares_through_the_background_server() {
    let Some(python) = python() else { return };
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let sdk =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(3).unwrap().join("sdks/python");
    let script = format!(
        "import sys\nsys.path.insert(0, {:?})\nimport tensorlane as tl\nfrom tensorlane.sdk.errors import PermissionDenied\nproject = tl.connect()\n\
         print(list(project.sql('SELECT id, m FROM \"q.tlane:big\"')), flush=True)\n\
         try:\n    list(project.sql('SELECT id FROM \"q.tlane:raw\"'))\n\
         except PermissionDenied:\n    print('refused', flush=True)\n",
        sdk.to_str().unwrap()
    );
    desk.write("app/main.py", &script);
    let manifest = std::fs::read_to_string(desk.root().join("tl.toml")).unwrap();
    let app = "[app.reader]\nentry = \"app/main.py\"\nread = [\"q.tlane:big\"]\n";
    desk.write("tl.toml", &format!("{manifest}{app}"));
    let mut command = desk.command("app run reader --port 41811");
    let path = std::env::var("PATH").unwrap();
    command.env("PATH", format!("{}:{path}", python.parent().unwrap().display()));
    let said = crate::desk::finish(command, "").ok();
    assert!(said.contains("[{'id': 2, 'm': 50}]") && said.contains("refused"), "{said}");
}

#[test]
fn commands_share_one_background_server() {
    let desk = Desk::new();
    let first = desk.tl("--json api").json();
    assert_eq!(first["project"], "work");
    assert_eq!(desk.tl("--json api").json(), first, "the second one finds the same server");
    let owners = desk.home().join(".cache/tensorlane/owners");
    assert_eq!(mode(&owners), 0o700);
    let kinds = std::fs::read_dir(&owners).unwrap().map(|entry| entry.unwrap().path());
    let kinds: Vec<_> = kinds.inspect(|path| assert_eq!(mode(path), 0o600, "{}", path.display())).collect();
    for kind in ["log", "json", "lock"] {
        assert!(
            kinds.iter().any(|path| path.extension().is_some_and(|known| known == kind)),
            "{kind}: {kinds:?}"
        );
    }
    let socket = std::path::Path::new(first["url"].as_str().unwrap().strip_prefix("unix:").unwrap());
    assert_eq!(mode(socket), 0o600, "{}", socket.display());
    assert_eq!(mode(socket.parent().unwrap()), 0o700, "{}", socket.display());
    // Removing the store ends its server, and the next one starts afresh.
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    desk.tl("store rm --yes work").ok();
    assert_ne!(desk.tl("--json api").json()["url"], first["url"]);
}

fn files(root: &std::path::Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(root).unwrap().map(|entry| entry.unwrap()) {
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            found.extend(files(&entry.path()).into_iter().map(|inner| format!("{name}/{inner}")));
        } else {
            found.push(name);
        }
    }
    found.sort();
    found
}

#[test]
fn removal_keeps_secrets_and_needs_a_confirmation() {
    let desk = Desk::new();
    assert!(desk.tl("store rm --yes work").ok().contains("nothing to remove"));
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    desk.feed("secret set KEY", "v").ok();
    let store = desk.root().join(".tensorlane");
    let before = files(&store);
    assert!(desk.tl("store rm").failed().contains("confirm"));
    assert!(desk.tl("store rm --yes other").code != 0);
    assert_eq!(files(&store), before);
    desk.tl("store rm --yes work").ok();
    assert_eq!(files(&store), ["refs/control/secrets", "store.toml"]);
    assert!(desk.root().join("q.tlane").is_file());
    assert_eq!(desk.tl("secret ls").ok(), "KEY\n");
    assert!(desk.tl("store rm --yes work").ok().contains("nothing to remove"));
    assert_eq!(desk.run("q.tlane:big")["leases"], 2, "nothing is cached any more");
    assert_eq!(desk.sql("SELECT m FROM \"q.tlane:big\"", &[]), json!([{"m": 50}]));
}

#[test]
fn a_store_that_another_project_uses_is_only_removed_by_force() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let other = desk.beside("other");
    let settings = "[deps.override]\nup = { path = \"../work\" }\n";
    std::fs::write(other.root.join("tl.local.toml"), settings).unwrap();
    let refused = desk.tl("store rm --yes work").failed();
    assert!(refused.contains("other (@up, dev)"), "{refused}");
    desk.tl("store rm --yes work --force").ok();
    assert!(!desk.root().join(".tensorlane/store.toml").exists());
}

#[test]
fn a_broken_store_is_an_error_and_not_a_new_one() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let header = desk.root().join(".tensorlane/store.toml");
    std::fs::remove_file(&header).unwrap();
    assert!(desk.tl("log").failed().contains("store.toml"));
    assert!(!header.exists());
    let error: Value = serde_json::from_str(&desk.tl("--json log").failed()).unwrap();
    assert_eq!(error["code"], "Definition");
}

#[test]
fn removal_follows_no_link_out_of_the_project() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.run("q.tlane:big");
    let (store, away) = (desk.root().join(".tensorlane"), desk.folder().join("away"));
    std::fs::rename(&store, &away).unwrap();
    std::os::unix::fs::symlink(&away, &store).unwrap();
    let before = files(&away);
    let refused = desk.tl("store rm --yes work").failed();
    assert!(refused.contains("link"), "{refused}");
    assert_eq!(files(&away), before);
}
