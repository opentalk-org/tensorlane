//! Secrets and tokens, sealed with a key outside the store.
use std::os::unix::fs::PermissionsExt;

use serde_json::json;

use crate::desk::{Desk, python};

#[test]
fn secrets_reach_only_the_functions_that_declare_them() {
    let desk = Desk::new();
    assert_eq!(desk.feed("secret set KEY", "hush").ok(), "", "nothing to say about it");
    assert_eq!(desk.tl("secret ls").ok(), "KEY\n");
    let sealed = std::fs::read(desk.root().join(".tensorlane/refs/control/secrets")).unwrap();
    assert!(!sealed.windows(4).any(|part| part == b"hush"));
    let keys = std::fs::read_dir(desk.home().join(".config/tensorlane/keys")).unwrap();
    for key in keys.map(|entry| entry.unwrap()) {
        assert_eq!(key.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(key.metadata().unwrap().len(), 32);
    }

    if python().is_some() {
        desk.write("k.py", "def size(x: int, key: str) -> int:\n    return x * len(key)\n");
        desk.write(
            "k.tlane",
            "from \"k.py\" import size\nlet key_value = secret(\"KEY\")\nlet n = [1, 2]\n\
             let sizes = size(n.value, key_value)\n",
        );
        desk.tl("check --codegen --update-lock").ok();
        desk.run("k.tlane:sizes");
        let rows = desk.sql("SELECT value FROM \"k.tlane:sizes\" ORDER BY _pos", &[]);
        assert_eq!(rows, json!([{"value": 4}, {"value": 8}]));
    }
    desk.tl("secret rm KEY").ok();
    assert_eq!(desk.tl("secret ls").ok(), "");
}

#[test]
fn another_key_opens_nothing() {
    let desk = Desk::new();
    let with = |line: &str, key: &str| {
        let mut command = desk.command(line);
        command.env("TL_KEK", key);
        crate::desk::finish(command, "value")
    };
    with("secret set KEY", &"0f".repeat(32)).ok();
    with("secret ls", &"0f".repeat(32)).ok();
    with("secret ls", &"1f".repeat(32)).failed();
    for wrong in ["short", "", " ", &"+1".repeat(32), &format!("{} ", "0f".repeat(32))] {
        with("secret ls", wrong).failed();
    }
}

#[test]
fn the_keyring_is_asked_through_the_tool_on_the_path() {
    let desk = Desk::new();
    let bin = desk.folder().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let tool = bin.join("secret-tool");
    let script = format!(
        "#!/bin/sh\n[ \"$*\" = 'lookup service tensorlane profile work' ] && echo {}\n",
        "0f".repeat(32)
    );
    std::fs::write(&tool, script).unwrap();
    std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let with = |line: &str, name: &str, value: &str| {
        let mut command = desk.command(line);
        command.env("PATH", &path).env(name, value);
        crate::desk::finish(command, "value")
    };
    with("secret set KEY", "TL_KEK_KEYRING", "work").ok();
    assert_eq!(with("secret ls", "TL_KEK", &"0f".repeat(32)).ok(), "KEY\n", "it is the same key");
    with("secret ls", "TL_KEK_KEYRING", "other").failed();
}

#[test]
fn tokens_are_shown_once_and_revoked() {
    let desk = Desk::new();
    let made = desk.tl("--json auth token create ci --preset viewer").json();
    let secret = made["token"].as_str().unwrap();
    let listed = desk.tl("--json auth token ls").ok();
    assert!(listed.contains("ci") && !listed.contains(secret), "{listed}");
    desk.tl("auth token revoke ci").ok();
    assert!(!desk.tl("--json auth token ls").ok().contains("\"ci\""));
}
