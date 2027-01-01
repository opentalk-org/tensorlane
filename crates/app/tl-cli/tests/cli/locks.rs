//! `tl check --update-lock` with system packages that pixi pins.
use std::os::unix::fs::PermissionsExt;

use crate::tl::{Desk, Said, exists};

/// Locks nothing but the environment `default`, and says which manifest it read.
const PIXI: &str = "#!/bin/sh
[ \"$*\" = 'lock --manifest-path pixi.toml' ] || exit 2
{ echo 'version: 6'; sed 's/^/# /' pixi.toml; printf 'environments:\\n  default:\\npackages: []\\n'; } > pixi.lock
";
const LOCK: &str = "version: 6\nenvironments:\n  default:\npackages: []\n";
const MANIFEST: &str = "[workspace]\nname = \"demo\"\nchannels = []\nplatforms = [\"linux-64\"]\n";

/// Checks with a pixi that needs no network.
fn check(desk: &Desk, line: &str) -> Said {
    let tool = desk.home().join("tools/pixi");
    std::fs::create_dir_all(tool.parent().unwrap()).unwrap();
    std::fs::write(&tool, PIXI).unwrap();
    std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = std::env::var_os("PATH").unwrap();
    let paths = std::iter::once(desk.home().join("tools")).chain(std::env::split_paths(&path));
    let mut command = desk.command(&line.split(' ').collect::<Vec<_>>());
    command.env("PATH", std::env::join_paths(paths).unwrap());
    Desk::finish(command, "")
}

#[test]
fn a_system_lock_without_its_manifest_is_named_and_kept() {
    for (name, settings) in
        [("pixi.lock", "[system]\n"), ("tools.lock", "[system]\nlockfile = \"tools.lock\"\n")]
    {
        let desk = Desk::empty();
        desk.tl("init --template minimal").ok();
        desk.write("tl.toml", settings);
        assert!(desk.tl("check --update-lock").failed().contains("missing system package lock"), "{name}");
        // The update sees the lock, so it asks for what is really missing.
        desk.write(name, LOCK);
        let error = desk.tl("check --update-lock").failed();
        assert!(error.contains(&format!("{name}: missing pixi.toml")), "{error}");
        assert_eq!(std::fs::read_to_string(desk.root().join(name)).unwrap(), LOCK);
    }
}

#[test]
fn pixi_writes_the_lock_that_the_settings_name() {
    for (name, settings) in [
        ("pixi.lock", ""),
        ("pixi.lock", "[system]\nenvironment = \"default\"\n"),
        ("tools.lock", "[system]\nlockfile = \"tools.lock\"\n"),
    ] {
        let desk = Desk::empty();
        desk.tl("init --template minimal").ok();
        desk.write("tl.toml", settings);
        desk.write("pixi.toml", MANIFEST);
        check(&desk, "check --update-lock").ok();
        let written = std::fs::read_to_string(desk.root().join(name)).unwrap();
        assert!(written.contains("# name = \"demo\"") && written.ends_with("packages: []\n"), "{written}");
        assert_eq!(exists(&desk.root().join("pixi.lock")), name == "pixi.lock");
        let pins = std::fs::read_to_string(desk.root().join("tl.lock")).unwrap();
        assert!(pins.contains("\"pixi.toml\"") && pins.contains(&format!("\"{name}\"")), "{pins}");
        desk.tl("--locked check").ok();

        // Comments pin nothing. Another package does, and so does another manifest.
        desk.write(name, &written.replace("# name", "# title"));
        desk.tl("--locked check").ok();
        desk.write(name, &written.replace("  default:\n", "  default:\n  gpu:\n"));
        assert!(desk.tl("--locked check").failed().contains(&format!("{name} changed")));
        desk.write(name, &written);
        desk.write("pixi.toml", &MANIFEST.replace("demo", "other"));
        assert!(desk.tl("--locked check").failed().contains("pixi.toml changed"));
        check(&desk, "check --update-lock").ok();
        desk.tl("--locked check").ok();
    }
}
