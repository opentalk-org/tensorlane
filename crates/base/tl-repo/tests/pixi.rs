//! Resolution of `pixi.toml` by the pixi on the path.
//! This binary holds one test because it redirects the path of the process.
mod support;
use std::{env, fs, os::unix::fs::PermissionsExt};
use support::*;
use tl_repo::{Resolver, WorkingTree};

/// Locks the manifest it is given, from the directory of that manifest.
const PIXI: &str = "#!/bin/sh
[ \"$*\" = 'lock --manifest-path pixi.toml' ] || { echo \"arguments: $*\" >&2; exit 2; }
[ ! -e .pixi ] || { echo 'configured by the project' >&2; exit 2; }
for bad in TL_AUTH_TOKEN TL_KEK_FILE AWS_SECRET_ACCESS_KEY GOOGLE_APPLICATION_CREDENTIALS; do
    eval \"val=\\${$bad}\"
    [ -z \"$val\" ] || { echo \"leaked $bad\" >&2; exit 2; }
done
grep -q broken pixi.toml && { echo 'no candidates for broken' >&2; exit 1; }
grep -q silent pixi.toml && exit 0
prior=$(cat pixi.lock 2>/dev/null | head -n 1)
{ echo 'version: 6'; [ -n \"$prior\" ] && echo \"# prior=$prior\"; sed 's/^/# /' pixi.toml; } > pixi.lock
";

#[test]
fn pixi_locks_each_manifest_in_the_staging_directory() {
    let tools = tempfile::tempdir().unwrap();
    write(tools.path(), "pixi", PIXI);
    fs::set_permissions(tools.path().join("pixi"), fs::Permissions::from_mode(0o755)).unwrap();
    let orig_path = env::var_os("PATH").unwrap();
    let path =
        env::join_paths([tools.path().to_owned()].into_iter().chain(env::split_paths(&orig_path))).unwrap();
    // SAFETY: the only test in this binary sets the variables before it
    // starts any thread that could read the environment.
    unsafe {
        env::set_var("PATH", path);
        env::set_var("TL_AUTH_TOKEN", "secret");
        env::set_var("TL_KEK_FILE", "/etc/kek");
        env::set_var("AWS_SECRET_ACCESS_KEY", "aws-secret");
        env::set_var("GOOGLE_APPLICATION_CREDENTIALS", "/etc/gcp.json");
    }

    let dir = checkout();
    let root = dir.path();
    write(root, "pixi.toml", "root\n");
    write(root, "pixi.lock", "version: 5\n");
    write(root, "custom.lock", "version: 6\n");
    write(root, ".pixi/config.toml", "");
    write(root, "libs/dsp/pixi.toml", "nested\n");
    write(root, "libs/bad/pixi.toml", "broken\n");
    write(root, "libs/none/pixi.toml", "silent\n");
    commit(root);
    let resolver = Resolver::stage(&WorkingTree::discover(root).unwrap()).unwrap();
    assert_eq!(resolver.lock("pixi.toml").unwrap(), "version: 6\n# prior=version: 5\n# root\n");
    assert_eq!(
        resolver.lock_as("pixi.toml", Some("custom.lock")).unwrap(),
        "version: 6\n# prior=version: 6\n# root\n"
    );
    assert_eq!(resolver.lock("libs/dsp/pixi.toml").unwrap(), "version: 6\n# nested\n");
    let error = resolver.lock("libs/bad/pixi.toml").unwrap_err().to_string();
    assert!(error.contains("pixi could not resolve libs/bad/pixi.toml: no candidates for broken"), "{error}");
    let error = resolver.lock("libs/none/pixi.toml").unwrap_err().to_string();
    assert!(error.contains("missing pixi.lock after resolving libs/none/pixi.toml"), "{error}");
    // Only the staged copy changes.
    assert_eq!(fs::read_to_string(root.join("pixi.lock")).unwrap(), "version: 5\n");
    assert!(!root.join("libs/dsp/pixi.lock").exists());

    // TL_PIXI works even when PATH has no pixi.
    let custom_pixi = tools.path().join("my-pixi");
    fs::copy(tools.path().join("pixi"), &custom_pixi).unwrap();
    unsafe {
        env::set_var("PATH", &orig_path);
        env::set_var("TL_PIXI", &custom_pixi);
    }
    let resolver2 = Resolver::stage(&WorkingTree::discover(root).unwrap()).unwrap();
    assert_eq!(
        resolver2.lock_as("pixi.toml", Some("fresh.lock")).unwrap(),
        "version: 6\n# root\n",
        "missing custom lock must not inherit unrelated default pixi.lock"
    );
}
