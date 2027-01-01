//! Unit tests of `build::system`, with a script in place of pixi.
use std::os::unix::fs::PermissionsExt;

use tempfile::TempDir;

use super::*;

/// Leaves its arguments and variables beside itself, and fails if there is a file `broken`.
const PIXI: &str = r#"#!/bin/sh
here=${0%/*}
echo "$*" >> "$here/calls"
env > "$here/env"
project=${4%/*}
prefix="$project/.pixi/envs/$6"
mkdir -p "$prefix/bin" "$prefix/lib/pkgconfig"
[ ! -e "$here/broken" ] || { echo "no network" >&2; exit 1; }
echo "prefix=$prefix" > "$prefix/lib/pkgconfig/demo.pc"
cp "$project/pixi.lock" "$prefix/lock"
"#;

struct Project(TempDir);

impl Project {
    fn new(files: &[(&str, &str)]) -> Self {
        let project = Self(tempfile::tempdir().unwrap());
        fs::create_dir(project.path("project")).unwrap();
        fs::write(project.path("pixi"), PIXI).unwrap();
        fs::set_permissions(project.path("pixi"), fs::Permissions::from_mode(0o700)).unwrap();
        files.iter().for_each(|(name, text)| project.write(name, text));
        project
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.path("project").join(name), text).unwrap();
    }

    fn environment(&self) -> Result<Option<SystemEnv>> {
        environment_with(&self.path("project"), self.path("pixi").as_os_str(), Ok(self.path("cache")))
    }

    fn calls(&self) -> Vec<String> {
        let calls = fs::read_to_string(self.path("calls"));
        calls.unwrap_or_default().lines().map(str::to_owned).collect()
    }
}

#[test]
fn a_project_without_a_lock_file_has_no_environment() {
    for files in [&[][..], &[("tl.toml", "[project]\nbranch = 'main'")]] {
        let project = Project::new(files);
        assert_eq!(
            (env_key(&project.path("project")).unwrap(), project.environment().unwrap()),
            (None, None)
        );
        assert!(project.calls().is_empty() && !project.path("cache").exists());
    }
}

#[test]
fn incomplete_or_unsafe_declarations_are_errors() {
    for (files, expected) in [
        (&[("tl.toml", "[system]")][..], "needs pixi.lock"),
        (&[("pixi.lock", "")], "needs the pixi.toml"),
        (&[("tl.toml", "[system]\nlockfile = '../pixi.lock'")], "system.lockfile"),
        (&[("tl.toml", "[system]\nenvironment = '../gpu'")], "system.environment"),
        (&[("tl.toml", "[system]\nenvironment = '--all'")], "system.environment"),
        (&[("tl.toml", "[system]\nlock = 'pixi.lock'")], "invalid TOML"),
    ] {
        let project = Project::new(files);
        for error in [env_key(&project.path("project")).unwrap_err(), project.environment().unwrap_err()] {
            assert!(error.to_string().contains(expected), "{error}");
        }
        assert!(project.calls().is_empty());
    }
}

#[test]
fn an_environment_is_installed_once_where_it_stays() {
    let project = Project::new(&[("pixi.toml", "[workspace]"), ("pixi.lock", "one")]);
    let first = project.environment().unwrap().unwrap();
    let target = project.path("cache").join(&first.key);
    let manifest = target.join("pixi.toml");
    let call = format!("install --locked --manifest-path {} --environment default", manifest.display());
    assert_eq!(project.calls(), [call]);
    assert!(first.bin_dir().is_dir());
    let package = fs::read_to_string(first.pkg_config_dir().join("demo.pc")).unwrap();
    assert_eq!(package.trim(), format!("prefix={}", first.prefix.display()));

    fs::write(project.path("broken"), "").unwrap();
    assert_eq!(project.environment().unwrap().unwrap(), first);
    fs::remove_file(project.path("pixi")).unwrap();
    assert_eq!(project.environment().unwrap().unwrap(), first, "a hit needs no pixi");
    assert_eq!(project.calls().len(), 1);
}

#[test]
fn another_lock_file_gets_another_environment() {
    let settings = "[system]\nlockfile = 'custom.lock'\nenvironment = 'gpu'";
    let project = Project::new(&[("tl.toml", settings), ("pixi.toml", "")]);
    let [one, two] = ["one", "two"].map(|lock| {
        project.write("custom.lock", lock);
        let env = project.environment().unwrap().unwrap();
        assert!(env.prefix.ends_with(".pixi/envs/gpu"));
        assert_eq!(fs::read_to_string(env.prefix.join("lock")).unwrap(), lock);
        (env_key(&project.path("project")).unwrap().unwrap(), env)
    });
    assert!(one.0 != two.0 && one.1.key != two.1.key && one.1.prefix != two.1.prefix);
    assert!(one.1.prefix.is_dir() && project.calls()[1].ends_with("--environment gpu"));
}

#[test]
fn a_failed_or_interrupted_installation_is_repeated() {
    let project = Project::new(&[("pixi.toml", ""), ("pixi.lock", "one")]);
    fs::write(project.path("broken"), "").unwrap();
    assert!(project.environment().unwrap_err().to_string().contains("no network"));
    fs::remove_file(project.path("broken")).unwrap();
    let env = project.environment().unwrap().unwrap();
    // As if the process had died before the end.
    fs::remove_file(project.path("cache").join(&env.key).join(READY)).unwrap();
    fs::write(env.prefix.join("partial"), "").unwrap();
    assert_eq!(project.environment().unwrap().unwrap(), env);
    assert!(!env.prefix.join("partial").exists());
    assert_eq!(project.calls().len(), 3);
}

#[test]
fn a_link_that_leads_out_and_a_missing_pixi_are_errors() {
    let project = Project::new(&[("pixi.toml", ""), ("pixi.lock", "")]);
    let script = "#!/bin/sh\nmkdir \"${4%/*}/.pixi/envs\"\nln -s / \"${4%/*}/.pixi/envs/$6\"\n";
    fs::write(project.path("pixi"), script).unwrap();
    assert!(project.environment().unwrap_err().to_string().contains("outside"));
    fs::remove_file(project.path("pixi")).unwrap();
    let error = project.environment().unwrap_err().to_string();
    assert!(error.contains("pixi.sh") && error.contains("TL_PIXI"), "{error}");
}

#[test]
fn pixi_sees_only_the_variables_that_it_needs() {
    // Cargo sets this one for tests. It stands for any that could be a secret.
    assert!(std::env::var_os("CARGO_MANIFEST_DIR").is_some());
    let project = Project::new(&[("pixi.toml", ""), ("pixi.lock", "")]);
    let env = project.environment().unwrap().unwrap();
    let seen = fs::read_to_string(project.path("env")).unwrap();
    let by_shell = ["PWD", "OLDPWD", "SHLVL", "_"];
    for name in seen.lines().filter_map(|line| Some(line.split_once('=')?.0)) {
        assert!(PIXI_ENV.contains(&name) || by_shell.contains(&name), "{name}");
    }
    // Regression: lockfile names reject tl.lock/non-.lock, and cache hits reject dangling/escaping bin links.
    for bad in ["tl.lock", "system.yaml"] {
        let p = Project::new(&[("tl.toml", &format!("[system]\nlockfile = '{bad}'"))]);
        assert!(p.environment().is_err(), "{bad}");
    }
    fs::remove_dir_all(env.bin_dir()).unwrap();
    std::os::unix::fs::symlink("/nonexistent-escape", env.bin_dir()).unwrap();
    assert!(project.environment().is_err(), "dangling symlink in cached prefix");
}
