use std::{
    fs,
    os::unix::{fs::MetadataExt, fs::symlink},
    path::Path,
    process::{Command, Output},
};
use tempfile::tempdir;
use tl_lang::Frontend;
use tl_repo::WorkingTree;

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tl")).args(args).current_dir(dir).output().unwrap()
}

fn run(dir: &Path, args: &[&str]) -> String {
    let output = cli(dir, args);
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn git(dir: &Path, args: &[&str]) -> Vec<u8> {
    let out = Command::new("git").current_dir(dir).args(args).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    out.stdout
}

#[test]
fn starter_is_selectable_and_repeated_init_does_not_rewrite() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("my_project");
    let result = run(tmp.path(), &["--json", "init", "my_project"]);
    let json: serde_json::Value = serde_json::from_str(&result).unwrap();
    assert_eq!(json["project"], dir.to_str().unwrap());
    let files = [".gitignore", "pipeline.tlane", "tl.toml"];
    let inodes = || files.map(|name| fs::metadata(dir.join(name)).unwrap().ino());
    let first = inodes();
    assert!(run(&dir, &["init"]).contains(dir.to_str().unwrap()));
    assert_eq!(first, inodes());
    run(&dir, &["check", "--codegen"]);
    run(&dir, &["fmt", "--check"]);
    let tree = WorkingTree::discover(&dir).unwrap();
    let checked = Frontend::new(tl_sql::validate_view).compile(&tree).unwrap();
    assert!(checked.names.target("pipeline.tlane:samples").is_some());
    for name in [".tensorlane/tmp", ".venv/a", "target/t", "tl.local.toml", "a/__pycache__/f"] {
        assert!(!git(&dir, &["check-ignore", name]).is_empty());
    }
    assert!(git(&dir, &["for-each-ref"]).is_empty());
    assert!(!dir.join(".tensorlane").exists());
    assert!(!dir.join(".git/index").exists());
}

#[test]
fn discover_checkout_resume_partial_files_and_preserve_index() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    git(dir, &["init", "-q"]);
    fs::create_dir(dir.join("work")).unwrap();
    let cfg = "[project]\nbranch = 'dev'\n";
    fs::write(dir.join("tl.toml"), cfg).unwrap();
    fs::write(dir.join(".gitignore"), ".venv/\r\n!myfile").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "existing"]);
    let refs = git(dir, &["for-each-ref"]);
    let index = fs::read(dir.join(".git/index")).unwrap();
    run(&dir.join("work"), &["init"]);
    assert!(!dir.join("work/tl.toml").exists());
    assert!(dir.join("pipeline.tlane").is_file());
    fs::write(dir.join("pipeline.tlane"), "let my_table = [42]\n").unwrap();
    run(dir, &["init"]);
    assert_eq!(fs::read_to_string(dir.join("pipeline.tlane")).unwrap(), "let my_table = [42]\n");
    assert_eq!(fs::read_to_string(dir.join("tl.toml")).unwrap(), cfg);
    let ignore = fs::read_to_string(dir.join(".gitignore")).unwrap();
    assert!(ignore.starts_with(".venv/\r\n!myfile\n"));
    assert_eq!(ignore.matches(".venv/").count(), 1);
    assert_eq!(refs, git(dir, &["for-each-ref"]));
    assert_eq!(index, fs::read(dir.join(".git/index")).unwrap());
}

#[test]
fn reject_unsafe_destinations_before_writing_starters() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    let other = tempdir().unwrap();
    symlink(other.path(), dir.join("link")).unwrap();
    fs::write(dir.join("existing"), "unchanged").unwrap();
    for target in [".", "", "existing", "link", "link/subdir", "../outside", ".git/tmp", ".tensorlane"] {
        assert!(!cli(dir, &["init", target]).status.success(), "{target}");
    }
    assert_eq!(fs::read_dir(other.path()).unwrap().count(), 0);
    assert!(!dir.join(".git").exists());
    git(dir, &["init", "-q"]);
    for name in [".gitignore", "pipeline.tlane", "tl.toml"] {
        let path = dir.join(name);
        symlink(other.path().join("missing"), &path).unwrap();
        assert!(!cli(dir, &["init"]).status.success());
        fs::remove_file(path).unwrap();
        assert!(!dir.join("tl.toml").exists() && !dir.join(".gitignore").exists());
    }
    fs::write(dir.join(".gitignore"), "pipeline.tlane\n").unwrap();
    assert!(!cli(dir, &["init"]).status.success());
    assert!(!dir.join("tl.toml").exists());
    assert_eq!(fs::read_to_string(dir.join(".gitignore")).unwrap(), "pipeline.tlane\n");
    assert!(!other.path().join("missing").exists());
}

#[test]
fn existing_environment_and_negated_rules_do_not_expose_local_files() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path();
    git(dir, &["init", "-q"]);
    fs::create_dir_all(dir.join(".venv/bin")).unwrap();
    symlink("/usr/bin/python3", dir.join(".venv/bin/python")).unwrap();
    fs::write(dir.join(".gitignore"), "tl.local.toml\n!tl.local.toml").unwrap();
    run(dir, &["init"]);
    assert!(!git(dir, &["check-ignore", "tl.local.toml"]).is_empty());
    let ignore = fs::read(dir.join(".gitignore")).unwrap();
    run(dir, &["init"]);
    assert_eq!(ignore, fs::read(dir.join(".gitignore")).unwrap());
}

#[test]
fn parallel_initializers_agree() {
    let dir = tempdir().unwrap();
    let children: Vec<_> = (0..8)
        .map(|_| {
            Command::new(env!("CARGO_BIN_EXE_tl"))
                .args(["init", "new"])
                .current_dir(dir.path())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    assert_eq!(fs::read_to_string(dir.path().join("new/.gitignore")).unwrap().lines().count(), 5);
}

#[test]
fn respect_user_deletions_in_index_and_worktree() {
    let dir = tempdir().unwrap();
    let dir = dir.path();
    run(dir, &["init"]);
    git(dir, &["add", "."]);
    git(dir, &["-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "existing"]);
    fs::remove_file(dir.join("tl.toml")).unwrap();
    for staged in [false, true] {
        if staged {
            git(dir, &["add", "tl.toml"]);
        }
        assert!(!cli(dir, &["init"]).status.success());
        assert!(!dir.join("tl.toml").exists());
    }
}
