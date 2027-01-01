//! `[deps] audio = { path = "../../libs/audio" }`: a directory of the same
//! repository, imported as `@audio/...` and captured with the project.
mod support;
use std::path::Path;
use support::*;
use tl_repo::{Capture, GitRepository, Preview, Repository, RunHistory, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

fn monorepo(deps: &str) -> tempfile::TempDir {
    let dir = checkout();
    let root = dir.path();
    write(root, "services/a/tl.toml", format!("[deps]\n{deps}\n"));
    write(root, "services/a/flow.tlane", "import @audio/gain.tlane\n");
    write(root, "libs/audio/gain.tlane", "let gain = [1]\n");
    write(root, "libs/audio/ops/mix.py", "def mix(x: int) -> int:\n    return x\n");
    write(root, "libs/video/frame.tlane", "let frame = [1]\n");
    commit(root);
    dir
}

const AUDIO: &str = "audio = { path = \"../../libs/audio\" }";

fn snapshot(project: &Path) -> tl_core::Result<Preview> {
    Ok(GitRepository::open(project)?.working_tree(&Default::default())?.preview())
}

#[test]
fn a_mounted_directory_is_imported_captured_and_watched() {
    let dir = monorepo(AUDIO);
    let root = dir.path();
    let a = root.join("services/a");
    let mounted = ["@audio/gain.tlane", "@audio/ops/mix.py", "flow.tlane", "tl.toml"];

    // The checkout as `tl check` and the editor read it.
    let tree = WorkingTree::discover(&a).unwrap();
    assert_eq!(tree.paths(), mounted);
    assert_eq!(tree.text("@audio/gain.tlane").unwrap(), "let gain = [1]\n");
    assert!(tree.read("@video/frame.tlane").is_err());

    let mut repo = GitRepository::open(&a).unwrap();
    let view = repo.working_tree(&Default::default()).unwrap();
    assert_eq!(view.paths(), mounted);
    // Committed project and mount: clean, and proposed by its base commit.
    let Preview::Commit(base) = view.preview() else { panic!("expected a clean project") };
    let run = repo
        .capture(&view, Capture { run: "run".into(), message: "m".into(), deps_overridden: false })
        .unwrap();
    assert!(!run.dirty_worktree);
    let listed = git(root, &["ls-tree", "-r", "--name-only", "--full-tree", "refs/tl/runs/run"]);
    assert_eq!(listed.lines().collect::<Vec<_>>(), mounted);
    assert_eq!(
        git(root, &["rev-parse", "refs/tl/runs/run:@audio"]),
        git(root, &["rev-parse", "HEAD:libs/audio"])
    );
    // No lock entry pins it: the archived run alone reads the mount.
    let sha = GitRevision::parse(&run.git_sha).unwrap();
    let archived = repo.at_commit(&sha, &Default::default()).unwrap();
    assert_eq!(archived.paths(), mounted);
    assert_eq!(archived.text("@audio/ops/mix.py").unwrap(), "def mix(x: int) -> int:\n    return x\n");

    // Another library changes nothing. An edit under the mount does, and
    // the change signal an owner polls follows the snapshot.
    let store = a.join(".tensorlane");
    let signal = || GitRepository::open(&a).unwrap().fingerprint(&store).unwrap();
    let quiet = signal();
    write(root, "libs/video/frame.tlane", "let frame = [2]\n");
    assert_eq!(snapshot(&a).unwrap(), Preview::Commit(base.clone()));
    assert_eq!(signal(), quiet);
    write(root, "libs/audio/gain.tlane", "let gain = [2]\n");
    assert_ne!(signal(), quiet);
    let Preview::Tree(dirty) = snapshot(&a).unwrap() else { panic!("an edited mount is dirty") };
    let edited = repo.at_tree(&dirty, &Default::default()).unwrap();
    assert_eq!(edited.text("@audio/gain.tlane").unwrap(), "let gain = [2]\n");
    // A staged-only change under the mount counts too.
    git(root, &["add", "libs/audio/gain.tlane"]);
    write(root, "libs/audio/gain.tlane", "let gain = [1]\n");
    assert!(matches!(snapshot(&a).unwrap(), Preview::Tree(_)));
    // Committing the mount gives a new clean base.
    write(root, "libs/audio/gain.tlane", "let gain = [3]\n");
    commit(root);
    let Preview::Commit(next) = snapshot(&a).unwrap() else { panic!("expected a clean project") };
    assert_ne!(next, base);
}

#[test]
fn a_mount_stays_inside_the_repository_and_outside_the_project() {
    let reject = |deps: &str, expected: &str| {
        let dir = monorepo(deps);
        let a = dir.path().join("services/a");
        for error in [snapshot(&a).unwrap_err(), WorkingTree::discover(&a).err().unwrap()] {
            assert!(error.to_string().contains(expected), "{deps}: {error}");
        }
    };
    reject("audio = { path = \"../../../outside\" }", "leaves the Git repository");
    reject("audio = { path = \"/etc\" }", "relative to the project");
    reject("audio = { path = \"ops\" }", "outside the project directory");
    reject("audio = { path = \"../..\" }", "outside the project directory");
    reject("audio = { path = \"../../libs/missing\" }", "not a directory of this repository");

    // A link inside the repository that leads out of it.
    let dir = monorepo("audio = { path = \"../../libs/linked\" }");
    let outside = tempfile::tempdir().unwrap();
    write(outside.path(), "secret.tlane", "let secret = [1]\n");
    std::os::unix::fs::symlink(outside.path(), dir.path().join("libs/linked")).unwrap();
    let error = snapshot(&dir.path().join("services/a")).unwrap_err().to_string();
    assert!(error.contains("crosses a symbolic link"), "{error}");

    // A project at the top level contains every directory already.
    let dir = checkout();
    write(dir.path(), "tl.toml", "[deps]\naudio = { path = \"libs/audio\" }\n");
    write(dir.path(), "libs/audio/gain.tlane", "let gain = [1]\n");
    commit(dir.path());
    let error = snapshot(dir.path()).unwrap_err().to_string();
    assert!(error.contains("outside the project directory"), "{error}");

    // A mounted project brings no dependencies of its own.
    let dir = monorepo(AUDIO);
    write(dir.path(), "libs/audio/tl.toml", "[deps]\nvideo = { path = \"../video\" }\n");
    let error = snapshot(&dir.path().join("services/a")).unwrap_err().to_string();
    assert!(error.contains("cannot declare dependencies of its own"), "{error}");
}

#[test]
fn a_pinned_dependency_may_be_one_directory_of_its_repository() {
    use tl_repo::{Dependency, Lag};
    // The upstream repository holds two projects. Share its objects the way
    // a fetched pin would be present.
    let dir = checkout();
    let root = dir.path();
    write(root, "pipelines/prep/tl.toml", "");
    write(root, "pipelines/prep/clean.tlane", "let clean = [1]\n");
    write(root, "pipelines/other/tl.toml", "");
    write(root, "pipelines/other/noise.tlane", "let noise = [1]\n");
    write(root, "app/tl.toml", "");
    write(root, "app/flow.tlane", "import @prep/clean.tlane\n");
    let pinned = GitRevision::parse(&commit(root)).unwrap();
    let dep =
        |path: &str| Dependency { git: "example".into(), revision: pinned.clone(), path: Some(path.into()) };

    let repo = GitRepository::open(&root.join("app")).unwrap();
    let view = repo.working_tree(&[("prep".to_owned(), dep("pipelines/prep"))].into()).unwrap();
    assert_eq!(view.paths(), ["@prep/clean.tlane", "@prep/tl.toml", "flow.tlane", "tl.toml"]);
    assert_eq!(view.text("@prep/clean.tlane").unwrap(), "let clean = [1]\n");
    assert!(view.read("@prep/../other/noise.tlane").is_err());
    let missing = repo.working_tree(&[("prep".to_owned(), dep("pipelines/absent"))].into());
    assert!(missing.err().unwrap().to_string().contains("no directory pipelines/absent"));

    // Lag counts the commits that touch the pinned project, and no others.
    let prep = GitRepository::open(&root.join("pipelines/prep")).unwrap();
    assert_eq!(prep.prefix(), "pipelines/prep");
    assert_eq!(prep.lag(&pinned).unwrap(), Lag::Current);
    write(root, "pipelines/other/noise.tlane", "let noise = [2]\n");
    commit(root);
    assert_eq!(prep.lag(&pinned).unwrap(), Lag::Current);
    write(root, "pipelines/prep/clean.tlane", "let clean = [2]\n");
    commit(root);
    write(root, "app/flow.tlane", "import @prep/clean.tlane\nlet x = [1]\n");
    commit(root);
    assert_eq!(prep.lag(&pinned).unwrap(), Lag::Behind { newer: 1 });
}

#[test]
fn an_override_brings_the_directories_its_project_mounts() -> tl_core::Result<()> {
    // Regression: a mount has no lock entry, and looking one up panicked.
    use tl_core::{Map, Set};
    use tl_repo::Dependency;
    let dir = monorepo(AUDIO);
    let root = dir.path();
    write(root, "app/tl.toml", "");
    write(root, "app/flow.tlane", "import @a/flow.tlane\n");
    let revision = GitRevision::parse(&commit(root)).unwrap();
    write(root, "app/tl.local.toml", "[deps.override]\na = { path = \"../services/a\" }\n");
    let app = root.join("app");
    let repo = GitRepository::open(&app)?;
    let (source, proposed) = repo.proposal(&app, false, |_: &dyn Vfs| Ok(Set::from(["a".to_owned()])))?;
    let pin = Dependency { git: "example".into(), revision, path: Some("services/a".into()) };
    let direct = Map::from([("a".to_owned(), pin)]);
    let view = repo.mount_preview(repo.at_preview(&source)?, &direct, &proposed, |_, _| Ok(Map::new()))?;
    assert_eq!(view.text("@a/@audio/gain.tlane")?, "let gain = [1]\n");
    Ok(())
}

/// What a hosted project receives from a project in a subdirectory: the
/// project's own commit and files, mounts included, and no other history.
#[test]
fn a_host_receives_the_project_and_its_mounts_and_nothing_else() -> tl_core::Result<()> {
    let dir = monorepo(AUDIO);
    let root = dir.path();
    let a = root.join("services/a");
    let local = GitRepository::open(&a)?;
    let source = local.working_tree(&Default::default())?.preview();
    let Preview::Commit(first) = source.clone() else { panic!("expected a clean project") };

    let host = tempfile::tempdir().unwrap();
    GitRepository::init_sources(host.path())?;
    let service = GitRepository::open(host.path())?;
    assert!(service.stage_source(&source, None)?.is_some(), "the host asks for the pack");
    service.stage_source(&source, Some(local.pack_source(&source)?))?;
    let received = service.at_preview(&source)?;
    assert_eq!(received.paths(), ["@audio/gain.tlane", "@audio/ops/mix.py", "flow.tlane", "tl.toml"]);
    assert_eq!(received.text("@audio/gain.tlane")?, "let gain = [1]\n");
    // A clean checkout stays a commit, so the host records clean provenance.
    assert_eq!(received.preview(), source);
    for outside in ["HEAD", "HEAD:libs/video/frame.tlane", "HEAD:libs/video"] {
        let id = git(root, &["rev-parse", outside]);
        let found = std::process::Command::new("git")
            .current_dir(host.path())
            .args(["cat-file", "-e", &id])
            .output()
            .unwrap();
        assert!(!found.status.success(), "{outside} reached the host");
    }

    // In the checkout a later base must descend from an earlier one. The
    // host holds neither checked-out commit and has nothing to compare.
    write(root, "services/a/flow.tlane", "import @audio/gain.tlane\nlet x = [1]\n");
    commit(root);
    let Preview::Commit(second) = local.working_tree(&Default::default())?.preview() else { panic!() };
    local.require_fast_forward(first.as_str(), second.as_str())?;
    assert!(local.require_fast_forward(second.as_str(), first.as_str()).is_err());
    let head = git(root, &["rev-parse", "HEAD"]);
    assert!(local.require_fast_forward(&head, second.as_str()).is_err(), "a base and a checkout commit");
    let next = Preview::Commit(second.clone());
    service.stage_source(&next, Some(local.pack_source(&next)?))?;
    service.require_fast_forward(first.as_str(), second.as_str())?;
    Ok(())
}

#[test]
fn a_manifest_that_is_too_large_is_not_read() {
    for name in ["services/a/tl.toml", "libs/audio/tl.toml"] {
        let dir = monorepo(AUDIO);
        let a = dir.path().join("services/a");
        let repo = GitRepository::open(&a).unwrap();
        write(dir.path(), name, "#".repeat((8 << 20) + 1));
        for refused in [repo.fingerprint(&a.join(".tensorlane")).map(drop), snapshot(&a).map(drop)] {
            assert!(refused.unwrap_err().to_string().contains("tl.toml is larger than 8 MiB"), "{name}");
        }
    }
}

#[test]
fn a_committed_manifest_that_is_too_large_is_refused() {
    let dir = monorepo(AUDIO);
    let a = dir.path().join("services/a");
    let small = std::fs::read_to_string(a.join("tl.toml")).unwrap();
    let padded = |size: usize| format!("{small}{}", "#".repeat(size - small.len()));
    write(dir.path(), "services/a/tl.toml", padded(8 << 20));
    commit(dir.path());
    assert!(matches!(snapshot(&a).unwrap(), Preview::Commit(_)), "the largest that is read");
    write(dir.path(), "services/a/tl.toml", padded((8 << 20) + 1));
    commit(dir.path());
    // What is on disk by now is small again.
    write(dir.path(), "services/a/tl.toml", small);
    let refused = snapshot(&a).unwrap_err();
    assert!(refused.to_string().contains("the committed tl.toml is larger than 8 MiB"), "{refused}");
}
