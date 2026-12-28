//! The scan's dependency map and Impact: plans of a consumer against an
//! upstream checkout through an in-memory `[deps.override]`.
use std::{
    fs,
    path::{Path, PathBuf},
};
use tl_api::{Plan, Selection, Target};
use tl_coord::{DependencyCache, Project, ScannedProject, dependency_map};
use tl_core::{Map, Result};
use tl_pack::Scoped;
use tl_repo::{GitRepository, git_commands_on_this_thread};
use tl_run::Caller;
use tl_storage::Local;
use tl_store::Store;

fn catalog() -> (tempfile::TempDir, Store<Local>) {
    let root = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(root.path().join("objects"), 4, 128 << 20).unwrap();
    let store = Store::create(root.path().join("catalog"), local).unwrap();
    (root, store)
}

const UP: &str = "https://github.com/example/audio_prep";
const ASR: &str = "https://github.com/example/speech_asr";

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid"])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn checkout(parent: &Path, name: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = parent.join(name);
    fs::create_dir(&dir).unwrap();
    git(&dir, &["init", "-q", "-b", "main"]);
    fs::write(dir.join(".gitignore"), ".tensorlane/\ntl.local.toml\n").unwrap();
    for (file, text) in files {
        fs::write(dir.join(file), text).unwrap();
    }
    git(&dir, &["add", "-A"]);
    git(&dir, &["commit", "-qm", "initial"]);
    dir
}

fn commit(dir: &Path, file: &str, text: &str) -> String {
    fs::write(dir.join(file), text).unwrap();
    git(dir, &["commit", "-qam", "change"]);
    git(dir, &["rev-parse", "HEAD"])
}

/// A consumer of `url` locked at `sha`, fetching through Git's `insteadOf`.
fn consumer(parent: &Path, name: &str, url: &str, sha: &str, upstream: Option<&Path>) -> PathBuf {
    let pin = format!("[deps.up]\ngit='{url}'\nrev='main'\n");
    let tlane = "import \"@up/pipeline.tlane\" as up\nlet rows=up.samples\n";
    let dir = checkout(
        parent,
        name,
        &[("tl.toml", &pin), ("tl.lock", &format!("{pin}sha='{sha}'\n")), ("pipeline.tlane", tlane)],
    );
    if let Some(upstream) = upstream {
        git(&dir, &["config", &format!("url.file://{}.insteadOf", upstream.display()), url]);
    }
    dir
}

#[test]
fn the_map_links_scanned_projects_and_flags_old_pins_and_overrides() {
    let scan = tempfile::tempdir().unwrap();
    let up = checkout(scan.path(), "audio_prep", &[("pipeline.tlane", "let samples=[1]\n")]);
    let first = git(&up, &["rev-parse", "HEAD"]);
    commit(&up, "pipeline.tlane", "let samples=[1,2]\n");
    let head = commit(&up, "pipeline.tlane", "let samples=[1,2,3]\n");
    // Matched through the consumer's URL rewrite to the upstream checkout.
    let old = consumer(scan.path(), "speech_asr", UP, &first, Some(&up));
    let current = consumer(scan.path(), "speaker_id", UP, &head, Some(&up));
    fs::write(current.join("tl.local.toml"), "[deps.override]\nup = { path = \"../audio_prep\" }\n").unwrap();
    // Matched by the upstream's own remote, without any rewrite.
    git(&old, &["remote", "add", "origin", &format!("{ASR}.git")]);
    // A clean run of the pinned commit, as `tl run` records it.
    let tree = git(&up, &["rev-parse", &format!("{first}^{{tree}}")]);
    let run = git(&up, &["commit-tree", &tree, "-p", &first, "-m", "Tensorlane-Run: r1"]);
    git(&up, &["update-ref", "refs/tl/runs/r1", &run]);
    let report = consumer(scan.path(), "eval_report", ASR, &git(&old, &["rev-parse", "HEAD"]), None);
    // A rewrite to a checkout outside the scan still matches by remote.
    git(&up, &["remote", "add", "origin", UP]);
    let elsewhere = tempfile::tempdir().unwrap();
    let copied = consumer(scan.path(), "copied", UP, &head, Some(elsewhere.path()));
    let orphan = consumer(scan.path(), "orphan", "https://github.com/example/elsewhere", &head, None);
    let names = ["audio_prep", "speech_asr", "speaker_id", "eval_report", "orphan", "copied"];
    let roots = [&up, &old, &current, &report, &orphan, &copied];
    let projects: Vec<_> = names
        .iter()
        .zip(roots)
        .map(|(name, root)| ScannedProject { name: (*name).into(), root: root.clone() })
        .collect();
    let before = fs::read_dir(scan.path()).unwrap().count();

    let found = dependency_map(&projects);
    let edge = |from: &str| found.edges.iter().find(|e| e.from == from).unwrap();
    let behind = edge("speech_asr");
    assert_eq!(
        (behind.to.as_deref(), behind.kind, behind.lag, behind.newer),
        (Some("audio_prep"), "pin", "behind", Some(2))
    );
    assert_eq!(behind.sha.as_deref(), Some(first.as_str()));
    assert_eq!(behind.runs, [run.as_str()], "the history names the pin by its run commit");
    let dev = edge("speaker_id");
    assert_eq!((dev.to.as_deref(), dev.kind, dev.lag), (Some("audio_prep"), "dev", "unknown"));
    let remote = edge("eval_report");
    assert_eq!((remote.to.as_deref(), remote.lag, remote.newer), (Some("speech_asr"), "current", Some(0)));
    let outside = edge("orphan");
    assert_eq!((outside.to.as_deref(), outside.lag, outside.newer), (None, "unknown", None));

    let moved = edge("copied");
    assert_eq!((moved.to.as_deref(), moved.lag, moved.newer), (Some("audio_prep"), "current", Some(0)));
    let summary = |name: &str| found.projects.iter().find(|p| p.name == name).unwrap();
    assert_eq!((summary("audio_prep").used_by, summary("audio_prep").behind), (3, Some(0)));
    assert_eq!((summary("speech_asr").behind, summary("speech_asr").used_by), (Some(1), 1));
    assert_eq!(summary("eval_report").behind, Some(0));
    // A pin that cannot be compared is not reported as up to date.
    assert_eq!(summary("orphan").behind, None);
    assert!(found.projects.iter().all(|p| p.error.is_none()), "{:?}", found.projects);
    let json = found.json();
    assert_eq!(json["edges"].as_array().unwrap().len(), 5, "{json}");
    // Mapping reads only: no store, lock or local settings appear.
    assert_eq!(fs::read_dir(scan.path()).unwrap().count(), before);
    assert!(roots.iter().all(|r| !r.join(".tensorlane").exists()));
    assert!(!old.join("tl.local.toml").exists());
}

/// The overview lists every few seconds: an unchanged scan must answer from
/// file stats alone, and each change must still reach the answer.
#[test]
fn an_unchanged_scan_maps_without_starting_git() {
    let scan = tempfile::tempdir().unwrap();
    let up = checkout(scan.path(), "audio_prep", &[("pipeline.tlane", "let samples=[1]\n")]);
    let first = git(&up, &["rev-parse", "HEAD"]);
    commit(&up, "pipeline.tlane", "let samples=[1,2]\n");
    let old = consumer(scan.path(), "speech_asr", UP, &first, Some(&up));
    let plain = checkout(scan.path(), "notes", &[("README", "no deps\n")]);
    let projects: Vec<_> = [("audio_prep", &up), ("speech_asr", &old), ("notes", &plain)]
        .into_iter()
        .map(|(name, root)| ScannedProject { name: name.into(), root: root.clone() })
        .collect();
    let cache = DependencyCache::default();
    let lag = |found: &tl_coord::DependencyMap| {
        let edge = &found.edges[0];
        (edge.lag, edge.newer, edge.runs.len())
    };

    let cold = cache.map(&projects);
    assert_eq!(lag(&cold), ("behind", Some(1), 0));
    let started = git_commands_on_this_thread();
    let warm = cache.map(&projects);
    assert_eq!(git_commands_on_this_thread(), started, "a warm map starts no Git process");
    assert_eq!(warm.json(), cold.json());

    // A new upstream commit, a run of the pin and a new lock each recompute.
    commit(&up, "pipeline.tlane", "let samples=[1,2,3]\n");
    let moved = cache.map(&projects);
    assert!(git_commands_on_this_thread() > started);
    assert_eq!(lag(&moved), ("behind", Some(2), 0));
    let tree = git(&up, &["rev-parse", &format!("{first}^{{tree}}")]);
    let run = git(&up, &["commit-tree", &tree, "-p", &first, "-m", "Tensorlane-Run: r1"]);
    git(&up, &["update-ref", "refs/tl/runs/r1", &run]);
    assert_eq!(lag(&cache.map(&projects)), ("behind", Some(2), 1));
    let head = git(&up, &["rev-parse", "HEAD"]);
    let pin = format!("[deps.up]\ngit='{UP}'\nrev='main'\n");
    fs::write(old.join("tl.lock"), format!("{pin}sha='{head}'\n")).unwrap();
    assert_eq!(lag(&cache.map(&projects)), ("current", Some(0), 0));
    let settled = git_commands_on_this_thread();
    cache.map(&projects);
    assert_eq!(git_commands_on_this_thread(), settled);
}

/// Every file outside `.git`, with its bytes, plus every ref.
fn snapshot(dir: &Path) -> (Vec<(PathBuf, Vec<u8>)>, String) {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in fs::read_dir(next).unwrap().flatten() {
            let path = entry.path();
            if path.file_name().is_some_and(|n| n == ".git") {
                continue;
            }
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push((path.clone(), fs::read(&path).unwrap()));
            }
        }
    }
    files.sort();
    (files, git(dir, &["for-each-ref"]))
}

#[tokio::test]
async fn impact_plans_against_an_upstream_checkout_without_writing_files() -> Result<()> {
    let scan = tempfile::tempdir().unwrap();
    let up = checkout(scan.path(), "audio_prep", &[("pipeline.tlane", "let samples=[1,2]\n")]);
    let sha = git(&up, &["rev-parse", "HEAD"]);
    let dir = consumer(scan.path(), "speech_asr", UP, &sha, Some(&up));
    // As `tl check --update-lock` does: the pinned commit under its keep-ref.
    tl_repo::WorkingTree::discover(&dir)?.pin(UP, "main")?;
    let (storage, store) = catalog();
    let project = Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?;
    let caller = Caller::unlimited("owner", store.store().clone());
    let checkouts = Map::from([("up".to_owned(), up.clone())]);
    let hash = |answer: &serde_json::Value| -> String {
        let plans = answer["plans"].as_array().unwrap();
        assert_eq!(plans.len(), 1, "{answer}");
        assert_eq!(plans[0]["file"], "pipeline.tlane");
        let nodes = plans[0]["summary"]["nodes"].as_array().unwrap_or_else(|| panic!("{answer}"));
        assert!(nodes.iter().any(|n| n["name"] == "@up/pipeline.tlane:samples"), "{answer}");
        plans[0]["summary"]["plan_hash"].as_str().unwrap().to_owned()
    };
    let clean = hash(&project.impact(&caller, "main".into(), checkouts.clone()).await?);

    // An uncommitted upstream edit is exactly what Impact previews.
    fs::write(up.join("pipeline.tlane"), "let samples=[1,2,3]\n").unwrap();
    let (consumer_before, upstream_before) = (snapshot(&dir), snapshot(&up));
    let storage_before: Vec<_> =
        fs::read_dir(storage.path()).unwrap().flatten().map(|e| e.file_name()).collect();
    let edited = hash(&project.impact(&caller, "main".into(), checkouts.clone()).await?);
    assert_ne!(edited, clean, "the override reads the checkout's working tree");
    assert_eq!(snapshot(&dir), consumer_before, "consumer checkout changed");
    assert_eq!(snapshot(&up), upstream_before, "upstream checkout changed");
    assert!(!dir.join("tl.local.toml").exists());
    let storage_after: Vec<_> =
        fs::read_dir(storage.path()).unwrap().flatten().map(|e| e.file_name()).collect();
    assert_eq!(storage_after, storage_before, "a preview never archives overrides");
    assert!(!storage.path().join("overrides").exists());

    // The ordinary plan of the consumer still uses its lock.
    let none = |_: &dyn tl_source::Vfs| Ok(Default::default());
    let source = GitRepository::open(&dir)?.proposal(storage.path(), false, none)?.0;
    let plain = project
        .plan(
            &caller,
            Plan {
                source,
                overrides: Map::new(),
                selection: Selection {
                    target: Target::File { path: "pipeline.tlane".into(), names: Vec::new() },
                    from_ref: None,
                    cache: None,
                },
                branch: Some("main".into()),
                local_branch: None,
                user_branch: None,
                locked: false,
            },
        )
        .await?;
    assert_ne!(plain.plan_hash, edited);
    // Only owner-chosen absolute checkouts; an unauthorized caller gets nothing.
    let relative = Map::from([("up".to_owned(), PathBuf::from("../audio_prep"))]);
    assert!(project.impact(&caller, "main".into(), relative).await.is_err());
    let stranger = Caller::unlimited(String::new(), store.store().clone());
    assert!(project.impact(&stranger, "main".into(), checkouts).await.is_err());
    Ok(())
}
