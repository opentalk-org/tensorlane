//! The changed-file list and per-file hunks read the same `git diff-tree`
//! as the `tl diff` patch: counts and hunk lines must match that patch.
mod support;
use support::*;
use tl_repo::{ChangedFile, Content, EMPTY_TREE, GitRepository, Patch};
use tl_run::GitRevision;

fn rev(sha: &str) -> GitRevision {
    GitRevision::parse(sha).unwrap()
}

fn patch(repo: &GitRepository, revisions: [GitRevision; 2]) -> String {
    let mut text = String::new();
    repo.compare_revisions(revisions, repo, |line| {
        text.push_str(&line);
        Ok(())
    })
    .unwrap();
    text
}

#[test]
fn files_and_hunks_agree_with_the_full_patch() {
    let dir = checkout();
    let root = dir.path();
    let body: String = (1..=40).map(|i| format!("line {i}\n")).collect();
    write(root, "flow.tlane", "let a = [1, 2]\nlet b = [3]\n");
    write(root, "ops/train.py", &body);
    write(root, "ops/old_name.py", "def f():\n    return 1\n# a stable body\n# that git can match\n");
    write(root, "notes.md", "not a source");
    write(root, "data.lock", [0u8, 1, 2, 3]);
    let first = rev(&commit(root));
    write(root, "flow.tlane", "let a = [1, 2]\nlet b = [3, 4]\nlet c = 5\n");
    write(root, "ops/train.py", body.replace("line 5\n", "line five\n").replace("line 30\n", ""));
    std::fs::rename(root.join("ops/old_name.py"), root.join("ops/new_name.py")).unwrap();
    write(root, "ops/added.rs", "fn main() {}\n");
    write(root, "notes.md", "still not a source");
    write(root, "data.lock", [0u8, 1, 2, 4]);
    let second = rev(&commit(root));
    let repo = GitRepository::open(root).unwrap();

    let (files, truncated) = repo.changed_files([first.clone(), second.clone()], &repo, 100).unwrap();
    assert!(!truncated);
    let file =
        |path: &str| files.iter().find(|f| f.path == path).unwrap_or_else(|| panic!("{path}: {files:?}"));
    // Every changed file is listed; the patch of `tl diff` covers the sources.
    assert_eq!(files.len(), 6, "{files:?}");
    assert_eq!(file("notes.md").status, 'M');
    assert_eq!(
        *file("flow.tlane"),
        ChangedFile {
            path: "flow.tlane".into(),
            old_path: None,
            status: 'M',
            added: Some(2),
            removed: Some(1)
        }
    );
    assert_eq!((file("ops/train.py").added, file("ops/train.py").removed), (Some(1), Some(2)));
    assert_eq!(file("ops/new_name.py").status, 'R');
    assert_eq!(file("ops/new_name.py").old_path.as_deref(), Some("ops/old_name.py"));
    assert_eq!(file("ops/added.rs").status, 'A');
    assert_eq!((file("data.lock").added, file("data.lock").removed), (None, None));

    // Each file's hunks, concatenated, are the body lines of the `tl diff` patch.
    let whole = patch(&repo, [first.clone(), second.clone()]);
    let bodies: Vec<&str> = whole
        .lines()
        .filter(|l| l.starts_with([' ', '+', '-', '\\']) && !l.starts_with("+++ ") && !l.starts_with("--- "))
        .collect();
    let mut joined = Vec::new();
    for f in files.iter().filter(|f| f.path != "notes.md") {
        let mut paths = vec![f.path.as_str()];
        paths.extend(f.old_path.as_deref());
        let page = repo.file_patch([first.clone(), second.clone()], &repo, &paths, 0, 10_000).unwrap();
        assert_eq!(page.binary, f.added.is_none(), "{}", f.path);
        assert_eq!(page.next, None);
        let lines: Vec<String> = page.hunks.iter().flat_map(|h| h.lines.clone()).collect();
        let added = lines.iter().filter(|l| l.starts_with('+')).count() as u64;
        assert_eq!(Some(added), f.added.or(Some(0)), "{}", f.path);
        joined.extend(lines);
    }
    let mut expected: Vec<String> = bodies.iter().map(|l| l.to_string()).collect();
    expected.sort();
    joined.sort();
    assert_eq!(joined, expected);

    // Hunk starts are 1-based line numbers of each side.
    let train =
        repo.file_patch([first.clone(), second.clone()], &repo, &["ops/train.py"], 0, 10_000).unwrap();
    assert_eq!((train.hunks[0].old_start, train.hunks[0].new_start), (2, 2));
    assert_eq!(train.hunks[0].lines[3], "-line 5");
    assert_eq!(train.hunks[1].lines.iter().filter(|l| l.starts_with('-')).count(), 1);
}

#[test]
fn pages_split_hunks_and_continue_where_they_stopped() {
    let dir = checkout();
    let root = dir.path();
    write(root, "a.py", "");
    let first = rev(&commit(root));
    let text: String = (1..=25).map(|i| format!("x = {i}\n")).collect();
    write(root, "a.py", &text);
    let second = rev(&commit(root));
    let repo = GitRepository::open(root).unwrap();
    let page = |from| repo.file_patch([first.clone(), second.clone()], &repo, &["a.py"], from, 10).unwrap();
    let one = page(0);
    assert_eq!(one.next, Some(10));
    assert_eq!(one.hunks[0].new_start, 1);
    let two = page(10);
    assert_eq!(two.next, Some(20));
    assert_eq!(two.hunks[0].new_start, 11, "{two:?}");
    assert_eq!(two.hunks[0].lines[0], "+x = 11");
    let three = page(20);
    assert_eq!(three.next, None);
    assert_eq!(three.hunks[0].lines.len(), 5);
}

#[test]
fn a_root_commit_compares_with_the_empty_tree() {
    let dir = checkout();
    let root = dir.path();
    write(root, "flow.tlane", "let a = [1]\n");
    let only = rev(&commit(root));
    let repo = GitRepository::open(root).unwrap();
    let empty = rev(EMPTY_TREE);
    let (files, _) = repo.changed_files([empty.clone(), only.clone()], &repo, 10).unwrap();
    assert_eq!(files[0].status, 'A');
    let page = repo.file_patch([empty.clone(), only.clone()], &repo, &["flow.tlane"], 0, 100).unwrap();
    assert_eq!(
        page,
        Patch {
            binary: false,
            hunks: vec![tl_repo::Hunk {
                old_start: 1,
                new_start: 1,
                lines: vec!["+let a = [1]".into()],
                words: vec![]
            }],
            next: None
        }
    );
    assert_eq!(repo.content(&only, "flow.tlane", 1 << 20).unwrap(), Content::Text("let a = [1]\n".into()));
    assert_eq!(repo.content(&empty, "flow.tlane", 1 << 20).unwrap(), Content::Absent);
    assert_eq!(repo.content(&only, "flow.tlane", 4).unwrap(), Content::Opaque { bytes: 12 });
}

#[test]
fn the_file_list_is_capped_and_says_so() {
    let dir = checkout();
    let root = dir.path();
    write(root, "keep.py", "");
    let first = rev(&commit(root));
    for i in 0..5 {
        write(root, &format!("m{i}.py"), "x = 1\n");
    }
    let second = rev(&commit(root));
    let repo = GitRepository::open(root).unwrap();
    let (files, truncated) = repo.changed_files([first, second], &repo, 3).unwrap();
    assert_eq!(files.len(), 3);
    assert!(truncated);
    assert!(files.iter().all(|f| f.added == Some(1)));
}
