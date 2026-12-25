mod support;

use support::*;
use tl_core::{Map, Result, Set};
use tl_repo::{Dependency, GitRepository, Preview, WorkingTree};
use tl_run::GitRevision;
use tl_source::Vfs;

fn dependency(sha: &str) -> Dependency {
    Dependency { git: "git".into(), revision: GitRevision::parse(sha).unwrap(), path: None }
}

// Keep the Git adapter tests independent of the language's TOML schema.
// Each listing is read directly from the repository currently being mounted.
fn pins(_: &str, view: &dyn Vfs) -> Result<Map<String, Dependency>> {
    assert!(!view.paths().iter().any(|name| name.starts_with('@')));
    let mut pins = Map::new();
    for pair in view.text("pins")?.lines() {
        let (alias, revision) = pair.split_once(' ').unwrap();
        pins.insert(alias.into(), dependency(revision));
    }
    Ok(pins)
}

#[test]
fn nested_paths_and_blob_ids_are_exact_across_a_diamond_and_an_archive() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    write(root, "data", "child");
    write(root, "pins", "");
    let child = commit(root);
    let blob = git(root, &["rev-parse", "HEAD:data"]);
    write(root, "data", "parent");
    write(root, "pins", format!("aux {child}\nother {child}"));
    let parent = commit(root);
    write(root, "data", "caller");
    write(root, "pins", format!("dep {parent}\naux {child}"));
    let revision = GitRevision::parse(&commit(root))?;
    let mut working = WorkingTree::discover(root)?;
    let mut visited = vec![];
    working.mount_project(true, |prefix, view| {
        visited.push(prefix.to_string());
        pins(prefix, view)
    })?;
    assert_eq!(visited, ["", "@aux/", "@dep/", "@dep/@aux/", "@dep/@other/"]);
    let paths = [
        "@aux/data",
        "@aux/pins",
        "@dep/@aux/data",
        "@dep/@aux/pins",
        "@dep/@other/data",
        "@dep/@other/pins",
        "@dep/data",
        "@dep/pins",
        "data",
        "pins",
    ];
    assert_eq!(working.paths(), paths);
    let repo = GitRepository::open(root)?;
    write(root, "data", "changed");
    write(root, "pins", "");
    let archived = repo.at_preview(&Preview::Commit(revision))?;
    let direct = pins("", &archived)?;
    let view = repo.mount_preview(archived, &direct, &Map::new(), pins)?;
    assert_eq!(view.paths(), paths);
    assert_eq!(view.text("data")?, "caller");
    assert_eq!(view.text("@dep/data")?, "parent");
    for name in ["@aux/data", "@dep/@aux/data", "@dep/@other/data"] {
        assert!(working.contains(name));
        assert_eq!(working.text(name)?, "child");
        assert_eq!(view.text(name)?, "child");
        assert_eq!(view.blob_id(name), Some(blob.as_str()));
    }
    for name in ["@dep/@aux/../data", "@dep/@none/data", "@dep//@aux/data"] {
        assert!(!working.contains(name));
        assert!(view.read(name).is_err());
        assert!(view.blob_id(name).is_none());
    }
    assert!(git(root, &["for-each-ref", "refs/tl/runs"]).is_empty());
    Ok(())
}

#[test]
fn a_shared_leaf_can_be_reached_again_after_leaving_its_first_parent() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    write(root, "data", "item");
    write(root, "pins", "");
    let leaf = commit(root);
    write(root, "pins", format!("leaf {leaf}"));
    let branch = commit(root);
    write(root, "pins", format!("left {branch}\nright {branch}"));
    let joined = commit(root);
    write(root, "pins", format!("dep {joined}"));
    let mut tree = WorkingTree::discover(root)?;
    tree.mount_project(true, pins)?;
    for path in ["@dep/@left/@leaf/data", "@dep/@right/@leaf/data"] {
        assert_eq!(tree.text(path)?, "item");
    }
    Ok(())
}

#[test]
fn cycles_and_missing_children_leave_the_original_view_unmounted() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    write(root, "data", "value");
    let id = commit(root);
    let mut tree = WorkingTree::discover(root)?;
    let mut calls = 0;
    let failure = tree.mount_project(false, |_, _| {
        calls += 1;
        assert!(calls <= 2, "reopened a cyclic commit");
        Ok(Map::from([("child".into(), dependency(&id))]))
    });
    assert!(failure.unwrap_err().to_string().contains("cyclic dependency"));
    assert_eq!(tree.paths(), ["data"]);
    let absent = "a".repeat(40);
    let failure = tree.mount_project(false, |prefix, _| {
        let id = if prefix.is_empty() { &id } else { &absent };
        Ok(Map::from([("child".into(), dependency(id))]))
    });
    assert!(failure.unwrap_err().to_string().contains("missing or invalid commit"));
    assert_eq!(tree.paths(), ["data"]);
    Ok(())
}

#[test]
fn an_override_freezes_its_child_lock_and_uses_only_its_own_object_database() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    write(root, "data", "caller");
    write(root, "pins", "");
    let base = commit(root);
    let other = checkout();
    write(other.path(), "data", "nested");
    write(other.path(), "pins", "");
    let child = commit(other.path());
    write(other.path(), "data", "override");
    write(other.path(), "pins", format!("aux {child}"));
    write(other.path(), "tl.local.toml", "invalid private settings");
    write(root, "tl.local.toml", format!("[deps.override]\ndep={{path={:?}}}", other.path()));
    let repo = GitRepository::open(root)?;
    let declared = |_: &dyn Vfs| Ok(Set::from(["dep".to_owned()]));
    let (source, proposed) = repo.proposal(root, false, declared)?;
    let direct = Map::from([("dep".to_owned(), dependency(&base))]);
    write(other.path(), "data", "changed");
    write(other.path(), "pins", format!("aux {base}"));
    let view = repo.mount_preview(repo.at_preview(&source)?, &direct, &proposed, pins)?;
    assert_eq!(view.text("@dep/data")?, "override");
    assert_eq!(view.text("@dep/@aux/data")?, "nested");
    assert!(!view.paths().iter().any(|name| name.ends_with("tl.local.toml")));
    let (source, proposed) = repo.proposal(root, false, declared)?;
    assert!(repo.mount_preview(repo.at_preview(&source)?, &direct, &proposed, pins).is_err());
    Ok(())
}

#[test]
fn check_and_preview_validate_all_local_overrides_before_opening_a_path() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    write(root, "item", "caller");
    let base = commit(root);
    let repo = GitRepository::open(root)?;
    let declared = |_: &dyn Vfs| Ok(Set::from(["dep".to_owned()]));
    for (settings, locked, message) in [
        ("deps=7", false, "local deps table"),
        ("[deps]\noverride=42", false, "invalid deps.override"),
        ("[deps.override]\ndep={path=''}", false, "checkout path"),
        ("[deps.override]\ndep={path=0}", false, "checkout path"),
        ("[deps.override]\ndep={other='missing'}", false, "checkout path"),
        ("[deps.override]\ndep={path='missing',store=false}", false, "local path"),
        ("[deps.override]\ndep={path='missing',store=''}", false, "local path"),
        ("[deps.override]\ndep={path='missing',store='store'}", true, "incompatible with --locked"),
        ("[deps.override]\ndep={path='missing'}", true, "incompatible with --locked"),
        ("[deps.override]\ndep={path='missing'}\nother={path='missing'}", false, "undeclared"),
    ] {
        write(root, "tl.local.toml", settings);
        let proposal = repo.proposal(root, locked, declared);
        let mut tree = WorkingTree::discover(root)?;
        let mount = tree.mount_project(locked, |_, _| Ok(Map::from([("dep".into(), dependency(&base))])));
        for error in [proposal.unwrap_err(), mount.unwrap_err()] {
            assert!(error.to_string().contains(message), "{settings} yielded {error}");
        }
        assert_eq!(tree.paths(), ["item"]);
    }
    Ok(())
}

#[test]
fn an_assignment_counts_prefixes_and_files_at_the_exact_byte_limits() -> Result<()> {
    let dir = checkout();
    let root = dir.path();
    for i in 0..16 {
        write(root, &format!("{i:03}"), "x");
    }
    let exact = commit(root);
    // One qualified prefix, one three-byte URL and one full commit ID use
    // exactly 1 MiB. Replacing the URL with a file name does the same.
    let len = (1 << 20) - 2 - 3 - 40;
    let load = |name_len: usize, hash: &str| {
        let mut tree = WorkingTree::discover(root)?;
        let result = tree.mount_project(true, |prefix, _| {
            if prefix.is_empty() {
                Ok(Map::from([("x".repeat(name_len), dependency(hash))]))
            } else {
                Ok(Map::new())
            }
        });
        if result.is_err() {
            assert!(!tree.paths().iter().any(|p| p.starts_with('@')));
        }
        result
    };
    load(len - 1, &exact)?;
    load(len, &exact)?;
    assert!(load(len + 1, &"a".repeat(40)).unwrap_err().to_string().contains("pins exceed"));
    std::fs::rename(root.join("000"), root.join("0000")).unwrap();
    let over = commit(root);
    assert!(load(len, &over).unwrap_err().to_string().contains("files exceed"));
    // The local name alone fits. Counting an ancestor prefix twice exceeds
    // the budget before attempting to open a nonexistent child commit.
    let mut tree = WorkingTree::discover(root)?;
    let result = tree.mount_project(true, |prefix, _| {
        let pair = if prefix.is_empty() {
            ("parent".to_owned(), dependency(&exact))
        } else {
            ("x".repeat(len - 51), dependency(&"a".repeat(40)))
        };
        Ok(Map::from([pair]))
    });
    assert!(result.unwrap_err().to_string().contains("pins exceed"));
    Ok(())
}
