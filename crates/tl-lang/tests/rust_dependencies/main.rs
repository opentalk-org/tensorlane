#[path = "../fixtures/mod.rs"]
mod fixtures;
mod reachability;
mod virtual_root;

use fixtures::no_sql;
use tl_core::Result;
use tl_lang::Frontend;
use tl_source::{InMemoryVfs, Vfs};

const WORKSPACE: &str = r#"
[workspace]
members = ["crates/*"]
resolver = "3"

[workspace.dependencies]
math = { package = "real_math", path = "crates/math", features = ["fast"] }
builder = { path = "crates/builder" }
extra = { path = "crates/extra" }
"#;

const ENTRY: &str = r#"
[package]
name = "app"
version = "1.0.0"
edition = "2024"
[dependencies]
math.workspace = true
[build-dependencies]
builder = { workspace = true }
"#;

fn project() -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "from \"lib/crates/app/src/lib.rs\" import f\nlet rows=[1,2] let out=f(rows)");
    repo.add("lib/Cargo.toml", WORKSPACE);
    repo.add("lib/Cargo.lock", "version = 4");
    repo.add("lib/crates/app/Cargo.toml", ENTRY);
    repo.add("lib/crates/app/src/lib.rs", "pub fn f(x:i64)->i64 { math::compute(x) }");
    repo.add("lib/crates/app/build.rs", "fn main() { builder::configure() }");
    for (dir, package, manifest, body) in [
        (
            "math",
            "real_math",
            "[dependencies]\nbase = { path = '../base' }\n[features]\nfast = []",
            "pub fn compute(x:i64)->i64 { base::step(x) }",
        ),
        ("base", "base", "", "pub fn step(x:i64)->i64 { x + 1 }"),
        ("builder", "builder", "", "pub fn configure() {}"),
        ("extra", "extra", "", "pub fn other() {}"),
    ] {
        repo.add(
            &format!("lib/crates/{dir}/Cargo.toml"),
            format!("[package]\nname='{package}'\nversion='1.0.0'\nedition='2024'\n{manifest}"),
        );
        repo.add(&format!("lib/crates/{dir}/src/lib.rs"), body);
    }
    repo
}

fn hash(repo: &InMemoryVfs) -> Result<String> {
    let checked = Frontend::new(no_sql).compile(repo)?;
    let node = &checked.names.tables["main.tlane:out"].row.node;
    Ok(checked.graph.nodes[node].op_hash.clone())
}

#[test]
fn workspace_members_bind_only_reached_dependencies_and_their_lock() -> Result<()> {
    let initial = project();
    let original = hash(&initial)?;
    let mut frontend = Frontend::new(no_sql);
    frontend.compile(&initial)?;
    for (path, changed) in [
        ("lib/crates/math/src/lib.rs", "pub fn compute(x:i64)->i64 { base::step(x) + 1 }"),
        ("lib/crates/base/src/lib.rs", "pub fn step(x:i64)->i64 { x - 1 }"),
        ("lib/crates/builder/src/lib.rs", "pub fn configure() { println!(\"cargo::rustc-cfg=fast\") }"),
        ("lib/Cargo.lock", "version = 3"),
        ("lib/Cargo.toml", &WORKSPACE.replace("[\"fast\"]", "[]")),
    ] {
        let mut repo = initial.clone();
        repo.add(path, changed);
        let clean = hash(&repo)?;
        assert_ne!(original, clean, "missed reached input {path}");
        let warm = frontend.compile(&repo)?;
        assert_eq!(clean, warm.graph.nodes[&warm.names.tables["main.tlane:out"].row.node].op_hash);
    }
    let mut unrelated = initial.clone();
    unrelated.add("lib/crates/extra/src/lib.rs", "pub fn unrelated() {}");
    assert_eq!(original, hash(&unrelated)?);
    unrelated.add("lib/Cargo.toml", WORKSPACE.replace("extra = { path = \"crates/extra\" }", "extra = '2'"));
    assert_eq!(original, hash(&unrelated)?);
    Ok(())
}

#[test]
fn inherited_paths_are_resolved_at_the_workspace_and_checked_for_containment() -> Result<()> {
    let original = project();
    let mut missing = original.clone();
    missing.0.remove("lib/crates/math/Cargo.toml");
    let err = hash(&missing).unwrap_err().to_string();
    assert!(err.contains("lib/crates/math/Cargo.toml"), "{err}");

    for (from, to, reason) in [
        ("math =", "different =", "math"),
        ("crates/math", "../../outside", "escapes repository"),
        ("crates/math", "../@dep/other", "crosses repository mount"),
    ] {
        let mut repo = original.clone();
        repo.add("lib/Cargo.toml", WORKSPACE.replace(from, to));
        let err = hash(&repo).unwrap_err().to_string();
        assert!(err.contains(reason), "{err}");
    }
    Ok(())
}

#[test]
fn inherited_target_dependencies_and_explicit_workspace_have_the_same_boundary() -> Result<()> {
    let mut repo = project();
    let manifest = ENTRY.replace("[dependencies]", "workspace = '../..'\n[target.'cfg(unix)'.dependencies]");
    repo.add("lib/crates/app/Cargo.toml", manifest);
    let original = hash(&repo)?;
    repo.add("lib/crates/math/src/lib.rs", "pub fn compute(x:i64)->i64 { x }");
    assert_ne!(original, hash(&repo)?);
    let path = "lib/crates/app/Cargo.toml";
    repo.add(path, repo.text(path)?.replace("../..", "../../../.."));
    assert!(hash(&repo).unwrap_err().to_string().contains("escapes repository"));
    Ok(())
}

#[test]
fn root_and_mounted_workspaces_never_resolve_outside_their_own_tree() -> Result<()> {
    for mount in ["", "@dep/"] {
        let mut repo = InMemoryVfs::default();
        if !mount.is_empty() {
            let pin = "[deps.dep]\ngit='https://github.com/example/lib'\nrev='v1'";
            repo.add("tl.toml", pin);
            repo.add("tl.lock", format!("{pin}\nsha='{}'", "1".repeat(40)));
        }
        for (file, bytes) in project().0 {
            if let Some(path) = file.strip_prefix("lib/") {
                repo.add(&format!("{mount}{path}"), bytes);
            }
        }
        repo.add(
            "main.tlane",
            format!("from \"{mount}crates/app/src/lib.rs\" import f\nlet rows=[1,2] let out=f(rows)"),
        );
        let initial = hash(&repo)?;
        repo.add(&format!("{mount}crates/base/src/lib.rs"), "pub fn step(x:i64)->i64 { 2*x }");
        assert_ne!(initial, hash(&repo)?);
        for (path, reason) in [
            ("../other", "escapes repository"),
            ("@other/base", "crosses repository mount"),
            ("./.git/private", "repository-relative"),
        ] {
            repo.add(&format!("{mount}Cargo.toml"), WORKSPACE.replace("crates/math", path));
            let err = hash(&repo).unwrap_err().to_string();
            assert!(err.contains(reason), "{mount}{path}: {err}");
        }
    }
    Ok(())
}

#[test]
fn root_package_inherits_its_own_workspace_settings_without_reaching_other_members() -> Result<()> {
    let mut repo = project();
    let manifest = format!(
        "{WORKSPACE}\n[workspace.package]\nedition='2024'\n[package]\nname='app_root'\n\
        version='1.0.0'\nedition.workspace=true\n[dependencies]\nmath.workspace=true"
    );
    repo.add("main.tlane", "from \"lib/src/lib.rs\" import f\nlet rows=[1,2] let out=f(rows)");
    repo.add("lib/Cargo.toml", manifest.as_str());
    repo.add("lib/src/lib.rs", "pub fn f(x:i64)->i64 { math::compute(x) }");
    let initial = hash(&repo)?;
    repo.add("lib/crates/extra/src/lib.rs", "pub fn ignored() {}");
    assert_eq!(initial, hash(&repo)?);
    repo.add("lib/Cargo.toml", manifest.replace("edition='2024'", "edition='2021'"));
    assert_ne!(initial, hash(&repo)?);
    Ok(())
}

const PATCHES: &str = r#"
[workspace]
members = ["app"]
exclude = ["vendor/*"]
resolver = "3"

[patch.crates-io]
real_math = { path = "vendor/real_math" }
unused = { path = "vendor/unused" }

[profile.release]
debug-assertions = false
"#;

fn patched_project(root_package: bool) -> InMemoryVfs {
    let mut repo = InMemoryVfs::default();
    let package = r#"
[package]
name = "app"
version = "1.0.0"
edition = "2024"

[dependencies]
math = { package = "real_math", version = "1" }
"#;
    let entry = if root_package {
        repo.add(
            "lib/Cargo.toml",
            format!("{}{package}", PATCHES.replace("members = [\"app\"]", "members = []")),
        );
        "lib/src/lib.rs"
    } else {
        repo.add("lib/Cargo.toml", PATCHES);
        repo.add("lib/app/Cargo.toml", package);
        "lib/app/src/lib.rs"
    };
    repo.add("main.tlane", format!("from \"{entry}\" import f let rows=[2,3] let out=f(rows)"));
    repo.add(entry, "pub fn f(x:i64)->i64 { if cfg!(debug_assertions) { x } else { math::compute(x) } }");
    for name in ["real_math", "unused"] {
        repo.add(
            &format!("lib/vendor/{name}/Cargo.toml"),
            format!("[package]\nname='{name}'\nversion='1.0.0'\nedition='2024'"),
        );
        repo.add(&format!("lib/vendor/{name}/src/lib.rs"), "pub fn compute(x:i64)->i64 { x+1 }");
    }
    repo.add(
        "lib/Cargo.lock",
        r#"version = 4
[[package]]
name = "app"
version = "1.0.0"
dependencies = ["real_math"]
[[package]]
name = "real_math"
version = "1.0.0"
[[patch.unused]]
name = "unused"
version = "1.0.0""#,
    );
    repo
}

fn assert_patch_dependencies(mut repo: InMemoryVfs) -> Result<()> {
    let original = hash(&repo)?;
    let mut frontend = Frontend::new(no_sql);
    frontend.compile(&repo)?;
    let changed = "pub fn compute(x:i64)->i64 { x-1 }";
    repo.add("lib/vendor/real_math/src/lib.rs", changed);
    let edited = hash(&repo)?;
    assert_ne!(original, edited, "missed a local patch on the renamed dependency");
    let warm = frontend.compile(&repo)?;
    assert_eq!(edited, warm.graph.nodes[&warm.names.tables["main.tlane:out"].row.node].op_hash);
    repo.add("lib/vendor/unused/src/lib.rs", changed);
    assert_eq!(edited, hash(&repo)?, "unused patch invalidated a consumer");
    Ok(())
}

#[test]
fn virtual_workspace_tracks_selected_patch_sources() -> Result<()> {
    assert_patch_dependencies(patched_project(false))
}

#[test]
fn package_workspace_tracks_selected_patch_sources() -> Result<()> {
    assert_patch_dependencies(patched_project(true))
}

#[test]
fn workspace_patch_must_exist_and_remain_within_its_own_tree() {
    for (path, reason) in [
        ("../../outside", "escapes repository"),
        ("../@other/math", "crosses repository mount"),
        ("vendor/missing", "vendor/missing/Cargo.toml"),
    ] {
        let mut repo = patched_project(false);
        repo.add("lib/Cargo.toml", PATCHES.replace("vendor/real_math", path));
        let error = hash(&repo).unwrap_err().to_string();
        assert!(error.contains(reason), "{path}: {error}");
    }
}

#[test]
fn workspace_profile_affects_member_code_using_debug_assertions() -> Result<()> {
    let mut repo = patched_project(false);
    let original = hash(&repo)?;
    repo.add("lib/Cargo.toml", PATCHES.replace("debug-assertions = false", "debug-assertions = true"));
    assert_ne!(original, hash(&repo)?, "a release profile can change cfg!(debug_assertions)");
    Ok(())
}

#[test]
fn locked_transitive_dependency_reaches_local_patch() -> Result<()> {
    let mut repo = patched_project(false);
    repo.add(
        "lib/app/Cargo.toml",
        r#"[package]
name = "app"
version = "1.0.0"
edition = "2024"
[dependencies]
remote = "2"
"#,
    );
    repo.add("lib/app/src/lib.rs", "pub fn f(x:i64)->i64 { remote::compute(x) }");
    let lock = repo.text("lib/Cargo.lock")?.replace(
        r#"dependencies = ["real_math"]"#,
        r#"dependencies = ["remote"]
[[package]]
name = "remote"
version = "2.0.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
dependencies = ["real_math 1.0.0"]"#,
    );
    repo.add("lib/Cargo.lock", lock);
    assert_patch_dependencies(repo)
}

#[test]
fn configured_profile_inherits_workspace_release_settings_only() -> Result<()> {
    let mut repo = patched_project(false);
    let lock = repo.text("lib/Cargo.lock")?.to_owned();
    repo.add("Cargo.lock", lock);
    repo.add("tl.toml", "[rust]\nprofile='production'\nlockfile='Cargo.lock'");
    let manifest = format!("{PATCHES}\n[profile.production]\ninherits='release'\n[profile.dev]\nopt-level=0");
    repo.add("lib/Cargo.toml", manifest.as_str());
    let original = hash(&repo)?;
    repo.add("lib/Cargo.toml", manifest.replace("debug-assertions = false", "debug-assertions = true"));
    assert_ne!(original, hash(&repo)?, "production missed a change inherited from release");
    repo.add("lib/Cargo.toml", manifest.replace("opt-level=0", "opt-level=1"));
    assert_eq!(original, hash(&repo)?, "unselected dev profile changed production");
    Ok(())
}

const CONSTANTS: &str = "pub const A:i64 = 10;";
const LIBRARY: &str = "[package]\nname='app'\nversion='1.0.0'\nedition='2024'";

fn comment_change(entry: &str, path: &str, comment: &str, changes: bool) -> Result<()> {
    let mut repo = InMemoryVfs::default();
    repo.add("main.tlane", "from \"lib/src/lib.rs\" import f let out=f()");
    repo.add("lib/Cargo.toml", LIBRARY);
    repo.add("lib/src/lib.rs", entry);
    repo.add("lib/src/constants.rs", CONSTANTS);
    let mut frontend = Frontend::new(no_sql);
    let mut warm = |repo: &InMemoryVfs| -> Result<_> {
        let c = frontend.compile(repo)?;
        Ok(c.graph.nodes[&c.names.tables["main.tlane:out"].row.node].op_hash.clone())
    };
    let original = hash(&repo)?;
    assert_eq!(original, warm(&repo)?);
    let new = format!("{}\n{comment}", repo.text(path)?);
    repo.add(path, new);
    let expected = hash(&repo)?;
    assert_eq!(original != expected, changes, "wrong comment sensitivity for {path}: {entry}");
    assert_eq!(expected, warm(&repo)?);
    Ok(())
}

#[test]
fn literal_module_bytes_are_independent_of_normalized_rust_code() -> Result<()> {
    let path = "lib/src/constants.rs";
    let comment = "// included in the output";
    for entry in [
        r#"mod constants; pub fn f()->String { include_str!("constants.rs").into() }"#,
        r#"mod constants; use std::include_bytes as data; pub fn f()->Vec<u8> { data!("constants.rs").to_vec() }"#,
    ] {
        comment_change(entry, path, comment, true)?;
    }
    comment_change("mod constants; pub fn f()->i64 {constants::A}", path, comment, false)
}

#[test]
fn literal_manifest_bytes_are_independent_of_normalized_cargo_metadata() -> Result<()> {
    let entry = r#"use std::include_str as data; pub fn f()->String { data!("../Cargo.toml").into() }"#;
    let path = "lib/Cargo.toml";
    let comment = "# included in the output";
    comment_change(entry, path, comment, true)?;
    comment_change("pub fn f()->i64 {7}", path, comment, false)
}
