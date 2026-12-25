//! The files behind the targets of one Cargo package.
use super::prune::runtime_paths;
use super::{Repo, Result, crate_dir, parent, resolve, root, scan_target, source};
use toml::Value;

/// Records the sources that can reach the library. Returns whether some of
/// them cannot be analysed, so that every library source was recorded.
pub(super) fn library(
    repo: &mut Repo<'_>,
    manifest: &str,
    cargo: &Value,
    entry: Option<(&str, bool)>,
) -> Result<bool> {
    let dir = parent(manifest);
    let src_dir = format!("{dir}src/");
    let bin_dir = format!("{dir}src/bin/");
    let entry_file = entry.map(|(file, _)| file);
    let mut full = entry.is_some_and(|(_, opaque)| opaque)
        || repo.vfs.contains(&format!("{dir}build.rs"))
        || cargo.get("package").and_then(|p| p.get("build")).is_some();
    for path in runtime_paths(cargo) {
        let resolved = resolve(manifest, path)?;
        if Some(resolved.as_str()) != entry_file {
            full |= scan_target(repo, &resolved)?.1;
        }
    }
    if !full {
        let library = format!("{dir}src/lib.rs");
        if repo.vfs.contains(&library)
            && Some(library.as_str()) != entry_file
            && !repo.seen.contains(&library)
            && crate_dir(repo, &library)? == Some(dir)
        {
            full |= scan_target(repo, &library)?.1;
        }
    }
    if !full {
        let build = format!("{dir}build.rs");
        if repo.vfs.contains(&build) && !repo.seen.contains(&build) {
            source(repo, &build)?;
        }
        return Ok(false);
    }
    // Scan only `src/` (excluding unrelated `src/bin/`), `build.rs`, and
    // already-referenced `#[path]`/`include!` targets. Never scan tests/, benches/, examples/.
    let build = format!("{dir}build.rs");
    for path in repo.vfs.paths() {
        let in_src =
            path.starts_with(&src_dir) && (!path.starts_with(&bin_dir) || Some(path.as_str()) == entry_file);
        if (in_src || path == &build)
            && root(path) == root(dir)
            && path.ends_with(".rs")
            && !repo.seen.contains(path)
            && crate_dir(repo, path)? == Some(dir)
        {
            source(repo, path)?;
        }
    }
    Ok(true)
}

/// Cargo refuses a manifest whose declared targets have no file, even when it
/// builds only the library. Supply the roots of the others as build inputs.
pub(super) fn unused(repo: &mut Repo<'_>, manifest: &str) -> Result<()> {
    let cargo = repo.vfs.toml(manifest)?;
    for (kind, dir) in [("bin", "src/bin"), ("bench", "benches"), ("test", "tests"), ("example", "examples")]
    {
        for target in cargo.get(kind).and_then(Value::as_array).into_iter().flatten() {
            let candidates = if let Some(path) = target.get("path").and_then(Value::as_str) {
                vec![path.to_owned()]
            } else if let Some(name) = target.get("name").and_then(Value::as_str) {
                vec![format!("{dir}/{name}.rs"), format!("{dir}/{name}/main.rs"), "src/main.rs".into()]
            } else {
                continue;
            };
            for path in candidates {
                let path = resolve(manifest, &path)?;
                if repo.vfs.contains(&path) {
                    repo.record(&path, repo.vfs.bytes(&path)?);
                }
            }
        }
    }
    Ok(())
}
