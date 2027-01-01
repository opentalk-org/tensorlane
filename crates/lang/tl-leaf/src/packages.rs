//! Manifest parsing, pinned package versions and workspace membership.
use crate::{
    Hash, Result, Sources, basename, digest, invalid,
    pixilock::{is_pixi_lock, pixi_lock_canonical},
    repo_path,
};
pub fn decode_toml<T: serde::de::DeserializeOwned>(src: &str, file: &str) -> Result<T> {
    toml::from_str(src).map_err(|e| {
        let offset = e.span().map_or(0, |span| span.start.min(src.len()));
        let line = src.as_bytes()[..offset].iter().filter(|&&b| b == b'\n').count() + 1;
        invalid(format!("{file}:{line}: invalid TOML"))
    })
}

pub(crate) fn package_name<'a>(file: &str, pkg: &'a toml::Value) -> Result<&'a str> {
    let name = pkg
        .get("name")
        .and_then(toml::Value::as_str)
        .filter(|n| !n.is_empty())
        .ok_or_else(|| invalid(format!("{file}: missing package name")))?;
    let local =
        pkg.get("source").and_then(|src| src.get("virtual")).and_then(toml::Value::as_str) == Some(".");
    if !local
        && !pkg.get("version").and_then(toml::Value::as_str).is_some_and(|v| {
            v.starts_with(|c: char| c.is_ascii_digit())
                && v.bytes().all(|c| c.is_ascii_alphanumeric() || b".+!-_".contains(&c))
        })
    {
        return Err(invalid(format!("{file}: missing pinned version for {name}")));
    }
    Ok(name)
}

pub fn validate_lock(vfs: &Sources<'_>, file: &str) -> Result<()> {
    let value = vfs.toml(file)?;
    if !value.get("version").and_then(toml::Value::as_integer).is_some_and(|n| n > 0) {
        return Err(invalid(format!("{file}: expected positive lockfile version")));
    }
    if let Some(packages) = value.get("package") {
        for pkg in packages.as_array().ok_or_else(|| invalid(format!("{file}: invalid package list")))? {
            package_name(file, pkg)?;
        }
    }
    Ok(())
}

pub fn package_hash_in(vfs: &Sources<'_>, name: &str) -> Result<Hash> {
    repo_path(name)?;
    let text = if name.ends_with(".py") {
        crate::script(name, vfs.text(name)?)?
    } else if basename(name) == "pixi.lock" || name.ends_with(".lock") && is_pixi_lock(vfs.text(name)?) {
        pixi_lock_canonical(vfs, name)?
    } else {
        vfs.manifest(name)?.to_string()
    };
    Ok(digest("package-manifest", [text]))
}

// Nested manifests share a parent lock only if the workspace includes them.
// Walk ancestors instead of comparing every manifest against every other one.
fn member(vfs: &Sources<'_>, parent: &str, name: &str, child: &str) -> Result<bool> {
    let path = format!("{parent}{name}");
    if !vfs.contains(&path) {
        return Ok(false);
    }
    let table = vfs.toml(&path)?;
    let owner = if name == "Cargo.toml" { Some(table) } else { table.get("tool").and_then(|t| t.get("uv")) };
    let Some(ws) = owner.and_then(|t| t.get("workspace")) else { return Ok(false) };
    let matches = |key| -> Result<bool> {
        let Some(globs) = ws.get(key).and_then(toml::Value::as_array) else { return Ok(false) };
        for g in globs {
            let pattern = g.as_str().ok_or_else(|| invalid("invalid workspace pattern"))?;
            let glob = glob::Pattern::new(pattern.trim_end_matches('/'))
                .map_err(|_| invalid("invalid workspace pattern"))?;
            if glob.matches_with(
                child,
                glob::MatchOptions { require_literal_separator: true, ..glob::MatchOptions::new() },
            ) {
                return Ok(true);
            }
        }
        Ok(false)
    };
    Ok(matches("members")? && !matches("exclude")?)
}

pub fn workspace<'a>(vfs: &Sources<'_>, dir: &'a str, name: &str) -> Result<Option<&'a str>> {
    let child = dir.trim_end_matches('/');
    let root = crate::root(dir).len();
    for (i, _) in dir.match_indices('/').rev() {
        let end = dir[..i].rfind('/').map_or(0, |j| j + 1);
        if end < root {
            break;
        }
        if member(vfs, &dir[..end], name, &child[end..])? {
            return Ok(Some(&dir[..end]));
        }
    }
    Ok(None)
}
