//! Strict tracked project configuration and offline verification of dependency pins.
//! Machine overrides and store policies are deliberately absent from this schema.
use super::{DependencyStore, Lock, Manifest};
use crate::leaf::Sources;
use tl_core::{Hash, Result, digest, invalid, repo_path};

fn slug(s: &str) -> bool {
    !s.is_empty()
        && !matches!(s, "." | "..")
        && !s.starts_with('-')
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

fn github(s: &str) -> bool {
    ["https://github.com/", "ssh://git@github.com/", "git@github.com:"]
        .into_iter()
        .find_map(|prefix| s.strip_prefix(prefix))
        .and_then(|path| path.strip_suffix(".git").unwrap_or(path).split_once('/'))
        .is_some_and(|(org, repo)| slug(org) && slug(repo))
}

fn store(s: &DependencyStore) -> bool {
    match s {
        DependencyStore::Enabled(_) => true,
        DependencyStore::Named(s) => {
            matches!(s.as_str(), "required" | "fallback")
                || s.split_once(':').is_some_and(|(remote, project)| slug(remote) && slug(project))
        }
    }
}

pub fn reference(name: &str) -> bool {
    repo_path(name).is_ok()
        && !name.starts_with('-')
        && !name.contains("..")
        && !name.contains("@{")
        && !name.ends_with('.')
        && name != "@"
        && !name.chars().any(|c| c.is_control() || " ~^?*[".contains(c))
        && name.split('/').all(|s| !s.starts_with('.') && !s.ends_with(".lock"))
}

fn target(s: &str) -> bool {
    let Some((path, name)) = s.split_once(':') else { return false };
    path.ends_with(".tlane")
        && repo_path(path).is_ok()
        && name.split('.').all(|id| {
            !id.is_empty()
                && !id.as_bytes()[0].is_ascii_digit()
                && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        })
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(src: &str, file: &str) -> Result<T> {
    toml::from_str(src).map_err(|e| {
        let offset = e.span().map_or(0, |span| span.start.min(src.len()));
        let line = src.as_bytes()[..offset].iter().filter(|&&b| b == b'\n').count() + 1;
        invalid(format!("{file}:{line}: invalid TOML"))
    })
}

pub(super) fn parse(src: &str) -> Result<Manifest> {
    let cfg: Manifest = decode(src, "tl.toml")?;
    if !reference(&cfg.project.branch)
        || cfg.project.require_clean_git_refs.iter().any(|g| g.is_empty() || glob::Pattern::new(g).is_err())
    {
        return Err(invalid("invalid project branch or protected ref pattern"));
    }
    for (name, d) in &cfg.deps {
        if !slug(name) || name == "override" || !github(&d.git) || !reference(&d.rev) {
            return Err(invalid(format!("deps.{name} requires a GitHub repository and revision")));
        }
        if d.store.as_ref().is_some_and(|s| !store(s)) {
            return Err(invalid(format!("invalid store for deps.{name}")));
        }
    }
    for (name, p) in &cfg.run {
        if !slug(name)
            || p.targets.is_empty()
            || !p.targets.iter().all(|t| target(t))
            || p.branch.as_ref().is_some_and(|b| !reference(b))
        {
            return Err(invalid(format!("run.{name} requires explicit .tlane targets and a valid branch")));
        }
    }
    for file in [cfg.python.as_ref().map(|p| &p.lockfile), cfg.rust.as_ref().map(|r| &r.lockfile)]
        .into_iter()
        .flatten()
    {
        if !slug(file) || repo_path(file).is_err() {
            return Err(invalid("lockfiles must live in the repository root"));
        }
    }
    Ok(cfg)
}

pub(super) fn lock_in(vfs: &Sources<'_>, cfg: &Manifest) -> Result<Lock> {
    lock_at(vfs, "", cfg)
}

fn lock_at(vfs: &Sources<'_>, prefix: &str, cfg: &Manifest) -> Result<Lock> {
    let file = format!("{prefix}tl.lock");
    if cfg.deps.is_empty() && !vfs.contains(&file) {
        return Ok(Lock::default());
    }
    let pins: Lock = decode(vfs.text(&file)?, &file)?;
    for (name, expected) in &pins.packages {
        if name.starts_with('@') {
            return Err(invalid("package pins must stay in the declaring repository"));
        }
        let actual = package_hash_in(vfs, &format!("{prefix}{name}"))?;
        if *expected != actual {
            return Err(invalid(format!("{name} changed, use tl check --update-lock")));
        }
    }
    if pins.deps.len() != cfg.deps.len() {
        return Err(invalid("tl.lock dependencies changed, use tl check --update-lock"));
    }
    for (name, d) in &cfg.deps {
        let pinned = pins.deps.get(name).is_some_and(|p| {
            p.rev == d.rev
                && p.git == d.git
                && p.sha.len() == 40
                && p.sha.bytes().all(|c| c.is_ascii_hexdigit())
                && !(d.rev.len() == 40
                    && d.rev.bytes().all(|c| c.is_ascii_hexdigit())
                    && !d.rev.eq_ignore_ascii_case(&p.sha))
        });
        if !pinned {
            return Err(invalid(format!(
                "tl.lock has no matching pin for {name}, use tl check --update-lock"
            )));
        }
    }
    Ok(pins)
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

fn packages(vfs: &Sources<'_>, file: &str) -> Result<()> {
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

/// Validate one repository before mounting its dependencies. Only the root
/// project can use a machine-specific branch fallback.
pub fn project_pins(vfs: &dyn tl_source::Vfs, locked: bool) -> Result<(Manifest, Lock)> {
    let sources = Sources::new(vfs)?;
    let (cfg, pins) = project_at(&sources, "")?;
    if locked {
        crate::verify_inputs(&packages_in(&sources, &cfg)?, &pins)?;
    }
    Ok((cfg, pins))
}

pub(crate) fn project_at(vfs: &Sources<'_>, prefix: &str) -> Result<(Manifest, Lock)> {
    let file = format!("{prefix}tl.toml");
    let cfg = if vfs.contains(&file) { parse(vfs.text(&file)?)? } else { Manifest::default() };
    let pins = lock_at(vfs, prefix, &cfg)?;
    if let Some(py) = &cfg.python {
        packages(vfs, &format!("{prefix}{}", py.lockfile))?;
    }
    if let Some(rs) = &cfg.rust {
        packages(vfs, &format!("{prefix}{}", rs.lockfile))?;
    }
    Ok((cfg, pins))
}

pub(crate) fn read_in(vfs: &Sources<'_>, modules: &crate::index::Modules) -> Result<Manifest> {
    for path in vfs.paths() {
        if matches!(path.rsplit('.').next(), Some("tlane" | "py" | "pyi" | "rs" | "toml" | "lock"))
            && vfs
                .text(path)?
                .lines()
                .any(|s| s.starts_with("<<<<<<< ") || s.starts_with(">>>>>>> ") || s == "=======")
        {
            return Err(invalid(format!("{path}: unresolved Git conflict")));
        }
    }
    if !vfs.contains("tl.toml") {
        for (_, items) in modules.iter().filter(|(path, _)| !path.starts_with('@')) {
            if items.iter().any(|i| matches!(i,crate::syntax::Item::Import{path,..} if path.starts_with('@')))
            {
                return Err(invalid("external dependencies require tl.toml"));
            }
        }
    }
    Ok(project_at(vfs, "")?.0)
}

pub(super) fn package_hash_in(vfs: &Sources<'_>, name: &str) -> Result<Hash> {
    repo_path(name)?;
    let text = if name.ends_with(".py") {
        crate::leaf::script(name, vfs.text(name)?)?
    } else {
        let table = vfs.toml(name)?;
        crate::leaf::validate_manifest(name, table)?;
        table.to_string()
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

pub(super) fn workspace<'a>(vfs: &Sources<'_>, dir: &'a str, name: &str) -> Result<Option<&'a str>> {
    let child = dir.trim_end_matches('/');
    let root = crate::leaf::root(dir).len();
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

fn output_for(vfs: &Sources<'_>, cfg: &Manifest, path: &str) -> Result<Option<String>> {
    let (dir, name) = path.split_at(path.rfind('/').map_or(0, |i| i + 1));
    if name.ends_with(".py") {
        return Ok(Some(format!("{path}.lock")));
    }
    if workspace(vfs, dir, name)?.is_some() {
        return Ok(None);
    }
    let output = match (dir, name) {
        ("", "Cargo.toml") => cfg.rust.as_ref().map_or_else(|| "Cargo.lock".into(), |r| r.lockfile.clone()),
        ("", _) => cfg.python.as_ref().map_or_else(|| "uv.lock".into(), |p| p.lockfile.clone()),
        (_, "Cargo.toml") => format!("{dir}Cargo.lock"),
        _ => format!("{dir}uv.lock"),
    };
    Ok(Some(output))
}

/// Ordinary Python edits never require a new lock, only changes to the PEP 723 header do.
pub(super) fn packages_in(vfs: &Sources<'_>, cfg: &Manifest) -> Result<super::PackageInputs> {
    let mut inputs = super::PackageInputs::default();
    for file in vfs.paths().filter(|p| !p.starts_with('@')) {
        let name = file.rsplit('/').next().unwrap();
        if matches!(name, "pyproject.toml" | "Cargo.toml")
            || (file.ends_with(".py") && vfs.text(file)?.lines().any(|s| s == "# /// script"))
        {
            inputs.hashes.insert(file.clone(), package_hash_in(vfs, file)?);
            if let Some(output) = output_for(vfs, cfg, file)? {
                inputs.outputs.insert(file.clone(), output);
            }
        }
    }
    Ok(inputs)
}
