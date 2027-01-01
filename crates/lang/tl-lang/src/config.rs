//! Strict tracked project configuration and offline verification of dependency pins.
//! Machine overrides and store policies are deliberately absent from this schema.
mod roots;
mod workspace;
pub use workspace::inherited_workspace;
pub(super) mod schema;
pub(crate) use roots::roots_in;
pub use roots::{allocate_files, allocate_roots};
use schema::{DependencyStore, Lock, Manifest, PackageInputs};
use tl_core::{Hash, Map, Result, invalid, repo_path};
use tl_leaf::{Sources, decode_toml, package_hash_in, system_lock, validate_lock, workspace};
use tl_source::Vfs;

/// Apply the machine fallback only when the tracked project omits a branch.
pub fn project_manifest(vfs: &dyn Vfs, fallback: Option<&str>) -> Result<Manifest> {
    let source =
        if vfs.paths().iter().any(|name| name == "tl.toml") { vfs.text("tl.toml")? } else { String::new() };
    let mut cfg = parse_manifest(&source)?;
    if let Some(branch) = fallback {
        let table: toml::Table = decode_toml(&source, "tl.toml")?;
        if table.get("project").and_then(|p| p.get("branch")).is_none() {
            cfg.project.branch = branch.to_owned();
        }
    }
    Ok(cfg)
}

pub fn read_manifest(vfs: &dyn Vfs) -> Result<Manifest> {
    let sources = Sources::new(vfs)?;
    let mut cache = Map::new();
    let modules = if sources.contains("tl.toml") {
        Map::new()
    } else {
        crate::index::parse_in(&sources, &mut cache)?.0
    };
    read_in(&sources, &modules)
}

pub fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock> {
    lock_at(&Sources::new(vfs)?, "", cfg)
}

/// Require every package input and generated lock, including workspaces
/// omitted from an otherwise valid lock file.
pub fn verify_lock(vfs: &dyn Vfs, cfg: &Manifest, pins: &Lock) -> Result<()> {
    verify_inputs(&package_inputs(vfs, cfg)?, pins)
}

fn verify_inputs(inputs: &PackageInputs, pins: &Lock) -> Result<()> {
    for path in inputs.hashes.keys().chain(inputs.outputs.values()) {
        if !pins.packages.contains_key(path) {
            return Err(invalid(format!("{path}: missing package pin, use tl check --update-lock")));
        }
    }
    Ok(())
}

/// Hash manifest semantics, excluding comments and ordinary Python code.
pub fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash> {
    package_hash_in(&Sources::new(vfs)?, name)
}

pub fn package_inputs(vfs: &dyn Vfs, cfg: &Manifest) -> Result<PackageInputs> {
    packages_in(&Sources::new(vfs)?, cfg)
}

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

pub fn parse_manifest(src: &str) -> Result<Manifest> {
    let mut cfg: Manifest = decode_toml(src, "tl.toml")?;
    if !reference(&cfg.project.branch)
        || cfg.project.require_clean_git_refs.iter().any(|g| g.is_empty() || glob::Pattern::new(g).is_err())
    {
        return Err(invalid("invalid project branch or protected ref pattern"));
    }
    schema::split_mounts(&mut cfg, |name| slug(name) && name != "override")?;
    for (name, d) in &cfg.deps {
        if !slug(name) || name == "override" || !github(&d.git) || !reference(&d.rev) {
            return Err(invalid(format!("deps.{name} requires a GitHub repository and revision")));
        }
        if d.path.as_ref().is_some_and(|p| tl_core::repo_path(p).is_err()) {
            return Err(invalid(format!("deps.{name}: path must name a directory inside the repository")));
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
    for (name, app) in &cfg.app {
        if !slug(name)
            || app.entry.as_ref().is_some_and(|e| repo_path(e).is_err())
            || !app.read.iter().all(|t| target(t))
            || !app.write.iter().all(|t| target(t))
            || !app.actors.iter().all(|a| target(a))
            || app
                .secrets
                .iter()
                .any(|s| s.is_empty() || !s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'))
            || app.allowed_origins.iter().any(|o| {
                o.contains('*')
                    || (!o.starts_with("http://") && !o.starts_with("https://"))
                    || o.ends_with('/')
            })
        {
            return Err(invalid(format!(
                "app.{name} requires valid repo entry, .tlane targets, secret names, and explicit origins"
            )));
        }
    }
    let python = cfg.python.as_ref().map(|p| &p.lockfile);
    let rust = cfg.rust.as_ref().map(|r| &r.lockfile);
    let system = cfg.system.as_ref().map(|s| &s.lockfile);
    for file in [python, rust, system].into_iter().flatten() {
        if !slug(file) || repo_path(file).is_err() {
            return Err(invalid("lockfiles must live in the repository root"));
        }
        if !file.ends_with(".lock") || file == "tl.lock" {
            return Err(invalid(format!("lockfile {file} must be named *.lock, and not tl.lock")));
        }
    }
    if cfg.system.as_ref().and_then(|s| s.environment.as_ref()).is_some_and(|name| !slug(name)) {
        return Err(invalid("invalid system environment name"));
    }
    Ok(cfg)
}

fn lock_at(vfs: &Sources<'_>, prefix: &str, cfg: &Manifest) -> Result<Lock> {
    let file = format!("{prefix}tl.lock");
    if cfg.deps.is_empty() && !vfs.contains(&file) {
        return Ok(Lock::default());
    }
    let pins: Lock = decode_toml(vfs.text(&file)?, &file)?;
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
                && p.path == d.path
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

/// Validate one repository before mounting its dependencies. Only the root
/// project can use a machine-specific branch fallback.
pub fn project_pins(vfs: &dyn tl_source::Vfs, locked: bool) -> Result<(Manifest, Lock)> {
    let sources = Sources::new(vfs)?;
    let (cfg, pins) = project_at(&sources, "")?;
    if locked {
        verify_inputs(&packages_in(&sources, &cfg)?, &pins)?;
    }
    Ok((cfg, pins))
}

pub(crate) fn project_at(vfs: &Sources<'_>, prefix: &str) -> Result<(Manifest, Lock)> {
    let file = format!("{prefix}tl.toml");
    let cfg = if vfs.contains(&file) { parse_manifest(vfs.text(&file)?)? } else { Manifest::default() };
    let pins = lock_at(vfs, prefix, &cfg)?;
    if let Some(py) = &cfg.python {
        validate_lock(vfs, &format!("{prefix}{}", py.lockfile))?;
    }
    if let Some(rs) = &cfg.rust {
        validate_lock(vfs, &format!("{prefix}{}", rs.lockfile))?;
    }
    system_lock(vfs, prefix)?;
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

fn output_for(vfs: &Sources<'_>, cfg: &Manifest, path: &str) -> Result<Option<String>> {
    let (dir, name) = path.split_at(path.rfind('/').map_or(0, |i| i + 1));
    if name.ends_with(".py") {
        return Ok(Some(format!("{path}.lock")));
    }
    if name != "pixi.toml" && workspace(vfs, dir, name)?.is_some() {
        return Ok(None);
    }
    let output = match (dir, name) {
        ("", "Cargo.toml") => cfg.rust.as_ref().map_or_else(|| "Cargo.lock".into(), |r| r.lockfile.clone()),
        ("", "pixi.toml") => cfg.system.as_ref().map_or_else(|| "pixi.lock".into(), |s| s.lockfile.clone()),
        ("", _) => cfg.python.as_ref().map_or_else(|| "uv.lock".into(), |p| p.lockfile.clone()),
        (_, "Cargo.toml") => format!("{dir}Cargo.lock"),
        (_, "pixi.toml") => format!("{dir}pixi.lock"),
        _ => format!("{dir}uv.lock"),
    };
    Ok(Some(output))
}

/// Ordinary Python edits never require a new lock, only changes to the PEP 723 header do.
fn packages_in(vfs: &Sources<'_>, cfg: &Manifest) -> Result<PackageInputs> {
    let mut inputs = PackageInputs::default();
    for file in vfs.paths().filter(|p| !p.starts_with('@')) {
        let name = file.rsplit('/').next().unwrap();
        if matches!(name, "pyproject.toml" | "Cargo.toml" | "pixi.toml")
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

#[cfg(test)]
mod tests {
    use super::parse_manifest;

    #[test]
    fn rejects_wildcard_origins_in_app_config() {
        for bad in ["*", "https://*.example.com", "https://app.example.com/*", "http://a*b.example.com"] {
            let src = format!("[app.viewer]\nallowed_origins = [\"{bad}\"]\n");
            assert!(parse_manifest(&src).is_err(), "expected rejection for origin `{bad}`");
        }
        let ok = "[app.viewer]\nallowed_origins = [\"https://app.example.com\"]\n";
        assert!(parse_manifest(ok).is_ok());
    }
}
