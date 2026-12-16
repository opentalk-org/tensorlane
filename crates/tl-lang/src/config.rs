//! Strict tracked project configuration and offline verification of dependency pins.
//! Machine overrides and store policies are deliberately absent from this schema.
use crate::leaf::Sources;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Result, digest, invalid, repo_path};
use tl_source::Vfs;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Manifest {
    pub project: Project,
    pub deps: Map<String, Dep>,
    pub run: Map<String, Preset>,
    pub python: Option<Python>,
    pub rust: Option<Rust>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Project {
    pub branch: String,
    pub require_clean_git_refs: Vec<String>,
}
impl Default for Project {
    fn default() -> Self {
        Self { branch: "main".into(), require_clean_git_refs: vec!["main".into(), "v*".into()] }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Dep {
    pub git: String,
    pub rev: String,
    pub store: Option<DependencyStore>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum DependencyStore {
    Enabled(bool),
    Named(String),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Preset {
    pub targets: Vec<String>,
    pub branch: Option<String>,
    pub cache: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Python {
    pub requires: Option<String>,
    #[serde(default = "uv_lock")]
    pub lockfile: String,
}
fn uv_lock() -> String {
    "uv.lock".into()
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rust {
    pub toolchain: Option<String>,
    pub profile: Option<String>,
    #[serde(default = "cargo_lock")]
    pub lockfile: String,
}
fn cargo_lock() -> String {
    "Cargo.lock".into()
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Lock {
    #[serde(skip_serializing_if = "Map::is_empty")]
    pub packages: Map<String, Hash>,
    pub deps: Map<String, Pin>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub git: String,
    pub rev: String,
    pub sha: String,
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

fn reference(name: &str) -> bool {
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
        && name.split('.').all(|part| {
            let ident = |id: &str| {
                !id.is_empty()
                    && !id.as_bytes()[0].is_ascii_digit()
                    && id.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            };
            ident(part)
                || part
                    .strip_suffix(']')
                    .and_then(|s| s.split_once('['))
                    .is_some_and(|(n, p)| ident(n) && ident(p))
        })
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(src: &str, file: &str) -> Result<T> {
    toml::from_str(src).map_err(|e| {
        let offset = e.span().map_or(0, |span| span.start.min(src.len()));
        let line = src.as_bytes()[..offset].iter().filter(|&&b| b == b'\n').count() + 1;
        invalid(format!("{file}:{line}: invalid TOML"))
    })
}

pub fn parse(src: &str) -> Result<Manifest> {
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

pub fn lock(vfs: &dyn Vfs, cfg: &Manifest) -> Result<Lock> {
    lock_in(&Sources::new(vfs)?, cfg)
}
fn lock_in(vfs: &Sources<'_>, cfg: &Manifest) -> Result<Lock> {
    if cfg.deps.is_empty() && !vfs.contains("tl.lock") {
        return Ok(Lock::default());
    }
    let pins: Lock = decode(vfs.text("tl.lock")?, "tl.lock")?;
    for (name, expected) in &pins.packages {
        let actual = package_hash_in(vfs, name)?;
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

fn packages(vfs: &Sources<'_>, file: &str) -> Result<()> {
    let value = vfs.toml(file)?;
    if !value.get("version").and_then(toml::Value::as_integer).is_some_and(|n| n > 0) {
        return Err(invalid(format!("{file}: expected positive lockfile version")));
    }
    if let Some(packages) = value.get("package") {
        for pkg in packages.as_array().ok_or_else(|| invalid(format!("{file}: invalid package list")))? {
            let name = pkg
                .get("name")
                .and_then(toml::Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| invalid(format!("{file}: missing package name")))?;
            let local = pkg.get("source").and_then(|src| src.get("virtual")).and_then(toml::Value::as_str)
                == Some(".");
            if !local
                && !pkg.get("version").and_then(toml::Value::as_str).is_some_and(|v| {
                    v.starts_with(|c: char| c.is_ascii_digit())
                        && v.bytes().all(|c| c.is_ascii_alphanumeric() || b".+!-_".contains(&c))
                })
            {
                return Err(invalid(format!("{file}: missing pinned version for {name}")));
            }
        }
    }
    Ok(())
}

pub fn read(vfs: &dyn Vfs) -> Result<Manifest> {
    let sources = Sources::new(vfs)?;
    let modules = if sources.contains("tl.toml") { Map::new() } else { crate::index::parse_in(&sources)?.0 };
    read_in(&sources, &modules)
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
    let cfg = if vfs.contains("tl.toml") {
        parse(vfs.text("tl.toml")?)?
    } else {
        for items in modules.values() {
            if items.iter().any(|i| matches!(i,crate::syntax::Item::Import{path,..} if path.starts_with('@')))
            {
                return Err(invalid("external dependencies require tl.toml"));
            }
        }
        Manifest::default()
    };
    lock_in(vfs, &cfg)?;
    if let Some(py) = &cfg.python {
        packages(vfs, &py.lockfile)?;
    }
    if let Some(rs) = &cfg.rust {
        packages(vfs, &rs.lockfile)?;
    }
    Ok(cfg)
}

/// Record manifest semantics, excluding comments and ordinary Python code.
pub fn package_hash(vfs: &dyn Vfs, name: &str) -> Result<Hash> {
    package_hash_in(&Sources::new(vfs)?, name)
}
fn package_hash_in(vfs: &Sources<'_>, name: &str) -> Result<Hash> {
    repo_path(name)?;
    let text = if name.ends_with(".py") {
        crate::leaf::script(vfs.text(name)?)?
    } else {
        let table = vfs.toml(name)?;
        crate::leaf::validate_manifest(table)?;
        table.to_string()
    };
    Ok(digest("package-manifest", [text]))
}
