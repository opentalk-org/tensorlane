//! Tracked project configuration, lock entries and their defaults.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Manifest {
    pub project: Project,
    /// Dependencies pinned from other repositories.
    #[serde(deserialize_with = "deps")]
    pub deps: Map<String, Dep>,
    /// Directories of this repository mounted as `@alias`, by the path
    /// written relative to the project. Parsed from `[deps]`.
    #[serde(skip)]
    pub mounts: Map<String, String>,
    pub run: Map<String, Preset>,
    pub app: Map<String, AppConfig>,
    pub python: Option<Python>,
    pub rust: Option<Rust>,
    pub system: Option<System>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AppConfig {
    pub entry: Option<String>,
    pub read: Vec<String>,
    pub write: Vec<String>,
    pub actors: Vec<String>,
    pub secrets: Vec<String>,
    pub allowed_origins: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Project {
    pub branch: String,
    pub require_clean_git_refs: Vec<String>,
}
impl Project {
    pub fn protected(&self, branch: &str) -> bool {
        branch == "main"
            || branch.starts_with('v')
            || self
                .require_clean_git_refs
                .iter()
                .any(|pattern| glob::Pattern::new(pattern).is_ok_and(|p| p.matches(branch)))
    }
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
    /// The directory of the repository that holds the project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub store: Option<DependencyStore>,
}

/// One `[deps]` entry as written: another repository at a revision, or a
/// directory of this one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Declared {
    pub git: Option<String>,
    pub rev: Option<String>,
    pub path: Option<String>,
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

/// System packages that pixi pins for every operation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct System {
    #[serde(default = "pixi_lock")]
    pub lockfile: String,
    pub environment: Option<String>,
}
fn pixi_lock() -> String {
    "pixi.lock".into()
}

pub use tl_source::{Lock, Pin, Root};

/// Hash every manifest, but resolve only one lock per package workspace.
#[derive(Default)]
pub struct PackageInputs {
    pub hashes: Map<String, Hash>,
    pub outputs: Map<String, String>,
}

/// Entries without `git` are same-repository mounts. They stay in the
/// table with an empty repository until `parse_manifest` moves them out.
fn deps<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Map<String, Dep>, D::Error> {
    let declared = Map::<String, Declared>::deserialize(input)?;
    Ok(declared
        .into_iter()
        .map(|(alias, d)| {
            let dep = Dep {
                git: d.git.unwrap_or_default(),
                rev: d.rev.unwrap_or_default(),
                path: d.path,
                store: d.store,
            };
            (alias, dep)
        })
        .collect())
}

/// Move each dependency without a repository, a directory of this one,
/// from `deps` to `mounts`.
pub(crate) fn split_mounts(cfg: &mut Manifest, alias: impl Fn(&str) -> bool) -> tl_core::Result<()> {
    let local: Vec<String> =
        cfg.deps.iter().filter(|(_, d)| d.git.is_empty()).map(|(name, _)| name.clone()).collect();
    for name in local {
        let d = cfg.deps.remove(&name).unwrap();
        let path = d.path.filter(|path| !path.is_empty() && alias(&name));
        let (Some(path), true) = (path, d.rev.is_empty() && d.store.is_none()) else {
            return Err(tl_core::invalid(format!(
                "deps.{name} requires a GitHub repository and revision, or only a path in this repository"
            )));
        };
        cfg.mounts.insert(name, path);
    }
    Ok(())
}
