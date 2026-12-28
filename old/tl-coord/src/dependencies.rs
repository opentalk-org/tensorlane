//! The dependency map of a set of local projects (`tl ui --scan`): which
//! project pins which, at what revision, and whether that pin trails the
//! upstream checkout. Reads only `tl.toml`, `tl.lock`, `tl.local.toml` and
//! local Git metadata; never opens a store, fetches or writes. A `Cache`
//! keeps the answer while those files keep their stats.
mod cache;
pub use cache::Cache;

use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tl_core::{Map, Result, invalid, runtime};
use tl_repo::{GitRepository, Lag};
use tl_run::GitRevision;

/// One project of the scan, as the Workbench lists it.
pub struct Scanned {
    pub name: String,
    /// The repository root that `tl` commands in the project use.
    pub root: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    /// The consuming project.
    pub from: String,
    /// The upstream project of the scan, or None when it is not in the scan.
    pub to: Option<String>,
    pub alias: String,
    pub git: String,
    pub rev: String,
    /// The locked commit, or None without a lock entry.
    pub sha: Option<String>,
    /// `pin` for a locked dependency, `dev` while `[deps.override]` replaces it.
    pub kind: &'static str,
    /// Whether the dependency requires the upstream store (`store = ...`).
    pub store: bool,
    /// `current`, `behind`, `diverged` or `unknown`, comparing the pin with
    /// the upstream checkout's HEAD. A dev edge is always `unknown`.
    pub lag: &'static str,
    /// Commits on the upstream HEAD that the pin lacks.
    pub newer: Option<u64>,
    /// The upstream's clean run commits of the pin, as its history names them.
    pub runs: Vec<String>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub name: String,
    /// Dependencies this project declares.
    pub deps: usize,
    /// Pins older than their upstream's HEAD, or None when some pin cannot
    /// be compared and none is known to be behind.
    pub behind: Option<usize>,
    /// Other projects of the scan that depend on this one.
    pub used_by: usize,
    /// Why this project's dependencies could not be read.
    pub error: Option<String>,
}

#[derive(Debug)]
pub struct DependencyMap {
    pub projects: Vec<Summary>,
    pub edges: Vec<Edge>,
}

impl DependencyMap {
    /// The Workbench's `/projects/deps` answer.
    pub fn json(&self) -> Value {
        let projects = self.projects.iter().map(
            |p| json!({"name":p.name,"deps":p.deps,"behind":p.behind,"used_by":p.used_by,"error":p.error}),
        );
        let edges = self.edges.iter().map(|e| {
            json!({"from":e.from,"to":e.to,"alias":e.alias,"git":e.git,"rev":e.rev,"sha":e.sha,
                "kind":e.kind,"store":e.store,"lag":e.lag,"newer":e.newer,"runs":e.runs})
        });
        json!({"projects":projects.collect::<Vec<_>>(),"edges":edges.collect::<Vec<_>>()})
    }
}

/// Remote URLs compare without a trailing slash or `.git`.
fn normalize(url: &str) -> &str {
    let url = url.trim().trim_end_matches('/');
    url.strip_suffix(".git").unwrap_or(url)
}

/// A local path Git would fetch from, if `location` names one.
fn local_path(consumer: &Path, location: &str) -> Option<PathBuf> {
    let path = match location.strip_prefix("file://") {
        Some(path) => path,
        // `host:path` (scp-like) and `scheme://` locations are remote.
        None if location.contains("://") || location.split('/').next().is_some_and(|s| s.contains(':')) => {
            return None;
        }
        None => location,
    };
    consumer.join(path).canonicalize().ok()
}

struct Index {
    roots: Map<PathBuf, String>,
    /// By normalized remote URL and directory below the Git top level.
    remotes: Map<(String, String), String>,
    repos: Map<String, GitRepository>,
}

impl Index {
    fn new(scan: &[Scanned]) -> Self {
        let mut index = Index { roots: Map::new(), remotes: Map::new(), repos: Map::new() };
        for project in scan {
            // A folder that is not a readable checkout can still consume
            // others; it is reported on its own summary.
            let Ok(repo) = GitRepository::open(&project.root) else { continue };
            index.roots.insert(repo.root().to_path_buf(), project.name.clone());
            // One repository may hold several projects, told apart by directory.
            for url in repo.remote_urls().unwrap_or_default() {
                let key = (normalize(&url).to_owned(), repo.prefix().to_owned());
                index.remotes.entry(key).or_insert_with(|| project.name.clone());
            }
            index.repos.insert(project.name.clone(), repo);
        }
        index
    }

    /// The scanned project behind a dependency URL: the checkout Git would
    /// fetch it from (after `insteadOf`), else a project with that remote.
    fn upstream(&self, consumer: &GitRepository, git: &str, path: Option<&str>) -> Option<String> {
        let location = consumer.fetch_location(git).ok()?;
        let path = path.unwrap_or("");
        // A rewrite to a checkout outside the scan (for example a copied
        // project still pointing at its original) falls back to remotes.
        let checkout = local_path(consumer.root(), &location).map(|top| top.join(path));
        if let Some(name) = checkout.and_then(|root| self.roots.get(&root)) {
            return Some(name.clone());
        }
        [location.as_str(), git]
            .iter()
            .find_map(|url| self.remotes.get(&(normalize(url).to_owned(), path.to_owned())).cloned())
    }
}

fn read(root: &Path, file: &str) -> Result<Option<String>> {
    match std::fs::read_to_string(root.join(file)) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(runtime(e)),
    }
}

fn edges(index: &Index, project: &Scanned) -> Result<Vec<Edge>> {
    let repo = index.repos.get(project.name.as_str()).ok_or_else(|| invalid("not a Git checkout"))?;
    let Some(text) = read(repo.root(), "tl.toml")? else { return Ok(Vec::new()) };
    let manifest = tl_lang::parse_manifest(&text)?;
    let lock = repo.checkout_lock()?;
    let overrides = repo.local_overrides()?;
    let mut out = Vec::new();
    for (alias, dep) in manifest.deps {
        let sha = lock
            .deps
            .get(&alias)
            .filter(|pin| pin.git == dep.git && pin.rev == dep.rev && pin.path == dep.path);
        let sha = sha.map(|pin| pin.sha.clone());
        let store = !matches!(dep.store, None | Some(tl_lang::DependencyStore::Enabled(false)));
        let mut edge = Edge {
            from: project.name.clone(),
            to: index.upstream(repo, &dep.git, dep.path.as_deref()),
            alias: alias.clone(),
            git: dep.git,
            rev: dep.rev,
            sha,
            kind: "pin",
            store,
            lag: "unknown",
            newer: None,
            runs: Vec::new(),
        };
        if let Some(path) = overrides.get(&alias) {
            edge.kind = "dev";
            edge.to = index.roots.get(path).cloned();
        } else if let (Some(to), Some(sha)) = (&edge.to, &edge.sha) {
            let lag = match GitRevision::parse(sha) {
                Ok(pin) => index.repos[to].lag(&pin)?,
                Err(_) => Lag::Unknown,
            };
            (edge.lag, edge.newer) = match lag {
                Lag::Current => ("current", Some(0)),
                Lag::Behind { newer } => ("behind", Some(newer)),
                Lag::Diverged { newer } => ("diverged", Some(newer)),
                Lag::Unknown => ("unknown", None),
            };
            if edge.newer.is_some() {
                let pin = GitRevision::parse(sha)?;
                edge.runs = index.repos[to].runs_of(&pin)?.iter().map(|r| r.as_str().to_owned()).collect();
            }
        }
        out.push(edge);
    }
    Ok(out)
}

/// Every dependency edge between the scanned projects and beyond, read
/// afresh. A project whose configuration cannot be read reports its error
/// and has no edges.
pub fn map(scan: &[Scanned]) -> DependencyMap {
    Cache::default().map(scan)
}

/// Summaries of each project's edges, in scan order.
fn summarize(scan: &[Scanned], found: Vec<std::result::Result<Vec<Edge>, String>>) -> DependencyMap {
    let mut projects = Vec::new();
    let mut all = Vec::new();
    for (project, found) in scan.iter().zip(found) {
        let mut summary = Summary { name: project.name.clone(), ..Default::default() };
        match found {
            Ok(found) => {
                summary.deps = found.len();
                let pins = found.iter().filter(|e| e.kind == "pin");
                let behind = pins.clone().filter(|e| matches!(e.lag, "behind" | "diverged")).count();
                let unknown = pins.filter(|e| e.lag == "unknown").count();
                summary.behind = (behind > 0 || unknown == 0).then_some(behind);
                all.extend(found);
            }
            Err(error) => summary.error = Some(error),
        }
        projects.push(summary);
    }
    for summary in &mut projects {
        let consumers = all.iter().filter(|e| e.to.as_deref() == Some(&summary.name)).map(|e| &e.from);
        summary.used_by = consumers.collect::<tl_core::Set<_>>().len();
    }
    DependencyMap { projects, edges: all }
}
