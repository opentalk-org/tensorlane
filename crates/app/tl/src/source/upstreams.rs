//! Which projects beside this one its dependencies are, and how old their pins are. Everything here comes from
//! `tl.toml`, `tl.lock`, `tl.local.toml` and Git on this machine: it opens no store and fetches nothing.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use tl_core::{Map, Result, Set, runtime};
use tl_lang::{DependencyStore, Manifest};
use tl_repo::{GitRepository, Lag as Distance};
use tl_run::GitRevision;
use tl_server::{Dependency, DependencyKind, Lag};
use tl_source::Lock;

use super::repository;

/// Projects ask for the same index shortly after each other.
const FRESH: Duration = Duration::from_secs(5);

/// The projects that one server or window shows, by the names that it has for them.
#[derive(Default)]
pub struct Siblings {
    roots: RwLock<Vec<(String, PathBuf)>>,
    index: Mutex<Option<(Instant, Arc<Index>)>>,
}

/// Where Git finds the projects.
#[derive(Default)]
struct Index {
    roots: Map<PathBuf, String>,
    /// By the address of a remote and the directory in that repository.
    remotes: Map<(String, String), String>,
}

/// The same address with and without a slash or `.git` at its end.
fn normal(url: &str) -> &str {
    let url = url.trim().trim_end_matches('/');
    url.strip_suffix(".git").unwrap_or(url)
}

/// The directory that Git would fetch from, unless `location` is on another machine. Git reads a relative one from
/// the folder of the `consumer`.
pub fn on_disk(consumer: &Path, location: &str) -> Option<PathBuf> {
    let path = match location.strip_prefix("file://") {
        Some(path) => path,
        // `host:path` and `scheme://`.
        None if location.split('/').next().is_some_and(|start| start.contains(':')) => return None,
        None => location,
    };
    consumer.join(path).canonicalize().ok()
}

impl Index {
    fn of(roots: &[(String, PathBuf)]) -> Self {
        let mut index = Self::default();
        for (name, root) in roots {
            // One that Git cannot read says so when it is looked at itself.
            let Ok(repo) = GitRepository::open(root) else { continue };
            index.roots.insert(repo.root().to_owned(), name.clone());
            for url in repo.remote_urls().unwrap_or_default() {
                let place = (normal(&url).to_owned(), repo.prefix().to_owned());
                index.remotes.entry(place).or_insert_with(|| name.clone());
            }
        }
        index
    }

    /// The project behind an address: the checkout that Git would fetch from, or else one with that remote.
    fn find(&self, consumer: &GitRepository, git: &str, path: &str) -> Option<&String> {
        let location = consumer.fetch_location(git).ok()?;
        let checkout = on_disk(consumer.root(), &location).map(|top| top.join(path));
        // A copy of a project may still point at the original, which is no project of this server.
        let remote = |url: &str| self.remotes.get(&(normal(url).to_owned(), path.to_owned()));
        checkout.and_then(|root| self.roots.get(&root)).or_else(|| remote(&location)).or_else(|| remote(git))
    }
}

impl Siblings {
    pub fn new(roots: Vec<(String, PathBuf)>) -> Arc<Self> {
        Arc::new(Self { roots: RwLock::new(roots), index: Mutex::default() })
    }

    pub fn add(&self, name: &str, root: &Path) {
        // Locked first, so that nobody keeps an index without it.
        let mut index = self.index.lock().unwrap_or_else(PoisonError::into_inner);
        let mut roots = self.roots.write().unwrap_or_else(PoisonError::into_inner);
        roots.retain(|(known, _)| known != name);
        roots.push((name.to_owned(), root.to_owned()));
        *index = None;
    }

    pub fn root(&self, name: &str) -> Option<PathBuf> {
        let roots = self.roots.read().unwrap_or_else(PoisonError::into_inner);
        roots.iter().find(|(known, _)| known == name).map(|(_, root)| root.clone())
    }

    fn index(&self) -> Arc<Index> {
        let mut last = self.index.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((read, index)) = &*last
            && read.elapsed() < FRESH
        {
            return index.clone();
        }
        let index = Arc::new(Index::of(&self.roots.read().unwrap_or_else(PoisonError::into_inner)));
        *last = Some((Instant::now(), index.clone()));
        index
    }

    /// What the files of a checkout name as its dependencies.
    pub fn of_checkout(&self, root: &Path, visible: &Set<String>) -> Result<Vec<Dependency>> {
        let repo = repository(root)?;
        let manifest = match std::fs::read_to_string(repo.root().join("tl.toml")) {
            Ok(text) => tl_lang::parse_manifest(&text)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(runtime(error)),
        };
        self.describe(&repo, manifest, &repo.checkout_lock()?, &repo.local_overrides()?, visible)
    }

    /// The dependencies of `manifest`, some of which `replaced` puts checkouts in place of. One that is none of the
    /// `visible` projects is just an address.
    pub fn describe(
        &self,
        repo: &GitRepository,
        manifest: Manifest,
        lock: &Lock,
        replaced: &Map<String, PathBuf>,
        visible: &Set<String>,
    ) -> Result<Vec<Dependency>> {
        if manifest.deps.is_empty() {
            return Ok(Vec::new());
        }
        let index = self.index();
        let described = manifest.deps.into_iter().map(|(alias, dep)| {
            // A lock that is older than the manifest pins something else.
            let same =
                |pin: &&tl_source::Pin| pin.git == dep.git && pin.rev == dep.rev && pin.path == dep.path;
            let sha = lock.deps.get(&alias).filter(same).map(|pin| pin.sha.clone()).unwrap_or_default();
            let store = !matches!(dep.store, None | Some(DependencyStore::Enabled(false)));
            let found = Dependency { git: dep.git, rev: dep.rev, sha, store, ..Dependency::default() };
            if let Some(checkout) = replaced.get(&alias) {
                let project = index.roots.get(checkout).filter(|name| visible.contains(*name)).cloned();
                return Ok(Dependency { alias, project, kind: DependencyKind::Dev, ..found });
            }
            let path = dep.path.as_deref().unwrap_or_default();
            let project = index.find(repo, &found.git, path).filter(|name| visible.contains(*name));
            let Some(project) = project else {
                return Ok(Dependency { alias, ..found });
            };
            let (lag, newer, runs) = self.compare(project, &found.sha)?;
            let project = Some(project.clone());
            Ok(Dependency { alias, project, kind: DependencyKind::Pin, lag, newer, runs, ..found })
        });
        described.collect()
    }

    /// How a pinned commit compares with the checkout of a project, and the runs of that commit there.
    fn compare(&self, project: &str, sha: &str) -> Result<(Lag, Option<u64>, Vec<String>)> {
        let unknown = (Lag::Unknown, None, Vec::new());
        let (Some(root), Ok(pin)) = (self.root(project), GitRevision::parse(sha)) else { return Ok(unknown) };
        let upstream = repository(&root)?;
        let (lag, newer) = match upstream.lag(&pin)? {
            Distance::Current => (Lag::Current, 0),
            Distance::Behind { newer } => (Lag::Behind, newer),
            Distance::Diverged { newer } => (Lag::Diverged, newer),
            Distance::Unknown => return Ok(unknown),
        };
        let runs = upstream.runs_of(&pin)?.iter().map(|run| run.as_str().to_owned()).collect();
        Ok((lag, Some(newer), runs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_on_other_machines_are_no_directories() {
        let here = tempfile::tempdir().unwrap();
        std::fs::create_dir(here.path().join("lib")).unwrap();
        let lib = here.path().join("lib").canonicalize().unwrap();
        assert_eq!(on_disk(here.path(), "lib").as_ref(), Some(&lib));
        assert_eq!(on_disk(here.path(), &format!("file://{}", lib.display())).as_ref(), Some(&lib));
        for far in ["git@host:lib", "https://host/lib", "ssh://host/lib"] {
            assert_eq!(on_disk(here.path(), far), None, "{far}");
        }
        assert_eq!(normal("https://host/lib.git/"), normal("https://host/lib"));
    }
}
