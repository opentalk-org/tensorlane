//! Eager loading: the root package, then every dependency it reaches, breadth first.

use crate::error::{LoadError, LoadErrorKind, LoadErrors, Location};
use crate::files::{FileKind, Files, kind_of};
use crate::package::{ManifestFiles, Origin, Package, PackageId};
use crate::python::PythonLock;
use crate::source::{Loader, Source};
use crate::{FileId, Project};
use manifest::{DepName, Local, Lock, Manifest, RepoPath, Spanned};
use std::collections::{BTreeMap, VecDeque};

const MANIFEST: &str = "tl.toml";
const LOCK: &str = "tl.lock";
const LOCAL: &str = "tl.local.toml";

/// Directories discovery skips: hidden ones (`.git`, `.venv`, `.tensorlane`) and `__pycache__`.
pub(crate) fn ignored_dir(name: &str) -> bool {
    name.starts_with('.') || name == "__pycache__"
}

pub(crate) fn load(root: Box<dyn Source>, loader: &dyn Loader) -> Result<Project, LoadErrors> {
    let mut loading = Loading::new(loader);
    if let Some(root) = loading.package(Origin::Root, root.as_ref()) {
        loading.check_overrides(root);
        let mut queue = VecDeque::from([root]);
        while let Some(id) = queue.pop_front() {
            for (name, origin, declared) in loading.dep_origins(id) {
                let dep = match loading.origins.get(&origin) {
                    Some(&dep) => dep,
                    None => {
                        let Some(dep) = loading.open(&name, origin, declared) else { continue };
                        queue.push_back(dep);
                        dep
                    }
                };
                loading.packages[id.index()].deps.insert(name, dep);
            }
        }
    }
    if !loading.errors.is_empty() {
        let origins = loading.packages.iter().map(|p| p.origin.clone()).collect();
        return Err(LoadErrors { errors: loading.errors, files: loading.files, origins });
    }
    Ok(Project { packages: loading.packages, files: loading.files })
}

/// Packages loaded so far, and every error found; loading continues past errors to report them
/// all at once.
struct Loading<'a> {
    loader: &'a dyn Loader,
    packages: Vec<Package>,
    files: Files,
    origins: BTreeMap<Origin, PackageId>,
    errors: Vec<LoadError>,
}

impl<'a> Loading<'a> {
    fn new(loader: &'a dyn Loader) -> Self {
        Self {
            loader,
            packages: Vec::new(),
            files: Files::default(),
            origins: BTreeMap::new(),
            errors: Vec::new(),
        }
    }

    /// Opens a dependency's source through the loader and loads it as a package.
    fn open(&mut self, name: &DepName, origin: Origin, declared: Option<Location>) -> Option<PackageId> {
        let source =
            match &origin {
                Origin::Root => return None,
                Origin::Override(path) => self.loader.local(path).map_err(|error| LoadErrorKind::Override {
                    name: name.clone(),
                    path: path.clone(),
                    error,
                }),
                Origin::Git { url, sha } => self.loader.remote(url, sha).map_err(|error| {
                    LoadErrorKind::Fetch { name: name.clone(), url: url.clone(), sha: sha.clone(), error }
                }),
            };
        match source {
            Ok(source) => self.package(origin, source.as_ref()),
            Err(kind) => {
                self.error(kind, declared);
                None
            }
        }
    }

    /// Reads a package's files and manifests, checks its pins and registers it under `origin`.
    fn package(&mut self, origin: Origin, source: &dyn Source) -> Option<PackageId> {
        let id = PackageId::new(self.packages.len());
        let paths = match source.paths() {
            Ok(paths) => paths,
            Err(error) => {
                self.error(LoadErrorKind::Read { origin, path: None, error }, None);
                return None;
            }
        };
        let present = |name: &str| paths.iter().find(|p| p.as_str() == name);
        let mut files = Vec::new();
        let mut manifest_files = ManifestFiles::default();

        let (file, manifest) = self.manifest(id, &origin, source, present(MANIFEST), Manifest::parse);
        manifest_files.manifest = file;
        let (file, lock) = self.manifest(id, &origin, source, present(LOCK), Lock::parse);
        manifest_files.lock = file;
        let local_path = if origin == Origin::Root { present(LOCAL) } else { None };
        let (file, local) = self.manifest(id, &origin, source, local_path, Local::parse);
        manifest_files.local = file;
        let python_path = manifest.python.as_ref().and_then(|p| present(p.lockfile.as_str()));
        let (file, python) = self.manifest(id, &origin, source, python_path, PythonLock::parse);
        manifest_files.python = file;
        files.extend([
            manifest_files.manifest,
            manifest_files.lock,
            manifest_files.local,
            manifest_files.python,
        ]);

        for path in discover(&paths) {
            let Some(kind) = kind_of(path) else { continue };
            match source.read(path) {
                Ok(text) => files.push(Some(self.files.add(id, path.clone(), kind, text))),
                Err(error) => self.error(
                    LoadErrorKind::Read { origin: origin.clone(), path: Some(path.clone()), error },
                    None,
                ),
            }
        }
        let mut files: Vec<FileId> = files.into_iter().flatten().collect();
        files.sort_by(|&a, &b| self.files.get(a).path.cmp(&self.files.get(b).path));

        self.origins.insert(origin.clone(), id);
        self.packages.push(Package {
            id,
            origin,
            manifest,
            lock,
            local: local_path.map(|_| local),
            python,
            deps: BTreeMap::new(),
            files,
            manifest_files,
        });
        self.check_pins(id);
        Some(id)
    }

    /// Reads and parses one manifest file when present, recording a parse error at its location
    /// and falling back to the defaults so loading can continue.
    fn manifest<T: Default>(
        &mut self,
        package: PackageId,
        origin: &Origin,
        source: &dyn Source,
        path: Option<&RepoPath>,
        parse: fn(&str) -> Result<T, manifest::Error>,
    ) -> (Option<FileId>, T) {
        let Some(path) = path else { return (None, T::default()) };
        let text = match source.read(path) {
            Ok(text) => text,
            Err(error) => {
                let kind = LoadErrorKind::Read { origin: origin.clone(), path: Some(path.clone()), error };
                self.error(kind, None);
                return (None, T::default());
            }
        };
        let parsed = parse(&text);
        let file = self.files.add(package, path.clone(), FileKind::Manifest, text);
        match parsed {
            Ok(value) => (Some(file), value),
            Err(e) => {
                let location = e.span.clone().map(|span| Location { file, span });
                self.error(LoadErrorKind::Manifest(e), location);
                (Some(file), T::default())
            }
        }
    }

    /// Every dependency in `tl.toml` has a matching pin in `tl.lock`, and every pin a dependency.
    fn check_pins(&mut self, id: PackageId) {
        let package = &self.packages[id.index()];
        let files = package.manifest_files;
        let mut errors = Vec::new();
        for (name, dep) in &package.manifest.deps {
            let at = files.manifest.map(|file| Location { file, span: name.span() });
            match find(&package.lock.deps, name.get_ref()) {
                None => errors.push((LoadErrorKind::MissingPin { name: name.get_ref().clone() }, at)),
                Some((pinned, pin)) if pin.git != dep.git || pin.rev != dep.rev => {
                    let at = files.lock.map(|file| Location { file, span: pinned.span() });
                    errors.push((LoadErrorKind::StalePin { name: name.get_ref().clone() }, at));
                }
                Some(_) => {}
            }
        }
        for name in package.lock.deps.keys() {
            if find(&package.manifest.deps, name.get_ref()).is_none() {
                let at = files.lock.map(|file| Location { file, span: name.span() });
                errors.push((LoadErrorKind::UnusedPin { name: name.get_ref().clone() }, at));
            }
        }
        for (kind, location) in errors {
            self.error(kind, location);
        }
    }

    /// Every `[deps.override]` in the root's `tl.local.toml` names a declared dependency.
    fn check_overrides(&mut self, root: PackageId) {
        let package = &self.packages[root.index()];
        let Some(local) = &package.local else { return };
        let unknown: Vec<_> = local
            .overrides
            .keys()
            .filter(|name| find(&package.manifest.deps, name.get_ref()).is_none())
            .map(|name| {
                let at = package.manifest_files.local.map(|file| Location { file, span: name.span() });
                (LoadErrorKind::UnknownOverride { name: name.get_ref().clone() }, at)
            })
            .collect();
        for (kind, location) in unknown {
            self.error(kind, location);
        }
    }

    /// Where each of a package's dependencies comes from, with where `tl.toml` declares it: the
    /// root's overrides first, then the pinned commit. Dependencies without a matching pin are
    /// skipped; `check_pins` reported them.
    fn dep_origins(&self, id: PackageId) -> Vec<(DepName, Origin, Option<Location>)> {
        let package = &self.packages[id.index()];
        let overrides = package.local.as_ref().map(|local| &local.overrides);
        let mut origins = Vec::new();
        for (name, dep) in &package.manifest.deps {
            let declared = package.manifest_files.manifest.map(|file| Location { file, span: name.span() });
            let name = name.get_ref();
            if let Some((_, o)) = overrides.and_then(|overrides| find(overrides, name)) {
                origins.push((name.clone(), Origin::Override(o.path.clone()), declared));
            } else if let Some((_, pin)) = find(&package.lock.deps, name)
                && pin.git == dep.git
                && pin.rev == dep.rev
            {
                let origin = Origin::Git { url: pin.git.clone(), sha: pin.sha.clone() };
                origins.push((name.clone(), origin, declared));
            }
        }
        origins
    }

    fn error(&mut self, kind: LoadErrorKind, location: Option<Location>) {
        self.errors.push(LoadError { kind, location });
    }
}

fn find<'m, T>(
    map: &'m BTreeMap<Spanned<DepName>, T>,
    name: &DepName,
) -> Option<(&'m Spanned<DepName>, &'m T)> {
    map.iter().find(|(key, _)| key.get_ref() == name)
}

/// The source files a package loads, in path order: everything outside ignored directories that
/// is not a hidden file. Manifests are read separately.
fn discover(paths: &[RepoPath]) -> impl Iterator<Item = &RepoPath> {
    paths.iter().filter(|path| {
        let mut parts = path.as_str().split('/').peekable();
        let mut visible = true;
        while let Some(part) = parts.next() {
            let last = parts.peek().is_none();
            visible &= if last { !part.starts_with('.') } else { !ignored_dir(part) };
        }
        visible
    })
}
