//! Static op inspection. All source bytes, including locked dependencies, come from the VFS.
#![forbid(unsafe_code)]
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, repo_path};
use tl_graph::{Runtime, TypeSpec};
use tl_source::Vfs;
use tl_source::mount as root;

mod actors;
pub use actors::{ActorMethod, ActorParam, actor_methods};
mod annotation;
pub use annotation::Annotation;
mod paths;
pub(crate) use paths::validate_manifest;
mod sources;
pub use sources::Sources;
pub use sources::{PythonSyntax, SourceCache};
mod pylock;
mod python;
mod warnings;
use python::metadata as script;
pub use warnings::warnings;
mod pytypes;
mod rstypes;
pub(crate) use rstypes::scope as rust_scope;
mod rust;
pub use rust::rust_worker;

#[derive(Debug, Clone, Copy)]
pub enum Passing {
    Positional,
    Keyword,
    Either,
}

#[derive(Debug, Clone)]
pub struct Param {
    pub name: String,
    pub passing: Passing,
    pub ty: Annotation,
    pub default: bool,
    pub default_literal: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Signature {
    pub source: tl_graph::OpSource,
    pub runtime: Runtime,
    pub hash: Hash,
    pub constructor: Option<Vec<Param>>,
    pub params: Vec<Param>,
    pub output: Annotation,
}

#[cfg(test)]
pub fn inspect(vfs: &dyn Vfs, file: &str, symbol: &str) -> Result<Signature> {
    inspect_in(&Sources::new(vfs)?, file, symbol)
}
/// Inspect one operation. Resolve its imports and locks against this snapshot on every call.
pub fn inspect_in(vfs: &Sources<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let mut repo = Repo::new(vfs);
    let mount = root(file);
    let path = if let Some(module) = file[mount.len()..].strip_prefix("pkg:") {
        repo.package(mount, module, symbol)?
    } else {
        repo_path(file)?.to_string()
    };
    let mut sig = if path.ends_with(".py") || path.ends_with(".pyi") {
        let sig = python::inspect(&mut repo, &path, symbol)?;
        repo.finalize_python_locks();
        sig
    } else if path.ends_with(".rs") {
        rust::inspect(&mut repo, &path, symbol)?
    } else {
        return Err(invalid(format!("unsupported op source {file}")));
    };
    repo.verify_records(&mut sig)?;
    sig.source.doc = docstring(vfs, &path, symbol);
    sig.source.reaches = repo.hashes.keys().cloned().collect();
    sig.source.packages = repo.packages.into_values().flatten().collect();
    if repo.py_documents {
        for (file, docs) in std::mem::take(&mut repo.py_docs) {
            if let Some(hash) = repo.hashes.get_mut(&file) {
                *hash = digest("documented", [&*hash, &docs]);
            }
        }
    }
    // The entry file's name is just a lookup key. Keep module names on helper
    // hashes so swapping two import bindings still invalidates the caller.
    let entry = repo.hashes.remove(&path).ok_or_else(|| invalid("missing entry module"))?;
    let entry = if let Some(lock) = repo.hashes.remove(&format!("{path}.lock")) {
        digest("locked-script", [entry, lock])
    } else {
        entry
    };
    let labels = dependency_labels(&repo.hashes);
    let mut parts = repo
        .hashes
        .into_iter()
        .map(|(name, hash)| {
            let binding = dependency_label(&name, &labels);
            digest("dependency", [binding, &hash])
        })
        .collect::<Vec<_>>();
    parts.sort_unstable();
    sig.hash = digest("op-code", [symbol.to_string(), entry].into_iter().chain(parts));
    sig.source.code_hash.clone_from(&sig.hash);
    Ok(sig)
}

/// Validate the visible snapshot. Python imports and execution restrictions
/// depend on the operation's environment and are checked by inspect_in.
#[cfg(test)]
pub fn validate_sources(vfs: &dyn Vfs) -> Result<()> {
    let mut first = None;
    validate_in(&Sources::new(vfs)?, |_, _, error| {
        first.get_or_insert(error);
    })?;
    first.map_or(Ok(()), Err)
}
/// Report all source errors. A withdrawn snapshot aborts the scan immediately.
pub fn validate_in(vfs: &Sources<'_>, mut report: impl FnMut(&str, usize, Error)) -> Result<()> {
    let mut repo = Repo::new(vfs);
    for file in vfs.paths() {
        vfs.ensure_current()?;
        let result = if file.ends_with(".py") || file.ends_with(".pyi") {
            match vfs.python_at(file) {
                Ok(source) => source.check_script(&mut repo, file),
                Err((offset, error)) => {
                    report(file, offset, error);
                    continue;
                }
            }
        } else if file.ends_with(".rs") {
            rust::validate(&mut repo, file)
        } else if matches!(basename(file), "uv.lock" | "pyproject.toml" | "Cargo.toml" | "Cargo.lock") {
            vfs.toml(file).and_then(|value| validate_manifest(file, value))
        } else {
            continue;
        };
        if let Err(e) = result {
            let msg = e.to_string();
            let site = msg.split(':').next().filter(|name| vfs.contains(name)).unwrap_or(file);
            report(site, 0, e);
        }
    }
    Ok(())
}

fn basename(file: &str) -> &str {
    file.rsplit('/').next().unwrap_or(file)
}

fn parent(file: &str) -> &str {
    &file[..file.len() - basename(file).len()]
}

// Use the shortest unambiguous module suffix. Moving a crate, package or
// mounted repository preserves its bindings, but two distinct helper.py
// modules must never be treated as an unordered bag of file contents.
fn dependency_labels(files: &Map<String, Hash>) -> Map<String, usize> {
    let mut labels = Map::new();
    for file in files.keys() {
        let local = &file[root(file).len()..];
        *labels.entry(local.to_owned()).or_default() += 1;
        for (i, _) in local.match_indices('/') {
            *labels.entry(local[i + 1..].to_owned()).or_default() += 1;
        }
    }
    labels
}

fn dependency_label<'a>(file: &'a str, labels: &Map<String, usize>) -> &'a str {
    let local = &file[root(file).len()..];
    for (i, _) in local.rmatch_indices('/') {
        let suffix = &local[i + 1..];
        if labels.get(suffix) == Some(&1) {
            return suffix;
        }
    }
    local
}

struct Repo<'v> {
    vfs: &'v Sources<'v>,
    hashes: Map<String, Hash>,
    packages: Map<String, Set<String>>,
    seen: Set<String>,
    records: Map<String, Vec<String>>,
    unions: Map<String, Vec<TypeSpec>>,
    py_reached: Map<String, Option<Set<String>>>,
    py_loaded_imports: Map<String, Set<usize>>,
    py_effects: Map<String, python::Effects>,
    /// Docstrings of each module, and whether any reached code reads one.
    py_docs: Map<String, Hash>,
    py_documents: bool,
    py_exposed: python::Exposed,
    py_locks: Vec<pylock::PyLock<'v>>,
    reached_third_party: Set<String>,
}

impl<'v> Repo<'v> {
    fn new(vfs: &'v Sources<'v>) -> Self {
        Self {
            vfs,
            hashes: Map::new(),
            packages: Map::new(),
            seen: Set::new(),
            records: Map::new(),
            unions: Map::new(),
            py_reached: Map::new(),
            py_loaded_imports: Map::new(),
            py_effects: Map::new(),
            py_docs: Map::new(),
            py_documents: false,
            py_exposed: Default::default(),
            py_locks: Vec::new(),
            reached_third_party: Set::new(),
        }
    }

    fn finalize_python_locks(&mut self) {
        let reached = &self.reached_third_party;
        for lock in std::mem::take(&mut self.py_locks) {
            self.hashes.insert(lock.path.clone(), pylock::uv_lock_hash(&lock, reached));
        }
    }

    fn verify_records(&self, sig: &mut Signature) -> Result<()> {
        for param in sig.params.iter_mut().chain(sig.constructor.iter_mut().flatten()) {
            param.ty.resolve(self)?;
            if let Annotation::List(inner) | Annotation::Iterator(inner) = &param.ty
                && !matches!(**inner, Annotation::Union(_))
            {
                inner.cell()?;
            }
        }
        sig.output.resolve(self)
    }

    fn record(&mut self, file: &str, bytes: impl AsRef<[u8]>) {
        self.hashes.insert(file.to_owned(), digest("module", [bytes.as_ref()]));
    }

    fn manifest(&mut self, path: &str) -> Result<&'v toml::Value> {
        let value = self.vfs.toml(path)?;
        validate_manifest(path, value)?;
        self.record(path, value.to_string());
        Ok(value)
    }

    fn root_lock(&self, file: &str, lang: &str, default: &str) -> Result<String> {
        let prefix = root(file);
        let manifest = format!("{prefix}tl.toml");
        let explicit = if self.vfs.contains(&manifest) {
            self.vfs.toml(&manifest)?.get(lang).and_then(|t| t.get("lockfile")).and_then(toml::Value::as_str)
        } else {
            None
        };
        let name = repo_path(explicit.unwrap_or(default))?;
        Ok(format!("{prefix}{name}"))
    }

    fn python_project(&mut self, file: &str) -> Result<()> {
        // A missing lock in an independent nested project never grants
        // access to packages from its parent. Match package discovery here.
        let mut dir = parent(file);
        while dir != root(file) && !self.vfs.contains(&format!("{dir}pyproject.toml")) {
            dir = parent(dir.trim_end_matches('/'));
        }
        let project = format!("{dir}pyproject.toml");
        let metadata = if self.vfs.contains(&project) {
            let value = self.vfs.toml(&project)?;
            validate_manifest(&project, value)?;
            self.hashes.insert(project.clone(), pylock::pyproject_hash(value));
            Some(value)
        } else {
            None
        };
        if let Some(owner) = crate::packages::workspace(self.vfs, dir, "pyproject.toml")? {
            let ws = format!("{owner}pyproject.toml");
            let value = self.vfs.toml(&ws)?;
            validate_manifest(&ws, value)?;
            self.hashes.insert(ws, pylock::pyproject_hash(value));
            dir = owner;
        }
        let lock = if dir == root(file) {
            self.root_lock(file, "python", "uv.lock")?
        } else {
            format!("{dir}uv.lock")
        };
        if self.vfs.contains(&lock) {
            self.python_lock(&lock, metadata)?;
        }
        Ok(())
    }

    fn python_lock(&mut self, path: &str, metadata: Option<&toml::Value>) -> Result<()> {
        let value = self.vfs.toml(path)?;
        validate_manifest(path, value)?;
        let names = self.packages.entry(root(path).to_owned()).or_default();
        self.py_locks.push(pylock::index_lock(path, value, metadata, names)?);
        Ok(())
    }

    fn pinned(&self, file: &str, name: &str) -> bool {
        // A staged package runs in the importing project's environment.
        // A Git entry in @pkg/ has its own Repo and no caller lock.
        let mount = root(file);
        let owner = mount.strip_suffix("@pkg/").filter(|p| self.packages.contains_key(*p)).unwrap_or(mount);
        self.packages.get(owner).is_some_and(|packages| packages.contains(name))
    }

    fn package(&mut self, mount: &str, module: &str, symbol: &str) -> Result<String> {
        self.python_project(mount)?;
        let rel = module.replace('.', "/");
        repo_path(&rel)?;
        let top = rel.split('/').next().unwrap_or_default();
        if !self.pinned(mount, top) {
            return Err(invalid(format!("package {module} is not pinned in the Python lockfile")));
        }
        self.reached_third_party.insert(top.to_owned());
        // A declared Git dependency named pkg owns its mount. Its contents
        // cannot serve as staged signatures for the importing project.
        let manifest = format!("{mount}tl.toml");
        let git_pkg = self.vfs.contains(&manifest)
            && self.vfs.toml(&manifest)?.get("deps").is_some_and(|deps| deps.get("pkg").is_some());
        // Search independently. A staged stub can describe executable code
        // in the checkout, and a local module precedes installed code.
        let find = |extension: &str| {
            for prefix in ["", "@pkg/"] {
                let base = format!("{mount}{prefix}{rel}");
                if (git_pkg && !prefix.is_empty()) || !python::visible(self.vfs, &base) {
                    break;
                }
                for tail in ["/__init__", ""] {
                    let file = format!("{base}{tail}{extension}");
                    if self.vfs.contains(&file) {
                        return Some((prefix, file));
                    }
                }
            }
            None
        };
        let code = find(".py");
        let stub = find(".pyi");
        let Some((prefix, _)) = code.as_ref().or(stub.as_ref()) else {
            return Err(invalid(format!("missing locked source or type declarations for package {module}")));
        };
        // Importing a dotted name also runs each parent initializer.
        for (i, _) in rel.match_indices('/') {
            let init = format!("{mount}{prefix}{}/__init__.py", &rel[..i]);
            if self.vfs.contains(&init) {
                python::module(self, &init, None)?;
            }
        }
        if stub.is_some()
            && let Some((_, file)) = &code
        {
            let syms = Set::from([symbol.to_owned()]);
            python::module(self, file, Some(&syms))?;
        }
        Ok(stub.or(code).unwrap().1)
    }
}

fn list(ty: TypeSpec) -> Result<TypeSpec> {
    if matches!(ty.non_nullable(), TypeSpec::List(_)) {
        return Err(invalid("only shallow lists are supported"));
    }
    Ok(TypeSpec::List(Box::new(ty)))
}
fn nullable(ty: TypeSpec) -> Result<TypeSpec> {
    if matches!(ty, TypeSpec::Nullable(_)) {
        return Err(invalid("nested optional types are not supported"));
    }
    Ok(TypeSpec::Nullable(Box::new(ty)))
}

mod symbols;
use symbols::docstring;
pub use symbols::{symbol_offset, symbol_span};

mod summary;
pub use summary::summary;

mod packages;
pub use packages::{decode_toml, package_hash_in, validate_lock, workspace};
mod usage;
pub use usage::{python_identifier, rust_identifier, rust_records};
#[cfg(test)]
mod tests;
