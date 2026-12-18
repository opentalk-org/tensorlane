//! Static op inspection. All source bytes, including locked dependencies, come from the VFS.
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, repo_path};
use tl_graph::{Runtime, TypeSpec};
use tl_source::Vfs;

mod annotation;
pub(crate) use annotation::Annotation;
mod paths;
pub(crate) use paths::validate_manifest;
mod sources;
pub(crate) use sources::Sources;
pub use sources::{PythonSyntax, SourceCache};
mod python;
mod warnings;
pub use python::metadata as script;
pub(crate) use warnings::warnings;
mod pytypes;
mod rstypes;
mod rust;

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
}

#[derive(Debug, Clone)]
pub struct Signature {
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
pub(crate) fn inspect_in(vfs: &Sources<'_>, file: &str, symbol: &str) -> Result<Signature> {
    let mut repo = Repo::new(vfs);
    let path = if let Some(module) = file.strip_prefix("pkg:") {
        repo.package(module)?
    } else {
        repo_path(file)?.to_string()
    };
    let mut sig = if path.ends_with(".py") || path.ends_with(".pyi") {
        python::inspect(&mut repo, &path, symbol)?
    } else if path.ends_with(".rs") {
        rust::inspect(&mut repo, &path, symbol)?
    } else {
        return Err(invalid(format!("unsupported op source {file}")));
    };
    repo.verify_records(&mut sig)?;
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
    Ok(sig)
}

/// Validate the visible snapshot. Python imports and execution restrictions
/// depend on the operation's environment and are checked by inspect_in.
#[cfg(test)]
pub fn validate_sources(vfs: &dyn Vfs) -> Result<()> {
    validate_in(&Sources::new(vfs)?, &mut crate::Diagnostics::default())
}
pub(crate) fn validate_in(vfs: &Sources<'_>, out: &mut crate::Diagnostics) -> Result<()> {
    let mut repo = Repo::new(vfs);
    for file in vfs.paths() {
        vfs.ensure_current()?;
        let result = if file.ends_with(".py") || file.ends_with(".pyi") {
            vfs.python(file).and_then(|source| source.check_script(&mut repo, file))
        } else if file.ends_with(".rs") {
            rust::source(&mut repo, file).map(|_| ())
        } else if matches!(basename(file), "uv.lock" | "pyproject.toml" | "Cargo.toml" | "Cargo.lock") {
            repo.manifest(file).map(|_| ())
        } else {
            continue;
        };
        if let Err(e) = result {
            let msg = e.to_string();
            let site = msg.split(':').next().filter(|name| vfs.contains(name)).unwrap_or(file);
            out.error(site, 0, "source", e);
        }
    }
    out.finish_phase()
}

fn basename(file: &str) -> &str {
    file.rsplit('/').next().unwrap_or(file)
}

fn parent(file: &str) -> &str {
    &file[..file.len() - basename(file).len()]
}

fn root(file: &str) -> &str {
    if file.starts_with('@') {
        file.split_once('/').map_or("", |(alias, _)| &file[..=alias.len()])
    } else {
        ""
    }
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
    records: Set<String>,
    unions: Map<String, Vec<TypeSpec>>,
}

impl<'v> Repo<'v> {
    fn new(vfs: &'v Sources<'v>) -> Self {
        Self {
            vfs,
            hashes: Map::new(),
            packages: Map::new(),
            seen: Set::new(),
            records: Set::new(),
            unions: Map::new(),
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
        let metadata = if self.vfs.contains(&project) { Some(self.manifest(&project)?) } else { None };
        if let Some(owner) = crate::config::workspace(self.vfs, dir, "pyproject.toml")? {
            self.manifest(&format!("{owner}pyproject.toml"))?;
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
        let value = self.manifest(path)?;
        let names = self.packages.entry(root(path).to_owned()).or_default();
        // Distribution and import names can differ. Use deptry's existing
        // pyproject mapping only for distributions in this interpreter's lock.
        let aliases = metadata.and_then(|m| m.get("tool")?.get("deptry")?.get("package_module_name_map"));
        if let Some(entries) = value.get("package").and_then(toml::Value::as_array) {
            for pkg in entries {
                let Some(name) = pkg.get("name").and_then(toml::Value::as_str) else { continue };
                match aliases.and_then(|a| a.get(name)) {
                    None => {
                        names.insert(name.replace('-', "_"));
                    }
                    Some(modules) => {
                        let imports =
                            modules.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(modules));
                        for module in imports {
                            let module = module
                                .as_str()
                                .ok_or_else(|| invalid(format!("invalid import name for {name}")))?;
                            names.insert(module.to_owned());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn pinned(&self, file: &str, name: &str) -> bool {
        self.packages.get(root(file)).is_some_and(|packages| packages.contains(name))
    }

    fn package(&mut self, module: &str) -> Result<String> {
        self.python_project("")?;
        let rel = module.replace('.', "/");
        repo_path(&rel)?;
        if !self.pinned("", rel.split('/').next().unwrap_or_default()) {
            return Err(invalid(format!("package {module} is not pinned in the Python lockfile")));
        }
        for prefix in ["@pkg/", ""] {
            for suffix in [".pyi", ".py", "/__init__.pyi", "/__init__.py"] {
                let file = format!("{prefix}{rel}{suffix}");
                if self.vfs.contains(&file) {
                    return Ok(file);
                }
            }
        }
        Err(invalid(format!("missing locked source or type declarations for package {module}")))
    }
}

fn list(ty: TypeSpec) -> Result<TypeSpec> {
    if matches!(ty, TypeSpec::List(_) | TypeSpec::Nullable(_)) {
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

mod summary;
pub use summary::summary;

/// Locate an already checked operation without loading its implementation.
pub(crate) fn symbol_offset(sources: &Sources<'_>, file: &str, name: &str) -> Option<usize> {
    use rustpython_ast::{Ranged, Stmt};
    let text = sources.text(file).ok()?;
    if file.ends_with(".rs") {
        // syn's default spans contain no line/column information. Match only
        // a top-level declaration kind accepted by the signature checker.
        let mut offset = 0;
        for line in text.split_inclusive('\n') {
            let code = line.trim_start();
            if let Some(rest) = code.strip_prefix("pub ") {
                let rest = rest.trim_start().strip_prefix("async ").unwrap_or(rest.trim_start());
                if let Some(rest) = rest.strip_prefix("fn ").or_else(|| rest.strip_prefix("struct ")) {
                    let ident = rest.trim_start();
                    if ident.split(|c: char| !c.is_alphanumeric() && c != '_').next() == Some(name) {
                        return Some(offset + line.len() - ident.len());
                    }
                }
            }
            offset += line.len();
        }
        return None;
    }
    sources.python(file).ok()?.suite.iter().find_map(|stmt| {
        let prefix = match stmt {
            Stmt::FunctionDef(f) if f.name.as_str() == name => "def",
            Stmt::AsyncFunctionDef(f) if f.name.as_str() == name => "def",
            Stmt::ClassDef(c) if c.name.as_str() == name => "class",
            _ => return None,
        };
        let start = stmt.start().to_usize();
        let body = &text[start..stmt.end().to_usize()];
        let after = body.split_once(prefix)?.1.trim_start();
        after.starts_with(name).then_some(start + body.len() - after.len())
    })
}
