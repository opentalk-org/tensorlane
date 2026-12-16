//! Static op inspection. All source bytes, including locked dependencies, come from the VFS.
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid, repo_path};
use tl_graph::{Runtime, TypeSpec};
use tl_source::Vfs;

mod sources;
pub use sources::SourceCache;
pub(crate) use sources::Sources;
mod python;
pub use python::metadata as script;
mod pytypes;
mod rstypes;
mod rust;

#[derive(Debug, Clone)]
pub struct Param {
    pub name: String,
    pub ty: TypeSpec,
    pub stream: bool,
    pub default: bool,
}

#[derive(Debug, Clone)]
pub struct Signature {
    pub runtime: Runtime,
    pub hash: Hash,
    pub constructor: Option<Vec<Param>>,
    pub params: Vec<Param>,
    pub returns: Vec<TypeSpec>,
    pub yields: bool,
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

/// Check boundary rules in helpers, manifests and scripts even without a direct import.
#[cfg(test)]
pub fn validate_sources(vfs: &dyn Vfs) -> Result<()> {
    validate_in(&Sources::new(vfs)?)
}
pub(crate) fn validate_in(vfs: &Sources<'_>) -> Result<()> {
    let mut repo = Repo::new(vfs);
    for file in vfs.paths() {
        if file.ends_with(".py") || file.ends_with(".pyi") {
            python::module(&mut repo, file, None)?;
        } else if file.ends_with(".rs") {
            rust::source(&mut repo, file)?;
        } else if matches!(basename(file), "uv.lock" | "pyproject.toml" | "Cargo.toml" | "Cargo.lock") {
            repo.manifest(file)?;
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
        if sig.yields
            && let [TypeSpec::Named(name)] = sig.returns.as_slice()
            && let Some(members) = self.unions.get(name)
        {
            sig.returns = members.clone();
        }
        let args = sig.params.iter().chain(sig.constructor.iter().flatten());
        for mut ty in args.map(|arg| &arg.ty).chain(&sig.returns) {
            while let TypeSpec::List(elem) | TypeSpec::Nullable(elem) = ty {
                ty = elem;
            }
            if let TypeSpec::Named(name) = ty
                && !self.records.contains(name)
            {
                return Err(invalid(format!("expected a generated record for {name}")));
            }
        }
        Ok(())
    }

    fn record(&mut self, file: &str, bytes: impl AsRef<[u8]>) {
        self.hashes.insert(file.to_owned(), digest("module", [bytes.as_ref()]));
    }

    fn manifest(&mut self, path: &str) -> Result<&'v toml::Value> {
        let value = self.vfs.toml(path)?;
        validate_manifest(value)?;
        self.record(path, value.to_string());
        Ok(value)
    }

    fn python_lock(&mut self, path: &str) -> Result<()> {
        let value = self.manifest(path)?;
        let names = self.packages.entry(root(path).to_owned()).or_default();
        if let Some(entries) = value.get("package").and_then(toml::Value::as_array) {
            for pkg in entries {
                if let Some(name) = pkg.get("name").and_then(toml::Value::as_str) {
                    names.insert(name.replace('-', "_"));
                }
            }
        }
        Ok(())
    }

    fn pinned(&self, file: &str, name: &str) -> bool {
        self.packages.get(root(file)).is_some_and(|packages| packages.contains(name))
    }

    fn dependencies(&mut self, file: &str, lang: &str, defaults: &[&str]) -> Result<()> {
        let prefix = root(file);
        let manifest = format!("{prefix}tl.toml");
        let explicit = if self.vfs.contains(&manifest) {
            self.vfs.toml(&manifest)?.get(lang).and_then(|t| t.get("lockfile")).and_then(toml::Value::as_str)
        } else {
            None
        };
        for (i, name) in defaults.iter().enumerate() {
            let name = if i == 0 { explicit.unwrap_or(name) } else { name };
            repo_path(name)?;
            let path = format!("{prefix}{name}");
            if self.vfs.contains(&path) {
                if lang == "python" && i == 0 {
                    if !self.packages.contains_key(prefix) {
                        self.python_lock(&path)?;
                    }
                } else if !self.hashes.contains_key(&path) {
                    self.manifest(&path)?;
                }
            }
        }
        Ok(())
    }

    fn package(&mut self, module: &str) -> Result<String> {
        self.dependencies("", "python", &["uv.lock", "pyproject.toml"])?;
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

pub fn validate_manifest(value: &toml::Value) -> Result<()> {
    match value {
        toml::Value::Table(table) => {
            for (key, sub) in table {
                if matches!(
                    key.as_str(),
                    "path" | "directory" | "editable" | "virtual" | "build" | "workspace"
                ) && let Some(path) = sub.as_str()
                    && path != "."
                {
                    repo_path(path.trim_start_matches("./").trim_end_matches('/'))?;
                }
                if key == "members"
                    && let Some(members) = sub.as_array()
                {
                    for member in members.iter().filter_map(toml::Value::as_str) {
                        repo_path(member.trim_start_matches("./").trim_end_matches('/'))?;
                    }
                }
                validate_manifest(sub)?;
            }
        }
        toml::Value::Array(items) => {
            for sub in items {
                validate_manifest(sub)?;
            }
        }
        toml::Value::String(s) if s.to_ascii_lowercase().contains("file://") => {
            return Err(invalid("file:// dependency outside the repository"));
        }
        _ => {}
    }
    Ok(())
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
