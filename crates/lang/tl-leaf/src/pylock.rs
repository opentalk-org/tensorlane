//! Prune Python manifests and lockfiles to runtime- and import-affecting fields.
use super::{Hash, Map, Repo, Result, Set, digest, invalid, packages, parent, root};
use toml::{Table, Value};

const DEV_EXTRAS: &[&str] =
    &["dev", "test", "tests", "lint", "docs", "doc", "typing", "typecheck", "check", "format"];

/// A `uv.lock` as the operations of one snapshot read it. Packages are known by their place in the lock.
pub(super) struct PyLock {
    /// Everything besides the packages.
    header: String,
    packages: Vec<String>,
    names: Map<String, Vec<usize>>,
    /// What each package installs, with the extras that the lock asks of it.
    dependencies: Vec<Vec<usize>>,
    /// The project itself.
    roots: Set<usize>,
    /// Import names, unless a `pyproject.toml` maps the distribution to others.
    imports: Map<String, Set<usize>>,
}

/// A lock with the import names that a `pyproject.toml` or a script gives its distributions.
pub(super) struct Environment<'v> {
    path: String,
    lock: &'v PyLock,
    renamed: Set<usize>,
    imports: Map<String, Set<usize>>,
}

/// Hash only runtime and build-affecting fields from `pyproject.toml`.
/// Excludes `[tool.*]`, `[dependency-groups]`, dev extras, and descriptive metadata.
pub(super) fn pyproject_hash(value: &Value) -> Hash {
    let mut effective = Table::new();
    if let Some(project) = value.get("project").and_then(Value::as_table) {
        let mut runtime = Table::new();
        for key in ["requires-python", "dependencies"] {
            if let Some(val) = project.get(key) {
                runtime.insert(key.to_owned(), val.clone());
            }
        }
        if let Some(opt) = project.get("optional-dependencies").and_then(Value::as_table) {
            let mut non_dev = Table::new();
            for (extra, deps) in opt {
                if !DEV_EXTRAS.contains(&extra.to_ascii_lowercase().as_str()) {
                    non_dev.insert(extra.clone(), deps.clone());
                }
            }
            if !non_dev.is_empty() {
                runtime.insert("optional-dependencies".to_owned(), Value::Table(non_dev));
            }
        }
        if !runtime.is_empty() {
            effective.insert("project".to_owned(), Value::Table(runtime));
        }
    }
    if let Some(build) = value.get("build-system") {
        effective.insert("build-system".to_owned(), build.clone());
    }
    digest("pyproject", [Value::Table(effective).to_string()])
}

impl PyLock {
    pub(super) fn new(path: &str, value: &Value) -> Result<Self> {
        let entries = value.get("package").and_then(Value::as_array).map_or(&[][..], Vec::as_slice);
        let mut names = Map::<String, Vec<usize>>::new();
        let mut imports = Map::<String, Set<usize>>::new();
        for (index, package) in entries.iter().enumerate() {
            let name = packages::package_name(path, package)?;
            names.entry(name.to_owned()).or_default().push(index);
            imports.entry(name.replace('-', "_")).or_default().insert(index);
        }
        let header = value.as_table().into_iter().flatten().filter(|(key, _)| *key != "package");
        let header = header.map(|(key, value)| (key.clone(), value.clone())).collect::<Table>();
        let extras = requested_extras(entries);
        let dependencies = entries.iter().map(|package| {
            let asked = package.get("name").and_then(Value::as_str).and_then(|name| extras.get(name));
            let optional = optional_dependencies(package)
                .filter(|(extra, _)| asked.is_some_and(|asked| asked.contains(extra.as_str())))
                .filter_map(|(_, deps)| deps.as_array());
            let all = package.get("dependencies").and_then(Value::as_array).into_iter().chain(optional);
            all.flatten().filter_map(|dep| names.get(dependency_name(dep)?)).flatten().copied().collect()
        });
        let own = |package: &Value| {
            let source = package.get("source");
            source.and_then(|s| s.get("virtual").or_else(|| s.get("editable"))).and_then(Value::as_str)
                == Some(".")
        };
        Ok(Self {
            header: Value::Table(header).to_string(),
            packages: entries.iter().map(Value::to_string).collect(),
            dependencies: dependencies.collect(),
            roots: (0..entries.len()).filter(|&index| own(&entries[index])).collect(),
            names,
            imports,
        })
    }

    fn closure(&self, mut queue: Set<usize>) -> Set<usize> {
        let mut visited = Set::new();
        while let Some(index) = queue.pop_first() {
            if visited.insert(index) {
                queue.extend(&self.dependencies[index]);
            }
        }
        visited
    }
}

impl<'v> Environment<'v> {
    /// Distribution and import names can differ. Use deptry's existing
    /// pyproject mapping only for distributions in this interpreter's lock.
    pub(super) fn new(path: &str, lock: &'v PyLock, metadata: Option<&Value>) -> Result<Self> {
        let mut found = Self { path: path.to_owned(), lock, renamed: Set::new(), imports: Map::new() };
        let aliases = metadata.and_then(|m| m.get("tool")?.get("deptry")?.get("package_module_name_map"));
        let aliases = aliases.and_then(Value::as_table).into_iter().flatten();
        let mut locked = aliases
            .filter_map(|(name, modules)| Some((lock.names.get(name)?, name, modules)))
            .collect::<Vec<_>>();
        // The first package of the lock with an invalid alias is the one reported.
        locked.sort_by_key(|(indices, ..)| indices[0]);
        for (indices, name, modules) in locked {
            found.renamed.extend(indices);
            for module in modules.as_array().map_or(std::slice::from_ref(modules), Vec::as_slice) {
                let module =
                    module.as_str().ok_or_else(|| invalid(format!("invalid import name for {name}")))?;
                found.imports.entry(module.to_owned()).or_default().extend(indices);
            }
        }
        Ok(found)
    }

    /// The packages behind an import name.
    fn packages(&self, import: &str) -> impl Iterator<Item = usize> {
        let default = self.lock.imports.get(import).into_iter().flatten();
        let default = default.filter(|index| !self.renamed.contains(index));
        default.chain(self.imports.get(import).into_iter().flatten()).copied()
    }

    fn import_names(&self) -> impl Iterator<Item = &String> {
        let kept = |name: &&String| self.packages(name).next().is_some();
        self.lock.imports.keys().filter(kept).chain(self.imports.keys())
    }

    /// Hash the header plus only the transitive package closure of reached
    /// third-party imports. Skips package entries when zero third-party imports are
    /// reached; falls back to full runtime closure if any import cannot be mapped.
    pub(super) fn hash(&self, reached: &Set<String>) -> Hash {
        let lock = self.lock;
        let selected = if reached.is_empty() {
            Set::new()
        } else if reached.iter().all(|import| self.packages(import).next().is_some()) {
            lock.closure(reached.iter().flat_map(|import| self.packages(import)).collect())
        } else if lock.roots.is_empty() {
            (0..lock.packages.len()).collect()
        } else {
            lock.closure(lock.roots.clone())
        };
        let mut packages = selected.into_iter().map(|i| lock.packages[i].as_str()).collect::<Vec<_>>();
        packages.sort_unstable();
        digest("uv-lock", std::iter::once(lock.header.as_str()).chain(packages))
    }
}

impl Repo<'_> {
    pub(super) fn finalize_python_locks(&mut self) {
        for lock in std::mem::take(&mut self.py_locks) {
            let hash = lock.hash(&self.reached_third_party);
            self.hashes.insert(lock.path, hash);
        }
    }

    pub(super) fn python_project(&mut self, file: &str) -> Result<()> {
        // A missing lock in an independent nested project never grants
        // access to packages from its parent. Match package discovery here.
        let mut dir = parent(file);
        while dir != root(file) && !self.vfs.contains(&format!("{dir}pyproject.toml")) {
            dir = parent(dir.trim_end_matches('/'));
        }
        let project = format!("{dir}pyproject.toml");
        let metadata = if self.vfs.contains(&project) {
            self.hashes.insert(project.clone(), self.vfs.pyproject_hash(&project)?.clone());
            Some(self.vfs.toml(&project)?)
        } else {
            None
        };
        if let Some(owner) = packages::workspace(self.vfs, dir, "pyproject.toml")? {
            let ws = format!("{owner}pyproject.toml");
            let hash = self.vfs.pyproject_hash(&ws)?.clone();
            self.hashes.insert(ws, hash);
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

    pub(super) fn python_lock(&mut self, path: &str, metadata: Option<&Value>) -> Result<()> {
        let lock = Environment::new(path, self.vfs.pylock(path)?, metadata)?;
        self.packages.entry(root(path).to_owned()).or_default().extend(lock.import_names().cloned());
        self.py_locks.push(lock);
        Ok(())
    }
}

fn dependency_name(dep: &Value) -> Option<&str> {
    dep.as_str().or_else(|| dep.get("name").and_then(Value::as_str))
}

fn optional_dependencies(pkg: &Value) -> impl Iterator<Item = (&String, &Value)> {
    pkg.get("optional-dependencies").and_then(Value::as_table).into_iter().flatten()
}

/// The extras any locked package asks of each distribution. An extra belongs
/// to the environment, not to the edge: `project -> alpha[fast]` installs what
/// `alpha` can import however `alpha` itself is reached.
fn requested_extras(entries: &[Value]) -> Map<&str, Set<&str>> {
    let mut extras = Map::<&str, Set<&str>>::new();
    for pkg in entries {
        let optional = optional_dependencies(pkg).filter_map(|(_, deps)| deps.as_array());
        for dep in pkg.get("dependencies").and_then(Value::as_array).into_iter().chain(optional).flatten() {
            if let Some(name) = dependency_name(dep)
                && let Some(names) = dep.get("extra").and_then(Value::as_array)
            {
                extras.entry(name).or_default().extend(names.iter().filter_map(Value::as_str));
            }
        }
    }
    extras
}
