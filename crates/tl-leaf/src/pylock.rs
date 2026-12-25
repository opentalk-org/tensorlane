//! Prune Python manifests and lockfiles to runtime- and import-affecting fields.
use super::{Hash, Map, Set, digest};
use toml::{Table, Value};

const DEV_EXTRAS: &[&str] =
    &["dev", "test", "tests", "lint", "docs", "doc", "typing", "typecheck", "check", "format"];

pub(super) struct PyLock<'v> {
    pub path: String,
    pub value: &'v Value,
    pub import_to_dist: Map<String, Set<String>>,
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

/// Build the `import -> dist` alias map from `uv.lock` and optional `pyproject.toml`.
pub(super) fn index_lock<'v>(
    path: &str,
    value: &'v Value,
    metadata: Option<&Value>,
    names: &mut Set<String>,
) -> super::Result<PyLock<'v>> {
    let mut import_to_dist = Map::<String, Set<String>>::new();
    // Distribution and import names can differ. Use deptry's existing
    // pyproject mapping only for distributions in this interpreter's lock.
    let aliases = metadata.and_then(|m| m.get("tool")?.get("deptry")?.get("package_module_name_map"));
    if let Some(entries) = value.get("package").and_then(Value::as_array) {
        for pkg in entries {
            let name = crate::packages::package_name(path, pkg)?;
            match aliases.and_then(|a| a.get(name)) {
                None => {
                    let imp = name.replace('-', "_");
                    names.insert(imp.clone());
                    import_to_dist.entry(imp).or_default().insert(name.to_owned());
                }
                Some(modules) => {
                    let imports =
                        modules.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(modules));
                    for module in imports {
                        let module = module
                            .as_str()
                            .ok_or_else(|| super::invalid(format!("invalid import name for {name}")))?;
                        names.insert(module.to_owned());
                        import_to_dist.entry(module.to_owned()).or_default().insert(name.to_owned());
                    }
                }
            }
        }
    }
    Ok(PyLock { path: path.to_owned(), value, import_to_dist })
}

/// Hash a `uv.lock` header plus only the transitive package closure of reached
/// third-party imports. Skips package entries when zero third-party imports are
/// reached; falls back to full runtime closure if any import cannot be mapped.
pub(super) fn uv_lock_hash(lock: &PyLock<'_>, reached: &Set<String>) -> Hash {
    let mut header = Table::new();
    if let Some(root) = lock.value.as_table() {
        for (k, v) in root {
            if k != "package" {
                header.insert(k.clone(), v.clone());
            }
        }
    }
    let header_str = Value::Table(header).to_string();
    if reached.is_empty() {
        return digest("uv-lock", [header_str]);
    }
    let Some(entries) = lock.value.get("package").and_then(Value::as_array) else {
        return digest("uv-lock", [header_str]);
    };
    let mut by_name = Map::<&str, Vec<usize>>::new();
    for (idx, pkg) in entries.iter().enumerate() {
        if let Some(name) = pkg.get("name").and_then(Value::as_str) {
            by_name.entry(name).or_default().push(idx);
        }
    }
    let mut seeds = Set::new();
    let mut unmapped = false;
    for imp in reached {
        if let Some(dists) = lock.import_to_dist.get(imp) {
            let mut found = false;
            for dist in dists {
                if let Some(indices) = by_name.get(dist.as_str()) {
                    seeds.extend(indices.iter().copied());
                    found = true;
                }
            }
            if !found {
                unmapped = true;
            }
        } else {
            unmapped = true;
        }
    }
    let selected = if unmapped {
        runtime_closure(entries, &by_name)
    } else {
        transitive_closure(entries, &by_name, seeds)
    };
    let mut pkg_strings: Vec<String> = selected.into_iter().map(|i| entries[i].to_string()).collect();
    pkg_strings.sort_unstable();
    digest("uv-lock", std::iter::once(header_str).chain(pkg_strings))
}

fn runtime_closure(entries: &[Value], by_name: &Map<&str, Vec<usize>>) -> Set<usize> {
    let mut roots = Set::new();
    for (idx, pkg) in entries.iter().enumerate() {
        let is_virtual = pkg
            .get("source")
            .and_then(|s| s.get("virtual").or_else(|| s.get("editable")))
            .and_then(Value::as_str)
            == Some(".");
        if is_virtual {
            roots.insert(idx);
        }
    }
    if roots.is_empty() { (0..entries.len()).collect() } else { transitive_closure(entries, by_name, roots) }
}

fn transitive_closure(
    entries: &[Value],
    by_name: &Map<&str, Vec<usize>>,
    mut queue: Set<usize>,
) -> Set<usize> {
    let extras = requested_extras(entries);
    let mut visited = Set::new();
    while let Some(idx) = queue.pop_first() {
        if !visited.insert(idx) {
            continue;
        }
        let pkg = &entries[idx];
        let selected = pkg.get("name").and_then(Value::as_str).and_then(|name| extras.get(name));
        let optional = optional_dependencies(pkg)
            .filter(|(extra, _)| selected.is_some_and(|s| s.contains(extra.as_str())))
            .filter_map(|(_, deps)| deps.as_array());
        for dep in pkg.get("dependencies").and_then(Value::as_array).into_iter().chain(optional).flatten() {
            if let Some(name) = dependency_name(dep)
                && let Some(next) = by_name.get(name)
            {
                queue.extend(next.iter().copied());
            }
        }
    }
    visited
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
