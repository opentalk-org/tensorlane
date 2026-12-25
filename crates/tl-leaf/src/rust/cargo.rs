//! Build the effective Cargo inputs of a single operation. Only the entry
//! workspace can select patches and profiles, including for path dependencies.
use super::{Repo, Result, crate_dir, dev, invalid, parent, prune, resolve, root, targets};
use crate::validate_manifest;
use prune::{declared_paths, dependency_groups, inherits};
use tl_core::{Map, Set};
use toml::{Table, Value};

#[derive(Default)]
struct Packages {
    pending: Set<(String, Option<String>)>,
    root_crates: Set<String>,
    direct_deps: Set<String>,
}

pub(super) fn inspect(repo: &mut Repo<'_>, dir: &str, entry_file: &str, entry_opaque: bool) -> Result<()> {
    Packages::default().visit(repo, dir, Some((entry_file, entry_opaque)))
}

pub(super) fn build(
    repo: &mut Repo<'_>,
    dir: &str,
    entry: &str,
    entry_opaque: bool,
) -> Result<(String, Option<String>)> {
    let manifest = format!("{dir}Cargo.toml");
    let cargo = repo.vfs.toml(&manifest)?;
    let target = cargo.get("lib").and_then(|lib| lib.get("path")?.as_str()).unwrap_or("src/lib.rs");
    if cargo.get("package").is_none() || resolve(&manifest, target)? != entry {
        return Err(invalid(format!("{entry}: import the Cargo package library target")));
    }
    inspect(repo, dir, entry, entry_opaque)?;
    for manifest in repo.hashes.keys().filter(|p| p.ends_with("Cargo.toml")).cloned().collect::<Vec<_>>() {
        targets::unused(repo, &manifest)?;
    }
    dev::supply(repo, &manifest)?;
    // The logical hash follows only inherited workspace settings. Cargo
    // itself needs the immutable workspace manifest to resolve these.
    let workspace = workspace_manifest(repo, &manifest, cargo)?;
    if let Some(owner) = &workspace {
        // Cargo parses every workspace member, including unselected packages,
        // and discovers implicit targets by file existence. Supply manifests
        // and target roots as build inputs only. Unrelated members never enter
        // the logical operation hash computed by inspect().
        for path in repo.vfs.paths() {
            if path.starts_with(parent(owner))
                && root(path) == root(entry)
                && (path.rsplit('/').next() == Some("Cargo.toml")
                    || path.ends_with("src/lib.rs")
                    || path.ends_with("src/main.rs")
                    || path.ends_with(".rs") && parent(path).ends_with("src/bin/"))
            {
                repo.record(path, repo.vfs.bytes(path)?);
            }
        }
    }
    let owner = workspace.as_deref().unwrap_or(&manifest);
    let lock = repo.root_lock(owner, "rust", "Cargo.lock")?;
    let custom = parent(owner) == root(owner) && lock != format!("{}Cargo.lock", root(owner));
    Ok((profile(repo, &manifest)?.unwrap_or("release").into(), custom.then_some(lock)))
}

impl Packages {
    fn visit(&mut self, repo: &mut Repo<'_>, dir: &str, entry: Option<(&str, bool)>) -> Result<()> {
        let manifest = format!("{dir}Cargo.toml");
        if !repo.seen.insert(manifest.clone()) {
            return Ok(());
        }
        let cargo = repo.vfs.toml(&manifest)?;
        validate_manifest(&manifest, cargo)?;
        let workspace = workspace_manifest(repo, &manifest, cargo)?;
        let owner = workspace.as_deref().unwrap_or(&manifest);
        let mut effective =
            cargo.as_table().ok_or_else(|| invalid(format!("{manifest}: expected table")))?.clone();
        // Catalogs affect this build only through selected definitions.
        effective.remove("workspace");
        effective.remove("patch");
        effective.remove("profile");
        let unified = entry.is_some() && prune::unifies(repo.vfs.toml(owner)?);
        prune::prune_cargo_toml(&mut effective, unified);
        if unified && prune::dev_dependencies(cargo).next().is_some() {
            effective
                .insert("features-of-tests".into(), dev::features(repo, &manifest, &mut self.direct_deps)?);
        }
        if let Some(name) = cargo.get("package").and_then(|p| p.get("name")?.as_str()) {
            self.root_crates.insert(name.to_owned());
        }
        for (name, spec) in dependency_groups(cargo).flatten() {
            if !inherits(spec) {
                self.dependency(repo, &manifest, name, spec)?;
            }
        }
        if workspace.is_some() {
            let inherited = self.inherited_settings(repo, owner, cargo)?;
            effective.insert("workspace".into(), Value::Table(inherited));
        }
        if entry.is_some() {
            let local_lock = format!("{}Cargo.lock", parent(owner));
            let lock = if parent(owner) == root(owner) || !repo.vfs.contains(&local_lock) {
                repo.root_lock(owner, "rust", "Cargo.lock")?
            } else {
                local_lock
            };
            let pins = if repo.vfs.contains(&lock) {
                let value = repo.vfs.toml(&lock)?;
                validate_manifest(&lock, value)?;
                Some(value)
            } else {
                None
            };
            let settings = repo.vfs.toml(owner)?;
            if let Some(patches) = settings.get("patch") {
                let selected = self.patches(repo, owner, patches, pins)?;
                if !selected.is_empty() {
                    effective.insert("patch".into(), Value::Table(selected));
                }
            }
            if let Some(replacements) = settings.get("replace").and_then(Value::as_table) {
                for (name, spec) in replacements {
                    if spec.get("path").is_some() {
                        self.dependency(repo, owner, name, spec)?;
                    }
                }
                effective.insert("replace".into(), Value::Table(replacements.clone()));
            }
            if let Some(value) = pins {
                let hash = prune::cargo_lock_hash(value, &self.root_crates, &self.direct_deps);
                repo.hashes.insert(lock, hash);
            }
            profiles(repo, owner, settings, &mut effective)?;
        }
        // Opaque code, a build script or an unknown macro may read any field.
        if !targets::library(repo, &manifest, cargo, entry)? {
            prune::prune_metadata(&mut effective);
        }
        repo.record(&manifest, Value::Table(effective).to_string());
        Ok(())
    }

    fn dependency(&mut self, repo: &mut Repo<'_>, owner: &str, name: &str, spec: &Value) -> Result<()> {
        let pkg = package(name, spec);
        repo.packages.entry(root(owner).into()).or_default().insert(pkg.to_string());
        self.direct_deps.insert(pkg.to_owned());
        if let Some(path) = spec.get("path") {
            let path = path.as_str().ok_or_else(|| invalid(format!("{owner}: invalid path for {name}")))?;
            self.visit(repo, &directory(owner, path)?, None)
        } else {
            let source = spec
                .get("git")
                .or_else(|| spec.get("registry"))
                .and_then(Value::as_str)
                .unwrap_or("crates-io");
            self.pending.insert((pkg.to_owned(), Some(source.to_owned())));
            Ok(())
        }
    }

    fn inherited_settings(&mut self, repo: &mut Repo<'_>, owner: &str, cargo: &Value) -> Result<Table> {
        let settings = repo.vfs.toml(owner)?;
        validate_manifest(owner, settings)?;
        let workspace = settings
            .get("workspace")
            .and_then(Value::as_table)
            .ok_or_else(|| invalid(format!("{owner}: missing [workspace]")))?;
        let mut used = Table::new();
        for (name, dep) in dependency_groups(cargo).flatten() {
            if !inherits(dep) || used.contains_key(name) {
                continue;
            }
            let definition = workspace
                .get("dependencies")
                .and_then(|deps| deps.get(name))
                .ok_or_else(|| invalid(format!("{owner}: missing workspace dependency {name}")))?;
            self.dependency(repo, owner, name, definition)?;
            used.insert(name.clone(), definition.clone());
        }
        let mut result = Table::new();
        result.insert("dependencies".into(), Value::Table(used));
        if let Some(resolver) = workspace.get("resolver") {
            result.insert("resolver".into(), resolver.clone());
        } else if settings.get("package").is_some() {
            // The root package's own resolver or edition then decides.
            result.insert("unified".into(), prune::unifies(settings).into());
        }
        if let Some(package) = cargo.get("package").and_then(Value::as_table) {
            let mut fields = Table::new();
            for (name, field) in package {
                if inherits(field) {
                    let value = workspace
                        .get("package")
                        .and_then(|p| p.get(name))
                        .ok_or_else(|| invalid(format!("{owner}: missing workspace package field {name}")))?;
                    fields.insert(name.clone(), value.clone());
                }
            }
            result.insert("package".into(), Value::Table(fields));
        }
        Ok(result)
    }

    fn patches(
        &mut self,
        repo: &mut Repo<'_>,
        owner: &str,
        patches: &Value,
        pins: Option<&Value>,
    ) -> Result<Table> {
        // Cargo records dependency names with optional version/source suffixes.
        // Follow only lock edges from reached packages, never the entire workspace.
        let mut edges = Map::<&str, Set<&str>>::new();
        let mut unused: Set<_> = pins
            .and_then(|lock| lock.get("patch")?.get("unused")?.as_array())
            .into_iter()
            .flatten()
            .filter_map(local_package)
            .collect();
        for pin in pins.and_then(|lock| lock.get("package")).and_then(Value::as_array).into_iter().flatten() {
            if let Some(id) = local_package(pin) {
                unused.remove(&id);
            }
            if let Some(name) = pin.get("name").and_then(Value::as_str)
                && let Some(deps) = pin.get("dependencies").and_then(Value::as_array)
            {
                edges.entry(name).or_default().extend(
                    deps.iter().filter_map(Value::as_str).filter_map(|s| s.split_whitespace().next()),
                );
            }
        }
        let sources = patches.as_table().ok_or_else(|| invalid(format!("{owner}: invalid patch table")))?;
        let mut candidates = Map::<_, Vec<_>>::new();
        for (source, entries) in sources {
            let entries =
                entries.as_table().ok_or_else(|| invalid(format!("{owner}: invalid patch source")))?;
            for (alias, spec) in entries {
                candidates.entry(package(alias, spec)).or_default().push((source, alias, spec));
            }
        }
        let mut selected = Map::<String, Table>::new();
        let mut seen = Set::new();
        while let Some((name, registry)) = self.pending.pop_first() {
            if !seen.insert((name.clone(), registry.clone())) {
                continue;
            }
            if let Some(children) = edges.get(name.as_str()) {
                self.pending.extend(children.iter().map(|child| (child.to_string(), None)));
            }
            for &(source, alias, spec) in candidates.get(name.as_str()).into_iter().flatten() {
                if registry.as_ref().is_some_and(|s| s.trim_end_matches('/') != source.trim_end_matches('/'))
                {
                    continue;
                }
                if let Some(path) = spec.get("path") {
                    if !unused.is_empty()
                        && let Some(path) = path.as_str()
                    {
                        let file = format!("{}Cargo.toml", directory(owner, path)?);
                        let manifest = repo.vfs.toml(&file)?;
                        if let Some(id) = manifest.get("package").and_then(local_package)
                            && unused.contains(&id)
                        {
                            continue;
                        }
                    }
                    self.dependency(repo, owner, alias, spec)?;
                }
                selected.entry(source.clone()).or_default().insert(alias.clone(), spec.clone());
            }
        }
        Ok(selected.into_iter().map(|(key, group)| (key, Value::Table(group))).collect())
    }
}

// Only suppress an exact unused local version. Registry sources and
// unresolved workspace versions cannot identify a path patch unambiguously.
fn local_package(pkg: &Value) -> Option<(&str, &str)> {
    if pkg.get("source").is_some() {
        return None;
    }
    Some((pkg.get("name")?.as_str()?, pkg.get("version")?.as_str()?))
}

fn profile<'a>(repo: &Repo<'a>, owner: &str) -> Result<Option<&'a str>> {
    let path = format!("{}tl.toml", root(owner));
    Ok(if repo.vfs.contains(&path) {
        repo.vfs.toml(&path)?.get("rust").and_then(|t| t.get("profile")).and_then(Value::as_str)
    } else {
        None
    })
}

fn profiles(repo: &Repo<'_>, owner: &str, settings: &Value, effective: &mut Table) -> Result<()> {
    let selected = profile(repo, owner)?;
    let profiles = settings.get("profile");
    let mut profile = selected.unwrap_or("release");
    if selected.is_some() {
        effective.insert("selected-profile".into(), Value::String(profile.into()));
    }
    let mut used = Table::new();
    loop {
        let fields = profiles.and_then(|profiles| profiles.get(profile));
        if let Some(fields) = fields
            && used.insert(profile.into(), fields.clone()).is_some()
        {
            return Err(invalid(format!("{owner}: cyclic profile inheritance")));
        }
        let parent =
            fields.and_then(|fields| fields.get("inherits")).and_then(Value::as_str).or(match profile {
                "test" => Some("dev"),
                "bench" => Some("release"),
                _ => None,
            });
        let Some(name) = parent else { break };
        profile = name;
    }
    if !used.is_empty() {
        effective.insert("profile".into(), Value::Table(used));
    }
    Ok(())
}

pub(super) fn package<'a>(name: &'a str, spec: &'a Value) -> &'a str {
    spec.get("package").and_then(Value::as_str).unwrap_or(name)
}

pub(super) fn explicit_target(repo: &Repo<'_>, file: &str) -> Result<bool> {
    let Some(dir) = crate_dir(repo, file)? else { return Ok(false) };
    let manifest = format!("{dir}Cargo.toml");
    for path in declared_paths(repo.vfs.toml(&manifest)?) {
        if resolve(&manifest, path)? == file {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn directory(manifest: &str, path: &str) -> Result<String> {
    let mut dir = resolve(manifest, path)?;
    if !dir.is_empty() && !dir.ends_with('/') {
        dir.push('/');
    }
    Ok(dir)
}

pub(super) fn workspace_manifest(repo: &Repo<'_>, manifest: &str, cargo: &Value) -> Result<Option<String>> {
    if let Some(path) = cargo.get("package").and_then(|p| p.get("workspace")) {
        let path = path.as_str().ok_or_else(|| invalid(format!("{manifest}: invalid package.workspace")))?;
        return Ok(Some(format!("{}Cargo.toml", directory(manifest, path)?)));
    }
    if cargo.get("workspace").is_some() {
        return Ok(Some(manifest.into()));
    }
    if let Some(dir) = crate::packages::workspace(repo.vfs, parent(manifest), "Cargo.toml")? {
        return Ok(Some(format!("{dir}Cargo.toml")));
    }
    if dependency_groups(cargo).any(|deps| deps.values().any(inherits)) {
        return Err(invalid(format!("{manifest}: missing Cargo workspace for inherited dependency")));
    }
    Ok(None)
}
