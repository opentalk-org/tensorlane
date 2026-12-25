//! Crates that only the tests of an operation's package need. Cargo reads
//! their manifests for every build, and its first resolver also adds the
//! features that they ask for.
use super::cargo::{directory, package, workspace_manifest};
use super::prune::{dependency_groups, dev_dependencies, inherits, prune_cargo_toml, prune_metadata};
use super::{Repo, Result, targets};
use tl_core::{Map, Set};
use toml::Value;

/// The manifests of the test dependencies of `manifest` that have a path, and
/// of all that these need. `names` receives the packages by name.
pub(super) fn manifests(repo: &Repo<'_>, manifest: &str, names: &mut Set<String>) -> Result<Vec<String>> {
    let mut found = Vec::new();
    let mut seen = Set::new();
    let mut pending = vec![manifest.to_owned()];
    while let Some(owner) = pending.pop() {
        let cargo = repo.vfs.toml(&owner)?;
        let specs: Vec<_> = if owner == manifest {
            dev_dependencies(cargo).collect()
        } else {
            dependency_groups(cargo).flatten().collect()
        };
        for (name, spec) in specs {
            let (base, spec) = match shared(repo, &owner, name, spec)? {
                Some(definition) => definition,
                None => (owner.clone(), spec),
            };
            names.insert(package(name, spec).to_owned());
            let Some(path) = spec.get("path").and_then(Value::as_str) else { continue };
            let file = format!("{}Cargo.toml", directory(&base, path)?);
            if repo.vfs.contains(&file) && seen.insert(file.clone()) {
                found.push(file.clone());
                pending.push(file);
            }
        }
    }
    Ok(found)
}

/// The definition that `name.workspace = true` stands for, and its manifest.
fn shared<'v>(repo: &Repo<'v>, owner: &str, name: &str, spec: &Value) -> Result<Option<(String, &'v Value)>> {
    if !inherits(spec) {
        return Ok(None);
    }
    let Some(root) = workspace_manifest(repo, owner, repo.vfs.toml(owner)?)? else { return Ok(None) };
    let definition = repo.vfs.toml(&root)?.get("workspace").and_then(|w| w.get("dependencies")?.get(name));
    Ok(definition.map(|definition| (root, definition)))
}

/// What the test dependencies can add to a build that unifies features.
pub(super) fn features(repo: &Repo<'_>, manifest: &str, names: &mut Set<String>) -> Result<Value> {
    let mut features = Map::new();
    for (name, spec) in dev_dependencies(repo.vfs.toml(manifest)?) {
        if let Some((_, definition)) = shared(repo, manifest, name, spec)? {
            features.insert(name.clone(), definition.clone());
        }
    }
    for file in manifests(repo, manifest, names)? {
        let mut cargo = repo.vfs.toml(&file)?.as_table().cloned().unwrap_or_default();
        prune_cargo_toml(&mut cargo, false);
        prune_metadata(&mut cargo);
        features.insert(file, Value::Table(cargo));
    }
    Ok(Value::Table(features.into_iter().collect()))
}

/// Supply them as build inputs, with the files that Cargo looks for.
pub(super) fn supply(repo: &mut Repo<'_>, manifest: &str) -> Result<()> {
    for file in manifests(repo, manifest, &mut Set::new())? {
        repo.record(&file, repo.vfs.bytes(&file)?);
        targets::unused(repo, &file)?;
        let cargo = repo.vfs.toml(&file)?;
        let library = cargo.get("lib").and_then(|lib| lib.get("path")?.as_str());
        for path in [library.unwrap_or("src/lib.rs"), "src/main.rs"] {
            let path = super::resolve(&file, path)?;
            if repo.vfs.contains(&path) {
                repo.record(&path, repo.vfs.bytes(&path)?);
            }
        }
    }
    Ok(())
}
