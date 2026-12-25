use tl_core::{Map, Result, invalid, runtime};
use tl_lang::{Lock, Manifest, Pin};
use tl_repo::{Dependency, Resolver, WorkingTree};
use tl_run::GitRevision;
use tl_source::{InMemoryVfs, Vfs};

fn manifest(tree: &WorkingTree) -> Result<Manifest> {
    if tree.contains("tl.toml") {
        tl_lang::parse_manifest(&tree.text("tl.toml")?)
    } else {
        Ok(Manifest::default())
    }
}

fn direct(view: &dyn Vfs, locked: bool) -> Result<Map<String, Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, locked)?;
    pins.deps
        .into_iter()
        .map(|(alias, pin)| {
            let revision = GitRevision::parse(&pin.sha)?;
            Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
        })
        .collect()
}

pub(super) fn mount(tree: &mut WorkingTree, locked: bool) -> Result<()> {
    // For ordinary checks without dependencies keep lock diagnostics in
    // the frontend's check report. Local settings still require validation.
    let skip = !locked && manifest(tree)?.deps.is_empty();
    tree.mount_project(locked, |prefix, view| {
        if prefix.is_empty() && skip {
            return Ok(Map::new());
        }
        direct(view, locked)
    })
}

/// After a lock update, give every data file the compiled project reads a root ID.
pub(super) fn files(tree: &WorkingTree, files: &tl_core::Set<String>) -> Result<()> {
    let mut lock: Lock =
        toml::from_str(&tree.text("tl.lock")?).map_err(|e| invalid(format!("tl.lock: {e}")))?;
    let roots = tl_lang::allocate_files(tree, files, &lock.roots, &mut fresh_root)?;
    if roots == lock.roots {
        return Ok(());
    }
    lock.roots = roots;
    tree.write(&Map::from([("tl.lock".into(), toml::to_string(&lock).map_err(runtime)?)]))
}

/// A root ID unique to this allocation: never derived from the declaration
/// alone, so a deleted and redeclared root starts empty.
fn fresh_root(name: &str) -> tl_core::Hash {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    tl_core::digest(
        "root-id-v1",
        [name.as_bytes(), &nanos.as_nanos().to_le_bytes(), &std::process::id().to_le_bytes()],
    )
}

pub(super) fn update(tree: &WorkingTree) -> Result<()> {
    let cfg = manifest(tree)?;
    let inputs = tl_lang::package_inputs(tree, &cfg)?;
    let prior: Lock = if tree.contains("tl.lock") {
        toml::from_str(&tree.text("tl.lock")?).map_err(|e| invalid(format!("tl.lock: {e}")))?
    } else {
        Lock::default()
    };
    let roots = tl_lang::allocate_roots(tree, &prior.roots, &mut fresh_root)?;
    let mut lock = Lock { packages: inputs.hashes, roots, ..Default::default() };
    let mut changes = Map::new();
    if !lock.packages.is_empty() {
        let resolver = Resolver::stage(tree)?;
        for (manifest, output) in inputs.outputs {
            if !output.ends_with(".lock") || output == "tl.lock" || changes.contains_key(&output) {
                return Err(invalid("package locks require distinct .lock output paths"));
            }
            let text = resolver.lock(&manifest)?;
            changes.insert(output, text);
        }
    }
    let mut pins = Map::new();
    for (alias, dep) in &cfg.deps {
        let sha = tree.pin(&dep.git, &dep.rev)?;
        lock.deps.insert(
            alias.clone(),
            Pin {
                git: dep.git.clone(),
                rev: dep.rev.clone(),
                sha: sha.as_str().into(),
                path: dep.path.clone(),
            },
        );
        pins.insert(
            alias.clone(),
            Dependency { git: dep.git.clone(), revision: sha, path: dep.path.clone() },
        );
    }
    tree.pin_children(&pins, direct)?;
    changes.insert("tl.lock".into(), toml::to_string(&lock).map_err(runtime)?);
    let mut staged = InMemoryVfs::default();
    for (path, text) in &changes {
        staged.add(path, text.as_bytes())
    }
    for path in lock
        .packages
        .keys()
        .map(String::as_str)
        .chain(["tl.toml"])
        .chain(cfg.python.iter().map(|p| p.lockfile.as_str()))
        .chain(cfg.rust.iter().map(|r| r.lockfile.as_str()))
    {
        if tree.contains(path) && !staged.0.contains_key(path) {
            staged.add(path, tree.read(path)?)
        }
    }
    tl_lang::read_manifest(&staged)?;
    for path in changes.keys().filter(|p| p.as_str() != "tl.lock") {
        lock.packages.insert(path.clone(), tl_lang::package_hash(&staged, path)?);
    }
    changes.insert("tl.lock".into(), toml::to_string(&lock).map_err(runtime)?);
    tree.write(&changes)
}
