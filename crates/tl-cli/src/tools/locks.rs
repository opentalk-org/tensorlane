use tl_core::{Map, Result, invalid, runtime};
use tl_lang::{Lock, Manifest, Pin};
use tl_repo::{Resolver, WorkingTree};
use tl_run::GitRevision;
use tl_source::{InMemoryVfs, Vfs};

fn manifest(tree: &WorkingTree) -> Result<Manifest> {
    if tree.contains("tl.toml") {
        tl_lang::parse_manifest(&tree.text("tl.toml")?)
    } else {
        Ok(Manifest::default())
    }
}

pub(super) fn mount(tree: &mut WorkingTree, locked: bool) -> Result<()> {
    let cfg = manifest(tree)?;
    let pins = if !cfg.deps.is_empty() || locked { tl_lang::lock(tree, &cfg)? } else { return Ok(()) };
    if locked {
        tl_lang::verify_lock(tree, &cfg, &pins)?;
    }
    let local = tree
        .local_config()?
        .map(|s| toml::from_str::<toml::Value>(&s).map_err(|_| invalid("invalid tl.local.toml")))
        .transpose()?;
    for (alias, pin) in pins.deps {
        let dir =
            local.as_ref().and_then(|v| v.get("deps")?.get("override")?.get(&alias)?.get("path")?.as_str());
        if let Some(dir) = dir {
            if locked {
                return Err(invalid("dependency override is incompatible with --locked"));
            }
            tree.mount_override(&alias, dir.as_ref())?;
        } else {
            tree.mount(&alias, &GitRevision::parse(&pin.sha)?)?;
        }
    }
    Ok(())
}

pub(super) fn update(tree: &WorkingTree) -> Result<()> {
    let cfg = manifest(tree)?;
    let inputs = tl_lang::package_inputs(tree, &cfg)?;
    let mut lock = Lock { packages: inputs.hashes, ..Default::default() };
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
    for (alias, dep) in &cfg.deps {
        let sha = tree.pin(&dep.git, &dep.rev)?;
        lock.deps.insert(
            alias.clone(),
            Pin { git: dep.git.clone(), rev: dep.rev.clone(), sha: sha.as_str().into() },
        );
    }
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
