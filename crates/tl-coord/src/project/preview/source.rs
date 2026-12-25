//! Mount private checkout proposals or reopen their exact archived Git objects.
use super::{
    Compiled, GitRepository, GitRevision, GitVfs, Manifest, Map, Preview, Result, dependencies, invalid,
};
use tl_lang::Frontend;
use tl_repo::Dependency;

fn revisions(pins: tl_lang::Lock) -> Result<Map<String, Dependency>> {
    pins.deps
        .into_iter()
        .map(|(alias, pin)| {
            let revision = GitRevision::parse(&pin.sha)?;
            Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
        })
        .collect()
}

pub(in crate::project) fn compile(
    repo: &GitRepository,
    source: GitVfs,
    cfg: &Manifest,
    locked: bool,
    syntax: Option<tl_leaf::PythonSyntax>,
    overrides: &Map<String, Preview>,
) -> Result<Compiled> {
    compile_with(repo, source, cfg, locked, syntax, overrides, None)
}

pub(in crate::project) fn compile_with(
    repo: &GitRepository,
    source: GitVfs,
    cfg: &Manifest,
    locked: bool,
    syntax: Option<tl_leaf::PythonSyntax>,
    overrides: &Map<String, Preview>,
    archive: Option<(&std::path::Path, &Map<String, String>)>,
) -> Result<Compiled> {
    if !overrides.is_empty() && repo.bare() {
        return Err(invalid("local dependency overrides require a local destination"));
    }
    if locked && !overrides.is_empty() {
        return Err(invalid("dependency override is incompatible with --locked"));
    }
    let lock = tl_lang::lock(&source, cfg)?;
    if locked {
        tl_lang::verify_lock(&source, cfg, &lock)?;
    }
    let mut required = Map::new();
    dependencies::collect(&mut required, "", cfg, &lock);
    if !overrides.is_empty() {
        let local = if archive.is_some() { Map::new() } else { repo.override_stores()? };
        for (alias, revision) in overrides {
            let mount = format!("@{alias}/");
            if local.contains_key(alias) || archive.is_some_and(|(_, copies)| copies.contains_key(&mount)) {
                let sha = match revision {
                    Preview::Commit(sha) => sha.as_str().into(),
                    Preview::Tree(_) => String::new(),
                };
                required.insert(mount, (sha, local.get(alias).map(|s| s.name.clone())));
            } else if let Some((sha, _)) = required.get_mut(&mount) {
                sha.clear();
            }
        }
    }
    let source = repo.mount_sources(
        source,
        &revisions(lock)?,
        overrides,
        archive.map(|(dir, _)| dir),
        |prefix, view| {
            let (cfg, pins) = tl_lang::project_pins(view, locked)?;
            dependencies::collect(&mut required, prefix, &cfg, &pins);
            revisions(pins)
        },
    )?;
    let mut frontend = Frontend::new(tl_sql::validate_view);
    if let Some(syntax) = syntax {
        frontend = frontend.with_python_syntax(syntax);
    }
    let current = frontend.compile(&source)?;
    if let Some(root) = current.names.unlocked.first() {
        return Err(tl_core::invalid(format!(
            "{root} has no root ID in tl.lock, use tl check --update-lock"
        )));
    }
    if repo.bare() {
        tl_lang::portable(&current.graph)?;
    }
    Ok(Compiled { current, source, required })
}

pub(in crate::project) fn archived(repo: &GitRepository, revision: GitRevision) -> Result<Compiled> {
    let source = repo.at_preview(&Preview::Commit(revision))?;
    let cfg = tl_lang::project_manifest(&source, None)?;
    compile(repo, source, &cfg, false, None, &Map::new())
}
