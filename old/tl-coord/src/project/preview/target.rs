//! What a plan or a repeated run selects: targets, branch, cache and seed.
use tl_api::{Plan, Selection, Target};
use tl_core::{Result, invalid, repo_path};
use tl_lang::Manifest;

pub(super) struct Resolved {
    pub(super) paths: Vec<String>,
    pub(super) branch: String,
    pub(super) cache: Option<String>,
    pub(super) seed: Option<String>,
}

pub(super) fn resolve(request: Plan, cfg: &mut Manifest) -> Result<Resolved> {
    let Selection { target, from_ref, cache } = request.selection;
    let (paths, branch, preset) = match target {
        Target::File { path, names } => {
            repo_path(&path)?;
            if !path.ends_with(".tlane") || names.iter().any(|n| n.is_empty() || n.contains(':')) {
                return Err(invalid("expected a .tlane file and optional table or column names"));
            }
            let bytes = (path.len() + 1)
                .saturating_mul(names.len())
                .saturating_add(names.iter().map(String::len).sum::<usize>());
            if bytes > tl_api::FRAME_BYTES {
                return Err(invalid("expanded target names exceed the selection budget"));
            }
            let paths = if names.is_empty() {
                vec![path]
            } else {
                names.iter().map(|name| format!("{path}:{name}")).collect()
            };
            (paths, None, None)
        }
        Target::Preset(name) => {
            let preset =
                cfg.run.remove(&name).ok_or_else(|| invalid(format!("unknown run preset {name}")))?;
            (preset.targets, preset.branch, preset.cache)
        }
    };
    let branch =
        request.branch.or(branch).or(request.local_branch).unwrap_or_else(|| cfg.project.branch.clone());
    if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
        return Err(invalid("expected a valid data branch"));
    }
    if let Some(name) = &from_ref {
        let reference = name.split_once(':').map_or(name.as_str(), |(_, r)| r);
        if !tl_lang::valid_reference(reference) || reference.starts_with("failed/") {
            return Err(invalid("expected a successful branch or commit for --from"));
        }
    }
    Ok(Resolved { paths, branch, cache: cache.or(preset), seed: from_ref })
}

/// What a repeated run counts as: its targets, or a preset the caller may
/// start that has exactly those.
pub(super) fn repeated(scope: &tl_run::Scope, paths: &[String], cfg: &Manifest) -> Result<Vec<String>> {
    let preset =
        scope.runs.iter().flatten().find(|name| cfg.run.get(*name).is_some_and(|p| p.targets == paths));
    let asked = preset.map_or_else(|| paths.to_vec(), |name| vec![name.clone()]);
    scope.starts(&asked)?;
    Ok(asked)
}
