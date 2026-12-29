//! What a command line asks of a server, which has the project's commits but cannot see this checkout.
use std::path::Path;

use tl_api::Target;
use tl_core::{Map, Result, invalid};
use tl_repo::{GitRepository, Repository};
use tl_run::Preview;

use crate::{settings, source};

/// How to run what the server has, whatever this checkout holds.
const ELSEWHERE: &str = "run this outside the checkout to use the source that the server has";

/// The target, and the commit of this checkout that it names. Without one the server runs its own source.
///
/// Files and presets of the checkout are never taken for those of the server: what differs from the commit
/// cannot run there, so it is refused.
pub(crate) fn target(cwd: &Path, raw: &str, names: &[String]) -> Result<(Target, Option<String>)> {
    let typed = || Ok((source::target(cwd, cwd, raw, names)?, None));
    let Ok(root) = tl_repo::project_root(cwd) else { return typed() };
    let root = root.canonicalize().map_err(tl_core::runtime)?;
    let target = source::target(&root, cwd, raw, names)?;
    let own = match &target {
        Target::File { path, .. } => root.join(path).is_file(),
        // What cannot be read names nothing here.
        Target::Preset(name) => settings::manifest(&root).is_ok_and(|found| found.run.contains_key(name)),
    };
    if own { Ok((target, Some(commit(&root)?))) } else { typed() }
}

/// The commit that holds exactly what the checkout has.
fn commit(root: &Path) -> Result<String> {
    let repo = GitRepository::open(root)?;
    if !repo.local_overrides()?.is_empty() {
        return Err(invalid(format!(
            "a server cannot see the dependencies that tl.local.toml overrides: remove [deps.override], or {ELSEWHERE}"
        )));
    }
    match repo.working_tree(&Map::new())?.preview() {
        Preview::Commit(revision) => Ok(revision.as_str().to_owned()),
        Preview::Tree(_) => Err(invalid(format!(
            "a server cannot see the uncommitted changes of this checkout: commit and push them, or {ELSEWHERE}"
        ))),
    }
}
