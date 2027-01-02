//! What a command line asks of a server, which cannot see this checkout until somebody sends it.
use std::{
    io::Read,
    path::{Path, PathBuf},
};

use bytes::Bytes;
use tl_api::{MAX_UPLOAD, Target};
use tl_core::{Map, Result, invalid, runtime};
use tl_repo::{GitRepository, Repository};
use tl_run::{GitRevision, Preview};
use tl_source::Vfs;

use crate::{
    settings,
    source::{self, Frozen},
};

/// This checkout as a commit, which nobody has pushed yet.
#[derive(Clone)]
pub(crate) struct Snapshot {
    pub root: PathBuf,
    pub sha: GitRevision,
}

/// The target, and this checkout as it is now if that has it. Otherwise the server runs its own source.
///
/// Files and presets of the checkout are never taken for those of the server.
pub(crate) fn target(cwd: &Path, raw: &str, names: &[String]) -> Result<(Target, Option<Snapshot>)> {
    let typed = || Ok((source::target(cwd, cwd, raw, names)?, None));
    let Ok(root) = tl_repo::project_root(cwd) else { return typed() };
    let root = root.canonicalize().map_err(tl_core::runtime)?;
    let target = source::target(&root, cwd, raw, names)?;
    let own = match &target {
        Target::File { path, .. } => root.join(path).is_file(),
        Target::Preset(name) => settings::manifest(&root)?.run.contains_key(name),
    };
    if !own {
        return typed();
    }
    let snapshot = snapshot(root, &target)?;
    Ok((target, Some(snapshot)))
}

/// Uncommitted changes become a commit of their own under `refs/tl`, and only once as long as nobody changes more.
/// HEAD, branches and the index stay as they are.
fn snapshot(root: PathBuf, target: &Target) -> Result<Snapshot> {
    let repo = GitRepository::open(&root)?;
    if !repo.local_overrides()?.is_empty() {
        return Err(invalid(
            "a server cannot see the dependencies that tl.local.toml overrides: remove [deps.override], \
             or run this outside the checkout to use the source that the server has",
        ));
    }
    let view = repo.working_tree(&Map::new())?;
    if let Target::File { path, .. } = target
        && !view.paths().contains(path)
    {
        return Err(invalid(format!("Git ignores {path}, so a server cannot get it: git add -f {path}")));
    }
    let sha = match view.preview() {
        Preview::Commit(sha) => sha,
        changed => repo.capture_edit(&repo.assign_edit(repo.root(), &changed)?)?.revision,
    };
    Ok(Snapshot { root, sha })
}

/// The Git pack of a checkout, unless the server could not run `target` from it or would refuse it for its size.
pub(crate) fn packed(snapshot: &Snapshot, source: &Preview, target: &Target) -> Result<Bytes> {
    let sha = snapshot.sha.as_str();
    let frozen = Frozen::archived(&snapshot.root, sha)?;
    let (graph, targets) = (&frozen.compilation.graph, frozen.select(target, None)?.targets);
    tl_lang::portable(
        graph
            .needed(targets.iter().map(|target| &target.node))
            .into_iter()
            .filter_map(|id| graph.nodes.get(id)),
    )?;
    let mut file = GitRepository::open(&snapshot.root)?.pack_source(source)?;
    let size = file.metadata().map_err(runtime)?.len();
    // The name of the source and the end of its line come first.
    let first = serde_json::to_vec(source).map_err(runtime)?.len() + 1;
    if size > (MAX_UPLOAD - first) as u64 {
        return Err(invalid(format!(
            "the Git pack of the source and its history has {size} bytes, more than fit into a request of \
             up to {} MiB: push {sha} to the repository of the server instead",
            MAX_UPLOAD >> 20,
        )));
    }
    let mut pack = Vec::with_capacity(size as usize);
    file.read_to_end(&mut pack).map_err(runtime)?;
    Ok(pack.into())
}
