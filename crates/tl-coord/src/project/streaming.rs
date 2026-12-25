//! Streaming, schema discovery, direct blobs, write coalescing, changefeeds,
//! and continuous debounced runs on `Project<S>`.
mod blobs;
mod coalesce;
mod continuous;
mod schema;
mod subscribe;
mod watched;

use super::{Project, preview};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tl_core::{Map, Result};
use tl_graph::Compilation;
use tl_repo::{GitRepository, Repository};
use tl_run::{CommitId, GitRevision, Preview};
use tl_store::Store;
use tokio::sync::watch;

const MAX_CACHED_COMPILATIONS: usize = 32;

#[derive(Clone)]
pub(super) struct StreamingState {
    heads: watch::Sender<Map<String, CommitId>>,
    compilations: Arc<Mutex<Map<String, Arc<Compilation>>>>,
    coalescers: Arc<Mutex<Map<coalesce::CoalesceKey, coalesce::CoalescerHandle>>>,
    continuous: Arc<Mutex<Map<String, continuous::ContinuousEntry>>>,
    pending_blobs: Arc<Mutex<Map<String, u64>>>,
}

impl Default for StreamingState {
    fn default() -> Self {
        let (heads, _) = watch::channel(Map::new());
        Self {
            heads,
            compilations: Arc::default(),
            coalescers: Arc::default(),
            continuous: Arc::default(),
            pending_blobs: Arc::default(),
        }
    }
}

impl StreamingState {
    /// Non-blocking head update. Publication never waits on subscribers or
    /// continuous runners.
    pub(super) fn notify_head(&self, branch: &str, commit: CommitId) {
        self.heads.send_modify(|map| {
            map.insert(branch.to_owned(), commit);
        });
    }

    pub(super) fn subscribe_heads(&self) -> watch::Receiver<Map<String, CommitId>> {
        self.heads.subscribe()
    }

    pub(super) fn cached_compilation(&self, git_sha: &str) -> Option<Arc<Compilation>> {
        if git_sha.is_empty() {
            return None;
        }
        self.compilations.lock().ok()?.get(git_sha).cloned()
    }

    pub(super) fn store_compilation(&self, git_sha: String, compiled: Arc<Compilation>) {
        if git_sha.is_empty() {
            return;
        }
        if let Ok(mut cache) = self.compilations.lock() {
            if cache.len() >= MAX_CACHED_COMPILATIONS
                && !cache.contains_key(&git_sha)
                && let Some(oldest) = cache.keys().next().cloned()
            {
                cache.remove(&oldest);
            }
            cache.insert(git_sha, compiled);
        }
    }

    pub(super) fn cached_compilation_count(&self) -> usize {
        self.compilations.lock().map(|c| c.len()).unwrap_or(0)
    }

    pub(super) fn record_pending_blob(&self, hash: String, expires_at_s: u64) {
        if let Ok(mut pending) = self.pending_blobs.lock() {
            let now = now_s();
            pending.retain(|_, exp| *exp > now);
            pending.entry(hash).and_modify(|exp| *exp = (*exp).max(expires_at_s)).or_insert(expires_at_s);
        }
    }

    pub(super) fn sweep_pending_registry(&self, now: u64) {
        if let Ok(mut pending) = self.pending_blobs.lock() {
            pending.retain(|_, exp| *exp > now);
        }
    }

    pub(super) fn active_pending_blobs(&self, now: u64) -> u64 {
        self.pending_blobs.lock().map(|p| p.values().filter(|&&exp| exp > now).count() as u64).unwrap_or(0)
    }
}

pub(super) fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Compile (or reuse cached `Compilation` for) a pinned Git SHA, returning both
/// the `Compilation` and parsed `tl.toml` `Manifest`.
pub(super) fn compile_at_git_sha(
    streaming: &StreamingState,
    directory: &Path,
    git_sha: &str,
    syntax: &tl_leaf::PythonSyntax,
) -> Result<(Arc<Compilation>, tl_lang::Manifest, bool)> {
    let repo = GitRepository::open(directory)?;
    let rev = GitRevision::parse(git_sha)?;
    let source = repo.at_preview(&Preview::Commit(rev))?;
    let cfg = tl_lang::project_manifest(&source, None)?;
    if let Some(cached) = streaming.cached_compilation(git_sha) {
        return Ok((cached, cfg, true));
    }
    let compiled = preview::compile(&repo, source, &cfg, false, Some(syntax.clone()), &Map::new())?;
    let arc = Arc::new(compiled.current);
    streaming.store_compilation(git_sha.to_owned(), arc.clone());
    Ok((arc, cfg, false))
}

/// Compile the current snapshot for `branch`/`commit`, falling back to the
/// local working tree when the branch has no commits yet.
pub(super) fn compile_for_branch<S>(
    store: &Store<S>,
    streaming: &StreamingState,
    directory: &Path,
    syntax: &tl_leaf::PythonSyntax,
    branch: &str,
    commit: Option<&str>,
) -> Result<(Option<CommitId>, Option<Arc<Compilation>>, tl_lang::Manifest)> {
    let snapshot = store.history().read_at(branch, commit, false)?;
    let resolved = snapshot.base().destination.clone();
    let git_sha = snapshot.base().manifest.git.git_sha.clone();
    if resolved.is_some() && !git_sha.is_empty() {
        let (compiled, cfg, _) = compile_at_git_sha(streaming, directory, &git_sha, syntax)?;
        return Ok((resolved, Some(compiled), cfg));
    }
    let repo = GitRepository::open(directory)?;
    if repo.bare() {
        return Ok((resolved, None, tl_lang::Manifest::default()));
    }
    let source = repo.working_tree(&Map::new())?;
    let cfg = tl_lang::project_manifest(&source, None)?;
    let compiled = preview::compile(&repo, source, &cfg, false, Some(syntax.clone()), &Map::new())?;
    Ok((resolved, Some(Arc::new(compiled.current)), cfg))
}

impl<S> Project<S> {
    /// Notify in-memory changefeed subscribers and continuous runners that
    /// `branch` advanced to `commit` without blocking publication.
    pub fn notify_head(&self, branch: &str, commit: CommitId) {
        self.streaming.notify_head(branch, commit);
    }

    pub fn cached_compilation_count(&self) -> usize {
        self.streaming.cached_compilation_count()
    }

    pub fn active_pending_blobs(&self) -> u64 {
        self.streaming.active_pending_blobs(now_s())
    }

    /// Snapshot the current checkout working tree for local `external` edits.
    pub fn working_tree_preview(&self) -> Result<tl_run::Preview> {
        let repo = GitRepository::open(&self.repository)?;
        Ok(repo.working_tree(&Map::new())?.preview())
    }
}
