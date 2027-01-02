//! All files of an archived version of the code. Stores keep them as Git packs, which need no checkout to read. A
//! server whose packs are out of reach still shows pipelines and operators.
use std::{io::Write, path::Path};

use serde_json::Value;
use tl_api::{EditorRequest, Revision};
use tl_client::Project;
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::{CommitId, GitRevision, Preview};

use super::{fault, shown};
use crate::source::blocking;

const MAX_FILES: usize = 100_000;
/// Most bytes of one file and of all. Data belongs into the store.
pub(crate) const MAX_FILE: u64 = 1 << 30;
const MAX_TOTAL: u64 = 4 << 30;
/// Most bytes of all files that a server sends as text, which stay in memory.
const MAX_TEXTS: u64 = 256 << 20;
/// Files that a server is asked for at once.
const BATCH: usize = 512;

/// A version of the data, or a run without one, and where its code came from.
pub(crate) struct Revised {
    pub commit: Option<CommitId>,
    pub run_id: String,
    pub git_sha: String,
}

/// Whether a command needs the content of a file, where that costs a request.
pub(crate) type Wanted<'a> = &'a (dyn Fn(&str) -> bool + Sync);

enum Files {
    /// The directory holds the repository of the files, unless that is one that stays.
    Git {
        view: GitVfs,
        _dir: Option<tempfile::TempDir>,
    },
    Texts(Map<String, String>),
}

pub(crate) struct Code {
    /// Whether each file is executable, by its path.
    pub files: Map<String, bool>,
    from: Files,
    /// What a person has to know about files that are not here.
    pub missing: Option<String>,
}

/// The path of a project file that may be written below any directory, on any file system.
pub(crate) fn plain(path: &str) -> Result<&str> {
    let private = |part: &str| [".git", ".tensorlane"].iter().any(|name| part.eq_ignore_ascii_case(name));
    if path.starts_with('@') || path.split('/').any(private) {
        return Err(invalid("expected the path of a file of the project itself"));
    }
    repo_path(path)
}

impl Code {
    pub(super) fn git(view: GitVfs, dir: Option<tempfile::TempDir>) -> Result<Self> {
        let (mut files, mut left) = (Map::new(), MAX_TOTAL);
        for file in view.own_files()? {
            plain(&file.path)?;
            let rest = left.checked_sub(file.size).filter(|_| file.size <= MAX_FILE);
            left = rest.filter(|_| files.len() < MAX_FILES).ok_or_else(|| {
                invalid("the archived code has more than 100000 files, 4 GiB or 1 GiB in one file")
            })?;
            files.insert(file.path, file.executable);
        }
        let mounts: Vec<_> = view.mount_names().map(|name| format!("@{name}")).collect();
        let missing = (!mounts.is_empty())
            .then(|| format!("left out {}, which the project only mounts from elsewhere", mounts.join(", ")));
        Ok(Self { files, from: Files::Git { view, _dir: dir }, missing })
    }

    /// Write a file of up to `limit` bytes.
    pub fn copy(&self, path: &str, limit: u64, out: &mut impl Write) -> Result<()> {
        match &self.from {
            Files::Git { view, .. } => view.copy_file(path, limit, out).map(drop),
            Files::Texts(texts) => {
                let text = texts.get(path).ok_or_else(|| runtime(format!("nobody asked for {path}")))?;
                out.write_all(text.as_bytes()).map_err(runtime)
            }
        }
    }
}

/// From the pack that a store has of the run. `None` if it has none.
pub(super) async fn archived(
    store: (&dyn tl_engine::Refs, &dyn tl_engine::Objects),
    of: &Revised,
) -> Result<Option<Code>> {
    let dir = tempfile::tempdir().map_err(runtime)?;
    let found = tl_engine::unpack_run(store, &of.run_id, &of.git_sha, dir.path()).await?;
    let Some(view) = found else { return Ok(None) };
    blocking(move || Code::git(view, Some(dir)).map(Some)).await
}

/// From the repository of the checkout at `root`, for runs that were not archived. `None` if it does not have them.
pub(super) async fn checked_out(root: &Path, of: &Revised) -> Result<Option<Code>> {
    let (root, sha) = (root.to_owned(), GitRevision::parse(&of.git_sha)?);
    blocking(move || {
        let source = Preview::Commit(sha.clone());
        let repo = GitRepository::open(&root).ok().filter(|repo| repo.source_tree(&source).is_ok());
        repo.map(|repo| Code::git(repo.at_commit(&sha, &Map::new())?, None)).transpose()
    })
    .await
}

/// What a server shows to everybody who may see the version, where `why` keeps its packs out of reach. A token for
/// some branches reads the version by the `name` of a branch or tag only.
pub(super) async fn served(
    project: &Project,
    of: &Revised,
    name: &str,
    wanted: Wanted<'_>,
    why: Error,
) -> Result<Code> {
    let commit = of.commit.as_ref();
    let commit = commit.ok_or_else(|| Error::NotFound(format!("run {} has made no version", of.run_id)))?;
    let (exact, newest) = (project.code().at(Revision::Commit(commit.clone())), project.code().at(name));
    let (code, paths, pinned) = match exact.files().await.map_err(fault) {
        Err(Error::PermissionDenied(_)) => (&newest, newest.files().await.map_err(fault)?, false),
        paths => (&exact, paths?, true),
    };
    let paths = paths.into_iter().filter(|path| shown(path) && plain(path).is_ok());
    let files: Map<_, _> = paths.map(|path| (path, false)).collect();
    if files.len() > MAX_FILES {
        return Err(invalid("the code has more than 100000 files"));
    }
    let asked: Vec<_> = files.keys().filter(|path| wanted(path)).collect();
    let (mut rest, mut texts, mut left) = (&asked[..], Map::new(), MAX_TEXTS);
    while !rest.is_empty() {
        let batch = &rest[..rest.len().min(BATCH)];
        let ask = |path: &&String| EditorRequest {
            path: (*path).clone(),
            method: "tensorlane/source".into(),
            params: Default::default(),
        };
        let answers = code.editor(batch.iter().map(ask).collect()).await.map_err(fault)?;
        for (at, (path, mut answer)) in batch.iter().zip(answers).enumerate() {
            let text = match answer["result"].take() {
                Value::String(text) => text,
                // All answers of a batch share a limit of bytes, so the next batch starts here.
                _ if at > 0 => break,
                _ => return Err(runtime(format!("the server sent no text for {path}: {}", answer["error"]))),
            };
            let now = left.checked_sub(text.len() as u64);
            left = now.ok_or_else(|| invalid("the code is larger than 256 MiB"))?;
            texts.insert((*path).clone(), text);
            rest = &rest[1..];
        }
    }
    if !pinned {
        let now = project.log(Some(name), 1).await.map_err(fault)?;
        if now.first().is_none_or(|entry| entry.commit != *commit) {
            let only = format!("this token reads only the newest version of {name}, which is another one");
            return Err(Error::PermissionDenied(only));
        }
    }
    let missing = format!("only pipelines and operators are here, as the archive is out of reach: {why}");
    Ok(Code { files, from: Files::Texts(texts), missing: Some(missing) })
}
