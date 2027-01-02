//! Sources of runs in a bare Git repository.
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use futures_util::TryStreamExt;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::Compilation;
use tl_objects::Objects;
use tl_refs::{RefKeys, Refs};
use tl_repo::{Dependency, GitRepository, GitVfs, RunHistory};
use tl_run::{GitRevision, GitRun, Preview};
use tl_source::Vfs;
use tl_tables::{GitRef, decode_cbor, git_pack_keys};
use tl_types::RawHash;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use crate::engine::compile;
use crate::refs::names;
use crate::rows::raw_hash_of;
use crate::seams::{RunArchive, SourcePack};

/// Lines of one diff that stay in memory.
const DIFF_LINES: usize = 20_000;
/// Most bytes of a pack that is unpacked only to read it.
const MAX_PACK: u64 = 4 << 30;

/// The dependencies of one project as its lock pins them.
pub fn source_pins(view: &dyn Vfs) -> Result<Map<String, Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, false)?;
    let pin = |(alias, pin): (String, tl_lang::Pin)| {
        let revision = GitRevision::parse(&pin.sha)?;
        Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
    };
    pins.deps.into_iter().map(pin).collect()
}

/// The source of an earlier run with its dependencies.
pub fn archived_source(repo: &GitRepository, sha: &str) -> Result<GitVfs> {
    let view = repo.at_preview(&repo.run_source("", sha)?)?;
    let direct = source_pins(&view)?;
    repo.mount_sources(view, &direct, &Map::new(), None, |_, view| source_pins(view))
}

/// Take the directory `dir` for the repository of another store, which other fetches of any process then wait for.
fn hold(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir).map_err(runtime)?;
    let held = File::open(dir).map_err(runtime)?;
    held.lock().map_err(runtime)?;
    Ok(held)
}

/// Make sure that there is a repository at `dir`. One whose creation was interrupted holds nothing yet and is made
/// again. The caller has to hold the directory, which stays.
fn ensure(dir: &Path) -> Result<()> {
    let Err(error) = GitRepository::init_sources(dir) else { return Ok(()) };
    let packs = fs::read_dir(dir.join("objects/pack"));
    if packs.is_ok_and(|mut packs| packs.next().is_some()) {
        return Err(error);
    }
    for entry in fs::read_dir(dir).map_err(runtime)? {
        let entry = entry.map_err(runtime)?;
        let folder = entry.file_type().map_err(runtime)?.is_dir();
        let removed = if folder { fs::remove_dir_all(entry.path()) } else { fs::remove_file(entry.path()) };
        removed.map_err(runtime)?;
    }
    GitRepository::init_sources(dir)
}

/// Whether the repository at `dir` has the source of a fetched version.
pub(crate) async fn mirrored(dir: &Path, sha: &str) -> Result<bool> {
    let (dir, source) = (dir.to_owned(), Preview::Commit(GitRevision::parse(sha)?));
    let known = tokio::task::spawn_blocking(move || {
        let _held = hold(&dir)?;
        ensure(&dir)?;
        Ok(GitRepository::open(&dir)?.stage_source(&source, None)?.is_none())
    });
    known.await.map_err(runtime)?
}

/// The pack that a store archived for a run whose source is the commit `sha`, with the hash of its content.
pub(crate) async fn archived_pack(
    refs: &dyn Refs,
    run: &str,
    sha: &str,
) -> Result<Option<(String, RawHash)>> {
    let Some(body) = refs.get(&RefKeys::git(run)).await?.body else { return Ok(None) };
    let known: GitRef = decode_cbor(&body)?;
    let [hash] = known.pack_hashes.as_slice() else {
        return Err(invalid(format!("the source of commit {sha} is not in one pack")));
    };
    if known.git_sha != sha {
        return Err(invalid(format!("the store has {} as the source of {sha}", known.git_sha)));
    }
    let (raw, [pack, _]) = (raw_hash_of(hash)?, git_pack_keys(hash));
    Ok(Some((pack, raw)))
}

/// Put the pack of the commit `sha` into a file as it comes, so that its size does not matter here. Fails if it has
/// more than `most` bytes or not the content that its name says.
pub(crate) async fn download(
    objects: &dyn Objects,
    (pack, hash): (String, RawHash),
    sha: &str,
    most: u64,
) -> Result<File> {
    let mut pack = objects.get_stream(&pack, None, None).await.map_err(|error| match error {
        Error::NotFound(_) => Error::VersionGone(format!("the source {sha}")),
        error => error,
    })?;
    let mut file = tokio::fs::File::from_std(tempfile::tempfile().map_err(runtime)?);
    let (mut left, mut content) = (most, blake3::Hasher::new());
    while let Some(part) = pack.try_next().await? {
        let rest = left.checked_sub(part.len() as u64);
        left = rest.ok_or_else(|| invalid("the archived source is too large"))?;
        content.update(&part);
        file.write_all(&part).await.map_err(runtime)?;
    }
    if *content.finalize().as_bytes() != hash {
        return Err(runtime(format!("the archived source of {sha} is damaged")));
    }
    file.flush().await.map_err(runtime)?;
    file.rewind().await.map_err(runtime)?;
    Ok(file.into_std().await)
}

/// The files that the store behind `refs` and `objects` archived for a run, read from a new repository at `dir`. This
/// needs no checkout. `None` if the store has no source of the run.
pub async fn unpack_run(
    (refs, objects): (&dyn Refs, &dyn Objects),
    run: &str,
    sha: &str,
    dir: &Path,
) -> Result<Option<GitVfs>> {
    if run.is_empty() {
        return Ok(None);
    }
    names::id("run", run)?;
    let Some(pack) = archived_pack(refs, run, sha).await? else { return Ok(None) };
    let file = download(objects, pack, sha, MAX_PACK).await?;
    let (dir, sha) = (dir.to_owned(), sha.to_owned());
    let unpacked = tokio::task::spawn_blocking(move || GitRepository::unpack_commit(&dir, &sha, file));
    unpacked.await.map_err(runtime)?.map(Some)
}

/// Put the source of a fetched version into the bare repository at `dir`, once its pack proves to be complete.
pub(crate) async fn mirror(dir: &Path, sha: &str, file: File) -> Result<()> {
    let (dir, sha) = (dir.to_owned(), sha.to_owned());
    let kept = tokio::task::spawn_blocking(move || {
        let _held = hold(&dir)?;
        ensure(&dir)?;
        GitRepository::unpack_assignment(&dir, &sha, file).map(drop)
    });
    kept.await.map_err(runtime)?
}

/// The repository that holds the commits of runs, with everything that they depend on.
pub struct GitArchive {
    dir: PathBuf,
}

impl GitArchive {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

#[async_trait]
impl RunArchive for GitArchive {
    async fn pack(&self, run: &GitRun) -> Result<Option<SourcePack>> {
        if run.git_sha.is_empty() {
            return Ok(None);
        }
        let (dir, run) = (self.dir.clone(), run.clone());
        let pack = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&dir)?;
            // A run that this repository captured has to be the same one. Others are only known by their commit.
            let captured = !run.run_id.is_empty() && repo.find_run(&run.run_id)?.is_some();
            let file = if captured {
                repo.archive_run(&run.run_id, &run.git_sha, None)?
            } else {
                repo.pack_source(&Preview::Commit(GitRevision::parse(&run.git_sha)?))?
            };
            let (pack, index) = tl_repo::read_indexed(file)?;
            Ok(Some(SourcePack { pack: pack.into(), index: index.into() }))
        });
        pack.await.map_err(runtime)?
    }

    async fn compile(&self, run: &GitRun) -> Result<Compilation> {
        let (dir, sha) = (self.dir.clone(), run.git_sha.clone());
        let compiled = tokio::task::spawn_blocking(move || {
            compile(&archived_source(&GitRepository::open(&dir)?, &sha)?)
        });
        compiled.await.map_err(runtime)?
    }

    async fn diff(&self, before: &GitRun, after: &GitRun) -> Result<Option<Vec<String>>> {
        if before.git_sha.is_empty() || after.git_sha.is_empty() {
            return Ok(None);
        }
        let (dir, shas) = (self.dir.clone(), [before.git_sha.clone(), after.git_sha.clone()]);
        let lines = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&dir)?;
            let [before, after] = shas.map(|sha| repo.source_tree(&repo.run_source("", &sha)?));
            let (mut lines, mut left) = (Vec::new(), 0_u64);
            repo.compare_revisions([before?, after?], &repo, |line| {
                if lines.len() < DIFF_LINES {
                    lines.push(line)
                } else {
                    left += 1
                }
                Ok(())
            })?;
            if left > 0 {
                lines.push(format!("the diff has {left} more lines"));
            }
            Ok(Some(lines))
        });
        lines.await.map_err(runtime)?
    }

    async fn release(&self, run_id: &str) -> Result<()> {
        let (dir, id) = (self.dir.clone(), run_id.to_owned());
        let released = tokio::task::spawn_blocking(move || {
            let mut repo = GitRepository::open(&dir)?;
            // Another repository may have made the run.
            let Some(run) = repo.find_run(&id)? else { return Ok(()) };
            repo.release(&id, &run)
        });
        released.await.map_err(runtime)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_interrupted_mirror_is_made_again_and_a_full_one_is_kept() {
        let parent = tempfile::tempdir().unwrap();
        let (dir, sha) = (parent.path().join("0a"), "a".repeat(40));
        // What `git init` leaves that was killed.
        fs::create_dir_all(dir.join("refs")).unwrap();
        fs::write(dir.join("config"), "[core").unwrap();
        let asked = [mirrored(&dir, &sha), mirrored(&dir, &sha), mirrored(&dir, &sha)];
        for known in futures_util::future::join_all(asked).await {
            assert_eq!(known, Ok(false));
        }
        assert!(GitRepository::open(&dir).unwrap().bare());

        fs::write(dir.join("config"), "[core").unwrap();
        fs::write(dir.join("objects/pack/some.pack"), "data").unwrap();
        assert!(mirrored(&dir, &sha).await.is_err());
        assert!(dir.join("objects/pack/some.pack").exists());
    }
}
