//! The Git sources behind the commits of other stores.
use bytes::Bytes;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_objects::Payload;
use tl_refs::RefKeys;
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::{CommitId, GitRevision, GitRun};
use tl_storage::Storage;
use tl_tables::{GitRef, Tables, decode_cbor, git_pack_keys};
use tl_types::{Commit, Extent};

use super::Remote;
use crate::archive;
use crate::engine::LocalEngine;
use crate::refs::Side;
use crate::rows::raw_hash_of;
use crate::run::update_ref;

impl LocalEngine {
    /// Keep the source of a version of another store in a repository of its own. Returns the Git commit, or an
    /// empty text if there is no source.
    pub(super) async fn mirror_commit(&self, remote: &Remote, commit: &Commit) -> Result<String> {
        let mirrors = self.services().mirrors.as_ref();
        let mirrors = mirrors.filter(|_| !commit.git.run_id.is_empty() && !commit.git.git_sha.is_empty());
        let Some(mirrors) = mirrors else { return Ok(String::new()) };
        let sha = &commit.git.git_sha;
        let Some(pack) = archive::archived_pack(&*remote.refs, &commit.git.run_id, sha).await? else {
            return Ok(String::new());
        };
        let dir = mirrors.join(format!("{:016x}", remote.origin));
        if !archive::mirrored(&dir, sha).await? {
            let pack = archive::download(&**remote.tables.local(), pack, sha, u64::MAX).await?;
            archive::mirror(&dir, sha, pack).await?;
        }
        Ok(sha.clone())
    }

    /// The version that a branch, tag or commit stands for, and the run that its code is from. Unlike `log` this asks
    /// nothing of the store that a fetched version came from.
    pub async fn code_of(&self, reference: &str) -> Result<(CommitId, GitRun)> {
        let id = self.identify(reference).await?.0;
        let commit = self.stores().tables().read_commit(0, &id).await?;
        let commit = commit.ok_or_else(|| Error::VersionGone(format!("commit {id}")))?;
        Ok((id, commit.git))
    }

    /// The files of a version that was fetched, without its dependencies. `None` if no fetch kept them.
    pub async fn fetched_source(&self, commit: &CommitId) -> Result<Option<GitVfs>> {
        let Some(mirrors) = &self.services().mirrors else { return Ok(None) };
        let Some(commit) = self.stores().tables().read_commit(0, commit).await? else { return Ok(None) };
        let sha = commit.git.git_sha;
        for origin in commit.origins.keys() {
            let dir = mirrors.join(format!("{origin:016x}"));
            if dir.is_dir() && archive::mirrored(&dir, &sha).await? {
                let sha = GitRevision::parse(&sha)?;
                let read = move || GitRepository::open(&dir)?.at_commit(&sha, &Map::new());
                return tokio::task::spawn_blocking(read).await.map_err(runtime)?.map(Some);
            }
        }
        Ok(None)
    }

    /// Copy the Git packs of the runs behind the commits that `sink` gets. Returns the number of new objects.
    pub(super) async fn copy_sources(
        &self,
        source: &Side<'_>,
        sink: &Side<'_>,
        from: &CommitId,
        to: Option<&CommitId>,
    ) -> Result<u64> {
        let (mut next, mut seen, mut copied) = (Some(from.clone()), Set::new(), 0);
        while let Some(id) = next.filter(|id| Some(id) != to) {
            let Some(commit) = source.tables.read_commit(0, &id).await? else { break };
            next = commit.parent;
            if seen.insert((commit.git.run_id.clone(), commit.git.git_sha.clone())) {
                copied += self.copy_source(source, sink, &commit.git).await?;
            }
        }
        Ok(copied)
    }

    /// The same for one run, whose packs `sink` then has for certain. There is nothing to copy for rows that no run
    /// made, or if both stores have lost the code.
    pub(super) async fn copy_source(&self, source: &Side<'_>, sink: &Side<'_>, git: &GitRun) -> Result<u64> {
        let (run, sha) = (&git.run_id, &git.git_sha);
        if run.is_empty() || sha.is_empty() {
            return Ok(0);
        }
        let key = RefKeys::git(run);
        let (ours, theirs) = futures_util::try_join!(source.refs.get(&key), sink.refs.get(&key))?;
        // The source that a store has of the run, which has to be the one that the commit names.
        let checked = |side: &Side<'_>, body: &Bytes| {
            let known: GitRef = decode_cbor(body)?;
            if known.git_sha != *sha {
                return Err(invalid(format!("{} already has another source of the run {run}", side.name)));
            }
            // Whoever reads the source later expects that as well.
            let [hash] = known.pack_hashes.as_slice() else {
                return Err(invalid(format!(
                    "{} has the source of the run {run} not in one pack",
                    side.name
                )));
            };
            raw_hash_of(hash).map(|_| hash.clone())
        };
        let known = ours.body.as_ref().map(|body| checked(source, body)).transpose()?;
        // Both stores can have packed the same source in their own way, and then each keeps its pack.
        let kept = theirs.body.as_ref().map(|body| checked(sink, body)).transpose()?;
        let missing = kept.is_none();
        let Some(hash) = kept.or(known) else { return Ok(0) };
        let copied = self.copy_pack(source, sink, &hash).await?;
        if let Some(body) = ours.body.filter(|_| missing) {
            let keep = |found: Option<&Bytes>| match found {
                None => Ok(Some(body.clone())),
                Some(found) => checked(sink, found).map(|_| Some(found.clone())),
            };
            update_ref(sink.refs, &key, keep).await?;
        }
        Ok(copied)
    }

    /// Copy one Git pack and its index piece by piece. Returns the number of new objects.
    async fn copy_pack(&self, source: &Side<'_>, sink: &Side<'_>, hash: &str) -> Result<u64> {
        let (ours, theirs) = (source.tables.local(), sink.tables.local());
        let [pack, index] = git_pack_keys(hash);
        let mut copied = 0;
        for key in [&pack, &index] {
            if theirs.head(key).await?.is_some() {
                continue;
            }
            let len = ours
                .head(key)
                .await?
                .ok_or_else(|| runtime(format!("{key} is missing in {} and {}", source.name, sink.name)))?
                .len;
            let stream = if *key == pack {
                // This fails after its last piece if the content is wrong, which discards the upload.
                let whole = Extent {
                    origin: source.origin,
                    key: key.clone(),
                    offset: 0,
                    len,
                    hash: raw_hash_of(hash)?,
                };
                self.stores().storage().read_stream(&whole, None).await?
            } else {
                ours.get_stream(key, None, None).await?
            };
            theirs.put(key, Payload::Stream { len, stream }).await?;
            copied += 1;
        }
        Ok(copied)
    }
}
