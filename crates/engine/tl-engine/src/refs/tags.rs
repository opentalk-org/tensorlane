//! Tags: names of commits that never move.
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_api::{Permission, RunTag, TagChange, TagPage};
use tl_core::{Error, Result, digest, invalid};
use tl_refs::RefKeys;
use tl_run::{Caller, CommitId};
use tl_tables::{CommitRef, Tables, decode_cbor, encode_cbor};

use super::{PARALLEL, names, once};
use crate::access;
use crate::engine::LocalEngine;
use crate::plan::Resolved;
use crate::sql::{JobRow, SystemRow, decode};

/// Tags as they are now. `version` changes whenever any of them does.
struct Listing {
    version: String,
    page: Vec<Entry>,
}

struct Entry {
    name: String,
    commit: CommitId,
    created_at: u64,
}

impl LocalEngine {
    /// Tags after a name, and the version of all.
    async fn listing(&self, after: &str, limit: usize) -> Result<Listing> {
        let mut listing = Listing { version: digest("tags", [""]), page: Vec::new() };
        let mut entries = self.listed(RefKeys::tags());
        while let Some(entry) = entries.try_next().await? {
            let commit = decode::<CommitRef>(&entry)?.commit;
            let name = entry.key.strip_prefix(RefKeys::tags()).unwrap_or(&entry.key);
            let generation = entry.state.generation.to_string();
            listing.version = digest("tags", [&listing.version, name, &commit, &generation]);
            if name > after && listing.page.len() < limit {
                let (name, created_at) = (name.to_owned(), entry.modified_ms / 1000);
                listing.page.push(Entry { name, commit, created_at });
            }
        }
        Ok(listing)
    }

    pub(crate) async fn tags(&self, caller: &Caller, after: Option<&str>, limit: usize) -> Result<TagPage> {
        let access = access::enter(&self.config().store_id, caller, Permission::Read)?;
        access.whole()?;
        let Listing { version, page } = self.listing(after.unwrap_or_default(), limit).await?;
        let sees_all = access.sees_all();
        let entries = page.into_iter().map(|tag| async move {
            let commit = self.stores().tables().read_commit(0, &tag.commit).await?;
            // The run may be about tables that the caller does not know.
            let run_id = commit.filter(|_| sees_all).map(|commit| commit.git.run_id).unwrap_or_default();
            let Entry { name, commit, created_at } = tag;
            Ok::<_, Error>(RunTag { name, commit, run_id, created_at })
        });
        let entries = stream::iter(entries.collect::<Vec<_>>()).buffered(PARALLEL).try_collect().await?;
        Ok(TagPage { version, entries })
    }

    pub(crate) async fn change_tag(
        &self,
        caller: &Caller,
        name: &str,
        commit: &CommitId,
        change: &TagChange,
    ) -> Result<()> {
        access::enter(&self.config().store_id, caller, Permission::Branches)?.whole()?;
        names::tag(name)?;
        let (refs, key) = (self.stores().refs(), RefKeys::tag(name));
        let state = refs.get(&key).await?;
        let known = state.body.as_ref().map(|body| decode_cbor::<CommitRef>(body)).transpose()?;
        match (change, known) {
            (TagChange::Create { run }, None) => {
                names::commit(commit)?;
                let Resolved { id, .. } = self.resolve(commit).await?;
                self.made(run, &id).await?;
                let body = Bytes::from(encode_cbor(&CommitRef { commit: id.clone() })?);
                let tables = self.stores().tables();
                return match tables.keep(&key, (state.token.as_ref(), None), body, &id).await? {
                    true => Ok(()),
                    false => Err(Error::PlanStale),
                };
            }
            // The first answer to the same request got lost.
            (TagChange::Create { .. }, Some(known)) if known.commit == *commit => return Ok(()),
            (TagChange::Create { .. }, Some(_)) => {
                return Err(invalid(format!("tag {name} exists already")));
            }
            (TagChange::Remove { .. }, None) => return Err(Error::NotFound(format!("no tag {name}"))),
            (TagChange::Remove { version }, Some(known)) => {
                // The caller saw this tag in a list. Another one with its name and commit is not what it meant.
                if known.commit != *commit || self.listing("", 0).await?.version != *version {
                    return Err(Error::PlanStale);
                }
            }
        }
        match refs.cas(&key, state.token.as_ref(), None).await? {
            true => Ok(()),
            false => Err(Error::PlanStale),
        }
    }

    /// Refuse a version that is not the successful result of a run. Later edits keep the ID of the run before
    /// them, and a run without work ends with the version that was there.
    async fn made(&self, run: &str, id: &CommitId) -> Result<()> {
        names::id("run", run)?;
        let (refs, failed) = (self.stores().refs(), RefKeys::failed(run));
        let (commit, record, failed) =
            tokio::try_join!(self.commit(id), once::ended(&**refs, run), refs.get(&failed))?;
        let own = match &commit.parent {
            // An edit or a part of a version has the ID of a run, but not what it wrote down about itself.
            _ if commit.git.run_id != run || !commit.sys_tables.contains_key(JobRow::TABLE) => false,
            Some(parent) => self.find_commit(parent).await?.is_none_or(|parent| parent.git.run_id != run),
            None => true,
        };
        let recorded = record.is_some_and(|done| done.commit.as_ref() == Some(id));
        if failed.body.is_none() && (own || recorded) {
            return Ok(());
        }
        Err(invalid(format!("version {id} is not the result of run {run}")))
    }
}
