//! Moving the refs of a store to another backend. Payload objects stay where they are.
//!
//! Both backends stay closed for everybody else until the copy is complete and checked, so an interruption at any
//! point leaves a store that nobody can write, and that a repetition finishes.
use bytes::Bytes;
use tl_api::Permission;
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_refs::{RefKeys, RefListEntry, RefState, Refs, RefsBackend};
use tl_run::{Caller, CommitId};
use tl_tables::{CommitRef, HeadRef, PinRef, decode_cbor};
use tl_types::{ActorCheckpoint, Commit, FailedRunRecord, InboxEntry, RunRecord};

use crate::engine::LocalEngine;
use crate::seams::MigratableRefs;
use crate::{MigrateRefsResult, access};

const PAGE: usize = 512;
const ATTEMPTS: usize = 8;

fn label(backend: RefsBackend) -> &'static str {
    match backend {
        RefsBackend::Object => "object",
        RefsBackend::Postgres => "postgres",
    }
}

/// Write the fence of a backend that checks it on every write by itself. Repeating a cutover is fine, one to
/// another place is not.
pub(crate) async fn write_fence(refs: &dyn Refs, target: &str) -> Result<()> {
    let key = RefKeys::migrated_to();
    for _ in 0..ATTEMPTS {
        let state = refs.get(key).await?;
        match &state.body {
            Some(body) if body == target.as_bytes() => return Ok(()),
            Some(_) => return Err(Error::PlanStale),
            None => {}
        }
        if refs.cas(key, state.token.as_ref(), Some(Bytes::copy_from_slice(target.as_bytes()))).await? {
            return Ok(());
        }
    }
    Err(runtime("the migration fence keeps changing"))
}

/// What the fence of a backend says while it is filled. Unlike the name of a backend, it cannot be mistaken for
/// one that was left.
fn filling(from: RefsBackend) -> String {
    format!("filling from {}", label(from))
}

/// Which backend has the refs of a store, from what the fence of its object storage says. That one still counts
/// while the other is filled.
pub(crate) fn home(fence: Option<&[u8]>) -> Option<RefsBackend> {
    let Some(fence) = fence else { return Some(RefsBackend::Object) };
    let postgres = RefsBackend::Postgres;
    (fence == label(postgres).as_bytes() || fence == filling(postgres).as_bytes()).then_some(postgres)
}

async fn fence(refs: &dyn Refs) -> Result<RefState> {
    refs.get(RefKeys::migrated_to()).await
}

/// Close the target before anything is copied. A backend that the store left earlier is closed already.
async fn close_sink(sink: &dyn MigratableRefs, from: RefsBackend) -> Result<()> {
    let (note, left) = (filling(from), label(from));
    for _ in 0..ATTEMPTS {
        let state = fence(sink).await?;
        match &state.body {
            Some(body) if body == note.as_bytes() => return Ok(()),
            Some(body) if body == left.as_bytes() => {
                let body = Bytes::from(note.clone());
                if sink.cas(RefKeys::migrated_to(), state.token.as_ref(), Some(body)).await? {
                    return Ok(());
                }
            }
            Some(_) => return Err(Error::PlanStale),
            None => return sink.close(&note).await,
        }
    }
    Err(runtime("the migration fence of the target keeps changing"))
}

async fn lift_fence(sink: &dyn MigratableRefs, from: RefsBackend) -> Result<()> {
    for _ in 0..ATTEMPTS {
        let state = fence(sink).await?;
        match &state.body {
            None => return Ok(()),
            Some(body) if body == filling(from).as_bytes() => {}
            Some(_) => return Err(Error::PlanStale),
        }
        if sink.cas(RefKeys::migrated_to(), state.token.as_ref(), None).await? {
            return Ok(());
        }
    }
    Err(runtime("the migration fence of the target keeps changing"))
}

/// All refs with their generations, also deleted ones. A closed backend no longer changes, so pages fit
/// together.
async fn versions(refs: &dyn MigratableRefs) -> Result<Vec<RefListEntry>> {
    let mut found: Vec<RefListEntry> = Vec::new();
    loop {
        let after = found.last().map(|entry| entry.key.clone());
        let page = refs.versions(after.as_deref(), PAGE).await?;
        let last = page.len() < PAGE;
        found.extend(page);
        if last {
            found.retain(|entry| entry.key != RefKeys::migrated_to());
            return Ok(found);
        }
    }
}

/// Give a ref of the target this body, and a generation that continues those of both backends. A cutover that
/// was interrupted finds its own copy and keeps it.
async fn write(
    sink: &dyn MigratableRefs,
    from: RefsBackend,
    key: &str,
    body: Option<&Bytes>,
    generation: u64,
) -> Result<()> {
    for _ in 0..ATTEMPTS {
        let state = sink.get(key).await?;
        if state.body.as_ref() == body && state.generation >= generation {
            return Ok(());
        }
        // Another process may have finished this cutover. Then the ref is newer than the copy.
        if fence(sink).await?.body.as_deref() != Some(filling(from).as_bytes()) {
            return Err(Error::PlanStale);
        }
        let next = if state.token.is_some() {
            generation.max(state.generation.saturating_add(1))
        } else {
            generation
        };
        if sink.migrate_in(key, state.token.as_ref(), body.cloned(), next).await? {
            return Ok(());
        }
    }
    Err(runtime(format!("{key} keeps changing in the target, which must not be in use yet")))
}

/// Commits that a ref names and that have to exist.
fn commits(key: &str, body: &[u8]) -> Result<Vec<CommitId>> {
    let kind = key.split('/').nth(1).unwrap_or_default();
    Ok(match kind {
        "heads" => decode_cbor::<HeadRef>(body)?.head.into_iter().collect(),
        "tags" => vec![decode_cbor::<CommitRef>(body)?.commit],
        "pins" => vec![decode_cbor::<PinRef>(body)?.commit],
        "failed" => vec![decode_cbor::<FailedRunRecord>(body)?.partial_commit],
        "runs" => decode_cbor::<RunRecord>(body)?.partial_commit.into_iter().collect(),
        "shares" => {
            // A share has a commit of its own among its files, and outlives the one it was made from.
            decode_cbor::<tl_tables::ShareRef>(body)?;
            Vec::new()
        }
        "actors" => {
            // Actor states are packs. Decoding shows a damaged ref before the cutover ends.
            decode_cbor::<ActorCheckpoint>(body)?;
            Vec::new()
        }
        _ => Vec::new(),
    })
}

impl LocalEngine {
    /// Close the current refs for writers and continue in `target`. This engine keeps its old backend, whose
    /// writes now fail, so its host has to open a new one. Repeating an interrupted cutover completes it.
    pub(crate) async fn migrate_refs(
        &self,
        caller: &Caller,
        target: RefsBackend,
    ) -> Result<MigrateRefsResult> {
        access::enter(&self.config().store_id, caller, Permission::Storage)?.everything()?;
        let from = self.config().refs_backend;
        if from == target {
            return Err(invalid(format!("the store already keeps its refs in {}", label(target))));
        }
        let opener = self.services().refs_opener.as_ref();
        let opener = opener.ok_or_else(|| invalid("this engine cannot open another refs backend"))?;
        let (source, sink) = (opener.open(from).await?, opener.open(target).await?);
        if source.backend() != from || sink.backend() != target {
            return Err(invalid("the refs opener returned another backend"));
        }
        // The target opens only after the source was closed and copied.
        if fence(&*source).await?.body.as_deref() == Some(label(target).as_bytes())
            && fence(&*sink).await?.body.is_none()
        {
            return Ok(MigrateRefsResult { from, to: target, refs_copied: 0, commits_mirrored: 0 });
        }
        close_sink(&*sink, from).await?;
        source.close(label(target)).await?;
        let refs = versions(&*source).await?;
        let mut named = Set::new();
        for entry in &refs {
            if let Some(body) = &entry.state.body {
                named.extend(commits(&entry.key, body)?);
            }
        }
        let commits_mirrored = self.mirror(&*source, &*sink, &named).await?;
        // Refs come last: a head must never name a commit that the target lacks.
        for RefListEntry { key, state, .. } in &refs {
            write(&*sink, from, key, state.body.as_ref(), state.generation).await?;
        }
        let known: Set<_> = refs.iter().map(|entry| &entry.key).collect();
        for RefListEntry { key, state, .. } in versions(&*sink).await? {
            // Left over from an earlier life of the target.
            if !known.contains(&key) && state.body.is_some() {
                write(&*sink, from, &key, None, state.generation).await?;
            }
        }
        verify(&*sink, &refs, &named).await?;
        lift_fence(&*sink, from).await?;
        let refs_copied = refs.iter().filter(|entry| entry.state.body.is_some()).count() as u64;
        Ok(MigrateRefsResult { from, to: target, refs_copied, commits_mirrored })
    }

    /// Copy the commits behind the refs with their histories, and those that wait in an inbox.
    async fn mirror(
        &self,
        source: &dyn MigratableRefs,
        sink: &dyn MigratableRefs,
        named: &Set<CommitId>,
    ) -> Result<u64> {
        let mut open: Vec<_> = named.iter().cloned().collect();
        open.extend(self.waiting().await?);
        let (mut seen, mut copied) = (Set::new(), 0);
        while let Some(id) = open.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            let Some(data) = source.read_commit(&id).await? else {
                if named.contains(&id) {
                    return Err(Error::VersionGone(format!("commit {id}, which a ref of the store names")));
                }
                // Collection may already have removed the far history of a branch.
                continue;
            };
            let commit: Commit = decode_cbor(&data)?;
            sink.mirror_commit(&id, data).await?;
            copied += 1;
            open.extend(commit.parent);
        }
        Ok(copied)
    }

    /// Commits of all inbox entries. The entries themselves are objects, which stay where they are.
    async fn waiting(&self) -> Result<Vec<CommitId>> {
        let objects = self.stores().objects();
        let (mut found, mut after) = (Vec::new(), None::<String>);
        loop {
            let page = objects.list(RefKeys::inboxes(), after.as_deref(), PAGE).await?;
            for entry in &page {
                if let Some((data, _)) = objects.get(&entry.key).await? {
                    found.push(decode_cbor::<InboxEntry>(&data)?.commit);
                }
            }
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.key.clone()),
                _ => return Ok(found),
            }
        }
    }
}

/// Fail unless the target shows exactly what the source had.
async fn verify(sink: &dyn MigratableRefs, refs: &[RefListEntry], named: &Set<CommitId>) -> Result<()> {
    let differs = |key: &str| runtime(format!("the copy of {key} differs from the original"));
    let copies = versions(sink).await?;
    let mut copies: tl_core::Map<_, _> = copies.iter().map(|entry| (&entry.key, &entry.state)).collect();
    for RefListEntry { key, state, .. } in refs {
        let copy = copies.remove(key);
        if copy.is_none_or(|copy| copy.body != state.body || copy.generation < state.generation) {
            return Err(differs(key));
        }
    }
    if let Some((key, _)) = copies.into_iter().find(|(_, state)| state.body.is_some()) {
        return Err(differs(key));
    }
    for id in named {
        if sink.read_commit(id).await?.is_none() {
            return Err(differs(id));
        }
    }
    Ok(())
}
