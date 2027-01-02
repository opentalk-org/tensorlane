//! Moving a branch to a new commit, also while others do the same.
use tl_core::{Error, Map, Result, raw_hash, runtime};
use tl_graph::NodeId;
use tl_mesh::{BatchCommitRequest, BatchCommitResult, Mesh};
use tl_run::CommitId;
use tl_storage::Storage;
use tl_tables::{CommitOutcome, Tables, encode_cbor, unchanged};
use tl_types::{CasToken, Commit, CommitMeta, OriginId, ReadSet};

use crate::access;
use crate::engine::{LocalEngine, now_ms};
use crate::plan::{Head, Resolved, attach};
use crate::rows::hex;
use crate::run::Pulse;
use crate::sql::{VIEWS, View};

pub(crate) const ATTEMPTS: usize = 16;

/// A commit that continues the head it names as its parent.
pub(crate) struct Candidate {
    pub branch: String,
    pub commit: Commit,
    pub read_set: ReadSet,
    /// The run that made it, as long as this process drives it.
    pub pulse: Option<Pulse>,
}

/// What `ours` changed since `base`, applied to `theirs`. `ours` wins where both changed something.
fn merge<K: Ord + Clone, V: Clone + PartialEq>(
    base: &Map<K, V>,
    ours: &Map<K, V>,
    theirs: &Map<K, V>,
) -> Map<K, V> {
    let mut merged = theirs.clone();
    for (key, value) in ours.iter().filter(|(key, value)| base.get(*key) != Some(*value)) {
        merged.insert(key.clone(), value.clone());
    }
    // A change of theirs outlives our removal.
    merged.retain(|key, value| ours.contains_key(key) || base.get(key) != Some(&*value));
    merged
}

/// The stores that a commit names. One that names none has only its own.
fn stores(table: &[OriginId]) -> &[OriginId] {
    if table.is_empty() { &[0] } else { table }
}

/// Whether tables that were written under `ours` are the same ones under `theirs`.
pub(crate) fn continues(theirs: &[OriginId], ours: &[OriginId]) -> bool {
    stores(theirs).starts_with(stores(ours))
}

pub(crate) fn same_stores(a: &[OriginId], b: &[OriginId]) -> bool {
    stores(a) == stores(b)
}

impl LocalEngine {
    /// Publish a candidate that was made from `token`. Others may have moved the branch meanwhile. As long as
    /// they did not touch what the candidate read, both changes are kept.
    pub(crate) async fn publish(&self, candidate: Candidate, token: Option<CasToken>) -> Result<CommitId> {
        let Some(cluster) = &self.services().cluster else {
            return self.advance(candidate, token).await;
        };
        let first = self.swap(&candidate, token.as_ref()).await?;
        if let CommitOutcome::Published(id) = first {
            // The commit is in the branch, whatever happens to those that wait. The next writer folds them.
            let _later = self.fold(&candidate.branch).await;
            return Ok(id);
        }
        // Only a contended branch is worth a round trip to the peer that orders its writers.
        let Candidate { branch, commit, read_set, pulse } = candidate;
        let run_id = commit.git.run_id.clone();
        if let Some(pulse) = &pulse {
            pulse.check()?;
            pulse.announce().await?;
        }
        let request = BatchCommitRequest { branch: branch.clone(), run_id: run_id.clone(), commit, read_set };
        match cluster.mesh.submit_branch_commit(request).await? {
            BatchCommitResult::Accepted(id) => Ok(id),
            BatchCommitResult::Conflicted { .. } => Err(Error::PlanStale),
            BatchCommitResult::InboxQueued { seq, .. } => {
                let peer = cluster.mesh.peer_id();
                for _ in 0..ATTEMPTS {
                    let folded = self.fold(&branch).await;
                    let Resolved { id, commit, .. } = self.resolve(&branch).await?;
                    let mark = commit.inbox_watermarks.iter().find(|mark| mark.peer_id == peer);
                    let Some(mark) = mark.filter(|mark| mark.seq >= seq) else {
                        folded?;
                        continue;
                    };
                    return if mark.accepted_runs.contains(&run_id) { Ok(id) } else { Err(Error::PlanStale) };
                }
                Err(runtime(format!("the commit waits in the inbox of {branch}")))
            }
        }
    }

    /// Publish what a run made from another version than the branch has. Its plan knew this one state of the
    /// branch, so a change of any other writer in the meantime is a conflict.
    pub(crate) async fn publish_seeded(
        &self,
        candidate: Candidate,
        token: Option<CasToken>,
    ) -> Result<CommitId> {
        let Candidate { branch, commit, read_set, pulse } = &candidate;
        let outcome = match (&read_set.expected_head, &commit.parent) {
            (None, Some(seed)) => {
                if let Some(pulse) = pulse {
                    pulse.check()?;
                }
                let tables = self.stores().tables();
                tables.start_branch(branch, token.as_ref(), read_set, commit, seed).await?
            }
            _ => self.swap(&candidate, token.as_ref()).await?,
        };
        let CommitOutcome::Published(id) = outcome else { return Err(Error::PlanStale) };
        if self.services().cluster.is_some() {
            let _later = self.fold(&candidate.branch).await;
        }
        Ok(id)
    }

    /// Move the branch, unless the run behind the candidate has to stop.
    pub(crate) async fn swap(
        &self,
        candidate: &Candidate,
        token: Option<&CasToken>,
    ) -> Result<CommitOutcome> {
        let Candidate { branch, commit, read_set, pulse } = candidate;
        if let Some(pulse) = pulse {
            pulse.check()?;
        }
        self.stores().tables().commit_cas(branch, token, read_set, commit).await
    }

    /// Publish without the help of others.
    pub(crate) async fn advance(
        &self,
        mut candidate: Candidate,
        mut token: Option<CasToken>,
    ) -> Result<CommitId> {
        for _ in 0..ATTEMPTS {
            match self.swap(&candidate, token.as_ref()).await? {
                CommitOutcome::Published(id) => return Ok(id),
                CommitOutcome::Conflict { .. } => {
                    let head = self.head(&candidate.branch).await?;
                    token.clone_from(&head.state.token);
                    candidate = self.rebase(candidate, head).await?;
                }
            }
        }
        Err(runtime(format!("branch {} keeps changing", candidate.branch)))
    }

    /// Let a candidate continue `head` instead of its parent. Fails with `PlanStale` if that changed anything
    /// that the candidate was made from.
    pub(crate) async fn rebase(&self, candidate: Candidate, head: Head) -> Result<Candidate> {
        let Candidate { branch, commit: ours, mut read_set, pulse } = candidate;
        if !unchanged(&read_set, &ours, &head.commit)? {
            return Err(Error::PlanStale);
        }
        access::provenance(&branch, self.demand(None, &branch, &head.rules()?), &ours.git)?;
        read_set.expected_head.clone_from(&head.id);
        if ours.parent == head.id {
            return Ok(Candidate { branch, commit: ours, read_set, pulse });
        }
        let base = match &ours.parent {
            Some(parent) => self.commit(parent).await?,
            None => Commit::default(),
        };
        let (theirs, known) = (head.commit, head.meta);
        if !continues(&theirs.origin_table, &ours.origin_table) {
            return Err(Error::PlanStale);
        }
        let mut commit = Commit {
            parent: head.id,
            tables: merge(&base.tables, &ours.tables, &theirs.tables),
            schemas: merge(&base.schemas, &ours.schemas, &theirs.schemas),
            names: merge(&base.names, &ours.names, &theirs.names),
            keep_map: merge(&base.keep_map, &ours.keep_map, &theirs.keep_map),
            answers: merge(&base.answers, &ours.answers, &theirs.answers),
            op_answers: merge(&base.op_answers, &ours.op_answers, &theirs.op_answers),
            loop_checkpoints: merge(&base.loop_checkpoints, &ours.loop_checkpoints, &theirs.loop_checkpoints),
            origin_table: theirs.origin_table.clone(),
            origins: theirs.origins.clone(),
            inbox_watermarks: theirs.inbox_watermarks.clone(),
            created_ms: now_ms(),
            ..ours.clone()
        };
        let mut sides = Vec::new();
        for side in [&base, &ours, &theirs] {
            sides.push(self.stored_views(side).await?);
        }
        let views = merge::<String, View>(&sides[0], &sides[1], &sides[2]);
        let written = [(&ours, &sides[1]), (&theirs, &sides[2])];
        let written = written.into_iter().find(|(_, known)| **known == views);
        commit.sys_tables.remove(VIEWS);
        if let Some((side, _)) = written {
            commit.sys_tables.extend(side.sys_tables.get(VIEWS).map(|root| (VIEWS.to_owned(), root.clone())));
        }
        let views = (written.is_none() && !views.is_empty()).then_some(&views);
        let meta = self.join(&commit, &base, &ours, &known).await?;
        if meta == known && views.is_none() {
            commit.meta_extent = theirs.meta_extent;
        } else {
            self.describe(&mut commit, meta, views, Vec::new()).await?;
        }
        Ok(Candidate { branch, commit, read_set, pulse })
    }

    /// What both sides know about the tables of `commit`.
    async fn join(
        &self,
        commit: &Commit,
        base: &Commit,
        ours: &Commit,
        theirs: &CommitMeta,
    ) -> Result<CommitMeta> {
        let (base, ours) = (self.meta(base).await?, self.meta(ours).await?);
        let mut nodes = merge(&base.nodes, &ours.nodes, &theirs.nodes);
        attach(commit, &mut nodes);
        let known =
            |id: &&NodeId| nodes.contains_key(*id) || commit.tables.keys().any(|target| target.node == **id);
        let computed = ours.computed.union(&theirs.computed).filter(known).cloned().collect();
        Ok(CommitMeta { nodes, computed })
    }

    /// Store a commit that no branch gets.
    pub(crate) async fn put_commit(&self, commit: &Commit) -> Result<CommitId> {
        let data = encode_cbor(commit)?;
        let id = hex(&raw_hash(&data));
        self.stores().storage().put_commit(&id, data.into()).await?;
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_sides_of_a_merge_survive() {
        let map = |pairs: &[(&'static str, i32)]| pairs.iter().copied().collect::<Map<_, _>>();
        let base = map(&[("a", 1), ("b", 1), ("c", 1), ("d", 1)]);
        let ours = map(&[("a", 2), ("b", 1), ("new", 5)]);
        let theirs = map(&[("a", 1), ("b", 3), ("c", 1), ("d", 4)]);
        // We dropped `c` and `d`, but they changed `d` in the meantime.
        let expected = map(&[("a", 2), ("b", 3), ("d", 4), ("new", 5)]);
        assert_eq!(merge(&base, &ours, &theirs), expected);
    }

    #[test]
    fn tables_keep_their_store_only_if_the_known_ones_stay_in_place() {
        assert!(continues(&[], &[0]) && continues(&[0, 7], &[]) && continues(&[0, 7, 9], &[0, 7]));
        assert!(!continues(&[0, 9], &[0, 7]) && !continues(&[0], &[0, 7]) && !continues(&[7], &[]));
    }
}
