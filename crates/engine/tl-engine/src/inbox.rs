//! The inbox of a branch: commits of peers that lost the race for its head. The next writer folds them in.
use bytes::Bytes;
use tl_core::{Error, Map, Result, runtime};
use tl_refs::RefKeys;
use tl_tables::{CommitOutcome, decode_cbor, encode_cbor};
use tl_types::{Commit, FailedRunRecord, InboxEntry, InboxWatermark, ReadSet};

use crate::engine::{LocalEngine, now_ms};
use crate::publish::{ATTEMPTS, Candidate, Origin};
use crate::run::update_ref;

const PAGE: usize = 1000;
/// Accepted runs that a watermark names, for owners that ask what became of theirs.
const ACCEPTED: usize = 64;

fn seen(commit: &Commit, peer: &str, seq: u64) -> bool {
    commit.inbox_watermarks.iter().any(|mark| mark.peer_id == peer && mark.seq >= seq)
}

impl LocalEngine {
    /// Publish the commits that wait in the inbox of a branch. One that fits no more becomes a failed run.
    pub(crate) async fn fold(&self, branch: &str) -> Result<()> {
        let prefix = RefKeys::inbox(branch);
        let objects = self.stores().objects();
        let (mut waiting, mut after) = (Vec::new(), None::<String>);
        loop {
            let page = objects.list(&prefix, after.as_deref(), PAGE).await?;
            let place = |key: &str| Some((RefKeys::parse_inbox_entry(branch, key)?, key.to_owned()));
            waiting.extend(page.iter().filter_map(|entry| place(&entry.key)));
            match page.last() {
                Some(last) if page.len() == PAGE => after = Some(last.key.clone()),
                _ => break,
            }
        }
        if waiting.is_empty() {
            return Ok(());
        }
        // A watermark covers all smaller numbers of its peer, so none may be folded before them.
        waiting.sort_unstable();
        let head = self.head(branch).await?.commit;
        for (_, key) in waiting.into_iter().filter(|((peer, seq), _)| !seen(&head, peer, *seq)) {
            let Some((data, _)) = objects.get(&key).await? else { continue };
            let entry: InboxEntry = decode_cbor(&data)?;
            if entry.branch == branch {
                self.fold_entry(entry).await?;
            }
        }
        Ok(())
    }

    async fn fold_entry(&self, entry: InboxEntry) -> Result<()> {
        let mut stale = false;
        for _ in 0..ATTEMPTS {
            let head = self.head(&entry.branch).await?;
            if seen(&head.commit, &entry.peer_id, entry.seq) {
                return Ok(());
            }
            let token = head.state.token.clone();
            let (before, parent) = (head.commit.clone(), head.id.clone());
            let ours = match self.commit(&entry.commit).await {
                Ok(commit) => Some(commit).filter(|commit| commit.git.run_id == entry.run_id),
                Err(Error::VersionGone(_)) => None,
                Err(error) => return Err(error),
            };
            let found = ours.is_some();
            let rebased = match ours.filter(|_| !stale) {
                Some(commit) => {
                    let (branch, read_set) = (entry.branch.clone(), entry.read_set.clone());
                    self.rebase(Candidate { branch, commit, read_set, pulse: None }, Origin::Run, head).await
                }
                None => Err(Error::PlanStale),
            };
            let accepted = rebased.is_ok();
            let mut candidate = match rebased {
                Ok(candidate) => candidate,
                Err(Error::PlanStale | Error::PermissionDenied(_)) => {
                    if found {
                        self.reject(&entry).await?;
                    }
                    // Only the watermark moves, so that nobody looks at this entry again.
                    let read_set = ReadSet {
                        branch: entry.branch.clone(),
                        expected_head: parent.clone(),
                        ..ReadSet::default()
                    };
                    let commit = Commit { parent, created_ms: now_ms(), compacted_from: None, ..before };
                    Candidate { branch: entry.branch.clone(), commit, read_set, pulse: None }
                }
                Err(error) => return Err(error),
            };
            mark_folded(&mut candidate.commit.inbox_watermarks, &entry, accepted);
            match self.swap(&candidate, token.as_ref()).await {
                Ok(CommitOutcome::Published(_)) => return Ok(()),
                // Somebody else folded it, or published something in between.
                Ok(CommitOutcome::Conflict { .. }) => {}
                // An external file that the run read is another one by now.
                Err(Error::PlanStale) if accepted => stale = true,
                Err(error) => return Err(error),
            }
        }
        Err(runtime(format!("branch {} keeps changing", entry.branch)))
    }

    async fn reject(&self, entry: &InboxEntry) -> Result<()> {
        let failed = FailedRunRecord {
            run_id: entry.run_id.clone(),
            branch: entry.branch.clone(),
            partial_commit: entry.commit.clone(),
            auto_drops: Vec::new(),
            failed_nodes: Vec::new(),
            failed_parents: Map::new(),
            failed_ms: now_ms(),
        };
        let body = Bytes::from(encode_cbor(&failed)?);
        let key = RefKeys::failed(&entry.run_id);
        let keep = |found: Option<&Bytes>| Ok(Some(found.cloned().unwrap_or_else(|| body.clone())));
        update_ref(&**self.stores().refs(), &key, keep).await.map(drop)
    }
}

fn mark_folded(marks: &mut Vec<InboxWatermark>, entry: &InboxEntry, accepted: bool) {
    let known = marks.iter().position(|mark| mark.peer_id == entry.peer_id);
    let at = known.unwrap_or_else(|| {
        marks.push(InboxWatermark { peer_id: entry.peer_id.clone(), seq: 0, accepted_runs: Vec::new() });
        marks.len() - 1
    });
    let mark = &mut marks[at];
    mark.seq = entry.seq;
    if accepted {
        mark.accepted_runs.push(entry.run_id.clone());
        let old = mark.accepted_runs.len().saturating_sub(ACCEPTED);
        mark.accepted_runs.drain(..old);
    }
}
