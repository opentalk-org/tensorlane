//! What became of changes that may be sent again, and of runs that left no version of their own. A key means the
//! same change on every replica and after a restart, until its record is `KEPT_MS` old.
use bytes::Bytes;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Result, invalid};
use tl_refs::{RefKeys, RefState, Refs};
use tl_run::{CommitId, Once, RunId};
use tl_tables::{Tables, decode_cbor, encode_cbor};
use tl_types::{Commit, RunStatus};

use super::runs::lost_status;
use super::{MAX_HISTORY, Trace};
use crate::RunOutcome;
use crate::engine::{LocalEngine, now_ms};
use crate::run::update_ref;

const KEPT_MS: u64 = 7 * 24 * 3600 * 1000;
/// How long a claimed run may take until it leaves any other trace. After that its replica is gone.
pub(crate) const CLAIM_MS: u64 = 30_000;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Record {
    /// Digest of the request. Empty for a run that nobody can send again.
    pub request: Hash,
    pub at_ms: u64,
    pub branch: String,
    /// Where the branch was when the first attempt of an edit started.
    pub base: Option<CommitId>,
    /// Commits that attempts of an edit tried to publish. At most one of them is in the branch.
    pub candidates: Vec<CommitId>,
    pub done: Option<Done>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Done {
    pub commit: Option<CommitId>,
    /// Names of the targets of a run.
    pub name: String,
}

fn folder() -> String {
    RefKeys::control("once/")
}

pub(crate) fn edit_key(once: &Once) -> String {
    format!("{}e-{}", folder(), once.id)
}

pub(crate) fn run_key(run: &str) -> String {
    format!("{}r-{run}", folder())
}

/// The run that a repeatable request starts, wherever it arrives.
pub(crate) fn run_id(once: &Once) -> RunId {
    once.id.chars().take(32).collect()
}

/// A record and the ref that holds it, or an error if the key belongs to another request.
pub(crate) async fn load(
    refs: &dyn Refs,
    key: &str,
    request: Option<&Hash>,
) -> Result<(Option<Record>, RefState)> {
    let state = refs.get(key).await?;
    let record = state.body.as_ref().map(|body| decode_cbor::<Record>(body)).transpose()?;
    if let (Some(record), Some(request)) = (&record, request)
        && record.request != *request
    {
        return Err(invalid("this idempotency key belongs to another request"));
    }
    Ok((record, state))
}

/// Replace a record that nobody else changed since `state`.
pub(crate) async fn store(refs: &dyn Refs, key: &str, state: &RefState, record: &Record) -> Result<bool> {
    refs.cas(key, state.token.as_ref(), Some(encode_cbor(record)?.into())).await
}

/// The success of a run that left a record. Any other end has a ref of its own.
pub(crate) async fn ended(refs: &dyn Refs, run: &str) -> Result<Option<Done>> {
    Ok(load(refs, &run_key(run), None).await?.0.and_then(|record| record.done))
}

/// Say what a change led to. The claim of its key stays as it was.
pub(crate) async fn finish(
    refs: &dyn Refs,
    key: &str,
    (request, branch): (&Hash, &str),
    done: &Done,
) -> Result<()> {
    let next = |found: Option<&Bytes>| {
        let found = found.map(|body| decode_cbor::<Record>(body)).transpose()?;
        let new = || Record {
            request: request.clone(),
            at_ms: now_ms(),
            branch: branch.to_owned(),
            ..Record::default()
        };
        let record = Record { done: Some(done.clone()), ..found.unwrap_or_else(new) };
        Ok(Some(encode_cbor(&record)?.into()))
    };
    update_ref(refs, key, next).await.map(drop)
}

impl LocalEngine {
    /// The candidate of an earlier attempt that the branch has.
    pub(crate) async fn published(
        &self,
        record: &Record,
        head: Option<(&CommitId, &Commit)>,
    ) -> Result<Option<CommitId>> {
        let Some((id, commit)) = head.filter(|_| !record.candidates.is_empty()) else { return Ok(None) };
        let (mut id, mut parent) = (id.clone(), commit.parent.clone());
        for _ in 0..MAX_HISTORY {
            if record.candidates.contains(&id) {
                return Ok(Some(id));
            }
            let Some(next) = parent.filter(|_| Some(&id) != record.base.as_ref()) else { return Ok(None) };
            let Some(commit) = self.stores().tables().read_commit(0, &next).await? else { return Ok(None) };
            (id, parent) = (next, commit.parent);
        }
        Err(invalid("the branch moved too far to tell whether this edit was made"))
    }

    /// What the first request with this key did. `None` if there was none, or if it ended without a trace.
    pub(crate) async fn repeated(&self, branch: &str, id: &str, asked: &Once) -> Result<Option<RunOutcome>> {
        let refs = self.stores().refs();
        let (record, _) = load(&**refs, &run_key(id), Some(&asked.request)).await?;
        let Some(record) = record else { return Ok(None) };
        let outcome = |status, commit, failed_commit| RunOutcome {
            run_id: id.to_owned(),
            status,
            commit,
            failed_commit,
            auto_drops: Vec::new(),
            dispatched_units: 0,
            payload_gets: 0,
            payload_puts: 0,
        };
        if let Some(done) = record.done {
            return Ok(Some(outcome(RunStatus::Succeeded, done.commit, None)));
        }
        let Some(trace) = self.trace(branch, id).await? else { return Ok(None) };
        Ok(Some(match trace {
            Trace::Going(_) => outcome(RunStatus::Active, None, None),
            Trace::Failed(failed) => {
                let job = match self.find_commit(&failed.partial_commit).await? {
                    Some(commit) => self.job_record(&commit).await?,
                    None => None,
                };
                outcome(lost_status(job.as_ref()), None, Some(failed.partial_commit))
            }
            Trace::Ended(commit, _) => outcome(RunStatus::Succeeded, Some(commit), None),
        }))
    }

    /// Take the key of a run. Returns whether nobody else has it.
    pub(crate) async fn claim_run(&self, branch: &str, id: &str, asked: &Once) -> Result<bool> {
        let (refs, key) = (self.stores().refs(), run_key(id));
        let (known, state) = load(&**refs, &key, Some(&asked.request)).await?;
        let now = now_ms();
        if known.is_some_and(|known| known.done.is_some() || now.saturating_sub(known.at_ms) < CLAIM_MS) {
            return Ok(false);
        }
        let (request, branch) = (asked.request.clone(), branch.to_owned());
        let claim = Record { request, branch, at_ms: now, ..Record::default() };
        store(&**refs, &key, &state, &claim).await
    }

    /// Forget keys that nobody sends any more.
    pub(crate) async fn forget_keys(&self) -> Result<()> {
        let refs = self.stores().refs();
        let oldest = now_ms().saturating_sub(KEPT_MS);
        let mut records = self.listed(folder());
        while let Some(entry) = records.try_next().await? {
            if entry.modified_ms < oldest {
                // One that changes right now is not old any more.
                refs.cas(&entry.key, entry.state.token.as_ref(), None).await?;
            }
        }
        Ok(())
    }
}
