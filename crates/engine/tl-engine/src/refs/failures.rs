//! Pages of runs that did not succeed.
use std::cmp::Reverse;
use std::collections::BTreeMap;

use futures_util::{StreamExt, TryStreamExt, stream};
use tl_api::{FailureEntry, FailurePage};
use tl_core::{Error, Result};
use tl_refs::RefKeys;
use tl_run::{Caller, RunId};
use tl_types::FailedRunRecord;

use super::runs::lost_status;
use super::{PARALLEL, names};
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::sql::{JobRecord, decode, made, status_name};

/// Pages that are searched for failures that the caller sees.
const ROUNDS: usize = 8;

/// Orders failures, the newest first.
pub(super) type Place = Reverse<(u64, RunId)>;

/// Failures that a caller sees, with what their runs said about themselves.
pub(super) struct Failures {
    pub found: Vec<(FailedRunRecord, Option<JobRecord>)>,
    /// The last one that was looked at, if there are more.
    pub next: Option<Place>,
}

impl LocalEngine {
    /// Up to `limit` failures of a branch after a place. Keeps no more than one page of them in memory.
    pub(super) async fn failed(
        &self,
        access: &Access<'_>,
        branch: &str,
        prefix: &str,
        mut after: Option<Place>,
        limit: usize,
    ) -> Result<Failures> {
        let mut found = Vec::new();
        for _ in 0..ROUNDS {
            let mut newest = BTreeMap::<Place, FailedRunRecord>::new();
            let mut entries = self.listed(format!("{}{prefix}", RefKeys::failures()));
            while let Some(entry) = entries.try_next().await? {
                let failed: FailedRunRecord = decode(&entry)?;
                let place = Reverse((failed.failed_ms, failed.run_id.clone()));
                if failed.branch == branch && after.as_ref().is_none_or(|after| place > *after) {
                    newest.insert(place, failed);
                    if newest.len() > limit + 1 {
                        newest.pop_last();
                    }
                }
            }
            let more = newest.len() > limit;
            let page = newest.into_iter().take(limit).map(|(place, failed)| async move {
                let commit = self.find_commit(&failed.partial_commit).await?;
                let job = match &commit {
                    Some(commit) => self.job_record(commit).await?.filter(|job| job.id == failed.run_id),
                    None => None,
                };
                Ok::<_, Error>((place, failed, job))
            });
            let page: Vec<_> =
                stream::iter(page.collect::<Vec<_>>()).buffered(PARALLEL).try_collect().await?;
            for (place, failed, job) in page {
                if found.len() == limit {
                    return Ok(Failures { found, next: after });
                }
                if access.follows(job.as_ref().map(|job| job.name.as_str()).unwrap_or_default()) {
                    found.push((failed, job));
                }
                after = Some(place);
            }
            if !more {
                return Ok(Failures { found, next: None });
            }
            if found.len() == limit {
                break;
            }
        }
        Ok(Failures { found, next: after })
    }

    pub(crate) async fn failures(
        &self,
        caller: &Caller,
        branch: &str,
        prefix: &str,
        after: Option<&(RunId, String)>,
        limit: usize,
    ) -> Result<FailurePage> {
        let access = access::follow(&self.config().store_id, caller)?;
        access.branch(branch)?;
        if !prefix.is_empty() {
            names::id("run", prefix)?;
        }
        let place = |(run, at): &(RunId, String)| {
            let at = at.parse().map_err(|_| tl_core::invalid("no page of failures starts there"))?;
            Ok::<_, Error>(Reverse((at, run.clone())))
        };
        let after = after.map(place).transpose()?;
        let paged = after.is_some();
        let limit = limit.max(1);
        let page = self.failed(&access, branch, prefix, after, limit).await?;
        let newest = page.found.first().cloned().filter(|_| !paged);
        let entries = page.found.into_iter().map(|failed| self.failure(failed)).collect::<Vec<_>>();
        let entries: Vec<_> = stream::iter(entries).buffered(PARALLEL).try_collect().await?;
        let newest = match newest {
            None if paged => self.failed(&access, branch, prefix, None, 1).await?.found.pop(),
            newest => newest,
        };
        let latest = match newest {
            Some(failed) => Some(self.failure(failed).await?),
            None => None,
        };
        let next = page.next.map(|Reverse((at, run))| (run, at.to_string()));
        Ok(FailurePage { branch: branch.to_owned(), latest, entries, next })
    }

    async fn failure(&self, (failed, job): (FailedRunRecord, Option<JobRecord>)) -> Result<FailureEntry> {
        let error = match (&job, self.find_commit(&failed.partial_commit).await?) {
            (Some(_), Some(commit)) => self.first_error(&commit).await?,
            _ => None,
        };
        let submitted = made(&failed.run_id).map_or(failed.failed_ms, |at| at.0) / 1000;
        let job = job.unwrap_or(JobRecord { submitted_s: submitted, ..JobRecord::default() });
        Ok(FailureEntry {
            status: status_name(lost_status(Some(&job))).into(),
            created_at: job.submitted_s,
            git_sha: job.git_sha.unwrap_or_default(),
            run_message: job.run_message.unwrap_or_default(),
            retry_of: job.parent_job,
            run_id: failed.run_id,
            error,
        })
    }
}
