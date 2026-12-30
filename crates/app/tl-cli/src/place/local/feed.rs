//! `tl watch`: changes of one table, version by version. The history of the branch is their only record, as it is
//! for a server, which counts them the same way.
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch};
use futures_util::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use tl_api::{CommitDelta, Query};
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_engine::Engine;
use tl_run::{Caller, CommitId, Scope};
use tokio::time::sleep;

use super::{Local, PAUSES};

/// Versions that are read at once, first and at most. Most watchers are one version behind.
const PAGE: (usize, usize) = (8, 1000);
/// Versions that a watcher may be behind.
const BEHIND: usize = 100_000;
/// Versions that a watcher holds. It looks again for those after them.
const WINDOW: usize = 4096;

/// A version with the one before it.
type Version = (CommitId, Option<CommitId>);

struct Feed {
    engine: Arc<dyn Engine>,
    /// Sees nothing but the table, so its history has just the versions that changed that.
    caller: Caller,
    branch: String,
    table: String,
    /// The version of the branch up to which everything was said.
    seen: Option<CommitId>,
    /// The last version that was said or skipped.
    last: Option<CommitId>,
    /// Versions to say, the oldest first.
    ready: VecDeque<Version>,
    pause: Duration,
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Add a version that is older than all others, and keep only the oldest.
fn hold(held: &mut VecDeque<Version>, version: Version) {
    held.push_front(version);
    held.truncate(WINDOW);
}

impl Local {
    /// Each change after `since`, or else from the first one of the table on, and then those to come.
    pub(super) async fn deltas(
        &self,
        table: &str,
        since: Option<String>,
    ) -> Result<BoxStream<'static, Result<CommitDelta>>> {
        let tables = Some(Set::from([table.to_owned()]));
        let scope = Scope { tables, ..Scope::clone(&self.caller.scope) };
        let mut feed = Feed {
            engine: self.opened.engine.clone(),
            caller: Caller { scope: scope.into(), ..self.caller.clone() },
            branch: self.at(),
            table: table.to_owned(),
            seen: None,
            last: None,
            ready: VecDeque::new(),
            pause: PAUSES.0,
        };
        if !feed.has(&feed.branch).await? {
            return Err(Error::NotFound(format!("{} has no table {table}", feed.branch)));
        }
        if let Some(since) = since {
            // That version may have changed other tables. The one before it that changed this one is as good.
            let before = feed.engine.log(&feed.caller, &since, 1).await?;
            feed.last = before.into_iter().next().map(|entry| entry.commit);
        }
        Ok(stream::try_unfold(feed, |mut feed| async move { Ok(Some((feed.next().await?, feed))) }).boxed())
    }
}

impl Feed {
    async fn has(&self, reference: &str) -> Result<bool> {
        Ok(self.engine.tables(&self.caller, reference).await?.contains_key(&self.table))
    }

    async fn next(&mut self) -> Result<CommitDelta> {
        loop {
            if let Some((commit, parent)) = self.ready.pop_front() {
                let delta = self.delta(&commit, parent).await?;
                self.last = Some(commit);
                return Ok(delta);
            }
            let newest = self.engine.log(&self.caller, &self.branch, 1).await?.into_iter().next();
            let newest = newest.map(|entry| entry.commit);
            if newest != self.seen {
                if newest != self.last {
                    self.catch_up().await?;
                    self.pause = PAUSES.0;
                    continue;
                }
                self.seen = newest;
            }
            sleep(self.pause).await;
            self.pause = (self.pause * 2).min(PAUSES.1);
        }
    }

    /// Find the versions after the last one, or the oldest of them if there are many.
    async fn catch_up(&mut self) -> Result<()> {
        let (mut from, mut limit, mut count) = (self.branch.clone(), PAGE.0, 0);
        let (mut found, mut oldest) = (VecDeque::new(), None);
        loop {
            let known = count;
            for entry in self.engine.log(&self.caller, &from, limit).await? {
                if self.last.as_ref() == Some(&entry.commit) {
                    self.ready = found;
                    return Ok(());
                }
                // A page starts with the last version of the one before.
                if oldest.as_ref() != Some(&entry.commit) {
                    oldest = Some(entry.commit.clone());
                    hold(&mut found, (entry.commit, entry.parent));
                    count += 1;
                }
            }
            match &oldest {
                Some(oldest) if count > known => from = oldest.to_string(),
                _ => break,
            }
            if count > BEHIND {
                return Err(invalid(format!("more than {BEHIND} changes, name a later version in --since")));
            }
            limit = (limit * 4).min(PAGE.1);
        }
        if let Some(last) = &self.last {
            let branch = &self.branch;
            let gone = format!("{branch} moved and no longer has version {last}, watch it anew");
            return Err(Error::VersionGone(gone));
        }
        self.ready = found;
        Ok(())
    }

    /// The only batch with rows of a query, or else an empty one.
    async fn batch(&self, commit: &str, statement: String) -> Result<RecordBatch> {
        let query = Query { statement, parameters: Default::default() };
        let mut batches = self.engine.sql(&self.caller, commit, &query).await?;
        let mut answer = None;
        while let Some(batch) = batches.try_next().await? {
            if answer.is_none() || batch.num_rows() > 0 {
                answer = Some(batch);
            }
        }
        answer.ok_or_else(|| runtime("a query without an answer"))
    }

    /// The numbers of a query that returns one row of them.
    async fn numbers(&self, commit: &str, statement: String) -> Result<Vec<u64>> {
        let batch = self.batch(commit, statement).await?;
        let number = |column: &ArrayRef| {
            let column = column.as_primitive_opt::<Int64Type>().filter(|column| !column.is_empty());
            let number = column.and_then(|column| u64::try_from(column.value(0)).ok());
            number.ok_or_else(|| runtime("no count"))
        };
        batch.columns().iter().map(number).collect()
    }

    async fn count(&self, commit: &str, from: &str) -> Result<u64> {
        let counts = self.numbers(commit, format!("SELECT count(*) FROM {from}")).await?;
        counts.first().copied().ok_or_else(|| runtime("no count"))
    }

    /// Rows that a version added, changed and deleted. A row that keeps its ID is the same one. This reads the
    /// table, since versions do not record the counts.
    async fn counts(&self, commit: &str, parent: Option<&str>) -> Result<[u64; 3]> {
        let at = |commit: &str| format!("{}.{}", quoted(commit), quoted(&self.table));
        let before = match parent {
            Some(parent) if self.has(parent).await? => Some(at(parent)),
            _ => None,
        };
        let now = if self.has(commit).await? { Some(at(commit)) } else { None };
        let (now, before) = match (now, before) {
            (Some(now), Some(before)) => (now, before),
            (Some(now), None) => return Ok([self.count(commit, &now).await?, 0, 0]),
            (None, Some(before)) => return Ok([0, 0, self.count(commit, &before).await?]),
            (None, None) => return Ok([0; 3]),
        };
        let matched = format!(
            "SELECT count(*) FILTER (WHERE before._id IS NULL), count(*) FILTER (WHERE now._id IS NULL), \
             count(*) FROM {now} AS now FULL OUTER JOIN {before} AS before ON now._id = before._id"
        );
        let columns = |table: &str| self.batch(commit, format!("SELECT * FROM {table} LIMIT 0"));
        let (matched, new, old) =
            tokio::try_join!(self.numbers(commit, matched), columns(&now), columns(&before))?;
        let (new, old) = (new.schema(), old.schema());
        let [added, deleted, rows] = matched[..] else { return Err(runtime("no counts")) };
        let same = new.fields().len() == old.fields().len()
            && new
                .fields()
                .iter()
                .zip(old.fields())
                .all(|(new, old)| new.name() == old.name() && new.data_type() == old.data_type());
        if !same {
            // Every row that stayed has other columns now. One without an ID counts on both sides.
            return Ok([added, rows.saturating_sub(added).saturating_sub(deleted), deleted]);
        }
        let differ = format!("(SELECT _id, * FROM {now} EXCEPT SELECT _id, * FROM {before})");
        Ok([added, self.count(commit, &differ).await?.saturating_sub(added), deleted])
    }

    async fn delta(&self, commit: &CommitId, parent: Option<CommitId>) -> Result<CommitDelta> {
        let [rows_added, rows_updated, rows_deleted] = self.counts(commit, parent.as_deref()).await?;
        Ok(CommitDelta {
            commit_id: commit.clone(),
            parent_commit_id: parent,
            table: self.table.clone(),
            rows_added,
            rows_updated,
            rows_deleted,
            // Every version is said, however far behind this is.
            lagged: false,
        })
    }
}

#[test]
fn a_watcher_far_behind_holds_only_the_next_versions() {
    let mut held = VecDeque::new();
    for version in (0..3 * WINDOW).rev() {
        hold(&mut held, (version.to_string(), None));
    }
    assert_eq!((held.len(), &*held[0].0, &*held[1].0), (WINDOW, "0", "1"));
}
