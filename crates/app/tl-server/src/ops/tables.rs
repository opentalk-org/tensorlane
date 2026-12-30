//! Changes of one table, version by version. The history of the branch is their only record, so a watcher can go
//! on at any replica.
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tl_api::{CommitDelta, Query, Reply, SubscribeRequest};
use tl_core::{Error, Result, Set, runtime};
use tl_run::{Caller, CommitId, Scope};
use tokio::time::sleep;

use super::Task;
use super::observe::PAUSES;
use crate::engine::ProjectEngine;
use crate::http::{Answer, line};

/// Versions that are read at once, first and at most. Most watchers are one version behind.
const PAGE: (usize, usize) = (8, 1000);
/// Versions among which the one is searched that a watcher names.
const BEHIND: usize = 100_000;
/// Versions that one watcher may be behind. After more, it is told that it missed some, and reads the table again.
const WINDOW: usize = 4096;

struct Feed {
    engine: Arc<dyn ProjectEngine>,
    /// Finds the branch, with the limits that the token has. A tag of the same name is no branch that it allows.
    names: Caller,
    /// Sees nothing but the table, so its history has just the versions that changed that. It names versions of
    /// the branch only.
    caller: Caller,
    /// Sees every version, to find one in the history of the branch. Nothing but that comes from it.
    whole: Caller,
    branch: String,
    table: String,
    /// The version of the branch up to which everything was said.
    seen: Option<CommitId>,
    /// The last version that was said or skipped.
    last: Option<CommitId>,
    /// Versions to say, the oldest first.
    ready: VecDeque<Step>,
    pause: Duration,
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Rows that both versions have, as far as they can be told apart. One without an ID counts on both sides.
fn kept(rows: u64, added: u64, deleted: u64) -> u64 {
    rows.saturating_sub(added).saturating_sub(deleted)
}

/// A version to say.
#[derive(Debug, PartialEq, Eq)]
struct Step {
    commit: CommitId,
    /// The version to compare it with.
    parent: Option<CommitId>,
    /// Versions between these two are left out.
    lagged: bool,
}

/// Versions from the newest one back.
#[derive(Default)]
struct Backlog(Vec<(CommitId, Option<CommitId>)>);

impl Backlog {
    /// A page starts with the last version of the one before. Returns whether there are too many now.
    fn add(&mut self, commit: CommitId, parent: Option<CommitId>) -> bool {
        if self.0.last().is_none_or(|(last, _)| *last != commit) {
            self.0.push((commit, parent));
        }
        self.0.len() > WINDOW
    }

    /// The oldest first, or one step to the newest from the one that was said last if there are too many.
    fn steps(self, said: Option<&CommitId>) -> VecDeque<Step> {
        if self.0.len() > WINDOW {
            let newest = self.0.into_iter().next();
            let step = |(commit, _)| Step { commit, parent: said.cloned(), lagged: true };
            return newest.map(step).into_iter().collect();
        }
        self.0.into_iter().rev().map(|(commit, parent)| Step { commit, parent, lagged: false }).collect()
    }
}

impl Task {
    /// The answer begins once the table is found, not with its first change.
    pub(super) async fn subscribe(&self, caller: &Caller, ask: SubscribeRequest) -> Result<Answer> {
        let deltas = self.open_deltas(caller, ask).await?;
        let lines = deltas.map(|delta| line(&Reply::Delta(Box::new(delta?))).map(Bytes::from));
        Ok(Answer::Live(lines.boxed()))
    }

    /// Each change after `since`, or else from the first one of the table on, and then those to come.
    pub(super) fn deltas(
        &self,
        caller: &Caller,
        ask: SubscribeRequest,
    ) -> BoxStream<'static, Result<CommitDelta>> {
        stream::once(self.open_deltas(caller, ask)).try_flatten().boxed()
    }

    fn open_deltas(
        &self,
        caller: &Caller,
        ask: SubscribeRequest,
    ) -> impl Future<Output = Result<BoxStream<'static, Result<CommitDelta>>>> + Send + use<> {
        let SubscribeRequest { branch, table, since } = ask;
        let allowed = caller.scope.branch(&branch).and_then(|()| caller.scope.table(&table));
        // Versions have to be named here, which a token for some branches may not do. They come only from the
        // history of its own branch, whose name keeps the limits of the token.
        let internal = |tables, branches| {
            let limits = Default::default();
            let scope = Scope { tables, branches, limits, ..Scope::clone(&caller.scope) };
            Caller { scope: scope.into(), once: None, ..caller.clone() }
        };
        let feed = Feed {
            engine: self.entry.project.engine.clone(),
            names: internal(None, caller.scope.branches.clone()),
            caller: internal(Some(Set::from([table.clone()])), None),
            whole: internal(None, None),
            branch,
            table,
            seen: None,
            last: None,
            ready: VecDeque::new(),
            pause: PAUSES.0,
        };
        async move {
            allowed?;
            let feed = feed.open(since).await?;
            // Reads nothing more once its client has left, because nobody asks this stream then.
            let next = |mut feed: Feed| async move { Ok(Some((feed.next().await?, feed))) };
            Ok(stream::try_unfold(feed, next).boxed())
        }
    }
}

impl Feed {
    async fn open(mut self, since: Option<CommitId>) -> Result<Self> {
        let head = self.head().await?;
        if !self.has(&head).await? {
            return Err(Error::NotFound(format!("{} has no table {}", self.branch, self.table)));
        }
        if let Some(since) = since {
            if self.names.scope.branches.is_some() {
                self.own(&head, &since).await?;
            }
            // That version may have changed other tables. The one before it that changed this one is as good.
            let before = self.engine.log(&self.caller, &since, 1).await?;
            self.last = before.into_iter().next().map(|entry| entry.commit);
        }
        Ok(self)
    }

    /// The version that the branch has now.
    async fn head(&self) -> Result<CommitId> {
        let head = self.engine.log(&self.names, &self.branch, 1).await?.into_iter().next();
        head.map(|head| head.commit).ok_or_else(|| Error::NotFound(format!("no branch {}", self.branch)))
    }

    /// Fail unless the branch has this version. A token for some branches learns nothing about any other.
    async fn own(&self, head: &CommitId, since: &CommitId) -> Result<()> {
        let (mut from, mut limit, mut seen) = (head.clone(), PAGE.0, 0);
        while seen < BEHIND {
            let page = self.engine.log(&self.whole, &from, limit).await?;
            if page.iter().any(|entry| entry.commit == *since) {
                return Ok(());
            }
            seen += page.len();
            match page.into_iter().last() {
                Some(last) if last.commit != from => from = last.commit,
                _ => break,
            }
            limit = (limit * 4).min(PAGE.1);
        }
        Err(self.gone(since))
    }

    fn gone(&self, version: &str) -> Error {
        Error::VersionGone(format!(
            "{} moved and no longer has version {version}, watch it anew",
            self.branch
        ))
    }

    async fn has(&self, reference: &str) -> Result<bool> {
        Ok(self.engine.tables(&self.caller, reference).await?.contains_key(&self.table))
    }

    async fn next(&mut self) -> Result<CommitDelta> {
        loop {
            if let Some(step) = self.ready.pop_front() {
                let delta = self.delta(&step).await?;
                self.last = Some(step.commit);
                return Ok(delta);
            }
            let head = self.head().await?;
            if self.seen.as_ref() != Some(&head) {
                let newest = self.engine.log(&self.caller, &head, 1).await?.into_iter().next();
                if newest.map(|newest| newest.commit) != self.last {
                    self.catch_up(head).await?;
                    self.pause = PAUSES.0;
                    continue;
                }
                self.seen = Some(head);
            }
            sleep(self.pause).await;
            self.pause = (self.pause * 2).min(PAUSES.1);
        }
    }

    /// Find the versions after the last one up to `head`.
    async fn catch_up(&mut self, head: CommitId) -> Result<()> {
        let mut found = Backlog::default();
        let (mut from, mut limit) = (head, PAGE.0);
        loop {
            let known = found.0.len();
            for entry in self.engine.log(&self.caller, &from, limit).await? {
                if self.last.as_ref() == Some(&entry.commit) {
                    self.ready = found.steps(self.last.as_ref());
                    return Ok(());
                }
                if found.add(entry.commit, entry.parent) {
                    self.ready = found.steps(self.last.as_ref());
                    return Ok(());
                }
            }
            match found.0.last() {
                Some((last, _)) if found.0.len() > known => from.clone_from(last),
                _ => break,
            }
            limit = (limit * 4).min(PAGE.1);
        }
        if let Some(last) = &self.last {
            return Err(self.gone(last));
        }
        self.ready = found.steps(None);
        Ok(())
    }

    /// Numbers of the only row of a query, and its columns.
    async fn row(&self, commit: &str, statement: String) -> Result<(Vec<u64>, SchemaRef)> {
        let query = Query { statement, parameters: Default::default() };
        let mut batches = self.engine.sql(&self.caller, commit, &query).await?;
        let mut answer = None;
        while let Some(batch) = batches.try_next().await? {
            if batch.num_rows() == 0 {
                answer.get_or_insert_with(|| (Vec::new(), batch.schema()));
                continue;
            }
            let number = |column| {
                let column: &arrow_array::ArrayRef = column;
                let number = column.as_primitive_opt::<Int64Type>().map(|column| column.value(0));
                number.and_then(|number| u64::try_from(number).ok()).ok_or_else(|| runtime("no count"))
            };
            answer = Some((batch.columns().iter().map(number).collect::<Result<_>>()?, batch.schema()));
        }
        answer.ok_or_else(|| runtime("a count without an answer"))
    }

    /// Rows that a version added, changed and deleted. A row that keeps its ID is the same one. This reads the
    /// table, since versions do not record the counts.
    async fn counts(&self, commit: &str, parent: Option<&str>) -> Result<[u64; 3]> {
        let at = |commit: &str| format!("{}.{}", quoted(commit), quoted(&self.table));
        let parent = match parent {
            Some(parent) if self.has(parent).await? => Some(at(parent)),
            _ => None,
        };
        let now = if self.has(commit).await? { Some(at(commit)) } else { None };
        let all = async |table: String| {
            let (counts, _) = self.row(commit, format!("SELECT count(*) FROM {table}")).await?;
            counts.first().copied().ok_or_else(|| runtime("no count"))
        };
        let (now, before) = match (now, parent) {
            (Some(now), Some(before)) => (now, before),
            (Some(now), None) => return Ok([all(now).await?, 0, 0]),
            (None, Some(before)) => return Ok([0, 0, all(before).await?]),
            (None, None) => return Ok([0; 3]),
        };
        let matched = format!(
            "SELECT count(*) FILTER (WHERE before._id IS NULL), count(*) FILTER (WHERE now._id IS NULL), \
             count(*) FROM {now} AS now FULL OUTER JOIN {before} AS before ON now._id = before._id"
        );
        let columns = |table: &str| self.row(commit, format!("SELECT * FROM {table} LIMIT 0"));
        let ((matched, _), (_, new), (_, old)) =
            tokio::try_join!(self.row(commit, matched), columns(&now), columns(&before))?;
        let [added, deleted, rows] = matched[..] else { return Err(runtime("no counts")) };
        let same = |(new, old): (&Arc<_>, &Arc<_>)| {
            let (new, old): (&arrow_schema::Field, &arrow_schema::Field) = (new, old);
            new.name() == old.name() && new.data_type() == old.data_type()
        };
        if new.fields().len() != old.fields().len() || !new.fields().iter().zip(old.fields()).all(same) {
            return Ok([added, kept(rows, added, deleted), deleted]);
        }
        let differ = format!("(SELECT _id, * FROM {now} EXCEPT SELECT _id, * FROM {before})");
        Ok([added, all(differ).await?.saturating_sub(added), deleted])
    }

    async fn delta(&self, Step { commit, parent, lagged }: &Step) -> Result<CommitDelta> {
        let [rows_added, rows_updated, rows_deleted] = self.counts(commit, parent.as_deref()).await?;
        Ok(CommitDelta {
            commit_id: commit.clone(),
            parent_commit_id: parent.clone(),
            table: self.table.clone(),
            rows_added,
            rows_updated,
            rows_deleted,
            lagged: *lagged,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backlog(versions: usize) -> Backlog {
        let mut backlog = Backlog::default();
        for version in (0..versions).rev() {
            let commit = CommitId::from(version.to_string());
            backlog.add(commit.clone(), version.checked_sub(1).map(|parent| parent.to_string()));
            // The first of the next page.
            backlog.add(commit, None);
        }
        backlog
    }

    #[test]
    fn a_watcher_hears_every_version_or_that_it_missed_some() {
        let steps = backlog(WINDOW).steps(None);
        assert_eq!(steps.len(), WINDOW);
        assert_eq!((&*steps[0].commit, &*steps[WINDOW - 1].commit), ("0", &*(WINDOW - 1).to_string()));
        assert_eq!(steps[1].parent.as_deref(), Some("0"));
        assert!(steps.iter().all(|step| !step.lagged));

        let said = CommitId::from("said");
        let (commit, parent) = (WINDOW.to_string(), Some(said.clone()));
        assert_eq!(backlog(WINDOW + 1).steps(Some(&said)), [Step { commit, parent, lagged: true }]);
    }

    #[test]
    fn rows_without_ids_do_not_overflow_the_counts() {
        assert_eq!((kept(5, 2, 1), kept(2, 2, 2), kept(0, 1, 0)), (2, 0, 0));
    }
}
