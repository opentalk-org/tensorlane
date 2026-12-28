//! Cursor-based table changefeeds (`Project::subscribe`).
//! Publication only bumps an in-memory `watch` channel (zero backpressure);
//! each subscriber reads immutable block-diff deltas asynchronously and lags
//! or drops cleanly if too slow.
use super::{StreamingState, compile_for_branch};
use crate::project::Project;
use arrow_array::RecordBatch;
use std::path::PathBuf;
use tl_api::{CommitDelta, SubscribeRequest};
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::TargetPort;
use tl_pack::ArtifactReader;
use tl_run::{Caller, CommitId};
use tl_store::{Store, StreamingStore};
use tokio::sync::mpsc::{self, error::TrySendError};

const DEFAULT_SUBSCRIBER_BUFFER: usize = 32;

pub type DeltaItem = Result<(CommitDelta, Vec<RecordBatch>)>;

impl<S> Project<S>
where
    Store<S>: StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    /// Subscribe to ordered commit deltas for `req.table` on `req.branch`
    /// starting after `req.since`.
    pub async fn subscribe(
        &self,
        caller: &Caller,
        req: SubscribeRequest,
    ) -> Result<mpsc::Receiver<DeltaItem>> {
        self.subscribe_with_capacity(caller, req, DEFAULT_SUBSCRIBER_BUFFER).await
    }

    /// Subscribe with an explicit bounded channel capacity. Slow readers fall
    /// behind with `lagged: true` rather than backpressuring commits.
    pub async fn subscribe_with_capacity(
        &self,
        caller: &Caller,
        req: SubscribeRequest,
        capacity: usize,
    ) -> Result<mpsc::Receiver<DeltaItem>> {
        self.admit(caller, &req.branch)?;
        caller.scope.table(&req.table)?;
        if !tl_lang::valid_reference(&req.branch) || req.branch.starts_with("failed/") {
            return Err(invalid("expected a valid data branch"));
        }
        if capacity == 0 {
            return Err(invalid("subscriber buffer capacity must be positive"));
        }
        let names = Names {
            store: self.store.clone(),
            streaming: self.streaming.clone(),
            directory: self.repository.clone(),
            syntax: self.syntax.clone(),
            branch: req.branch.clone(),
            table: req.table.clone(),
        };
        let now = names.at(None).await?;
        // Where `since` was read. A removed commit resets the reader below.
        let mut place = match &req.since {
            Some(since) => names.at(Some(since.clone())).await.ok(),
            None => Some(now),
        };

        let (tx, rx) = mpsc::channel(capacity);
        // Subscribe to the head watch BEFORE reading initial deltas so no
        // commit landing in between can be missed.
        let mut heads_rx = self.streaming.subscribe_heads();
        let store = self.store.clone();
        let branch = req.branch;
        let table = req.table;
        let mut cursor: Option<CommitId> = req.since;

        tokio::spawn(async move {
            let mut lagged_since: Option<CommitId> = None;
            loop {
                if tx.is_closed() {
                    break;
                }
                let head = match store.head(&branch) {
                    Ok(h) => h.expected,
                    Err(e) => {
                        let _ = tx.try_send(Err(e));
                        break;
                    }
                };
                if let Some(tip) = head
                    && cursor.as_ref() != Some(&tip)
                {
                    match names.moved(&tip, &mut place).await {
                        // Other code makes the table now, so its rows are
                        // not a change of the rows the reader has.
                        Ok(true) if cursor.is_some() && lagged_since.is_none() => {
                            lagged_since = cursor.clone()
                        }
                        Ok(_) => {}
                        Err(e) => {
                            let _ = tx.try_send(Err(e));
                            break;
                        }
                    }
                    let Some(target) = place.as_ref().map(|place| &place.target) else { break };
                    if let Some(prev) = lagged_since.take() {
                        let reset = CommitDelta {
                            commit_id: tip.clone(),
                            parent_commit_id: Some(prev),
                            table: table.clone(),
                            rows_added: 0,
                            rows_updated: 0,
                            rows_deleted: 0,
                            lagged: true,
                        };
                        match tx.try_send(Ok((reset, Vec::new()))) {
                            Ok(()) => {
                                cursor = Some(tip);
                            }
                            Err(TrySendError::Closed(_)) => break,
                            Err(TrySendError::Full(_)) => {
                                lagged_since = cursor.clone().or(Some(tip));
                            }
                        }
                    } else {
                        match store.commit_deltas(&branch, target.clone(), cursor.as_ref()).await {
                            Ok(deltas) => {
                                let mut full = false;
                                for (delta, batches) in deltas {
                                    let cid = delta.commit_id.clone();
                                    let item = (
                                        CommitDelta {
                                            commit_id: delta.commit_id,
                                            parent_commit_id: delta.parent_commit_id,
                                            table: table.clone(),
                                            rows_added: delta.rows_added,
                                            rows_updated: delta.rows_updated,
                                            rows_deleted: delta.rows_deleted,
                                            lagged: false,
                                        },
                                        batches,
                                    );
                                    match tx.try_send(Ok(item)) {
                                        Ok(()) => {
                                            cursor = Some(cid);
                                        }
                                        Err(TrySendError::Closed(_)) => return,
                                        Err(TrySendError::Full(_)) => {
                                            lagged_since = cursor.clone().or(Some(cid));
                                            full = true;
                                            break;
                                        }
                                    }
                                }
                                if !full {
                                    cursor = Some(tip);
                                }
                            }
                            Err(Error::VersionGone(_)) => {
                                let reset = CommitDelta {
                                    commit_id: tip.clone(),
                                    parent_commit_id: cursor.clone(),
                                    table: table.clone(),
                                    rows_added: 0,
                                    rows_updated: 0,
                                    rows_deleted: 0,
                                    lagged: true,
                                };
                                if tx.try_send(Ok((reset, Vec::new()))).is_err() {
                                    if tx.is_closed() {
                                        break;
                                    }
                                    lagged_since = cursor.clone().or(Some(tip));
                                } else {
                                    cursor = Some(tip);
                                }
                            }
                            Err(e) => {
                                let _ = tx.try_send(Err(e));
                                break;
                            }
                        }
                    }
                }
                if lagged_since.is_some() {
                    // Wait until consumer makes room or disconnects; never blocks commits.
                    tokio::select! {
                        biased;
                        _ = tx.closed() => break,
                        permit = tx.reserve() => {
                            let Ok(permit) = permit else { break };
                            let tip = match store.head(&branch).ok().and_then(|h| h.expected) {
                                Some(t) => t,
                                None => continue,
                            };
                            let prev = lagged_since.take();
                            let reset = CommitDelta {
                                commit_id: tip.clone(),
                                parent_commit_id: prev,
                                table: table.clone(),
                                rows_added: 0,
                                rows_updated: 0,
                                rows_deleted: 0,
                                lagged: true,
                            };
                            permit.send(Ok((reset, Vec::new())));
                            cursor = Some(tip);
                        }
                    }
                    continue;
                }
                tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    changed = heads_rx.changed() => {
                        if changed.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        Ok(rx)
    }
}

/// The table's name, and what it means at a commit. Changed code gives a
/// table another identity under the same name.
struct Names<S> {
    store: Store<S>,
    streaming: StreamingState,
    directory: PathBuf,
    syntax: tl_leaf::PythonSyntax,
    branch: String,
    table: String,
}

struct Place {
    git_sha: String,
    target: TargetPort,
}

impl<S> Names<S>
where
    Store<S>: Clone + Send + 'static,
{
    async fn at(&self, commit: Option<CommitId>) -> Result<Place> {
        let (store, streaming) = (self.store.clone(), self.streaming.clone());
        let (directory, syntax) = (self.directory.clone(), self.syntax.clone());
        let (branch, table) = (self.branch.clone(), self.table.clone());
        tokio::task::spawn_blocking(move || {
            let (at, compiled, _) =
                compile_for_branch(&store, &streaming, &directory, &syntax, &branch, commit.as_deref())?;
            let compiled =
                compiled.ok_or_else(|| invalid("branch has no compiled schema to subscribe to"))?;
            let port = compiled.names.tables.get(&table);
            let port = port.ok_or_else(|| Error::NotFound(format!("unknown table {table}")))?;
            let git_sha = at.map(|commit| code_of(&store, &branch, &commit)).transpose()?;
            Ok(Place { git_sha: git_sha.unwrap_or_default(), target: port.row.target() })
        })
        .await
        .map_err(|_| runtime("subscribe resolution task failed"))?
    }

    /// Bring `place` to `tip`. True when the table was something else before.
    async fn moved(&self, tip: &CommitId, place: &mut Option<Place>) -> Result<bool> {
        let git_sha = code_of(&self.store, &self.branch, tip)?;
        if place.as_ref().is_some_and(|place| place.git_sha == git_sha) {
            return Ok(false);
        }
        let next = self.at(Some(tip.clone())).await?;
        let moved = place.as_ref().is_some_and(|place| place.target != next.target);
        *place = Some(next);
        Ok(moved)
    }
}

fn code_of<S>(store: &Store<S>, branch: &str, commit: &CommitId) -> Result<String> {
    Ok(store.history().read_at(branch, Some(commit), false)?.base().manifest.git.git_sha.clone())
}
