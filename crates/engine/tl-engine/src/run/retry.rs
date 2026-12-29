//! Continuing a failed run: its complete results stay, and only what failed or never ran is computed.
use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures_util::TryStreamExt;
use tl_api::Permission;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::{Compilation, NodeId};
use tl_plan::{FailedAssignment, SavedRows};
use tl_refs::RefKeys;
use tl_run::GitRun;
use tl_tables::{Tables, decode_cbor};
use tl_types::{Commit, FailedRunRecord, Gaps, NodeState, RowOrigin, TargetKey};

use super::{Request, Run};
use crate::engine::LocalEngine;
use crate::plan::{Prepared, Retry, label};
use crate::publish::same_stores;
use crate::rows::scan;
use crate::sql::{RowIds, schema};
use crate::{RetryRequest, RunOutcome, access};

/// Fields of the `jobs` row of the failed run that its retry repeats.
struct Job {
    targets: Vec<TargetKey>,
    options: Map<String, String>,
}

/// What a failed operation left. `ids` names the rows that its calls got.
fn failure(node: &NodeState, gaps: &Gaps, ids: Option<&RowIds>) -> Result<FailedAssignment> {
    let saved = |ids: Option<&RowIds>| {
        Ok::<_, Error>(SavedRows {
            missing: gaps.rows.clone(),
            ids: ids.map(|ids| ids.names(&gaps.rows)).transpose()?.unwrap_or_default(),
            messages: gaps.messages.clone(),
            root: node.result.proof.ports.values().next().cloned().unwrap_or_default(),
            ..SavedRows::default()
        })
    };
    Ok(FailedAssignment {
        saved: if gaps.whole { None } else { Some(saved(ids)?) },
        message: gaps.message.clone(),
        operation: node.op_hash.clone(),
        dependencies: gaps.dependencies.clone(),
        ..FailedAssignment::default()
    })
}

/// Apply a condition on `job`, `op`, `message` and `_id` of failures. Returns `false` for one that reads
/// something else, which has to be a column of the failed operation.
fn choose(retry: &mut Retry, filter: &str, compilation: &Compilation) -> Result<bool> {
    let name = |id: &NodeId| {
        let ports = compilation.graph.nodes.get(id).into_iter().flat_map(|op| op.outputs.keys().cloned());
        label(&compilation.names, id, ports)
    };
    let names: Map<&NodeId, String> = retry.spec.failed.keys().map(|id| (id, name(id))).collect();
    let mut failures = Vec::new();
    for (id, failed) in &retry.spec.failed {
        let op = names[id].as_str();
        match &failed.saved {
            Some(saved)
                if saved.ids.len() == saved.missing.len() && saved.messages.len() == saved.ids.len() =>
            {
                let rows = saved.ids.iter().zip(&saved.messages);
                failures.extend(rows.map(|(uid, message)| (op, message.as_str(), Some(uid.as_str()))));
            }
            _ => failures.push((op, failed.message.as_str(), None)),
        }
    }
    let known = tl_sql::check_retry_filter(filter, &retry.spec.run_id, failures.into_iter());
    let selected = match known {
        Ok(selected) => selected,
        Err(Error::Schema(_)) => return Ok(false),
        Err(error) => return Err(error),
    };
    let Some(selected) = selected else { return Ok(true) };
    let (mut skipped, mut omitted) = (Set::new(), Map::new());
    for (id, failed) in &retry.spec.failed {
        let Some(ids) = selected.get(&names[id]) else {
            skipped.insert(id.clone());
            continue;
        };
        let rows = failed.saved.iter().flat_map(|saved| {
            saved
                .ids
                .iter()
                .zip(&saved.missing)
                .zip(&saved.messages)
                .map(|((uid, row), text)| (uid, row, text))
        });
        let left = rows.filter(|(uid, ..)| !ids.is_empty() && !ids.contains(*uid));
        omitted.insert(id.clone(), left.map(|(_, row, text)| (*row, text.clone())).collect());
    }
    (retry.spec.skipped, retry.omitted) = (skipped, omitted);
    Ok(true)
}

impl LocalEngine {
    pub(crate) async fn retry(&self, req: RetryRequest, compilation: &Compilation) -> Result<RunOutcome> {
        let access = access::enter(&self.config().store_id, &req.caller, Permission::Run)?;
        access.branch(&req.branch)?;
        let state = self.stores().refs().get(&RefKeys::failed(&req.run_id)).await?;
        let body = state.body.ok_or_else(|| Error::NotFound(format!("no failed run {}", req.run_id)))?;
        let record: FailedRunRecord = decode_cbor(&body)?;
        access.branch(&record.branch)?;
        let commit = self.commit(&record.partial_commit).await?;
        // With the gaps, which only the commit of a failed run has.
        let meta = self.stores().tables().commit_meta(&commit).await?;
        let nodes = meta.map(|meta| meta.nodes.clone()).unwrap_or_default();
        let mut retry = Retry { drops: record.auto_drops, ..Retry::default() };
        let head = self.stores().tables().resolve_head(&req.branch).await?.0;
        let origins = match &head {
            Some(head) => self.commit(head).await?.origin_table,
            None => Vec::new(),
        };
        // Tables name their stores by their place in the origin table of the failed commit.
        let nodes = nodes.into_iter().filter(|_| same_stores(&commit.origin_table, &origins));
        for (id, node) in nodes {
            match &node.gaps {
                None if node.is_stored() => drop(retry.accepted.insert(id, node)),
                None => {}
                Some(gaps) => {
                    let ids = match &node.origin {
                        RowOrigin::Same(source) | RowOrigin::Each(source) if !gaps.whole => {
                            Some(RowIds::read(&self.tables_of(&commit), source).await?)
                        }
                        _ => None,
                    };
                    retry.spec.failed.insert(id.clone(), failure(&node, gaps, ids.as_ref())?);
                    retry.saved.insert(id, node);
                }
            }
        }
        retry.spec.run_id.clone_from(&req.run_id);
        retry.spec.accepted = retry.accepted.keys().cloned().collect();
        // A plan repeats drops only where it has no filter. They exclude a REFRESH, which is all that the
        // planner would treat in another way.
        retry.spec.only_errors = (req.only_errors || req.filter.is_some()) && retry.drops.is_empty();
        if let Some(filter) = &req.filter
            && !choose(&mut retry, filter, compilation)?
        {
            if !retry.drops.is_empty() {
                return Err(invalid(
                    "a filter cannot read input columns when the failed run dropped results",
                ));
            }
            retry.spec.filter = Some(filter.clone());
        }
        let job = self.job(&commit).await?;
        let mut options = Map::from([("only_errors".to_owned(), req.only_errors.to_string())]);
        options.extend(req.filter.clone().map(|filter| ("filter".to_owned(), filter)));
        let request = Request {
            caller: req.caller,
            branch: req.branch,
            targets: job.targets,
            git: GitRun { run_id: String::new(), ..commit.git },
            cache: job.options.get("cache").cloned(),
            expected: None,
            detach: false,
            force: false,
            retry: Some(retry),
            parent_job: Some(req.run_id),
            options,
        };
        self.launch(request, compilation).await
    }

    async fn job(&self, commit: &Commit) -> Result<Job> {
        let gone = || invalid("the failed run did not leave a description of itself");
        let fields = schema("jobs").unwrap_or_default();
        let columns = ["targets", "options"];
        let columns = columns.iter().filter_map(|name| fields.iter().position(|field| field.name == *name));
        let root = commit.sys_tables.get("jobs").ok_or_else(gone)?;
        let mut pages = scan(&self.tables_of(commit), root, &fields, Some(columns.collect())).await?;
        let page = pages.try_next().await?.filter(|page| page.num_rows() == 1).ok_or_else(gone)?;
        let text = |i: usize| {
            let column = page.column(i).as_string_opt::<i32>().filter(|column| column.is_valid(0));
            column.map(|column| column.value(0).to_owned()).ok_or_else(gone)
        };
        Ok(Job {
            targets: serde_json::from_str(&text(0)?).map_err(runtime)?,
            options: serde_json::from_str(&text(1)?).map_err(runtime)?,
        })
    }
}

impl Prepared {
    /// Let the workers evaluate a filter over the inputs of the failed operation.
    pub(super) fn bind_filter(&mut self, retry: &Retry) -> Result<()> {
        if retry.spec.filter.is_none() {
            return Ok(());
        }
        let map = self.plan.bind_retry_map(&retry.spec)?;
        tl_sql::RetryPredicate::bind(&map.predicate, &map.job, &map.columns, &map.failures).map(drop)
    }
}

impl Run {
    /// Leave alone what the filter of a retry excludes. It stays failed.
    pub(super) fn skip_unselected(&mut self) {
        let Some(retry) = &self.request.retry else { return };
        for id in &retry.spec.skipped {
            let Some(node) = retry.saved.get(id) else { continue };
            let message = node.gaps.as_ref().map(|gaps| gaps.message.clone()).unwrap_or_default();
            self.failed.insert(id.clone(), format!("{}: not selected: {message}", self.prepared.label(id)));
            self.partial.insert(id.clone(), node.clone());
        }
    }

    /// Rows that the failed run saved for this operation, if its code and inputs are still the same.
    pub(super) fn saved(&self, id: &NodeId) -> Option<(&NodeState, Map<u64, String>)> {
        let retry = self.request.retry.as_ref()?;
        let node = retry.saved.get(id)?;
        let gaps = node.gaps.as_ref().filter(|gaps| !gaps.whole)?;
        let plan = &self.prepared.plan;
        let same = gaps.dependencies == plan.resolved().nodes.get(id)?.snapshot_hash
            && node.op_hash == plan.graph().nodes.get(id)?.op_hash;
        same.then(|| (node, retry.omitted.get(id).cloned().unwrap_or_default()))
    }
}
