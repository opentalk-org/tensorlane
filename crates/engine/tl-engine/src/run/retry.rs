//! Continuing a failed run: its complete results stay, and only what failed or never ran is computed.
use tl_api::Permission;
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Compilation, NodeId, OpNode};
use tl_plan::{FailedAssignment, SavedRows};
use tl_refs::RefKeys;
use tl_run::GitRun;
use tl_tables::{Tables, decode_cbor};
use tl_types::{Emitted, FailedRunRecord, Gaps, NodeState, RowOrigin};

use super::{REPLACES, Request, Run};
use crate::engine::LocalEngine;
use crate::plan::{Prepared, Retry, label};
use crate::publish::same_stores;
use crate::refs::names;
use crate::sql::RowIds;
use crate::{RetryRequest, RunOutcome, access};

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
            if retry.saved.get(id).and_then(|node| node.gaps.as_ref()).is_some_and(|gaps| gaps.fatal) {
                return Err(invalid(format!("{} broke the run, so a retry cannot leave it out", names[id])));
            }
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
    /// Continue a failed run, with at most `max_workers` units at once. Without a limit, it takes all that it gets.
    pub async fn retry_with(
        &self,
        req: RetryRequest,
        max_workers: Option<usize>,
        compilation: &Compilation,
    ) -> Result<RunOutcome> {
        let access = access::enter(&self.config().store_id, &req.caller, Permission::Run)?;
        access.writes(&req.branch)?;
        names::id("run", &req.run_id)?;
        let state = self.stores().refs().get(&RefKeys::failed(&req.run_id)).await?;
        let body = state.body.ok_or_else(|| Error::NotFound(format!("no failed run {}", req.run_id)))?;
        let record: FailedRunRecord = decode_cbor(&body)?;
        access.branch(&record.branch)?;
        let commit = self.commit(&record.partial_commit).await?;
        let job = self.job_record(&commit).await?;
        // The errors, rows and inputs of a run are nothing for somebody who may not even know about it.
        if !access.follows(job.as_ref().map_or("", |job| &job.name)) {
            return Err(Error::PermissionDenied("this token does not allow retrying this run".into()));
        }
        let gone = || invalid("the failed run did not leave a description of itself");
        let job = job.ok_or_else(gone)?;
        let from = match job.options.get("from") {
            Some(from) => Some(self.resolve_for(&access, from).await?.id),
            None => None,
        };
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
                None => {
                    retry.unkept.extend(node.unkept.map(|unkept| (id, (node.op_hash, unkept))));
                }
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
        let replaces = job.options.contains_key(REPLACES);
        if replaces {
            access::enter(&self.config().store_id, &req.caller, Permission::Branches)?;
        }
        let mut options = Map::from([("only_errors".to_owned(), req.only_errors.to_string())]);
        options.extend(req.filter.clone().map(|filter| ("filter".to_owned(), filter)));
        let request = Request {
            caller: req.caller,
            branch: req.branch,
            secrets: req.secrets,
            targets: job.targets,
            git: GitRun { run_id: req.new_run.unwrap_or_default(), ..commit.git },
            from,
            replaces,
            cache: job.options.get("cache").cloned(),
            expected: None,
            detach: false,
            force: false,
            max_workers,
            retry: Some(retry),
            parent_job: Some(req.run_id),
            options,
        };
        self.launch(request, compilation).await
    }
}

impl Prepared {
    /// A retry repeats calls. With other inputs they would be other ones.
    pub(super) fn same_inputs(&self, retry: &Retry) -> Result<()> {
        let Some(id) = self.plan.changed_since(&retry.spec) else { return Ok(()) };
        let (name, run) = (self.label(id), &retry.spec.run_id);
        Err(invalid(format!(
            "the data or code behind {name} changed since run {run} failed, start a new run"
        )))
    }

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
            let Some(gaps) = &node.gaps else { continue };
            let name = self.prepared.label(id);
            let saved = retry.spec.failed.get(id).and_then(|failed| failed.saved.as_ref());
            self.log.skipped(&self.id, &name, gaps, saved.map_or(&[], |saved| &saved.ids));
            self.failed.insert(id.clone(), format!("{name}: not selected: {}", gaps.message));
            self.partial.insert(id.clone(), node.clone());
        }
    }

    /// What the failed run left of the only call of an operation, which this one has to repeat.
    pub(super) fn emitted(&self, op: &OpNode) -> Emitted {
        let node = self.request.retry.as_ref().and_then(|retry| retry.saved.get(&op.id));
        let gaps = node.filter(|node| node.op_hash == op.op_hash).and_then(|node| node.gaps.as_ref());
        let same = &self.prepared.plan.resolved().nodes[&op.id].snapshot_hash;
        gaps.filter(|gaps| gaps.dependencies == *same)
            .and_then(|gaps| gaps.emitted.clone())
            .unwrap_or_default()
    }

    /// Rows that the failed run saved for this operation. Without the same code and inputs they are worth nothing,
    /// and the calls that a filter leaves out cannot be told from the others any more.
    pub(super) fn saved(&self, id: &NodeId) -> Result<Option<(&NodeState, Map<u64, String>)>> {
        let Some(retry) = &self.request.retry else { return Ok(None) };
        let Some(node) = retry.saved.get(id) else { return Ok(None) };
        let Some(gaps) = node.gaps.as_ref().filter(|gaps| !gaps.whole) else { return Ok(None) };
        let plan = &self.prepared.plan;
        let known = plan.resolved().nodes.get(id).zip(plan.graph().nodes.get(id));
        let omitted = retry.omitted.get(id).cloned().unwrap_or_default();
        if known.is_some_and(|(now, op)| gaps.dependencies == now.snapshot_hash && node.op_hash == op.op_hash)
        {
            return Ok(Some((node, omitted)));
        }
        if omitted.is_empty() && retry.spec.filter.is_none() {
            return Ok(None);
        }
        Err(invalid(format!(
            "the inputs of {} changed since run {} failed, so its filter fits none of the calls; retry without one",
            self.prepared.label(id),
            retry.spec.run_id
        )))
    }
}
