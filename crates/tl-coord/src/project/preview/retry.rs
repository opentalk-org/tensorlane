//! Assignment diagnostics are local metadata. Conditions that need actual
//! input values must run on the node under the original assignment grant.
use super::*;
use tl_plan::RetrySpec;

pub(super) fn select(
    request: &mut tl_api::Retry,
    run: &str,
    failed: Map<tl_graph::NodeId, tl_catalog::FailedAssignment>,
    count: u64,
) -> Result<RetrySpec> {
    let mut retry = RetrySpec {
        run_id: run.into(),
        only_errors: request.only_errors,
        filter: None,
        failed,
        skipped: Set::new(),
        accepted: Set::new(),
    };
    let Some(filter) = request.filter.take() else { return Ok(retry) };
    let matches = tl_sql::check_retry_filter(
        &filter,
        run,
        retry.failed.iter().flat_map(|(id, f)| {
            f.errors().map(move |(uid, message)| (id.0.as_str(), message.as_str(), uid.map(String::as_str)))
        }),
    );
    retry.only_errors = true;
    match matches {
        Ok(None) => retry.only_errors = request.only_errors,
        Ok(Some(matches)) => {
            retry.skipped.extend(retry.failed.keys().filter(|id| !matches.contains_key(&id.0)).cloned());
            tl_plan::select_rows(&mut retry.failed, &matches)?;
            if !retry.skipped.is_empty()
                && retry.failed.values().map(tl_catalog::FailedAssignment::count).sum::<u64>() != count
            {
                return Err(invalid("a filtered retry cannot leave a fatal assignment unresolved"));
            }
        }
        // Rebind against the full schema before admission. This includes
        // rejecting misspellings and type errors before capturing a run.
        Err(Error::Schema(_))
            if retry.failed.len() == 1
                && retry.failed.values().all(|f| f.saved.as_ref().is_some_and(|s| s.consumed.is_none())) =>
        {
            retry.filter = Some(filter);
        }
        Err(error) => return Err(error),
    }
    Ok(retry)
}

pub(super) fn validate(plan: &mut tl_plan::ExecutionPlan, retry: &RetrySpec) -> Result<()> {
    use tl_work::RowFilter;
    if retry.filter.is_some() {
        tl_sql::RetryPredicate::bind(plan.bind_retry_map(retry)?)?;
    }
    // Stages are topological. A closed failure blocks its descendants until
    // seal. They still have to run even on an errors-only retry, for the
    // first time or over what an edit changed. Never admit a sibling lacking independent failure evidence.
    let mut roots = Set::new();
    let mut pending = Set::new();
    for stage in &mut plan.stages {
        let id = &stage.node_id;
        if retry.failed.contains_key(id) {
            if !matches!(stage.row_filter, RowFilter::All | RowFilter::Map(_)) {
                return Err(Error::PlanStale);
            }
            roots.insert(id.clone());
        } else if stage.checkpoints.is_empty()
            && plan.graph.nodes[id].inputs.values().any(|r| pending.contains(&r.node))
        {
            stage.row_filter = RowFilter::All;
        } else {
            return Err(invalid(
                "retry requires a verified failure selection for every outstanding assignment",
            ));
        }
        pending.insert(id.clone());
    }
    // A failed temporary output needs no second attempt once its readers have
    // their results. Every other failure must be planned again.
    let outstanding = |id: &tl_graph::NodeId| {
        plan.graph.nodes.get(id).is_none_or(|node| node.persist != tl_graph::PersistMode::Ephemeral)
    };
    if retry.failed.keys().any(|id| !roots.contains(id) && outstanding(id))
        || !roots.is_empty() && roots.iter().all(|id| retry.skipped.contains(id))
    {
        return Err(Error::PlanStale);
    }
    Ok(())
}
