//! Freeze the source a request names before its operation runs.
use super::{Caller, ObjectStore, Project};
use tl_api::{Operation, Plan, Revision, Run, Source};
use tl_core::{Result, invalid};

/// A read names a branch or a tag. A tag is one commit.
pub(super) fn version<S: ObjectStore + Clone + 'static>(
    owner: &Project<S>,
    caller: &Caller,
    mut operation: Operation,
) -> Result<Operation> {
    match &mut operation {
        Operation::Sql { branch, pin: pin @ None, .. } => {
            *pin = owner.tagged(caller, branch)?.map(|commit| (None, commit));
        }
        Operation::Schema { branch, commit: at @ None } | Operation::Log { branch, start: at @ None, .. } => {
            *at = owner.tagged(caller, branch)?;
        }
        Operation::Editor { branch, at: at @ Revision::Head, .. } => {
            if let Some(commit) = owner.tagged(caller, branch)? {
                *at = Revision::Commit(commit);
            }
        }
        _ => {}
    }
    Ok(operation)
}

/// A hosted project keeps no checkout, so its source must be staged and any
/// override of a dependency belongs to the machine that made it.
pub(super) async fn plan<S: ObjectStore + Clone + 'static>(
    owner: &Project<S>,
    caller: &Caller,
    mut plan: Plan<Source>,
    hosted: bool,
) -> Result<Plan> {
    let named = std::mem::take(&mut plan.source);
    let known = matches!(named, Source::Current | Source::Recorded(_));
    // A new branch starts with the code of the one it is made from.
    let branches = [plan.branch.as_deref(), plan.selection.from_ref.as_deref()];
    let (git, overrides) = owner.freeze(caller, named, &branches).await?;
    let mut plan = plan.with(|_| git);
    if known {
        if !plan.overrides.is_empty() {
            return Err(invalid("dependency overrides need the source they belong to"));
        }
        plan.overrides = overrides;
    } else if hosted {
        owner.require_source(caller, &plan).await?;
    }
    Ok(plan)
}

pub(super) async fn run<S: ObjectStore + Clone + 'static>(
    owner: &Project<S>,
    caller: &Caller,
    run: Run<Source>,
    hosted: bool,
) -> Result<Run> {
    let Run { plan: request, expected_plan_hash, message, detach, trial } = run;
    let plan = plan(owner, caller, request, hosted).await?;
    Ok(Run { plan, expected_plan_hash, message, detach, trial })
}
