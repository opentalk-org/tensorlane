//! Try changed code on a few rows (`tl run --try N`). Three steps on one
//! frozen source:
//! 1. Plan `KEEP <target>; REFRESH <target> WHERE _pos < N` into the branch
//!    itself. Its seed is the head, and a rejection leaves every ref as it was.
//! 2. Delete the previous try branch, so it never becomes the new parent.
//! 3. Run the same program seeded by that head into the try branch.
//!
//! REFRESH alone would not limit work: changed code misses the cache on every
//! row. KEEP maps the new code onto the head's results, so only the refreshed
//! rows execute it. Step 3 cannot pin step 1's plan hash: the hash binds the
//! destination head and generation, which step 2 changes by design.
use crate::project::Project;
use tl_api::{BranchChange, Run, Target, Trial};
use tl_core::{Error, Result, invalid};
use tl_pack::ArtifactReader;
use tl_run::Caller;
use tl_store::{Catalog, PublicationStore, References, Store};

/// The cache program of a try. `file:table.column` tries one column's
/// operation, whose run still targets the table.
fn program(target: &mut Target, rows: std::num::NonZeroU64) -> Result<String> {
    let Target::File { path, names } = target else {
        return Err(invalid("--try needs file.tlane:table targets"));
    };
    if names.is_empty() {
        return Err(invalid("--try needs file.tlane:table targets"));
    }
    let tried =
        names.iter().map(|name| format!("KEEP {path}:{name}; REFRESH {path}:{name} WHERE _pos < {rows}"));
    let tried = tried.collect::<Vec<_>>().join("; ");
    for name in names {
        name.truncate(name.find('.').unwrap_or(name.len()));
    }
    Ok(tried)
}

impl<S: Send + Sync + 'static> Project<S>
where
    Store<S>: Catalog + PublicationStore + References + ArtifactReader + Clone + Send + 'static,
{
    /// The run that tries `request`, once nothing else can refuse it.
    pub(super) async fn tried(&self, caller: &Caller, mut request: Run, trial: Trial) -> Result<Run> {
        let plan = &mut request.plan;
        plan.selection.cache = Some(program(&mut plan.selection.target, trial.rows)?);
        let planned = self.plan(caller, plan.clone()).await?;
        if let Some(reason) = planned.refused {
            return Err(Error::Planning(reason));
        }
        let real = planned.branch;
        let into = trial.into.unwrap_or_else(|| Trial::branch(&real));
        // It replaces its branch, so it may only ever delete a try branch.
        if !into.starts_with("try/") || into == real {
            return Err(invalid(format!("--try publishes to a try/ branch other than {real}, not {into}")));
        }
        let head = planned.seed.ok_or_else(|| {
            invalid(format!(
                "--try seeds from the head of {real}, which has no commit yet; run without --try first"
            ))
        })?;
        // Checked before the previous try is gone.
        caller.scope.branch(&head)?;
        match self.change_branch(caller, &into, BranchChange::Delete).await {
            Ok(_) | Err(Error::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
        plan.branch = Some(into);
        plan.selection.from_ref = Some(head);
        if request.message.is_empty() {
            request.message = format!("try {} rows of {real}", trial.rows);
        }
        Ok(request)
    }
}
