//! Runs as they are asked for: from another version, or as a try of a few rows.
//!
//! A try plans against the head of the branch, which leaves every ref as it was, and then runs the same program from
//! that head on a branch of its own. Its result replaces the previous try, which stays until then. A REFRESH alone would
//! not limit any work, since changed code has no results yet. The KEEP before it gives the code those of the head, so
//! that only the rows of the REFRESH run.
use tl_api::{Permission, Trial};
use tl_core::{Error, Map, Result, invalid};
use tl_graph::Compilation;
use tl_run::{CommitId, RunId};
use tl_tables::Tables;

use super::{Request, once};
use crate::access::{self, Access};
use crate::engine::LocalEngine;
use crate::plan::{Order, Prepared, select, writable};
use crate::{RunOptions, RunOutcome, RunSubmission};

impl LocalEngine {
    pub(crate) async fn run_with(
        &self,
        sub: RunSubmission,
        options: RunOptions,
        compilation: &Compilation,
    ) -> Result<RunOutcome> {
        let RunSubmission {
            caller,
            branch,
            targets,
            git,
            cache,
            expected_plan_hash,
            detach,
            force_commit_on_hit,
            secrets,
        } = sub;
        let mut request = Request {
            caller,
            branch,
            from: None,
            replaces: false,
            secrets,
            targets,
            git,
            cache,
            expected: expected_plan_hash,
            detach,
            force: force_commit_on_hit,
            max_workers: None,
            retry: None,
            parent_job: None,
            options: Map::new(),
        };
        let caller = request.caller.clone();
        let access = access::enter(&self.config().store_id, &caller, Permission::Run)?;
        match options {
            RunOptions { from: None, trial: None } => {}
            RunOptions { from: Some(from), trial: None } => {
                request.from = Some(self.resolve_for(&access, &from).await?.id);
            }
            RunOptions { from: None, trial: Some(trial) } => {
                if let Some(known) = self.try_on(&access, &mut request, trial, compilation).await? {
                    return Ok(known);
                }
            }
            RunOptions { from: Some(_), trial: Some(_) } => {
                return Err(invalid("--try starts from the head of the branch that it tries, not --from"));
            }
        }
        self.launch(request, compilation).await
    }

    /// Turn a request into one that tries it, once nothing else can refuse it. Returns the outcome of a request that
    /// came before.
    async fn try_on(
        &self,
        access: &Access<'_>,
        request: &mut Request,
        trial: Trial,
        compilation: &Compilation,
    ) -> Result<Option<RunOutcome>> {
        if request.cache.is_some() || request.expected.is_some() {
            return Err(invalid("--try has its own cache program and plan, without --cache and --plan"));
        }
        let real = request.branch.clone();
        let into = trial.into.unwrap_or_else(|| Trial::branch(&real));
        // It replaces its branch, so that may only ever be a try branch.
        if !into.starts_with("try/") || into == real {
            return Err(invalid(format!("--try publishes to a try/ branch other than {real}, not {into}")));
        }
        access.branch(&real)?.writes(&into)?;
        access::enter(&self.config().store_id, &request.caller, Permission::Branches)?;
        if let Some(once) = &request.caller.once {
            let id: RunId = Some(request.git.run_id.clone())
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| once::run_id(once));
            if let Some(known) = self.repeated(&into, &id, once).await? {
                return Ok(Some(known));
            }
        }
        let named = select(&compilation.names, &request.targets, access.limit());
        if request.targets.is_empty() || !named.keys.is_empty() {
            return Err(invalid("--try needs file.tlane:table targets"));
        }
        let rows = trial.rows;
        let tried = named.paths.iter().map(|path| format!("KEEP {path}; REFRESH {path} WHERE _pos < {rows}"));
        request.cache = Some(tried.collect::<Vec<_>>().join("; "));
        let seed = self.tried_head(access, request, compilation).await?;
        (request.from, request.replaces) = (Some(seed), true);
        request.branch = into;
        if request.git.run_message.is_empty() {
            request.git.run_message = format!("try {rows} rows of {real}");
        }
        Ok(None)
    }

    /// The version that a try starts from, if its program can run there.
    async fn tried_head(
        &self,
        access: &Access<'_>,
        request: &mut Request,
        compilation: &Compilation,
    ) -> Result<CommitId> {
        let branch = &request.branch;
        if self.stores().tables().resolve_head(branch).await?.0.is_none() {
            return Err(invalid(format!(
                "--try starts from the head of {branch}, which has no commit yet; run without --try first"
            )));
        }
        let order = Order {
            access,
            compilation,
            branch,
            from: None,
            replaces: false,
            targets: &request.targets,
            cache: request.cache.as_deref(),
            expected: None,
            retry: None,
            estimate: false,
        };
        let prepared = self.prepare(order).await?;
        self.admit(access, request, &prepared).await?;
        prepared.head.id.ok_or(Error::PlanStale)
    }

    /// Whether the caller may run this plan, and the plan can run at all. Secrets that it does not need are dropped.
    pub(super) async fn admit(
        &self,
        access: &Access<'_>,
        request: &mut Request,
        prepared: &Prepared,
    ) -> Result<()> {
        let secrets = prepared.secrets();
        access.secrets(&secrets)?;
        request.secrets.retain(|name, _| secrets.contains(name));
        if let Some(name) = secrets.iter().find(|name| !request.secrets.contains_key(*name)) {
            return Err(Error::NotFound(format!("missing declared secret {name}")));
        }
        // A retry repeats what the store has a record of, and the branch that a try starts from has let its code in.
        // Any other version to start from says nothing about what this branch ran.
        if request.retry.is_none()
            && !request.replaces
            && !request.caller.scope.code
            && !self.has_run(prepared.head.latest(), &request.git, None).await?
        {
            access.new_code()?;
        }
        writable(&request.branch, &prepared.head.commit)?;
        prepared.check_locked()?;
        match &prepared.plan.report().refused {
            Some(reason) => Err(Error::Planning(reason.clone())),
            None => Ok(()),
        }
    }
}
