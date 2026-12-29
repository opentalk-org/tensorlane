//! What each operation needs, for every transport.
use super::Access;
use super::Permission::{self, *};
use crate::{BranchChange, Maintenance, Operation, Plan, Revision, Source};
use tl_core::{Error, Result};
use tl_run::Scope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Of {
    /// Having it for some items is enough. The owner limits the answer to
    /// those, because only it knows which items the operation reaches.
    Some,
    One(String),
    /// The answer cannot be limited, so a narrowed token is refused.
    Every,
}

/// The branches an operation reads or changes.
#[derive(Default)]
enum Branches<'a> {
    /// None where the project's configuration would choose one.
    Named(Vec<Option<&'a str>>),
    /// The owner checks the branch of the run, or lists only those allowed.
    #[default]
    Owner,
    Whole,
}

#[derive(Default)]
struct Needs<'a> {
    permissions: Vec<(Permission, Of)>,
    branches: Branches<'a>,
    /// Reads a commit by ID, which may be one of any branch.
    commit: bool,
}

impl<'a> Needs<'a> {
    fn on(mut self, branch: &'a str) -> Self {
        self.branches = Branches::Named(vec![Some(branch)]);
        self
    }

    fn maybe_on(mut self, branches: Vec<Option<&'a str>>) -> Self {
        self.branches = Branches::Named(branches);
        self
    }

    fn whole(mut self) -> Self {
        self.branches = Branches::Whole;
        self
    }

    fn commit(mut self, read: bool) -> Self {
        self.commit |= read;
        self
    }

    /// Code the project may not have yet. The owner refuses a commit outside
    /// the project's history to a caller without `code`, because only it
    /// knows that history.
    fn code(mut self, new: bool) -> Self {
        if new {
            self.permissions.push((Code, Of::Some));
        }
        self
    }
}

fn need<'a>(permission: Permission, of: Of) -> Needs<'a> {
    Needs { permissions: vec![(permission, of)], ..Default::default() }
}

fn any<'a>(permission: Permission) -> Needs<'a> {
    need(permission, Of::Some)
}

fn every<'a>(permission: Permission) -> Needs<'a> {
    need(permission, Of::Every)
}

fn all<'a>() -> Needs<'a> {
    let permissions = Permission::ALL.map(|permission| (permission, Of::Every));
    Needs { permissions: permissions.into(), ..Default::default() }
}

fn is_new(source: &Source) -> bool {
    matches!(source, Source::Tree(_))
}

/// Another version of a dependency is new code as well.
fn plan<'a>(needs: Needs<'a>, plan: &'a Plan<Source>) -> Needs<'a> {
    let mut named = vec![plan.branch.as_deref()];
    named.extend(plan.selection.from_ref.as_deref().map(Some));
    needs
        .maybe_on(named)
        .commit(matches!(plan.source, Source::Recorded(_)))
        .code(!plan.overrides.is_empty() || is_new(&plan.source))
}

/// A try also replaces its own branch, which the owner checks before it does.
fn run(request: &Plan<Source>) -> Needs<'_> {
    let targets = request.selection.target.items().into_iter().map(|item| (Run, Of::One(item)));
    plan(Needs { permissions: targets.collect(), ..Default::default() }, request)
}

fn revision<'a>(needs: Needs<'a>, revision: &Revision) -> Needs<'a> {
    let new = match revision {
        Revision::Empty | Revision::Head | Revision::Checkout | Revision::Commit(_) => false,
        Revision::Proposed(tl_run::Preview::Commit(_), overrides) => !overrides.is_empty(),
        Revision::Proposed(..) => true,
    };
    needs.code(new).commit(matches!(revision, Revision::Commit(_) | Revision::Checkout))
}

/// Whether a repeat of it could do something twice.
pub fn changes(operation: &Operation) -> bool {
    each(operation).iter().flat_map(|needs| &needs.permissions).any(|(permission, _)| {
        matches!(
            permission,
            Edit | Run | Permission::Branches | Services | Storage | Permission::Secrets | Permission::Delete
        )
    })
}

fn each(operation: &Operation) -> Vec<Needs<'_>> {
    match operation {
        Operation::Watch(watched) => watched.iter().map(needs).collect(),
        operation => vec![needs(operation)],
    }
}

/// Keep this match exhaustive. A new operation must choose what it needs.
fn needs(operation: &Operation) -> Needs<'_> {
    use Operation as Op;
    match operation {
        // A watch holds no watch (`watchable`), so its parts are checked alone.
        Op::Cancel | Op::Permissions | Op::Watch(_) => Needs::default(),
        Op::Sql { branch, pin, .. } => any(Read).on(branch).commit(pin.is_some()),
        Op::Inspect { branch, .. } | Op::SnapshotTables { branch, .. } => any(Read).on(branch).commit(true),
        Op::Schema { branch, commit } => any(Read).on(branch).commit(commit.is_some()),
        Op::Log { branch, start, .. } => any(Read).on(branch).commit(start.is_some()),
        Op::Observe { branch, .. } | Op::Failures { branch, .. } | Op::PlanFingerprint { branch } => {
            any(Read).on(branch)
        }
        Op::Branches | Op::Health { .. } | Op::OnlineServices => any(Read),
        Op::Tags { .. } | Op::Maintenance(Maintenance::Diff { .. }) => any(Read).whole(),
        Op::Resources | Op::Telemetry => every(Read),
        // The owner knows which files a limited token has seen.
        Op::BlobSign(_) => any(Read),
        Op::BranchHeads { branch }
        | Op::Doctor { branch }
        | Op::Storage(crate::Storage::Usage { branch }) => every(Read).on(branch),
        Op::Tracked(_) | Op::Storage(crate::Storage::Evicted { .. }) | Op::Maintenance(Maintenance::Pins) => {
            every(Read).whole()
        }
        // `since` marks a position in the branch's own history, nothing else.
        Op::Subscribe(request) => need(Read, Of::One(request.table.clone())).on(&request.branch),
        Op::PlanInputs(request) => plan(every(Read), request),
        Op::Plan(request) => plan(any(Read), request),
        // It names every file and hands over the checkout's code.
        Op::PlanFiles { branch, commit } => every(Read).on(branch).commit(commit.is_some()).code(true),
        Op::Editor { branch, at, .. } => revision(every(Read).on(branch), at),
        Op::Changes(request) => {
            revision(revision(every(Read).on(&request.branch), &request.from), &request.to)
        }
        Op::Edit(request) => need(Edit, Of::One(format!("{}:{}", request.path, request.name)))
            .maybe_on(vec![request.branch.as_deref()])
            .code(is_new(&request.source)),
        Op::BlobPut(_) => any(Edit),
        Op::Run(request) => run(&request.plan),
        Op::RunContinuous(request) => run(&request.run.plan),
        // The run it repeats or stops decides the target, which the owner knows.
        Op::Retry(request) => any(Run).on(&request.branch),
        Op::CancelRun(_) => any(Run),
        Op::StageSource(_) => any(Code),
        // The name may be a short one, so the owner checks the actor that it means.
        Op::OpenActor(request) => any(Call)
            .maybe_on(vec![request.branch.as_deref()])
            .commit(matches!(request.source, Source::Recorded(_)))
            .code(is_new(&request.source)),
        Op::ChangeBranch { branch, change } => any(Permission::Branches).maybe_on(match change {
            BranchChange::Delete => vec![Some(branch)],
            BranchChange::Reset(to) | BranchChange::FastForward(to) => vec![Some(branch), Some(to)],
        }),
        Op::Import(branch, _) => any(Permission::Branches).on(branch),
        Op::Promote(request) => any(Permission::Branches).on(&request.destination),
        Op::ChangeTag { .. }
        | Op::Track { .. }
        | Op::Pull(_)
        | Op::Receive { .. }
        | Op::Maintenance(Maintenance::Pin { .. } | Maintenance::Unpin(_)) => {
            any(Permission::Branches).whole()
        }
        // What leaves the project is its data and its source, which `read` covers.
        Op::Delegate { branch, .. }
        | Op::Offer(branch)
        | Op::Federated(branch, ..)
        | Op::ExportSource(branch) => every(Read).on(branch),
        Op::Service { .. } => any(Services),
        Op::Program(program) => match program.change {
            crate::ProgramChange::Status => any(Read),
            _ => any(Services),
        }
        .on(&program.branch),
        Op::Remove(_) => any(Permission::Delete).whole(),
        Op::Maintenance(Maintenance::Gc(gc)) => any(Storage).on(&gc.branch),
        Op::Maintenance(Maintenance::Policy(_)) => any(Storage).whole(),
        Op::Secrets(crate::Secrets::Get { name }) => need(ReadSecret, Of::One(name.clone())),
        Op::Secrets(_) => any(Permission::Secrets),
        // They hand over what a whole session can do, so they need all of it.
        Op::Ui { branch, .. } => all().on(branch),
        Op::App(request) => all().on(&request.branch),
        Op::Tokens(_) | Op::StepDown => all().whole(),
    }
}

impl Access {
    /// Whether this token may submit `operation`. What only the owner can
    /// know, such as the tables a query reads, it checks as it runs.
    pub fn allows(&self, operation: &Operation) -> Result<()> {
        if matches!(operation, Operation::Tokens(_)) {
            return self.manages();
        }
        each(operation).into_iter().try_for_each(|needs| self.meets(needs))
    }

    fn meets(&self, needs: Needs<'_>) -> Result<()> {
        for (permission, of) in needs.permissions {
            match of {
                Of::Some if self.allow.contains_key(&permission) => {}
                Of::Some | Of::Every => self.require(permission, None)?,
                Of::One(item) => self.require(permission, Some(&item))?,
            }
        }
        if self.branches.is_none() {
            return Ok(());
        }
        let denied = |message: &str| Err(Error::PermissionDenied(message.into()));
        let named = match needs.branches {
            Branches::Owner => Vec::new(),
            Branches::Named(named) => named,
            Branches::Whole => vec![None],
        };
        for branch in named {
            match branch {
                Some(branch) => self.branch(branch)?,
                None => return denied("this token allows some branches only: name one of them"),
            }
        }
        if needs.commit {
            return denied("this token allows some branches only: read them by name, not by commit");
        }
        Ok(())
    }

    /// What the owner has to check itself while an operation runs.
    pub fn scope(&self) -> Scope {
        let items = |permission| match self.allow.get(&permission) {
            Some(items) => items.clone(),
            None => Some(Default::default()),
        };
        Scope {
            tables: items(Read),
            calls: items(Call),
            runs: items(Run),
            secrets: items(UseSecret),
            branches: self.branches.clone(),
            code: self.allow.contains_key(&Code),
            limits: self.limits,
            granted: Some(self.allow.keys().map(|permission| permission.name()).collect()),
        }
    }
}
