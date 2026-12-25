//! Plans and runs.
use crate::{
    Events, Project, Sql,
    error::{Error, Kind, Result},
    project::is_commit,
    wire::once,
};
use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};
use tl_api::{
    ContinuousOptions, ContinuousRun, Failure, FailurePage, Observe, Operation, Plan, PlanSummary, Retry,
    RunInfo, RunState, Selection, Source, Target, Trial,
};
use tl_run::{GitRevision, RunId};

/// What `tl run` accepts: a preset, `file.tlane` or `file.tlane:name`.
/// Several names of one file are separated by spaces.
fn target(given: &str) -> Result<Target> {
    let names: Vec<_> = given.split_whitespace().map(|one| one.split_once(':')).collect();
    if let [None] = names[..] {
        let file = given.ends_with(".tlane");
        return Ok(if file {
            Target::File { path: given.into(), names: vec![] }
        } else {
            Target::Preset(given.into())
        });
    }
    let path = names.first().copied().flatten().map(|(path, _)| path);
    let named = names.iter().map(|one| one.filter(|(of, name)| Some(*of) == path && !name.is_empty()));
    match (path, named.map(|one| one.map(|(_, name)| name.to_owned())).collect::<Option<Vec<_>>>()) {
        (Some(path), Some(names)) => Ok(Target::File { path: path.into(), names }),
        _ => {
            let why = "a target is a preset, a file.tlane or names of one file such as flow.tlane:metrics";
            Err(Error::new(Kind::Definition, why))
        }
    }
}

/// What to plan or run. `show`, `start` or `follow` sends it.
pub struct Launch {
    db: Project,
    target: String,
    source: Option<String>,
    branch: Option<String>,
    cache: Option<String>,
    from: Option<String>,
    locked: bool,
    message: String,
    expected: Option<String>,
    rows: Option<NonZeroU64>,
}

impl Launch {
    pub(crate) fn new(db: Project, target: &str) -> Self {
        let (target, message) = (target.to_owned(), String::new());
        let (source, branch, cache, from, expected, rows) = (None, None, None, None, None, None);
        Launch { db, target, source, branch, cache, from, locked: false, message, expected, rows }
    }
    /// An older Git commit that the project ran, or a version.
    pub fn commit(self, commit: impl Into<String>) -> Self {
        Launch { source: Some(commit.into()), ..self }
    }
    pub fn branch(self, branch: impl Into<String>) -> Self {
        Launch { branch: Some(branch.into()), ..self }
    }
    pub fn cache(self, program: impl Into<String>) -> Self {
        Launch { cache: Some(program.into()), ..self }
    }
    /// The version whose data it starts from.
    pub fn from(self, version: impl Into<String>) -> Self {
        Launch { from: Some(version.into()), ..self }
    }
    pub fn locked(self) -> Self {
        Launch { locked: true, ..self }
    }
    pub fn message(self, message: impl Into<String>) -> Self {
        Launch { message: message.into(), ..self }
    }
    /// Refuse to run anything but this plan.
    pub fn expect(self, plan: &PlanSummary) -> Self {
        Launch { expected: Some(plan.plan_hash.clone()), ..self }
    }
    /// Only the first rows of each table, into `try/<branch>`.
    pub fn try_rows(self, rows: NonZeroU64) -> Self {
        Launch { rows: Some(rows), ..self }
    }

    async fn plan(&self) -> Result<Plan<Source>> {
        let source = match &self.source {
            None => Source::Current,
            Some(version) if is_commit(version) => Source::Recorded(version.clone()),
            Some(commit) => Source::Commit(
                GitRevision::parse(commit)
                    .map_err(|error| Error::new(Kind::Definition, error.to_string()))?,
            ),
        };
        let branch = match &self.branch {
            Some(branch) => branch.clone(),
            None => self.db.at().await?,
        };
        Ok(Plan {
            source,
            overrides: Default::default(),
            selection: Selection {
                target: target(&self.target)?,
                from_ref: self.from.clone(),
                cache: self.cache.clone(),
            },
            branch: Some(branch),
            local_branch: None,
            user_branch: None,
            locked: self.locked,
        })
    }
    async fn run(&self) -> Result<tl_api::Run<Source>> {
        Ok(tl_api::Run {
            plan: self.plan().await?,
            expected_plan_hash: self.expected.clone(),
            message: self.message.clone(),
            detach: true,
            trial: self.rows.map(|rows| Trial { rows, into: None }),
        })
    }
    /// What a run would do.
    pub async fn show(self) -> Result<PlanSummary> {
        let plan = Operation::Plan(Box::new(self.plan().await?));
        self.db.wire.read(&plan, "Plan").await
    }
    pub async fn start(self) -> Result<Run> {
        let run = Operation::Run(Box::new(self.run().await?));
        Ok(Run { info: self.db.wire.one(&run, "Run", once()).await?, db: self.db })
    }
    /// Run now and again as inputs change.
    pub async fn follow(self, debounce: Duration, idle: Option<Duration>) -> Result<Run> {
        let options = ContinuousOptions {
            debounce_ms: debounce.as_millis() as u64,
            idle_ttl_s: idle.map(|idle| idle.as_secs()),
        };
        let run = Operation::RunContinuous(Box::new(ContinuousRun { run: self.run().await?, options }));
        Ok(Run { info: self.db.wire.one(&run, "Run", once()).await?, db: self.db })
    }
}

/// The runs of a project.
pub struct Runs(pub(crate) Project);

impl Runs {
    async fn find(&self, run: Option<&str>) -> Result<Run> {
        let (branch, run) = (self.0.at().await?, run.map(str::to_owned));
        let ask = Operation::Observe { branch, run, mode: Observe::Once };
        Ok(Run { info: self.0.wire.read(&ask, "Run").await?, db: self.0.clone() })
    }
    pub async fn get(&self, run: &str) -> Result<Run> {
        self.find(Some(run)).await
    }
    pub async fn latest(&self) -> Result<Run> {
        self.find(None).await
    }
    /// `after` is `next` of the page before.
    pub async fn failed(&self, after: Option<(String, String)>) -> Result<FailurePage> {
        let ask = Operation::Failures { branch: self.0.at().await?, prefix: String::new(), after };
        self.0.wire.read(&ask, "Failures").await
    }
}

/// A handle on a run. `info` is what was last heard of it.
pub struct Run {
    pub(crate) db: Project,
    pub info: RunInfo,
}

impl Run {
    pub fn id(&self) -> &RunId {
        &self.info.progress.run
    }
    async fn observe(&mut self, mode: Observe) -> Result<&RunInfo> {
        let ask = Operation::Observe { branch: self.info.branch.clone(), run: Some(self.id().clone()), mode };
        self.info = self.db.wire.read(&ask, "Run").await?;
        Ok(&self.info)
    }
    pub async fn status(&mut self) -> Result<&RunInfo> {
        self.observe(Observe::Once).await
    }
    /// Its progress, until it ends.
    pub fn watch(&self) -> Events<RunInfo> {
        let (branch, run) = (self.info.branch.clone(), self.id().clone());
        Events::new(self.db.wire.clone(), "Run", None, move |_| Operation::Observe {
            branch: branch.clone(),
            run: Some(run.clone()),
            mode: Observe::Watch,
        })
    }
    /// Ends with the run. A partial result is one too.
    pub async fn wait(&mut self) -> Result<&RunInfo> {
        self.wait_for(None).await
    }
    /// Ends with the run, or with a run still going once `limit` is over.
    pub async fn wait_for(&mut self, limit: Option<Duration>) -> Result<&RunInfo> {
        self.observe(Observe::Wait { timeout_ms: limit.map(|limit| limit.as_millis() as u64) }).await?;
        if !matches!(self.info.progress.state, RunState::Failed | RunState::Cancelled) {
            return Ok(&self.info);
        }
        let about = tl_api::About { run: Some(self.id().clone()), ..Default::default() };
        if let Some(error) = &self.info.error {
            return Err(tl_api::Fault::new(error, about).into());
        }
        let ended = if self.info.progress.state == RunState::Cancelled { "was cancelled" } else { "failed" };
        Err(Error {
            about: Box::new(about),
            ..Error::new(Kind::Execution, format!("run {} {ended}", self.id()))
        })
    }
    /// False when it had ended.
    pub async fn cancel(&self) -> Result<bool> {
        self.db.wire.one(&Operation::CancelRun(self.id().clone()), "Cancelled", once()).await
    }
    /// Repeat failed work on its original inputs. `filter` chooses failed
    /// rows as `tl retry --filter` does.
    pub async fn retry(
        &self,
        only_errors: bool,
        filter: Option<&str>,
        workers: Option<NonZeroU32>,
    ) -> Result<Run> {
        let retry = Operation::Retry(Retry {
            branch: self.info.branch.clone(),
            run: Some(self.id().clone()),
            workers,
            only_errors,
            filter: filter.map(str::to_owned),
        });
        Ok(Run { info: self.db.wire.one(&retry, "Run", once()).await?, db: self.db.clone() })
    }
    /// Failed rows by operation.
    pub async fn errors(&mut self) -> Result<&BTreeMap<String, Vec<Failure>>> {
        Ok(&self.status().await?.failures)
    }
    /// What workers printed, as rows.
    pub fn logs(&self) -> Sql {
        let query = self.db.sql("SELECT * FROM logs WHERE job = :run ORDER BY time, line");
        query.set("run", self.id().clone()).at(self.info.branch.clone())
    }
}
