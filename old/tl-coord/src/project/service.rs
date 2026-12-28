//! Open a session for one named declaration in an immutable assignment.
//! Calls and results flow between the client and the assigned node.
use super::{Project, inputs, preview};
use crate::{ActiveJob, RunScope};
use std::{
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tl_api::{ActorPeer, OpenActor};
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_graph::{ActorId, ActorSpec, Compilation};
use tl_job::{Capacity, JobAssignment, JobEvent, JobId, JobTask, JobUpdate, WorkerId};
use tl_pack::{ArtifactReader, Scoped};
use tl_repo::{Capture, GitRepository, GitVfs};
use tl_run::Caller;
use tl_store::{ActorActivation, ActorLog, Store};
use tl_stream::ActorJournal;
use tokio::sync::oneshot;
use uuid::Uuid;

/// How long a new session waits for a slot.
const ROOM: Duration = Duration::from_secs(300);
/// The same while holding a node's slot: long enough for an idle one to leave.
const ROOM_ON_NODE: Duration = Duration::from_secs(10);
/// How long the last session of a lifetime may take to end.
const ENDING: Duration = Duration::from_secs(10);

pub type StartActor<S> = fn(
    ActorActivation<S, JobAssignment>,
    Arc<GitVfs>,
    String,
    oneshot::Sender<JobEvent>,
) -> Pin<Box<dyn Future<Output = Result<JobEvent>> + Send>>;

fn declaration(mut compiled: Compilation, target: &str) -> Result<(ActorId, ActorSpec)> {
    let mut ids = Set::new();
    for (name, id) in compiled.names.actors {
        if let Some((path, local)) = name.split_once(':')
            && !path.starts_with('@')
            && !local.starts_with('$')
            && (target == name || target == local)
        {
            ids.insert(id);
        }
    }
    let id = ids.pop_first().ok_or_else(|| invalid("unknown actor declaration"))?;
    if !ids.is_empty() {
        return Err(invalid("ambiguous actor name, use file.tlane:actor"));
    }
    let spec = compiled.graph.actors.remove(&id).ok_or(Error::PlanStale)?;
    if !spec.call.file.ends_with(".py") {
        return Err(invalid("expected a Python actor declaration"));
    }
    Ok((id, spec))
}

impl<S> Project<S>
where
    ActorLog<S>: ActorJournal,
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    pub fn with_actor_node(mut self, launch: StartActor<S>) -> Self {
        self.actor = Some(launch);
        self
    }

    pub async fn start_actor<F: Future<Output = Result<()>>>(
        &self,
        caller: &Caller,
        request: OpenActor,
        notify: impl FnOnce(ActorPeer) -> F,
    ) -> Result<()> {
        let launch = self.actor.ok_or_else(|| runtime("no actor node joined"))?;
        self.start_actor_with(caller, request, None, launch, notify).await
    }

    pub async fn start_actor_with<
        F: Future<Output = Result<()>>,
        G: Future<Output = Result<JobEvent>> + Send,
    >(
        &self,
        caller: &Caller,
        request: OpenActor,
        worker: Option<WorkerId>,
        launch: impl FnOnce(
            ActorActivation<S, JobAssignment>,
            Arc<GitVfs>,
            String,
            oneshot::Sender<JobEvent>,
        ) -> G,
        notify: impl FnOnce(ActorPeer) -> F,
    ) -> Result<()> {
        self.known(caller)?;
        let directory = self.repository.clone();
        let storage = self.store_directory.clone();
        let syntax = self.syntax.clone();
        let store = self.store.clone();
        let caller = caller.clone();
        let (scope, view, actor, spec, log) = tokio::task::spawn_blocking(move || {
            let mut repo = GitRepository::open(&directory)?;
            let source = repo.assign_run(&storage, &request.source)?;
            let cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
            let branch = request.branch.unwrap_or_else(|| cfg.project.branch.clone());
            if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
                return Err(invalid("expected a valid data branch"));
            }
            let proposal = preview::compile(&repo, source, &cfg, request.locked, Some(syntax), &Map::new())?;
            caller.scope.branch(&branch)?;
            let (id, spec) = declaration(proposal.current, &request.name)?;
            spec.call.secret_names().into_iter().try_for_each(|name| caller.scope.secret(name))?;
            let snapshot = store.history().read_branch(&branch)?;
            inputs::authorize(snapshot.base())?;
            let head = snapshot.base().head(branch);
            let run = Uuid::new_v4().simple().to_string();
            // A client may open the lifetime again before its last session,
            // which it left or which made room, has ended here.
            let until = Instant::now() + ENDING;
            let log = loop {
                match store.grant_actor(&caller, &head, &id, &request.lifetime, &request.source, &run) {
                    Err(Error::RateLimited(ms)) if Instant::now() < until => {
                        std::thread::sleep(Duration::from_millis(ms));
                    }
                    Err(Error::RateLimited(_)) => return Err(invalid("actor lifetime already active")),
                    granted => break granted?,
                }
            };
            if request.resume.is_some_and(|resume| resume != (log.next() != 0)) {
                return Err(invalid("actor lifetime does not match the recorded session"));
            }
            let request = Capture { run, message: String::new(), deps_overridden: false };
            let (source, view) = repo.capture_assigned(proposal.source, request)?;
            let created_at_s = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
            let scope = RunScope { store: store.store().clone(), head, source, created_at_s };
            Ok::<_, Error>((scope, view, id, spec, log))
        })
        .await
        .map_err(runtime)??;
        let id = JobId(digest("actor-service", [&scope.source.run_id, &actor]));
        // A hosted session already holds its node's slot, which a run's job may
        // want while it holds permits. A short wait lets that job go on.
        let room = if worker.is_some() { ROOM_ON_NODE } else { ROOM };
        let worker = worker.unwrap_or_else(|| WorkerId(format!("local-{}", scope.source.run_id)));
        let capacity = Capacity::per_process(&spec.hints)?;
        let permits = self.budget.permits(&capacity)?;
        let slot = self.crowd.wait(self.slots.clone().acquire_many_owned(permits));
        let _slot = tokio::time::timeout(room, slot)
            .await
            .map_err(|_| runtime("no free actor slot"))?
            .map_err(runtime)?;
        let task = JobTask::StartActor { id: actor, spec: Box::new(spec) };
        let mut job = ActiveJob::new(scope.assign(id, worker, 1, capacity, task)?);
        let ticket = Uuid::new_v4().simple().to_string();
        let (tx, rx) = oneshot::channel();
        let activation = self.store.jobs().bind_actor(job.assignment.clone(), log)?;
        let mut service = std::pin::pin!(launch(activation, Arc::new(view), ticket.clone(), tx));
        let ready = tokio::select! {
            biased;
            msg=rx=>msg.map_err(|_|runtime("actor exited before readiness"))?,
            result=&mut service=>{result?;return Err(invalid("actor finished before readiness"))},
        };
        if self.store.head(&scope.head.branch)? != scope.head {
            return Err(Error::PlanStale);
        }
        let epoch = scope.head.eviction_epoch;
        let JobUpdate::ActorReady { address, .. } = job.accept(epoch, ready)?.0.update else {
            return Err(invalid("expected actor readiness"));
        };
        notify(ActorPeer { address, ticket, route: None }).await?;
        let terminal = service.await?;
        let epoch = self.store.head(&scope.head.branch)?.eviction_epoch;
        if !matches!(job.accept(epoch, terminal)?.0.update, JobUpdate::Finished { failed_rows: 0, .. }) {
            return Err(invalid("actor did not finish cleanly"));
        }
        Ok(())
    }
}
