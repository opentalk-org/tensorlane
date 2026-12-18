//! Open a session for one named declaration in an immutable assignment.
//! Calls and results flow between the client and the assigned node.
use super::{Project, inputs, preview};
use crate::{ActiveJob, RunScope};
use std::{
    pin::Pin,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tl_api::{ActorPeer, OpenActor};
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tl_graph::{ActorId, ActorSpec, Compilation};
use tl_job::{Capacity, JobAssignment, JobEvent, JobId, JobTask, JobUpdate, WorkerId};
use tl_repo::{Capture, GitRepository, GitVfs};
use tl_run::Caller;
use tl_store::{ActorActivation, ActorJournal, ActorLog, ArtifactReader, Scoped, Store};
use tokio::sync::oneshot;
use uuid::Uuid;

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
        self.authorize(caller)?;
        let launch = self.actor.ok_or_else(|| runtime("no actor node joined"))?;
        let _slot = self.slots.clone().try_acquire_owned().map_err(|_| runtime("no free actor slot"))?;
        let directory = self.repository.clone();
        let storage = self.store_directory.clone();
        let syntax = self.syntax.clone();
        let store = self.store.clone();
        let caller = Caller { principal: caller.principal.clone(), store: caller.store.clone() };
        let (scope, view, actor, spec, log) = tokio::task::spawn_blocking(move || {
            let mut repo = GitRepository::open(&directory)?;
            let source = repo.assign_run(&storage, &request.source)?;
            let cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
            let branch = request.branch.unwrap_or_else(|| cfg.project.branch.clone());
            if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
                return Err(invalid("expected a valid data branch"));
            }
            let proposal = preview::compile(&repo, source, &cfg, request.locked, Some(syntax), &Map::new())?;
            let (id, spec) = declaration(proposal.current, &request.name)?;
            let snapshot = store.read_branch(&branch)?;
            inputs::authorize(snapshot.base())?;
            let head = snapshot.base().head(branch);
            let run = Uuid::new_v4().simple().to_string();
            let log = store.grant_actor(&caller, &head, &id, &request.lifetime, &request.source, &run)?;
            if request.resume != (log.next() != 0) {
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
        let worker = WorkerId(format!("local-{}", scope.source.run_id));
        let capacity = Capacity { cpu_millis: 1000, ram_bytes: 512 << 20, disk_bytes: 512 << 20, gpus: 0 };
        let task = JobTask::StartActor { id: actor, spec: Box::new(spec) };
        let mut job = ActiveJob::new(scope.assign(id, worker, 1, capacity, task)?);
        let ticket = Uuid::new_v4().simple().to_string();
        let (tx, rx) = oneshot::channel();
        let activation = self.store.bind_actor(job.assignment.clone(), log)?;
        let mut service = launch(activation, Arc::new(view), ticket.clone(), tx);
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
        notify(ActorPeer { address, ticket }).await?;
        let terminal = service.await?;
        let epoch = self.store.head(&scope.head.branch)?.eviction_epoch;
        if !matches!(job.accept(epoch, terminal)?.0.update, JobUpdate::Finished { failed_rows: 0, .. }) {
            return Err(invalid("actor did not finish cleanly"));
        }
        Ok(())
    }
}
